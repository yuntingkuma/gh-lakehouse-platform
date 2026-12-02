"""Daily GH Archive pipeline: download and upload a day, bronze and silver, dbt."""

from datetime import datetime, timedelta

from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param
from airflow.timetables.interval import CronDataIntervalTimetable
from gh_lakehouse_alerts import notify_slack

DATABRICKS_JOB = "gh-lakehouse-bronze-silver"
RAW_VOLUME = "dbfs:/Volumes/workspace/bronze/gharchive_raw"
MANIFEST_VOLUME = "dbfs:/Volumes/workspace/bronze/gharchive_manifest"

GH_INGEST = "/home/airflow/venvs/ingest/bin/gh-ingest"
DATA_DIR = "/opt/airflow/gharchive"
DBT_DIR = "/opt/airflow/dbt"
DBT_BIN = "/home/airflow/venvs/dbt/bin/dbt"
DBT_ARGS = (
    " --target {{ params.dbt_target }}"
    " --vars '{silver_schema: {{ params.silver_schema }}}'"
)


def dbt_task(task_id, command, **kwargs):
    """Keep target/ and logs/ out of the mounted dbt/, one folder per task."""
    return BashOperator(
        task_id=task_id,
        bash_command=f"{DBT_BIN} {command}" + DBT_ARGS,
        cwd=DBT_DIR,
        env={
            "DBT_TARGET_PATH": f"/tmp/dbt/{task_id}/target",
            "DBT_LOG_PATH": f"/tmp/dbt/{task_id}/logs",
        },
        append_env=True,
        execution_timeout=timedelta(minutes=30),
        **kwargs,
    )


# gh-ingest's --end is inclusive, hence minus one hour
DOWNLOAD_UPLOAD = r"""
day="{{ data_interval_start.strftime('%Y-%m-%d') }}"
dest="{{ params.data_dir }}/$day"
status=0
{{ params.gh_ingest }} \
    --start "{{ data_interval_start.strftime('%Y-%m-%dT%H') }}" \
    --end "{{ data_interval_end.subtract(hours=1).strftime('%Y-%m-%dT%H') }}" \
    --dest "$dest" || status=$?
for f in "$dest"/*.json.gz; do
    [ -e "$f" ] || continue
    databricks fs cp "$f" {{ params.raw_volume }}/ || exit $?
done
for m in "$dest"/*.manifest.json; do
    [ -e "$m" ] || continue
    databricks fs cp --overwrite "$m" {{ params.manifest_volume }}/ || exit $?
done
exit $status
"""

with DAG(
    "gh_lakehouse",
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=datetime(2026, 11, 1),
    catchup=True,
    max_active_runs=1,
    default_args={"on_failure_callback": notify_slack},
    tags=["gh-lakehouse"],
    params={
        # scheduled runs use the defaults; a failure drill triggers by hand with dev
        # and a copy of silver: docs/postmortems/2026-12-01-upstream-event-type-drill.md
        "dbt_target": Param("prod", enum=["prod", "dev"]),
        "silver_schema": Param("silver", type="string", pattern=r"^[a-z_][a-z0-9_]*$"),
    },
) as dag:
    download_upload = BashOperator(
        task_id="download_upload",
        bash_command=DOWNLOAD_UPLOAD,
        params={
            "gh_ingest": GH_INGEST,
            "data_dir": DATA_DIR,
            "raw_volume": RAW_VOLUME,
            "manifest_volume": MANIFEST_VOLUME,
        },
        # the last hours of a day are published late: wait up to 1.5 h for them
        retries=3,
        retry_delay=timedelta(minutes=30),
        execution_timeout=timedelta(minutes=30),
    )

    bronze_silver = DatabricksRunNowOperator(
        task_id="bronze_silver",
        job_name=DATABRICKS_JOB,
        # durable would skip the job on a cleared run if the earlier job run succeeded
        durable=False,
    )

    # for a dropped warehouse connection; the models are idempotent
    dbt_build = dbt_task("dbt_build", "build", retries=1)
    dbt_source_freshness = dbt_task("dbt_source_freshness", "source freshness")

    # freshness checks silver, so a failing dbt test must not block it
    download_upload >> bronze_silver >> [dbt_build, dbt_source_freshness]
