"""
Daily GH Archive pipeline: download and upload one day, load bronze and silver on
Databricks, then build and test the dbt models in prod.
"""

from datetime import datetime, timedelta

from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param
from airflow.timetables.interval import CronDataIntervalTimetable
from gh_lakehouse_alerts import notify_slack

DATABRICKS_JOB_ID = 170822881069741  # gh-lakehouse-bronze-silver: bronze -> silver
RAW_VOLUME = "dbfs:/Volumes/workspace/bronze/gharchive_raw"
MANIFEST_VOLUME = "dbfs:/Volumes/workspace/bronze/gharchive_manifest"

DBT = "cd /opt/airflow/dbt && /home/airflow/venvs/dbt/bin/dbt"


def dbt_env(name):
    """dbt/ is mounted from the laptop: keep the container's target/ and logs/ out of it.
    Each dbt task gets its own folders, since dbt_build and dbt_source_freshness run at
    the same time."""
    return {
        "DBT_TARGET_PATH": f"/tmp/dbt/{name}/target",
        "DBT_LOG_PATH": f"/tmp/dbt/{name}/logs",
    }


# make upload's steps, for the run's own day. The hours come from the data interval,
# [day 00:00, next day 00:00); gh-ingest's --end is inclusive, hence minus one hour.
DOWNLOAD_UPLOAD = r"""
day="{{ data_interval_start.strftime('%Y-%m-%d') }}"
dest="/opt/airflow/gharchive/$day"
status=0
/home/airflow/venvs/ingest/bin/gh-ingest \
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
    # The first day loaded. catchup fills the days missed since the last run, e.g. while
    # the laptop was off; on a fresh Airflow database there is no last run, so it runs
    # every day from start_date (~8 min each). Past days before the first run: backfill.
    start_date=datetime(2026, 11, 1),
    catchup=True,
    max_active_runs=1,
    default_args={"on_failure_callback": notify_slack},
    tags=["gh-lakehouse"],
    params={
        # Defaults keep the daily runs on prod and the real silver. A failure drill
        # triggers by hand with dev and a copy of silver (see docs/postmortems/).
        "dbt_target": Param("prod", enum=["prod", "dev"]),
        "silver_schema": Param("silver", type="string", pattern=r"^[a-z_][a-z0-9_]*$"),
    },
) as dag:
    # GH Archive publishes the last hours of a day late: a 404 fails the task, and
    # 3 retries 30 minutes apart wait up to 1.5 hours for them. Files already
    # downloaded or uploaded are skipped on each retry.
    download_upload = BashOperator(
        task_id="download_upload",
        bash_command=DOWNLOAD_UPLOAD,
        params={"raw_volume": RAW_VOLUME, "manifest_volume": MANIFEST_VOLUME},
        retries=3,
        retry_delay=timedelta(minutes=30),
    )

    bronze_silver = DatabricksRunNowOperator(
        task_id="bronze_silver",
        job_id=DATABRICKS_JOB_ID,
        # Always start a new job run, also when a run is cleared to reprocess its day:
        # durable (the default) would find the earlier run succeeded and skip the job.
        # Bronze and silver are idempotent, and the job queues extra runs (max 1 at a time).
        durable=False,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=DBT
        + " build --target {{ params.dbt_target }}"
        + " --vars '{silver_schema: {{ params.silver_schema }}}'",
        env=dbt_env("build"),
        append_env=True,
        # a dropped warehouse connection; the models are idempotent (incremental merges,
        # snapshot). A failing test also gets a second run before the alert.
        retries=1,
    )

    dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=DBT
        + " source freshness --target {{ params.dbt_target }}"
        + " --vars '{silver_schema: {{ params.silver_schema }}}'",
        env=dbt_env("freshness"),
        append_env=True,
    )

    # Freshness checks silver, not gold, so it runs beside dbt_build instead of after it:
    # a failing dbt test must not hide whether silver got new data.
    download_upload >> bronze_silver >> [dbt_build, dbt_source_freshness]
