# 4. Where dbt runs, and running the schedule on a laptop

Status: Accepted
Date: 2026-11-27

## Context

The daily pipeline is an Airflow DAG, `gh_lakehouse`, with one run per UTC day (`CronDataIntervalTimetable("@daily", timezone="UTC")`):

1. `download_upload`: gh-ingest downloads the day's 24 GH Archive hours and the databricks CLI uploads them and their manifests to the volumes.
2. `bronze_silver`: `DatabricksRunNowOperator` starts the Databricks Job that runs the bronze and silver notebooks (serverless, retries for the one-time stop on a new column, ADR 0001), and waits for it.
3. `dbt_build --target prod` and, beside it, `dbt source freshness --target prod`.

A failed task posts to Slack. Airflow 3.4.0 runs on the laptop in Docker Compose with LocalExecutor, from a custom image that adds the Databricks provider, gh-ingest, the databricks CLI and dbt.

Two questions came up while building it: where dbt should run, and what it means that the scheduler is a laptop.

dbt is a Python package with many pinned dependencies of its own, and so is Airflow. Installing both into one environment is the classic way to get conflicts. The dbt project already runs on the laptop from `dbt/uv.lock` (dbt-core 1.12.6, dbt-databricks 1.13.0) and contains 7 models and a snapshot, plus their data tests and the three cross-layer reconciliation tests.

## Options

**A. A separate venv in the Airflow image, run with `BashOperator`**

- The image builds `/home/airflow/venvs/dbt` with `uv sync --locked` from `dbt/uv.lock`, so the container runs the same versions as the laptop, and none of dbt's pins mix with Airflow's (the Databricks provider is installed in Airflow's own environment). gh-ingest gets its own venv the same way.
- The dbt project is mounted (`../dbt` → `/opt/airflow/dbt`), so model changes need no image rebuild, and `profiles.yml` reads the host and token from the same `.env` as the CLI.
- dbt writes `target/` and `logs/` to the current folder, which is the laptop's `dbt/` through the mount: it would overwrite the laptop's `manifest.json` and `run_results.json`, and the different paths would break partial parsing on every switch. Each dbt task sets `DBT_TARGET_PATH` and `DBT_LOG_PATH` to its own folder under `/tmp/dbt/` (two folders, since build and freshness run at the same time).
- Tested: the first scheduled run (data for 2026-11-25) built prod from scratch: 23 tests passed, the 7 models and the snapshot succeeded, 1 known warning; the laptop's `dbt/target/` was untouched.
- Cost: the whole `dbt build` is one Airflow task, so the UI shows that it failed, not which model or test; the dbt log says which.

**B. astronomer-cosmos**

- Cosmos turns each dbt model (and its tests) into its own Airflow task, so the Graph shows the dbt DAG, a failure points at one model, and a retry reruns only that model.
- Not tested. It adds a dependency that has to be compatible with Airflow 3.4 and dbt 1.12, and parses the dbt project to build the DAG. With 7 models, the per-model view is nice but not needed yet; reconsider when the project or its runtime grows enough that rerunning everything after one failure costs real time.

**C. A dbt task in the Databricks Job**

- Databricks Jobs have a dbt task type: bronze, silver and dbt would be one Job, scheduled and retried in one place, and dbt would no longer run on the laptop.
- Not tested on Free Edition. dbt failures would show up inside the Job run rather than as their own Airflow task, and the dbt version would be whatever the task's environment installs instead of `dbt/uv.lock`. It mostly helps if Airflow goes away entirely (see Consequences).

**D. dbt in Airflow's own environment**

- One `pip install dbt-databricks` into the image's Airflow environment. Rejected: dbt's and Airflow's pins would be resolved together, which is the conflict A avoids, and the versions would drift from the laptop's lock file.

## Decision

We will run dbt from a separate venv in the custom Airflow image, built from `dbt/uv.lock`, with `BashOperator` (option A): `dbt build --target prod`, and `dbt source freshness --target prod` alongside it rather than after it, since freshness checks silver and a failing dbt test shouldn't hide whether silver got new data. The scheduled pipeline writes to prod (`workspace.staging`, `intermediate`, `gold`, `snapshots`); `dbt_yunting` stays for development.

The scheduler stays on the laptop for v0.1.

## Consequences

- **The schedule only runs while the laptop and the containers are up.** That's acceptable for v0.1: a personal project on public data, where a missing day can be filled later. Two things soften it:
  - `catchup=True`: after the laptop has been off, the scheduler fills in the days missed since the last run.
  - Catchup only moves forward from the scheduler's next-run pointer. Moving `start_date` back to 11/1 with `catchup=True` created nothing for the days before the first run; those were filled with an Airflow 3 backfill (`airflow backfill create --dag-id gh_lakehouse --from-date 2026-11-01 --to-date 2026-11-24`, "Missing Runs" only, one run at a time). Ranges in the past are a backfill, not catchup.
  - The backfill of 11/01–11/24 created 24 runs; with the two scheduled ones, 26 days (11/01–11/26), all succeeded, about 4–5 minutes per day. Two first attempts of `download_upload` failed on an upload (`unexpected EOF` from the Databricks Files API) and succeeded on the retry 30 minutes later, with no alert, as intended. A half-uploaded file would be skipped by `fs cp` on the retry, so the volume sizes of those 48 files were checked against the manifests: all equal. Afterwards every November file matched its manifest (624 of 624) and silver matched `gold.fct_events` on every day (26 of 26): 4,611,571 November events, 5,304,783 in total with the 14 October hours loaded earlier.
- **The data passes through the laptop**, and a personal access token sits in `airflow/.env`. Tested: Free Edition serverless has outbound internet (a one-time Job run fetched the first 100 bytes of a GH Archive hour, status 206). So the download could become a Databricks Job task writing straight to the volume, which would take the laptop out of the data path, but not out of the schedule, since Airflow and dbt would still run on it. Kept for Stage 4.
- **When to move off the laptop:** when the data has to be fresh every day without someone's laptop being on, or anyone else depends on it. Two ways: Stage 4 moves ingestion to a Lambda writing to S3 and Airflow to a managed service (MWAA); or, if Airflow is dropped, the Databricks Job takes the schedule and a dbt task (option C). Either way the dbt project and its tests stay the same.
- Changing `ingestion/` code needs an image rebuild (`docker compose build`); dbt model changes don't (the project is mounted). The image pins everything it installs: uv 0.13.1, the Databricks provider 7.25.0, the databricks CLI 1.22.1 (same as the laptop), and both `uv.lock` files.
- **`bronze_silver` sets `durable=False`.** By default (Airflow 3.3+) the operator stores the job run ID and, on a later try, reconnects to that run instead of starting a new one. Clearing the 11/15 run to rerun it showed the catch: the earlier job run had succeeded, so the task logged `Job already completed successfully, skipping resubmission` and bronze and silver never ran. Clearing a run to reprocess a day (say, after re-uploading a missing hour) would turn everything green without loading anything. With `durable=False` every try starts a new job run; a duplicate costs about a minute and nothing else, because bronze and silver are idempotent and the job runs one at a time.
- **Rerunning a day changes nothing.** The cleared 11/15 run, with `durable=False`, reran every task: all 24 downloads and uploads were skipped and the manifests rewritten with identical content, bronze and silver committed no new version (no new files), and `fct_events`, `fct_repo_daily_activity` and `snap_repo` each committed a MERGE with 0 rows inserted or updated. The row counts of every layer (`docs/queries/layer_counts.sql`) were identical before and after.
- The Databricks connection is built in `docker-compose.yaml` from the same `DATABRICKS_HOST` and `DATABRICKS_TOKEN` the CLI and dbt use (`databricks://:${DATABRICKS_TOKEN}@${DATABRICKS_HOST}`), so a new token goes into `.env` once. The token sits in the connection's password field, as the Databricks provider asks: with the token in the extra (`?token=`), every task logged `Using token auth. For security reasons, please set token in Password field instead of extra`. (Masking isn't the difference: Airflow already masks extra fields named `token`.)
- A failed task alerts once, after its retries. A run where both dbt tasks fail sends two alerts. A dbt test with `severity: warn` still exits 0, so warnings never reach Slack: silver's `repo_id` warning went from 2 to 5 in the 2026-11-25 run and to 77 after the November backfill (ForkEvents without a repo, all `-1` in gold), and nobody was told. Sending warnings somewhere people look stays a TODO.
- `dbt_build` retries once: the models are idempotent (incremental merges, snapshot), so a dropped warehouse connection costs nothing, and a failing test runs twice before alerting.
- Free Edition usage: the DAG is paused when it isn't needed, and the SQL warehouse (Serverless Starter Warehouse) auto-stops after 10 idle minutes.
