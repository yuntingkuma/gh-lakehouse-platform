# gh-lakehouse-platform

[![CI](https://github.com/yuntingkuma/gh-lakehouse-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/yuntingkuma/gh-lakehouse-platform/actions/workflows/ci.yml)

A data platform that ingests GitHub's public event stream from [GH Archive](https://www.gharchive.org/) (one JSON file per hour) and refines it into a bronze / silver / gold medallion lakehouse on Databricks. AWS and Terraform come next (see [Roadmap](#roadmap)).

**Status:** v0.1. A daily Airflow DAG loads GH Archive into Databricks and builds tested dbt models in prod. November 1 to December 1, 2026 is loaded (31 days, 5.9 million events with 14 earlier October hours), and every layer from the source files to `gold.fct_events` reconciles with the one before. Pull requests run lint, the tests and the dbt models they change on GitHub Actions, and `main` only takes changes that pass. The Databricks job is an Asset Bundle, and GitHub Actions deploys it from `main`.

## Architecture

```mermaid
flowchart LR
    GHA["GH Archive<br/>one .json.gz per hour"]
    subgraph DBX["Databricks"]
        RAW[("raw volume")]
        MAN[("manifest volume")]
        B[("bronze.events<br/>as delivered")]
        S[("silver.events<br/>one row per event")]
        G[("gold<br/>facts · SCD2 dims")]
    end
    GHA -->|"gh-ingest + databricks fs cp"| RAW
    GHA -->|"manifest per file"| MAN
    RAW -->|Auto Loader| B
    B -->|"streaming MERGE<br/>dedup, typed"| S
    S -->|dbt| G
    MAN -.->|"dbt test: counts per file"| B
    AF{{"Airflow, daily"}} -.->|download_upload| RAW
    AF -.->|"bronze_silver (Job: both notebooks)"| S
    AF -.->|"dbt build"| G
    AF -.->|on failure| SL[Slack]
```

## By the numbers

| | |
|---|---|
| Loaded | 31 full days (744 hourly files) plus 14 October hours: 5,898,674 events in silver and `gold.fct_events` |
| Size | about 0.12 GB of compressed JSON per day; 78,649 to 795,180 events per day (average 167,918) |
| Daily run | about 4–6 minutes, end to end |
| Tests | 39 pytest · 23 dbt data tests (2 warn-only) · 1 dbt unit test · contracts on the 4 gold models |
| Reconciliation | every file matches its manifest; bronze and silver match by event id and date; silver and `gold.fct_events` match per day |
| CI | lint, pytest and the changed dbt models on every pull request, in about a minute |
| Failure drill | an upstream event type rename was stopped before gold, with one Slack alert ([postmortem](docs/postmortems/2026-12-01-upstream-event-type-drill.md)) |

## Roadmap

| Release | Scope | Status |
|---|---|---|
| v0.1 | Ingestion CLI · bronze and silver on Databricks · dbt gold with SCD Type 2 and data tests · daily Airflow DAG with alerts | ✅ |
| v0.2 | CI on GitHub Actions · the Databricks Job, schemas and volumes managed with Asset Bundles and Terraform | CI ([ADR 0006](docs/adr/0006-ci.md)) and Asset Bundles ([ADR 0007](docs/adr/0007-asset-bundle.md)) done, Terraform ⬜ |
| v0.3 | AWS: S3, IAM, an hourly ingestion Lambda, Budgets, GitHub OIDC · a Terraform-built Databricks workspace on AWS with a Unity Catalog metastore | ⬜ |
| v1.0 | Architecture docs · cost report | ⬜ |

## Quick start

### Prerequisites

- [Docker](https://www.docker.com/) and `make`, for tests and lint. `make` ships with macOS (Xcode Command Line Tools) and most Linux distributions.
- [uv](https://docs.astral.sh/uv/), for the CLI and dbt. It installs the Python version pinned in `ingestion/.python-version` (3.13) by itself.
- [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/) v1.32.0, logged in with `databricks auth login`. Needed for `make upload` and the bundle. CI uses the same version.
- For the scheduled pipeline: Docker Desktop with at least 4 GB of memory, a Databricks personal access token, and optionally a Slack incoming webhook.

### Run tests

```bash
make test   # build the image and run pytest in a container
make lint   # run ruff in the same image
```

### Run the CLI

```bash
cd ingestion
uv run gh-ingest --start 2026-10-01T05                                  # one hour, saves to ./data
uv run gh-ingest --start 2026-10-19T22 --end 2026-10-20T01 --dest /tmp/gharchive   # 4 hours, end inclusive
```

It downloads every hour from `--start` to `--end`, prints event counts by type, and writes a manifest next to each file (`2026-10-19-5.json.gz` → `2026-10-19-5.manifest.json`: file, hour, record count, size, sha256). Hours GH Archive hasn't published yet are skipped and listed at the end, with exit code 1. More in [ingestion/README.md](ingestion/README.md).

### Upload to Databricks

```bash
make upload START=2026-10-19T00 END=2026-10-19T23   # END is optional; without it, one hour
```

This runs `scripts/download_upload.sh`, the same script the DAG uses. Files go to `/Volumes/workspace/bronze/gharchive_raw/` (existing ones are skipped, so rerunning is safe) and manifests to `/Volumes/workspace/bronze/gharchive_manifest/` (always overwritten). If an hour is missing, the rest is still uploaded and the target fails at the end.

- Another Databricks profile: `export DATABRICKS_CONFIG_PROFILE=<profile>` first.
- Other volume names: `make upload VOLUME=dbfs:/Volumes/<catalog>/<schema>/<volume> MANIFESTS=dbfs:/Volumes/<catalog>/<schema>/<volume> START=...`.

### Run dbt

Create `dbt/.env` (git-ignored). The host is under SQL Warehouses → your warehouse → Connection details; the token under Settings → Developer → Access tokens.

```bash
DATABRICKS_HOST=<server hostname, without https://>
DATABRICKS_TOKEN=<personal access token>
```

Then, from `dbt/`:

```bash
cd dbt
uv run --env-file .env dbt debug   # check the connection
uv run --env-file .env dbt build   # test the sources, then build and test every model and the snapshot
uv run --env-file .env dbt build --full-refresh --select fct_events   # rebuild an incremental model
uv run --env-file .env dbt source freshness   # how long since silver got new rows
uv run --env-file .env dbt build --vars '{silver_schema: silver_drill}' --exclude snap_repo   # drill on a copy of silver
```

- Run dbt from `dbt/`: it writes `target/` and `logs/` to the current folder, and only `dbt/target/` and `dbt/logs/` are git-ignored.
- `dev` (the default) builds everything into `workspace.dbt_yunting`. `prod` puts each folder in its own schema: `staging`, `intermediate`, `gold`, `snapshots`. The DAG runs `prod`. `ci` is for GitHub Actions and builds into the schema in `DBT_CI_SCHEMA`.
- `http_path` in `profiles.yml` points at this workspace's SQL warehouse. Change it for another one.
- In a drill, exclude `snap_repo`: a snapshot can't be rebuilt, so a fake change would stay in it.

### Deploy the Databricks job

The bronze and silver job is an Asset Bundle in `databricks/`. GitHub Actions deploys it to prod after a merge to `main`. To test a change, use the dev target:

```bash
cd databricks
databricks bundle validate            # check the YAML
databricks bundle deploy              # dev: makes "[dev <your name>] gh-lakehouse-bronze-silver"
databricks bundle run bronze_silver   # dev: reads one day of raw files, writes to dev_bronze and dev_silver
databricks bundle plan -t prod        # shows what a prod deploy would change
```

- The dev target reads the prod raw volume, but writes only to `dev_bronze` and `dev_silver`. To test another day, change `raw_files` in `databricks.yml`.
- Don't deploy prod from a laptop. Don't run `bundle destroy -t prod`: it deletes the real job and its run history.

### Run the pipeline with Airflow

Airflow 3.4 runs in Docker Compose (LocalExecutor) from a custom image with the Databricks provider, gh-ingest, the databricks CLI and dbt.

```bash
cd airflow
cp .env.example .env          # fill it in; it says how to generate each value
docker compose up airflow-init
docker compose up -d          # UI at http://localhost:8080, login airflow / airflow
```

- `gh_lakehouse` processes one UTC day per run: download and upload 24 hours with their manifests, run the Databricks Job (bronze → silver), then `dbt build --target prod` and `dbt source freshness` in parallel. A task that fails for good posts to Slack.
- New DAGs start paused. Past days are a backfill (UI: Trigger → Backfill, or `airflow backfill create --dag-id gh_lakehouse --from-date ... --to-date ...`); catchup only fills days missed since the last run.
- On a fresh Airflow database, switching the DAG on runs every day from `start_date` (2026-11-01), about 5 minutes each. Move `start_date` forward if you don't need November again.
- The Databricks Job `gh-lakehouse-bronze-silver` comes from the bundle (2 retries and a 30-minute timeout per task). The DAG finds it by name, so renaming it makes `bronze_silver` fail with `can not be found`.
- Changing `ingestion/` needs `docker compose build`. dbt and `scripts/` are mounted.
- For a failure drill, trigger by hand with `dbt_target = dev` and `silver_schema` pointing at a copy of silver. Scheduled runs always use `prod` and `silver`. These params are only for dbt. The Databricks job always writes to prod bronze and silver. Steps are in the [postmortem](docs/postmortems/2026-12-01-upstream-event-type-drill.md).
- `docs/queries/layer_counts.sql` counts rows in every layer, for before/after comparisons.
- Pause the DAG when you don't need it.

## Project structure

```text
gh-lakehouse-platform/
├── Makefile                               # make test / make lint (Docker), make upload (calls scripts/)
├── airflow/                               # the daily pipeline on Airflow 3 (Docker Compose, LocalExecutor)
│   ├── docker-compose.yaml                # official file trimmed to one laptop; UI on localhost only
│   ├── Dockerfile                         # + Databricks provider, databricks CLI, gh-ingest and dbt venvs
│   ├── Dockerfile.dockerignore            # sends only the files the image installs
│   ├── .env.example                       # the variables .env needs
│   ├── dags/gh_lakehouse.py               # download_upload → bronze_silver → dbt build + freshness
│   └── plugins/gh_lakehouse_alerts.py     # Slack alert on task failure
├── .github/workflows/
│   ├── ci.yml                             # lint, test, and dbt on the changed models
│   ├── ci-cleanup.yml                     # drops the pull request's CI schema when it closes
│   └── deploy.yml                         # deploys the bundle to prod after a merge, with approval
├── .pre-commit-config.yaml                # ruff + whitespace hooks
├── databricks/                            # Asset Bundle: the bronze and silver job and its notebooks
│   ├── databricks.yml                     # dev and prod targets, schema variables
│   ├── resources/bronze_silver.job.yml    # the job: two tasks, retries, timeouts, parameters
│   ├── 01_bronze_autoloader.py            # Auto Loader: raw volume → bronze.events
│   ├── 02_silver_merge.py                 # streaming dedup + insert-only MERGE → silver.events
│   └── ruff.toml
├── dbt/                                   # dbt Core project, run with uv: silver → staging → gold
│   ├── dbt_project.yml
│   ├── profiles.yml                       # dev / prod / ci; host and token from env vars
│   ├── macros/                            # generate_schema_name, drop_ci_schema
│   ├── models/
│   │   ├── staging/                       # sources + tests, stg_events, stg_manifest
│   │   ├── intermediate/                  # int_repo_current, feeds snap_repo
│   │   └── gold/                          # fct_events, fct_repo_daily_activity, dim_repo, dim_actor
│   ├── snapshots/snap_repo.yml            # snapshot experiment for ADR 0003
│   └── tests/                             # reconciliation, grain, one current period; generic/always_null
├── docs/
│   ├── adr/                               # architecture decision records 0001–0007
│   ├── postmortems/                       # failure drills
│   └── queries/layer_counts.sql
├── scripts/download_upload.sh             # download + upload, used by make upload and the DAG
└── ingestion/                             # gh_ingest package
    ├── src/gh_ingest/                     # CLI (__main__.py) and archive.py
    └── tests/                             # offline tests, network mocked
```

## Design decisions

The bigger ones have their own write-up in [docs/adr](docs/adr).

### Ingestion

- Downloads go to a `.part` file and are renamed when complete, so a file with its final name is always whole and a rerun skips it without a request.
- A 404 means GH Archive hasn't published the hour yet: it's skipped and reported, and the exit code is 1. Any other HTTP error or a network error fails the run, so an hour is never dropped silently.
- Each hour gets a manifest (record count, bytes, sha256) in a separate volume that Auto Loader doesn't read. Records are counted by parsing, not by lines, since some files have no trailing newline.
- Tests mock `requests.get` and run offline.

### Bronze and silver

- Bronze stores `payload` as VARIANT, so a new payload field can't stop the stream ([ADR 0001](docs/adr/0001-bronze-payload.md)).
- An event is `event_id` plus `event_date`. GH Archive reuses ids on other days: the first 78 showed up in December, with ids from October ([ADR 0005](docs/adr/0005-event-key.md)).
- Silver deduplicates each micro-batch on that key and MERGEs insert-only, so replaying bronze inserts nothing.
- `event_date` comes from the UTC string, not `date(created_at)`, which follows the session time zone ([ADR 0002](docs/adr/0002-silver-clustering.md)).

### dbt

- Incremental models use `_silver_loaded_at` as the watermark. Backfilled hours arrive out of order, so a watermark on `created_at` would skip them.
- `fct_repo_daily_activity` recomputes every day that new events touch.
- Events without a repo get `repo_id = -1`, with a matching Unknown row in `dim_repo`, so fact keys are never NULL.
- `dim_repo` and `dim_actor` are SCD Type 2 built from the events. A snapshot would only see the state at the time it ran ([ADR 0003](docs/adr/0003-scd2-from-events.md)).
- Gold models have enforced contracts. Databricks can't enforce `unique`, so that stays a test.
- Three tests reconcile the layers: manifest vs bronze per file, bronze vs silver by event id and date in both directions, silver vs `fct_events` per day.

### Airflow

Where dbt runs, and what running on a laptop means: [ADR 0004](docs/adr/0004-dbt-in-airflow.md).

- The schedule is `CronDataIntervalTimetable("@daily", timezone="UTC")`. In Airflow 3 a plain `@daily` has an empty data interval.
- One image. gh-ingest and dbt each get a venv from their own `uv.lock`, so their pins don't mix with Airflow's.
- `download_upload` retries 3 times, 30 minutes apart, because GH Archive publishes the last hours of a day late. It and the dbt tasks time out after 30 minutes, so a hung task fails and alerts instead of blocking later runs. `bronze_silver` has none: the Databricks Job's own retries can take longer.
- `bronze_silver` uses `durable=False`, so a cleared run starts a new job run instead of reusing the earlier one.
- The Slack callback raises on a non-2xx response, so a lost alert shows up in the task log.
- The host and token are set once in `.env`; compose builds the Airflow connection from them.

### CI

Why dbt only builds what changed, and what CI doesn't test: [ADR 0006](docs/adr/0006-ci.md).

- `lint` runs the same pre-commit hooks as a local commit, and `test` runs `make test`, so CI and my laptop use the same commands.
- `dbt` parses `main` into a manifest and builds `state:modified+` against it with `--defer`. Models the pull request didn't touch are read from prod, and nothing is written to prod.
- Each pull request builds into its own schema, `dbt_ci_pr_<number>`. `ci-cleanup` drops it when the pull request is closed or merged.
- `main` needs a pull request with `lint`, `test` and `dbt` passing. Nobody can bypass it, including me.
- CI uses its own Databricks token, separate from the one in `dbt/.env`. Pull requests from forks get no secrets, so their `dbt` job fails.

### Databricks job

Why I bound the old job instead of making a new one, and what a deploy does: [ADR 0007](docs/adr/0007-asset-bundle.md).

- The job is defined in `databricks/resources/bronze_silver.job.yml`. The prod target is bound to the job I first made in the UI, so the job id and the run history stay. The job is locked in the UI now.
- The bundle uploads the notebooks. The job doesn't pull them from GitHub anymore.
- The notebooks take `bronze_schema`, `silver_schema` and `raw_files` as job parameters. The defaults are the prod values.
- `deploy.yml` deploys to prod after a merge to `main` that changes `databricks/`. It waits for my approval in the `prod` environment. After the deploy it runs `bundle plan`, and fails if the plan still shows a change.
- The DAG sets `forward_dag_params=False`. Without it, the provider sends the DAG params to the job, and a failure drill would write silver to the drill schema.
