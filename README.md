# gh-lakehouse-platform

A data platform that ingests GitHub's public event stream from [GH Archive](https://www.gharchive.org/) (one JSON file per hour) and refines it into a bronze / silver / gold medallion lakehouse on Databricks, with the whole platform provisioned on AWS by Terraform. **Status:** Phases 0–2 complete. An Airflow DAG runs the pipeline once a day: it downloads the day's 24 hours with a manifest per file, a Databricks Job loads bronze (Auto Loader) and silver (an idempotent streaming MERGE), and dbt builds incremental gold facts and SCD Type 2 dimensions in prod, with contracts on gold and tests that reconcile every layer from the source files to gold. November 1–26, 2026 is loaded (4.6 million events; 5.3 million in total with 14 October hours). Next: the v0.1 release.

## Roadmap

| Phase | Scope | Release | Status |
|---|---|---|---|
| 0 · Python foundation | uv · pytest · ruff · pre-commit · Docker | — | ✅ |
| 1 · Databricks + Delta | Spark · Delta Lake · Auto Loader · bronze → silver | — | ✅ |
| 2 · dbt + Airflow | dbt incremental models & snapshots · SCD Type 2 gold · Airflow · data tests | v0.1 | ✅ |
| 3 · CI/CD + Terraform | GitHub Actions · Asset Bundles · Terraform-managed Databricks objects | v0.2 | ⬜ |
| 4 · AWS | S3 · IAM · hourly ingestion Lambda · Budgets · OIDC | — | ⬜ |
| 5 · Databricks on AWS | Terraform-built workspace · Unity Catalog metastore · cost monitoring | v0.3 | ⬜ |
| 6 · Wrap-up | Architecture docs · ADRs · cost report · postmortem | v1.0 | ⬜ |

## Quick start

### Prerequisites

- [Docker](https://www.docker.com/) and `make` — to run tests and lint (`make test`, `make lint`). `make` ships with macOS (Xcode Command Line Tools) and most Linux distributions.
- [uv](https://docs.astral.sh/uv/) — to run the CLI locally. No separate Python install is needed: uv provisions the version pinned in `ingestion/.python-version` (3.13).
- [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/), logged in with `databricks auth login` — only for `make upload`.
- For the scheduled pipeline: Docker Desktop with at least 4 GB of memory, a Databricks personal access token, and optionally a Slack incoming webhook for failure alerts.

### Run tests

From the repo root:

```bash
make test   # build the image and run pytest in a container
make lint   # run ruff in the same image
```

### Run the CLI

From the repo root:

```bash
cd ingestion
uv run gh-ingest --start 2026-10-01T05                                  # one hour, saves to ./data
uv run gh-ingest --start 2026-10-19T22 --end 2026-10-20T01 --dest /tmp/gharchive   # 4 hours, end inclusive
```

This downloads every hour from `--start` to `--end` (both included) and prints event counts by type across all of them. Next to each file it writes a manifest (`2026-10-19-5.json.gz` → `2026-10-19-5.manifest.json`) with the file name, hour, record count, size and sha256 (files that were already there get one too). Hours that GH Archive doesn't have yet are skipped and listed at the end, and the command exits with code 1 so a scheduler notices. See [ingestion/README.md](ingestion/README.md) for package details.

### Upload to Databricks

From the repo root:

```bash
make upload START=2026-10-19T00 END=2026-10-19T23   # END is optional; without it, one hour
```

This downloads the hours with `gh-ingest` into `ingestion/data/` (files already there are reused), then uploads every `.json.gz` in that folder to the raw volume, `/Volumes/workspace/bronze/gharchive_raw/`. Files already in the volume are skipped, so re-running is safe. The manifests (`file`, `hour`, `records`, `bytes`, `sha256`, one JSON line each) go to their own volume, `/Volumes/workspace/bronze/gharchive_manifest/`, always overwritten; Auto Loader never reads it. If an hour is missing, the files that did download are still uploaded and the target fails at the end.

- The CLI uses your default Databricks profile. To use another one: `export DATABRICKS_CONFIG_PROFILE=<profile>` before running `make upload`.
- If your catalog, schema or volume is named differently: `make upload VOLUME=dbfs:/Volumes/<catalog>/<schema>/<volume> MANIFESTS=dbfs:/Volumes/<catalog>/<schema>/<volume> START=...`.

### Run dbt

Create `dbt/.env` (git-ignored) with your workspace host and a personal access token. The host is under SQL Warehouses → your warehouse → Connection details; the token under Settings → Developer → Access tokens.

```bash
DATABRICKS_HOST=<server hostname, without https://>
DATABRICKS_TOKEN=<personal access token>
```

Then, from the `dbt/` folder:

```bash
cd dbt
uv run --env-file .env dbt debug   # check the connection
uv run --env-file .env dbt build   # test the sources, then build and test every model and the snapshot
uv run --env-file .env dbt build --full-refresh --select fct_events   # rebuild an incremental model from scratch
uv run --env-file .env dbt source freshness   # how long since silver last got new rows (not part of dbt build)
uv run --env-file .env dbt build --vars '{silver_schema: silver_drill}' --exclude snap_repo   # failure drill against a copy of silver
```

- Always run dbt from `dbt/`: it writes `target/` and `logs/` to the current folder, and only `dbt/target/` and `dbt/logs/` are git-ignored.
- The default `dev` target builds everything into `workspace.dbt_yunting`. The `prod` target puts staging views in `workspace.staging`, intermediate views in `workspace.intermediate`, gold models in `workspace.gold` and snapshots in `workspace.snapshots` (`generate_schema_name_for_env`); the Airflow DAG runs it. To check the mapping without writing to prod: `dbt show --target prod --inline "select '{{ ref('fct_events') }}'"`.
- `http_path` in `profiles.yml` points at this workspace's SQL warehouse; change it to use another one.
- `not_null` on silver's `repo_id` is a warning, not an error: some ForkEvents have no repo. Gold maps them to `repo_id = -1`.
- The `silver_schema` var points the silver source at another schema, for failure drills on a `DEEP CLONE` (for example `workspace.silver_drill.events`). Exclude `snap_repo` there: a snapshot can't be rebuilt, so a fake change would stay.

### Run the pipeline with Airflow

Airflow 3.4 runs locally in Docker Compose (LocalExecutor) from a custom image that adds the Databricks provider, gh-ingest, the databricks CLI and dbt. From the `airflow/` folder:

```bash
cd airflow
cp .env.example .env          # then fill it in; it explains how to generate each value
docker compose up airflow-init
docker compose up -d          # UI at http://localhost:8080, login airflow / airflow
```

- The DAG `gh_lakehouse` processes one UTC day per run: download and upload the day's 24 hours with their manifests, run the Databricks Job (bronze → silver), then `dbt build --target prod` and `dbt source freshness` side by side. A task that fails for good posts to Slack.
- New DAGs start paused: switch `gh_lakehouse` on in the UI. Past days are a backfill (UI: Trigger → Backfill, or `airflow backfill create --dag-id gh_lakehouse --from-date ... --to-date ...`), not catchup: catchup only fills days missed since the last run.
- The Databricks Job (`gh-lakehouse-bronze-silver`: the two notebooks from the repo's `main` branch, 2 retries and a 30-minute timeout per task) is created in the UI for now. The DAG finds it by name, so the name must stay unique: renaming the Job in the UI makes `bronze_silver` fail with `can not be found`, rather than run the wrong thing.
- On a fresh Airflow database there is no earlier run, so switching the DAG on makes catchup run every day from `start_date` (2026-11-01) to yesterday, at about 8 minutes a day. Data already in Databricks is skipped on upload, but the downloads and runs still take that time; move `start_date` forward first if you don't need November again.
- Downloads go to `ingestion/data/<date>/`, one folder per day, so a run uploads only its own day. Changing `ingestion/` code needs `docker compose build`; dbt models are mounted and need nothing.
- `docs/queries/layer_counts.sql` counts rows in every layer, to compare before and after a backfill or a rerun.
- Pause the DAG when it isn't needed: it runs daily while the containers are up, and only then.

## Project structure

```text
gh-lakehouse-platform/
├── Makefile                               # make test / make lint (Docker), make upload (files + manifests)
├── airflow/                               # the daily pipeline on Airflow 3 (Docker Compose, LocalExecutor)
│   ├── docker-compose.yaml                # official file trimmed to one laptop; UI on localhost only
│   ├── Dockerfile                         # + Databricks provider, databricks CLI, gh-ingest and dbt venvs
│   ├── Dockerfile.dockerignore            # sends only the files the image installs
│   ├── .env.example                       # the variables .env needs
│   ├── dags/gh_lakehouse.py               # download_upload → bronze_silver → dbt build + freshness
│   └── plugins/gh_lakehouse_alerts.py     # Slack alert on task failure, shared by DAGs
├── .pre-commit-config.yaml                # ruff + whitespace hooks on every commit
├── databricks/                            # notebooks, synced to Databricks through a Git folder
│   ├── 01_bronze_autoloader.py            # Auto Loader: raw volume → workspace.bronze.events
│   ├── 02_silver_merge.py                 # streaming dedup + insert-only MERGE → workspace.silver.events
│   └── ruff.toml                          # ingestion's ruff rules + Databricks built-in names
├── dbt/                                   # dbt project (dbt Core, run with uv): silver → staging → gold
│   ├── dbt_project.yml                    # materializations and schema per folder
│   ├── profiles.yml                       # dev / prod targets; host and token come from env vars
│   ├── pyproject.toml                     # dbt-databricks, pinned in uv.lock
│   ├── macros/
│   │   └── generate_schema_name.sql       # custom schemas on prod only, dev schema on dev
│   ├── models/
│   │   ├── staging/
│   │   │   ├── __sources.yml              # silver / bronze sources: tests, freshness, drill var
│   │   │   ├── stg_events.*               # view: silver.events + payload fields (action, branch, pr_number)
│   │   │   └── stg_manifest.*             # view: the manifests, read with read_files
│   │   ├── intermediate/
│   │   │   └── int_repo_current.sql       # current name per repo (from dim_repo), feeds snap_repo
│   │   └── gold/                          # all four with enforced contracts
│   │       ├── fct_events.*               # incremental: one row per event, new rows by _silver_loaded_at
│   │       ├── fct_repo_daily_activity.*  # incremental: stars and forks per repo per day
│   │       ├── dim_repo.*                 # SCD Type 2 from events, with unit test and unknown member
│   │       └── dim_actor.*                # SCD Type 2 from events
│   ├── snapshots/
│   │   └── snap_repo.yml                  # snapshot experiment for ADR 0003
│   └── tests/                             # singular: cross-layer reconciliation, grain, one current period
│       └── generic/always_null.sql        # custom generic test, on bronze's _rescued_data
├── docs/
│   ├── adr/                               # architecture decision records
│   │   ├── 0001-bronze-payload.md
│   │   ├── 0002-silver-clustering.md
│   │   ├── 0003-scd2-from-events.md
│   │   └── 0004-dbt-in-airflow.md
│   ├── queries/layer_counts.sql           # row counts in every layer
│   └── bq-hive-to-databricks.md           # BigQuery / Hive → Databricks mapping
└── ingestion/                             # GH Archive ingestion package (gh_ingest)
    ├── Dockerfile
    ├── pyproject.toml                     # dependencies, ruff config, CLI entry point
    ├── uv.lock                            # pinned dependency versions
    ├── src/gh_ingest/
    │   ├── __main__.py                    # CLI: --start, --end, --dest
    │   └── archive.py                     # build URL, download, stream and parse events
    └── tests/
        ├── test_archive.py                # offline unit tests (network mocked)
        └── test_cli.py                    # CLI argument parsing and validation
```

## Design decisions

- **Atomic downloads** — Each file is written to a `.part` temp file and renamed to its final name only after the download completes. An interrupted run never leaves a truncated file behind, and the temp file is removed on failure.
- **Idempotent re-runs** — If the target file already exists, `download_hour` returns without touching the network. Because of the atomic rename, an existing file is always complete, so a scheduler can safely retry or backfill the same hour.
- **Skip 404s, fail on everything else** — When downloading a range, a 404 is skipped and reported instead of failing the whole run, because it means the hour isn't published yet (the last hours of a range often aren't). A 500 or a network error is raised: it's usually temporary, so skipping it could silently drop an hour that does exist. If any hour is missing, the CLI still exits with code 1 so a scheduler sees the gap. Retrying is cheap: files already downloaded are skipped, so only the missing hours are fetched again.
- **Streaming parse** — `iter_events` is a generator that decompresses and parses one line at a time, so memory stays flat whether it reads one hour (~80k events, ~19 MB) or a full year.
- **A manifest per hour** — While counting a file's events, `gh-ingest` writes its manifest (record count parsed record by record, size, sha256), atomically like the data file, with no timestamp so the same file always gives the same bytes. One manifest per hour, so re-runs overwrite instead of piling up, and none for a 404 hour: no file, no manifest; the exit code already reports the gap. Manifests live in their own volume so Auto Loader can't pick them up. Reconciled against bronze per file: all 14 hours match (693,221 rows).
- **Offline, deterministic tests** — `requests.get` is replaced with `monkeypatch`, so the suite never hits the network: it runs in under a second, can't fail because of a GH Archive outage, and is ready for CI. Tests cover the success, already-exists and mid-download-failure paths, a 404 being skipped while a 500 is raised, and the CLI's input validation and exit codes.
- **Reproducible builds** — Dependencies are pinned in `uv.lock` and installed with `--locked`. The uv version (0.13.1) and the pre-commit hook revisions are pinned too, so a build today and three months from now, on a laptop or in CI, gets the same environment.
- **Trust the data, not the docs** — Real files showed that the hour in the URL is not zero-padded (`2026-10-19-5.json.gz`), that the event `id` is a string, not an integer, and that some ForkEvents have an empty `repo` object (`{}`). The URL builder and the `Event` dataclass follow the actual data.
- **`payload` as VARIANT in bronze** — Each event type has its own `payload` shape, and GitHub adds fields without notice. Stored as VARIANT, a new payload field never stops the bronze stream and is never dropped, and reads don't re-parse JSON text. The three options (struct, STRING, VARIANT) were tested before deciding; see [ADR 0001](docs/adr/0001-bronze-payload.md).
- **Idempotent silver: dedup per batch + insert-only MERGE** — Silver streams new bronze versions and, in `foreachBatch`, keeps one row per id with `QUALIFY ROW_NUMBER()` (the raw files contain byte-identical duplicates), then runs a `MERGE` with only `WHEN NOT MATCHED THEN INSERT`. Events never change, so an existing id is left alone, and a replayed batch inserts nothing. Tested by deleting silver's checkpoint: the stream re-read all of bronze (543,589 deduplicated rows), and the MERGE inserted 0 and updated 0. With append, silver would have doubled; with `WHEN MATCHED THEN UPDATE`, every row would have been rewritten.
- **Dates from the UTC string, clustered by date** — `event_date` is `to_date(substr(created_at, 1, 10))`, not `date(created_at)`, which follows the session time zone (`2026-10-01T20:00:00Z` is the 2nd in Tokyo). Silver is clustered by `event_date`, and the MERGE matches on `event_id` and `event_date`, so a time-zone-dependent date would make the same event miss and insert a duplicate. See [ADR 0002](docs/adr/0002-silver-clustering.md).
- **Incremental gold by load time, not event time** — Silver stamps each row with `_silver_loaded_at` (`current_timestamp()`, one value per batch), and `fct_events` reads only rows newer than the max it holds. `created_at` can't be the watermark: hours get loaded out of order, and two hours loaded after `2026-10-31` but dated `2026-10-19` (98,564 rows) would have been skipped. The merge is insert-only (`skip_matched_step`), like silver's, so a wrong filter can't create duplicates. Rows loaded before the column existed are NULL, so the filter uses `coalesce(max(...), '1900-01-01')`.
- **Daily aggregates recompute whole days** — `fct_repo_daily_activity` (grain: repo × day) recomputes every day that got new stars or forks, from all of that day's events, and merges on `(repo_id, event_date)`; counting only the new rows would overwrite a day's total with a partial one. `replace_where` was tested first and doesn't work here: its condition can't hold a subquery, and dbt fixes `config()` at parse time, so dates looked up with `run_query` never reach the SQL (dbt sent the parse-time default `1900-01-01`).
- **Unknown member instead of NULL keys** — Some ForkEvents have no repo. Gold facts use `repo_id = -1`, and `dim_repo` has a matching `-1` / "Unknown" row, so fact keys are never NULL and always join (Kimball). Not warn-only, because a NULL key drops events from inner joins; not a quarantine table, because these are real forks and moving them out would undercount.
- **SCD Type 2 from events, not snapshots** — Every event keeps the name it had, so `dim_repo` and `dim_actor` compute each name's validity period from the events (gaps and islands), rebuildable at any time. A dbt snapshot, run once, kept one row per repo and missed every earlier name. See [ADR 0003](docs/adr/0003-scd2-from-events.md).
- **Schemas per environment** — `generate_schema_name_for_env`: on dev everything goes to the developer's schema; on prod each folder goes to its own schema (`staging`, `intermediate`, `gold`, `snapshots`) instead of dbt's default `gold_staging`-style names.
- **A full-day data interval, set explicitly** — In Airflow 3 a plain `@daily` is a `CronTriggerTimetable` whose data interval has length 0 (`data_interval_start` = `data_interval_end`), so "download the interval's hours" would download nothing. The DAG uses `CronDataIntervalTimetable("@daily", timezone="UTC")`: each run covers `[day 00:00, next day 00:00)`, and gh-ingest gets `--end` one hour before the interval's end because its end is inclusive. `airflow tasks render` showed `T00` to `T23` before anything ran.
- **One image, three environments** — The Databricks provider goes into Airflow's own environment (pinned, with `apache-airflow` pinned too so pip can't move it); gh-ingest and dbt get their own venvs built from their `uv.lock`, so their pins never mix with Airflow's and match the laptop. Where dbt runs, and what running on a laptop means: [ADR 0004](docs/adr/0004-dbt-in-airflow.md).
- **Retries sized to the failure** — `download_upload` retries 3 times 30 minutes apart, to wait up to 1.5 hours for GH Archive's last hours (a 404 exits 1; downloaded and uploaded files are skipped on retry). The backfill needed it twice, for a dropped upload connection. The Databricks tasks retry for the one-time stream stop on a new column; `dbt_build` retries once.
- **A rerun really reruns** — `DatabricksRunNowOperator` defaults to `durable`, which reconnects to the earlier job run on a later try; after clearing a run, that run had already succeeded, so the job was skipped and nothing was reloaded. `durable=False` starts a new job run every time, which is safe because bronze and silver are idempotent.
- **Alerts that can't fail silently** — The Slack callback raises if Slack doesn't answer 2xx and logs a warning when no webhook is set, so a lost alert shows in the task log. It lives in `plugins/`: importing it from another DAG file would define that DAG twice.
- **One copy of each secret** — `.env` holds the Databricks host and token once; `docker-compose.yaml` builds the Airflow connection from them, with the token in the password field, as the Databricks provider asks (it warns when the token sits in the connection's extra). The image's build context sends only allow-listed files, so `.env` never reaches it.
- **Every layer reconciles with the one before** — Three singular tests: manifest vs bronze per file (bronze keeps the raw duplicates, so it matches the files), bronze vs silver by id (missing, extra and duplicate ids, so a missing and an extra row can't cancel out, and a failure names the id), and silver vs `fct_events` per day. A manifest without bronze rows fails rather than warns: in the schedule dbt runs after the bronze job, so it means a file was missed.
- **Contracts on gold** — All four gold models enforce a contract (every column's type) with `not_null` on keys and a `check` that writes the daily grain into the table (`stars + forks > 0`). Databricks enforces `not_null` and `check` on every write, MERGEs included; `primary_key` / `foreign_key` are informational and `unique` can't be declared, so uniqueness stays a test. dbt builds the table first and adds constraints with `ALTER`, so a violation leaves the table behind. The incremental models use `on_schema_change='fail'`, which contracts require (`fail` or `append_new_columns`).
- **Freshness by load time, rescued data as a warning** — Silver's freshness uses `_silver_loaded_at` (warn after 26 hours, error after 50, for a daily schedule); `created_at` would measure event time, not arrival. A custom generic test warns when bronze's `_rescued_data` has values: the upstream format changed, but nothing was lost.

## Progress / TODO

### Done

- `gh_ingest` Python package managed with uv
- CLI that downloads a range of hours and counts events by type (`--start`, `--end` inclusive, `--dest`)
- Atomic, idempotent downloads with cleanup on failure
- Skip missing hours (404), report them, and exit non-zero
- 39 offline unit tests with pytest
- ruff lint and format enforced through pre-commit
- Dockerized test and lint through `make`
- `make upload` to download a range of hours and send them to the raw volume
- A manifest per hour (record count, size, sha256), uploaded to its own volume; all 14 loaded hours reconcile with bronze per file (693,221 rows; silver has 9 fewer, the duplicates). Backfilling them exposed a crash on ForkEvents with an empty `repo`, fixed in `parse_event`.
- Bronze Auto Loader: incremental, re-runs don't duplicate (396,863 rows from 8 hours, reconciled per file against the raw files). The raw files themselves contain 9 byte-identical duplicate events, kept as delivered; deduplication happens in silver.
- Silver streaming MERGE: 543,589 rows from 11 hours, one per event id (bronze has 543,598). Passed four idempotency checks: re-run with no new files, 3 new hours (only the new bronze version read), a raw file overwritten under the same name (not re-read), and silver's checkpoint deleted (full re-read, 0 inserted).
- dbt staging: silver and bronze declared as sources, with tests on silver (unique / not_null `event_id`, accepted `event_type` values, `repo_id` not_null as a warning), and a `stg_events` view with payload fields pulled out (`branch` normalised from two `ref` formats). `dbt build`: PASS=6 WARN=1 ERROR=0.
- dbt gold: incremental `fct_events` (693,212 rows) and `fct_repo_daily_activity`, SCD Type 2 `dim_repo` and `dim_actor`, and the `snap_repo` snapshot experiment. Both incremental models matched a `--full-refresh` rebuild exactly (`EXCEPT ALL` both ways: 0 rows), took two late hours dated 12 days before the newest event without losing a row, and recomputed a whole day when a new hour landed on it (10-19 stars 885 → 1,084, not 199). Every event joins exactly one dim row with its own name. `dbt build`: PASS=23 WARN=1 ERROR=0, including a unit test for names that change back.
- Data quality: `stg_manifest` and three reconciliation tests (source files → bronze → silver → gold), enforced contracts on the four gold models (a NULL key and a row with no star or fork were both rejected by Databricks on insert), a warning on bronze's `_rescued_data`, and source freshness on silver. A failure drill on a copy of silver: a renamed column failed `stg_events` itself, a `FakeEvent` and a duplicate id were each caught by two tests; every time, all downstream models were skipped and gold was untouched. `dbt build`: PASS=31 WARN=1 ERROR=0.
- Scheduled pipeline on Airflow: a daily DAG (download and upload → Databricks Job → dbt in prod) with Slack alerts. The first run built prod from scratch; a backfill then loaded November 1–26: 624 hourly files and 4,611,571 events (5,304,783 in total with the 14 October hours) in both silver and `gold.fct_events`, every file matching its manifest and every day matching between silver and gold, about 8 minutes per day. A cleared and rerun day reran every task and changed no row count in any layer.

### Phase 2 lessons

- **Event time is not load order.** A watermark on `created_at` silently drops backfilled hours; a load timestamp doesn't.
- **dbt config is fixed at parse time.** `run_query` results can't reach `config()`; anything that depends on the data belongs in the select.
- **Check the generated SQL.** dbt-databricks merges with null-safe `<=>` (NULL keys still match), and a merge that inserts nothing still commits a table version. `target/run/` shows exactly what ran.
- **A snapshot only knows what it has seen.** On an append-only source, the history is already in the data.
- **A failure that blocks nothing is easy to miss.** `gh-ingest` crashed every time it processed the two files with an empty `repo`, but `make upload` uploads anyway and only fails at the end. The manifest needs every record parsed, which finally made the crash visible.
- **Compare ids, not counts.** Equal counts can hide one missing and one extra row; an id comparison catches both and names the row.
- **Break it on purpose to see what catches it.** In the drill, a renamed column was caught by the staging SQL, not by a test or a contract, and each injected row was caught twice. `dbt build` skipped everything downstream, so gold never saw the bad data.
- **Contracts and constraints check different things than tests.** Constraints block a bad write (on Databricks only `not_null` and `check`); tests find bad rows after the fact and can warn instead of fail.
- **Defaults change between major versions.** Airflow 3's `@daily` has a zero-length data interval, where Airflow 2's covered the day; the plan, written with Airflow 2 in mind, assumed the old behaviour. Rendering the template before running caught it.
- **Catchup is not backfill.** Moving `start_date` back with `catchup=True` created no runs: the scheduler only moves forward from its next run. Days before the first run need a backfill.
- **"Green" doesn't mean "ran".** A cleared run's Databricks task finished in 0 seconds because the operator reused the earlier job run. Checking the job's run list showed nothing had been reloaded.
- **Check what the other side answered.** The first Slack callback ignored the response, so a rejected webhook would have looked the same as a delivered one.

### Phase 1 lessons

- **Test the defaults instead of guessing them.** The docs say Auto Loader infers JSON as strings "including nested fields"; in practice that means objects like `actor` and `payload` are stored as raw JSON text, and structs only appear with `cloudFiles.inferColumnTypes`.
- **Schema evolution has two halves.** Auto Loader evolves its own schema, but the Delta table rejects the new column (`DELTA_METADATA_MISMATCH`) unless the writer sets `mergeSchema`. When a stream stops for a new column inside a job, the job task fails, so jobs need automatic retries.
- **Count records, not newlines.** One raw file has no trailing newline, so `wc -l` was 1 short of the real count during reconciliation.
- **The raw data has duplicates.** 9 byte-identical events across the first 8 hours; an insert-only MERGE alone would have inserted both copies of a new id.
- **Time zones leak into dates.** `date()` of a UTC timestamp depends on the session time zone; derive dates from the UTC string.
- **Small data hides clustering.** At ~109 MB, every silver file covers every date, filters prune 0 files, and `OPTIMIZE ... FULL` changes nothing. Pruning has to be judged on realistic volumes.
- **Not every table version is yours.** Predictive optimization runs `OPTIMIZE` on its own; check `userName` in `DESCRIBE HISTORY`.

### TODO

- [ ] Retry with backoff on network errors and 5xx responses
- [ ] Check uploaded files against their manifest (`bytes`, `sha256` are recorded but not compared yet), and gzip integrity before treating a download as complete
- [ ] One script for download and upload, shared by `make upload` and the DAG (the upload loops exist twice today; `make upload` still sends every file in `ingestion/data/`), and `cwd` instead of `cd` for the dbt tasks
- [ ] Re-check silver's clustering and file pruning now that it holds 26 full days plus 14 October hours (5.3 million rows); consider `event_type` / `repo_id` or `CLUSTER BY AUTO` once gold's queries are known
- [ ] Send dbt warnings (`_rescued_data`, silver's `repo_id`) somewhere people look: a `warn` test exits 0, so Airflow never alerts. Silver's `repo_id` warning went from 2 to 77 over November and nobody was told
- [ ] The `bronze` / `silver` schemas, the raw volume and the manifest volume were created by hand (the notebooks only create their state volumes); manage them with Terraform in Phase 3
- [ ] Move the schedule off the laptop (Stage 4: ingestion as a Lambda writing to S3, Airflow on MWAA, or the Databricks Job's own schedule); it stops whenever the laptop is off
- [ ] Manage the Databricks Job in code (Asset Bundles, Phase 3); it was built in the UI
- [ ] `dim_repo` / `dim_actor` re-read all of `fct_events` each run; recompute only ids with new events once that gets slow
- [ ] `fct_repo_daily_activity` covers stars and forks only; adding measures (pushes, PRs) needs a `--full-refresh`
- [ ] CI pipeline (Phase 3)
