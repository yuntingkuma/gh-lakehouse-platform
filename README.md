# gh-lakehouse-platform

A data platform that ingests GitHub's public event stream from [GH Archive](https://www.gharchive.org/) (one JSON file per hour) and refines it into a bronze / silver / gold medallion lakehouse on Databricks, with the whole platform provisioned on AWS by Terraform. **Status:** Phases 0 and 1 complete: raw files land in a volume, Auto Loader loads them into bronze, and an idempotent streaming MERGE builds silver. Phase 2 (dbt + Airflow) in progress: dbt tests silver and builds a staging view on top of it.

## Roadmap

| Phase | Scope | Release | Status |
|---|---|---|---|
| 0 · Python foundation | uv · pytest · ruff · pre-commit · Docker | — | ✅ |
| 1 · Databricks + Delta | Spark · Delta Lake · Auto Loader · bronze → silver | — | ✅ |
| 2 · dbt + Airflow | dbt incremental models & snapshots · SCD Type 2 gold · Airflow · data tests | v0.1 | 🚧 |
| 3 · CI/CD + Terraform | GitHub Actions · Asset Bundles · Terraform-managed Databricks objects | v0.2 | ⬜ |
| 4 · AWS | S3 · IAM · hourly ingestion Lambda · Budgets · OIDC | — | ⬜ |
| 5 · Databricks on AWS | Terraform-built workspace · Unity Catalog metastore · cost monitoring | v0.3 | ⬜ |
| 6 · Wrap-up | Architecture docs · ADRs · cost report · postmortem | v1.0 | ⬜ |

## Quick start

### Prerequisites

- [Docker](https://www.docker.com/) and `make` — to run tests and lint (`make test`, `make lint`). `make` ships with macOS (Xcode Command Line Tools) and most Linux distributions.
- [uv](https://docs.astral.sh/uv/) — to run the CLI locally. No separate Python install is needed: uv provisions the version pinned in `ingestion/.python-version` (3.13).
- [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/), logged in with `databricks auth login` — only for `make upload`.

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

This downloads every hour from `--start` to `--end` (both included) and prints event counts by type across all of them. Hours that GH Archive doesn't have yet are skipped and listed at the end, and the command exits with code 1 so a scheduler notices. See [ingestion/README.md](ingestion/README.md) for package details.

### Upload to Databricks

From the repo root:

```bash
make upload START=2026-10-19T00 END=2026-10-19T23   # END is optional; without it, one hour
```

This downloads the hours with `gh-ingest` into `ingestion/data/` (files already there are reused), then uploads every `.json.gz` in that folder to the raw volume, `/Volumes/workspace/bronze/gharchive_raw/`. Files already in the volume are skipped, so re-running is safe. If an hour is missing, the files that did download are still uploaded and the target fails at the end.

- The CLI uses your default Databricks profile. To use another one: `export DATABRICKS_CONFIG_PROFILE=<profile>` before running `make upload`.
- If your catalog, schema or volume is named differently: `make upload VOLUME=dbfs:/Volumes/<catalog>/<schema>/<volume> START=...`.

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
uv run --env-file .env dbt build   # test the sources, build stg_events, test it
```

- Always run dbt from `dbt/`: it writes `target/` and `logs/` to the current folder, and only `dbt/target/` and `dbt/logs/` are git-ignored.
- The default `dev` target builds into `workspace.dbt_yunting`. The `prod` target (`workspace.gold`) isn't used yet; see TODO.
- `http_path` in `profiles.yml` points at this workspace's SQL warehouse; change it to use another one.
- `not_null` on `repo_id` is a warning, not an error: one known event in silver has no repo.

## Project structure

```text
gh-lakehouse-platform/
├── Makefile                      # make test / make lint (Docker), make upload (to the volume)
├── .pre-commit-config.yaml       # ruff + whitespace hooks on every commit
├── databricks/                   # notebooks, synced to Databricks through a Git folder
│   ├── 01_bronze_autoloader.py   # Auto Loader: raw volume → workspace.bronze.events
│   ├── 02_silver_merge.py        # streaming dedup + insert-only MERGE → workspace.silver.events
│   └── ruff.toml                 # ingestion's ruff rules + Databricks built-in names
├── dbt/                          # dbt project (dbt Core, run with uv): silver → staging views
│   ├── dbt_project.yml           # project config: staging models are views
│   ├── profiles.yml              # dev / prod targets; host and token come from env vars
│   ├── pyproject.toml            # dbt-databricks, pinned in uv.lock
│   └── models/staging/
│       ├── __sources.yml         # silver and bronze sources, data tests on silver
│       ├── stg_events.sql        # silver.events + payload fields (action, branch, pr_number)
│       └── stg_events.yml        # column descriptions and tests
├── docs/
│   ├── adr/                      # architecture decision records
│   │   ├── 0001-bronze-payload.md
│   │   └── 0002-silver-clustering.md
│   └── bq-hive-to-databricks.md  # BigQuery / Hive → Databricks mapping
└── ingestion/                    # GH Archive ingestion package (gh_ingest)
    ├── Dockerfile
    ├── pyproject.toml            # dependencies, ruff config, CLI entry point
    ├── uv.lock                   # pinned dependency versions
    ├── src/gh_ingest/
    │   ├── __main__.py           # CLI: --start, --end, --dest
    │   └── archive.py            # build URL, download, stream and parse events
    └── tests/
        ├── test_archive.py       # offline unit tests (network mocked)
        └── test_cli.py           # CLI argument parsing and validation
```

## Design decisions

- **Atomic downloads** — Each file is written to a `.part` temp file and renamed to its final name only after the download completes. An interrupted run never leaves a truncated file behind, and the temp file is removed on failure.
- **Idempotent re-runs** — If the target file already exists, `download_hour` returns without touching the network. Because of the atomic rename, an existing file is always complete, so a scheduler can safely retry or backfill the same hour.
- **Skip 404s, fail on everything else** — When downloading a range, a 404 is skipped and reported instead of failing the whole run, because it means the hour isn't published yet (the last hours of a range often aren't). A 500 or a network error is raised: it's usually temporary, so skipping it could silently drop an hour that does exist. If any hour is missing, the CLI still exits with code 1 so a scheduler sees the gap. Retrying is cheap: files already downloaded are skipped, so only the missing hours are fetched again.
- **Streaming parse** — `iter_events` is a generator that decompresses and parses one line at a time, so memory stays flat whether it reads one hour (~80k events, ~19 MB) or a full year.
- **Offline, deterministic tests** — `requests.get` is replaced with `monkeypatch`, so the suite never hits the network: it runs in under a second, can't fail because of a GH Archive outage, and is ready for CI. Tests cover the success, already-exists and mid-download-failure paths, a 404 being skipped while a 500 is raised, and the CLI's input validation and exit codes.
- **Reproducible builds** — Dependencies are pinned in `uv.lock` and installed with `--locked`. The uv version (0.13.1) and the pre-commit hook revisions are pinned too, so a build today and three months from now, on a laptop or in CI, gets the same environment.
- **Trust the data, not the docs** — Real files showed that the hour in the URL is not zero-padded (`2026-10-19-5.json.gz`) and that the event `id` is a string, not an integer. The URL builder and the `Event` dataclass follow the actual data.
- **`payload` as VARIANT in bronze** — Each event type has its own `payload` shape, and GitHub adds fields without notice. Stored as VARIANT, a new payload field never stops the bronze stream and is never dropped, and reads don't re-parse JSON text. The three options (struct, STRING, VARIANT) were tested before deciding; see [ADR 0001](docs/adr/0001-bronze-payload.md).
- **Idempotent silver: dedup per batch + insert-only MERGE** — Silver streams new bronze versions and, in `foreachBatch`, keeps one row per id with `QUALIFY ROW_NUMBER()` (the raw files contain byte-identical duplicates), then runs a `MERGE` with only `WHEN NOT MATCHED THEN INSERT`. Events never change, so an existing id is left alone, and a replayed batch inserts nothing. Tested by deleting silver's checkpoint: the stream re-read all of bronze (543,589 deduplicated rows), and the MERGE inserted 0 and updated 0. With append, silver would have doubled; with `WHEN MATCHED THEN UPDATE`, every row would have been rewritten.
- **Dates from the UTC string, clustered by date** — `event_date` is `to_date(substr(created_at, 1, 10))`, not `date(created_at)`, which follows the session time zone (`2026-10-01T20:00:00Z` is the 2nd in Tokyo). Silver is clustered by `event_date`, and the MERGE matches on `event_id` and `event_date`, so a time-zone-dependent date would make the same event miss and insert a duplicate. See [ADR 0002](docs/adr/0002-silver-clustering.md).

## Progress / TODO

### Done

- `gh_ingest` Python package managed with uv
- CLI that downloads a range of hours and counts events by type (`--start`, `--end` inclusive, `--dest`)
- Atomic, idempotent downloads with cleanup on failure
- Skip missing hours (404), report them, and exit non-zero
- 32 offline unit tests with pytest
- ruff lint and format enforced through pre-commit
- Dockerized test and lint through `make`
- `make upload` to download a range of hours and send them to the raw volume
- Bronze Auto Loader: incremental, re-runs don't duplicate (396,863 rows from 8 hours, reconciled per file against the raw files). The raw files themselves contain 9 byte-identical duplicate events, kept as delivered; deduplication happens in silver.
- Silver streaming MERGE: 543,589 rows from 11 hours, one per event id (bronze has 543,598). Passed four idempotency checks: re-run with no new files, 3 new hours (only the new bronze version read), a raw file overwritten under the same name (not re-read), and silver's checkpoint deleted (full re-read, 0 inserted).
- dbt staging: silver and bronze declared as sources, with tests on silver (unique / not_null `event_id`, accepted `event_type` values, `repo_id` not_null as a warning), and a `stg_events` view with payload fields pulled out (`branch` normalised from two `ref` formats). `dbt build`: PASS=6 WARN=1 ERROR=0.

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
- [ ] Validate downloaded files (e.g. gzip integrity) before treating them as complete
- [ ] Scheduled bronze and silver jobs with automatic retries (a new upstream column stops each stream once)
- [ ] `make upload`: upload only the requested range instead of every file in `ingestion/data/`
- [ ] Re-check silver's clustering and file pruning once it holds full days of data; consider `event_type` / `repo_id` or `CLUSTER BY AUTO` once gold's queries are known
- [ ] Alert on non-empty `_rescued_data` in bronze (upstream format changed)
- [ ] The `bronze` / `silver` schemas and the raw volume were created by hand (the notebooks only create their state volumes); manage them with Terraform in Phase 3
- [ ] Decide how dbt models map to schemas before using the `prod` target: by default every model lands in the target schema, so staging views would go into `workspace.gold`, and `+schema: staging` would become `gold_staging` unless `generate_schema_name` is overridden
- [ ] Decide what to do with the one silver event whose `repo_id` is null (ForkEvent `17641500352`); its dbt `not_null` test is set to warn for now
- [ ] CI pipeline (Phase 3)
