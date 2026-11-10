# gh-lakehouse-platform

A data platform that ingests GitHub's public event stream from [GH Archive](https://www.gharchive.org/) (one JSON file per hour) and refines it into a bronze / silver / gold medallion lakehouse on Databricks, with the whole platform provisioned on AWS by Terraform. **Status:** Phase 0 complete; Phase 1 (Databricks + Delta) in progress.

## Roadmap

| Phase | Scope | Release | Status |
|---|---|---|---|
| 0 · Python foundation | uv · pytest · ruff · pre-commit · Docker | — | ✅ |
| 1 · Databricks + Delta | Spark · Delta Lake · Auto Loader · bronze → silver | — | 🚧 |
| 2 · dbt + Airflow | dbt incremental models & snapshots · SCD Type 2 gold · Airflow · data tests | v0.1 | ⬜ |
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

## Project structure

```text
gh-lakehouse-platform/
├── Makefile                      # make test / make lint (Docker), make upload (to the volume)
├── .pre-commit-config.yaml       # ruff + whitespace hooks on every commit
├── databricks/                   # notebooks, synced to Databricks through a Git folder
│   ├── 01_bronze_autoloader.py   # Auto Loader: raw volume → workspace.bronze.events
│   └── ruff.toml                 # ingestion's ruff rules + Databricks built-in names
├── docs/
│   ├── adr/                      # architecture decision records
│   │   └── 0001-bronze-payload.md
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

### TODO

- [ ] Retry with backoff on network errors and 5xx responses
- [ ] Validate downloaded files (e.g. gzip integrity) before treating them as complete
- [ ] CI pipeline (Phase 3)
