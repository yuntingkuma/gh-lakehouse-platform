# gh-lakehouse-platform

A data platform that ingests GitHub's public event stream from [GH Archive](https://www.gharchive.org/) (one JSON file per hour) and refines it into a bronze / silver / gold medallion lakehouse on Databricks, with the whole platform provisioned on AWS by Terraform. **Status:** Phase 0 complete — a tested, containerized Python ingestion package.

## Roadmap

| Phase | Scope | Release | Status |
|---|---|---|---|
| 0 · Python foundation | uv · pytest · ruff · pre-commit · Docker | — | ✅ |
| 1 · Databricks + Delta | Spark · Delta Lake · Auto Loader · bronze → silver | — | ⬜ |
| 2 · dbt + Airflow | dbt incremental models & snapshots · SCD Type 2 gold · Airflow · data tests | v0.1 | ⬜ |
| 3 · CI/CD + Terraform | GitHub Actions · Asset Bundles · Terraform-managed Databricks objects | v0.2 | ⬜ |
| 4 · AWS | S3 · IAM · hourly ingestion Lambda · Budgets · OIDC | — | ⬜ |
| 5 · Databricks on AWS | Terraform-built workspace · Unity Catalog metastore · cost monitoring | v0.3 | ⬜ |
| 6 · Wrap-up | Architecture docs · ADRs · cost report · postmortem | v1.0 | ⬜ |

## Quick start

### Prerequisites

- [Docker](https://www.docker.com/) and `make` — to run tests and lint (`make test`, `make lint`). `make` ships with macOS (Xcode Command Line Tools) and most Linux distributions.
- [uv](https://docs.astral.sh/uv/) — to run the CLI locally. No separate Python install is needed: uv provisions the version pinned in `ingestion/.python-version` (3.13).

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
uv run gh-ingest --date 2026-10-01 --hour 5                    # saves to ./data
uv run gh-ingest --date 2026-10-01 --hour 5 --dest /tmp/gharchive
```

This downloads one hour of GH Archive and prints event counts by type. See [ingestion/README.md](ingestion/README.md) for package details.

## Project structure

```text
gh-lakehouse-platform/
├── Makefile                  # make test / make lint (runs in Docker)
├── .pre-commit-config.yaml   # ruff + whitespace hooks on every commit
└── ingestion/                # GH Archive ingestion package (gh_ingest)
    ├── Dockerfile
    ├── pyproject.toml        # dependencies, ruff config, CLI entry point
    ├── uv.lock               # pinned dependency versions
    ├── src/gh_ingest/
    │   ├── __main__.py       # CLI: --date, --hour, --dest
    │   └── archive.py        # build URL, download, stream and parse events
    └── tests/
        └── test_archive.py   # offline unit tests (network mocked)
```

## Design decisions

- **Atomic downloads** — Each file is written to a `.part` temp file and renamed to its final name only after the download completes. An interrupted run never leaves a truncated file behind, and the temp file is removed on failure.
- **Idempotent re-runs** — If the target file already exists, `download_hour` returns without touching the network. Because of the atomic rename, an existing file is always complete, so a scheduler can safely retry or backfill the same hour.
- **Streaming parse** — `iter_events` is a generator that decompresses and parses one line at a time, so memory stays flat whether it reads one hour (~80k events, ~19 MB) or a full year.
- **Offline, deterministic tests** — `requests.get` is replaced with `monkeypatch`, so the suite never hits the network: it runs in under a second, can't fail because of a GH Archive outage, and is ready for CI. Tests cover the success, already-exists and mid-download-failure paths.
- **Reproducible builds** — Dependencies are pinned in `uv.lock` and installed with `--locked`. The uv version (0.13.1) and the pre-commit hook revisions are pinned too, so a build today and three months from now, on a laptop or in CI, gets the same environment.
- **Trust the data, not the docs** — Real files showed that the hour in the URL is not zero-padded (`2026-10-19-5.json.gz`) and that the event `id` is a string, not an integer. The URL builder and the `Event` dataclass follow the actual data.

## Progress / TODO

### Done (Week 1)

- `gh_ingest` Python package managed with uv
- CLI that downloads one hour of GH Archive and counts events by type (`--date`, `--hour`, `--dest`)
- Atomic, idempotent downloads with cleanup on failure
- 9 offline unit tests with pytest
- ruff lint and format enforced through pre-commit
- Dockerized test and lint through `make`

### TODO

- [ ] Retry with backoff on network errors and 5xx responses
- [ ] Validate downloaded files (e.g. gzip integrity) before treating them as complete
- [ ] Handle missing hours (404) in the archive
- [ ] Download a range of hours for backfills
- [ ] CI pipeline (Phase 3)
