# gh-ingest

Downloads hourly [GH Archive](https://www.gharchive.org/) event files and parses them into typed `Event` records. Part of [gh-lakehouse-platform](../README.md).

## Install

```bash
uv sync
```

## Run

```bash
uv run gh-ingest --date 2026-10-01 --hour 5 [--dest DIR]
```

## Test

```bash
uv run pytest
```
