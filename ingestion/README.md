# gh-ingest

Downloads hourly [GH Archive](https://www.gharchive.org/) event files and parses them into typed `Event` records. Part of [gh-lakehouse-platform](../README.md).

## Install

```bash
uv sync
```

## Run

```bash
uv run gh-ingest --start 2026-10-01T05 [--end 2026-10-01T08] [--dest DIR]
```

Downloads every hour from `--start` to `--end` (both included) into `--dest` (default `data`), skipping files that are already there, and prints event counts by type. For each file it also writes a manifest next to it (`2026-10-19-5.json.gz` → `2026-10-19-5.manifest.json`): one JSON line with `file`, `hour`, `records`, `bytes` and `sha256`. Hours that return 404 get no file and no manifest; they are listed on stderr and the exit code is 1.

## Test

```bash
uv run pytest
```
