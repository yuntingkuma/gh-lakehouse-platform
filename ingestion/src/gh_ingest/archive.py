import os
import gzip
import hashlib
import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

import requests


def build_url(dt: datetime) -> str:
    # GH Archive hours have no leading zero: 2026-10-19-5, not -05
    return f"https://data.gharchive.org/{dt:%Y-%m-%d}-{dt.hour}.json.gz"


def iter_hours(start: datetime, end: datetime) -> Iterator[datetime]:
    """Yield every hour from start to end, both included. Naive datetimes, UTC."""
    # build_url only reads dt.hour, so an aware datetime would fetch the wrong hour
    for name, dt in (("start", start), ("end", end)):
        if dt.tzinfo is not None:
            raise ValueError(f"{name} ({dt}) must not have a timezone; give UTC")
    if start > end:
        raise ValueError(f"start ({start}) is after end ({end})")
    for name, dt in (("start", start), ("end", end)):
        if (dt.minute, dt.second, dt.microsecond) != (0, 0, 0):
            raise ValueError(f"{name} ({dt}) must be on the hour")
    return _iter_hours(start, end)


def _iter_hours(start: datetime, end: datetime) -> Iterator[datetime]:
    # separate generator, so iter_hours validates when called, not when iterated
    current = start
    while current <= end:
        yield current
        current += timedelta(hours=1)


def iter_events(path: Path) -> Iterator[dict]:
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            yield json.loads(line)


@dataclass(frozen=True)
class Event:
    id: str
    type: str
    actor_login: str
    repo_name: str | None
    created_at: datetime


def parse_event(raw: dict) -> Event:
    return Event(
        id=raw["id"],
        type=raw["type"],
        actor_login=raw["actor"]["login"],
        # some ForkEvents have an empty repo object, e.g. 17627174416
        repo_name=raw["repo"].get("name"),
        created_at=datetime.fromisoformat(raw["created_at"]),
    )


def download_hour(dt: datetime, dest_dir: Path) -> Path:
    url = build_url(dt)

    filename = url.split("/")[-1]
    file_path = dest_dir / filename
    tmp_path = file_path.with_name(file_path.name + ".part")

    if file_path.exists():
        return file_path

    dest_dir.mkdir(parents=True, exist_ok=True)

    try:
        # write to a temp file and rename at the end, so a failed download
        # never leaves a partial file under the final name
        with requests.get(url, stream=True, timeout=30) as resp:
            resp.raise_for_status()
            with open(tmp_path, "wb") as f:
                f.writelines(resp.iter_content(chunk_size=8192))
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise

    tmp_path.replace(file_path)

    return file_path


def manifest_path(data_path: Path) -> Path:
    return data_path.with_name(
        data_path.name.removesuffix(".json.gz") + ".manifest.json"
    )


def write_manifest(data_path: Path, records: int) -> Path:
    """Write <hour>.manifest.json next to the data file (same bytes on a rerun)."""
    hour = datetime.strptime(data_path.name.removesuffix(".json.gz"), "%Y-%m-%d-%H")

    with open(data_path, "rb") as f:
        sha256 = hashlib.file_digest(f, "sha256").hexdigest()

    manifest = {
        "file": data_path.name,
        "hour": f"{hour:%Y-%m-%dT%H}:00:00Z",
        "records": records,
        "bytes": data_path.stat().st_size,
        "sha256": sha256,
    }

    # one line: Databricks read_files expects JSON Lines
    path = manifest_path(data_path)
    tmp_path = path.with_name(path.name + ".part")
    try:
        tmp_path.write_text(
            json.dumps(manifest, sort_keys=True) + "\n", encoding="utf-8"
        )
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    tmp_path.replace(path)
    return path


@dataclass(frozen=True)
class RangeResult:
    downloaded: list[Path]
    missing: list[datetime]


def download_range(start: datetime, end: datetime, dest_dir: Path) -> RangeResult:
    """Download every hour from start to end, both included.

    A 404 usually means the hour isn't published yet: it's returned in
    `missing` instead of failing the range. Other errors are raised.
    """
    downloaded = []
    missing = []
    for dt in iter_hours(start, end):
        try:
            downloaded.append(download_hour(dt, dest_dir))
        except requests.HTTPError as e:
            if e.response is not None and e.response.status_code == 404:
                missing.append(dt)
            else:
                raise
    return RangeResult(downloaded=downloaded, missing=missing)
