import gzip
import hashlib
import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

import requests


def build_url(dt: datetime) -> str:
    # GH Archive's hour has NO leading zero (e.g. ...-2026-10-19-5.json.gz, not -05),
    # so the hour must come from dt.hour instead of a %H format code
    return f"https://data.gharchive.org/{dt:%Y-%m-%d}-{dt.hour}.json.gz"


def iter_hours(start: datetime, end: datetime) -> Iterator[datetime]:
    """Yield every hour from start to end, both included.

    start and end are naive datetimes on the hour, interpreted as UTC
    (GH Archive's timezone). Input is checked when this is called, not when
    the result is iterated: ValueError if either one has a timezone, has
    minutes, seconds or microseconds, or if start is after end.
    """
    # checked first: build_url only reads dt.hour, so 05:00+09:00 would quietly
    # fetch 05 UTC (really 20:00 UTC the day before), and comparing an aware
    # datetime with a naive one raises TypeError instead of a clear message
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
    # the actual generator; kept separate so iter_hours can validate eagerly
    current = start
    while current <= end:
        yield current
        current += timedelta(hours=1)


def iter_events(path: Path) -> Iterator[dict]:
    # open the file and read it as string
    with gzip.open(path, "rt", encoding="utf-8") as f:
        # read line by line
        for line in f:
            # switch each line's string to dict
            yield json.loads(line)


@dataclass(frozen=True)
class Event:
    id: str
    type: str
    actor_login: str
    repo_name: str | None
    created_at: datetime


def parse_event(raw: dict) -> Event:
    # according to GH archive's JSON structure to extract the feature
    # transform to Event element
    return Event(
        id=raw["id"],
        type=raw["type"],
        actor_login=raw["actor"]["login"],
        # some ForkEvents have an empty repo object ({}), e.g. 17627174416
        repo_name=raw["repo"].get("name"),
        created_at=datetime.fromisoformat(raw["created_at"]),
    )


def download_hour(dt: datetime, dest_dir: Path) -> Path:
    # 1. use build_url to get the url
    url = build_url(dt)

    # 2. file path
    filename = url.split("/")[-1]
    file_path = dest_dir / filename
    # temp file: 2026-10-19-5.json.gz.part
    tmp_path = file_path.with_name(file_path.name + ".part")

    # 3.if the file exist, then return
    if file_path.exists():
        return file_path

    # 4. create the dest_dir if it is not exist
    dest_dir.mkdir(parents=True, exist_ok=True)

    try:
        # 5. download to the temp file, not the final file
        with requests.get(url, stream=True, timeout=30) as resp:
            resp.raise_for_status()
            with open(tmp_path, "wb") as f:
                f.writelines(resp.iter_content(chunk_size=8192))
    except BaseException:
        # 6. download failed -> remove the half-written temp file, then re-raise
        tmp_path.unlink(missing_ok=True)
        raise

    # 7. download fully succeeded -> atomic rename to the final name
    tmp_path.replace(file_path)

    return file_path


def manifest_path(data_path: Path) -> Path:
    # 2026-10-19-5.json.gz -> 2026-10-19-5.manifest.json, next to the data file
    return data_path.with_name(
        data_path.name.removesuffix(".json.gz") + ".manifest.json"
    )


def write_manifest(data_path: Path, records: int) -> Path:
    """Write the manifest for one downloaded hour, next to its data file.

    records is counted by the caller while it reads the events, so the file
    isn't parsed twice. The content depends only on the file, so re-running
    rewrites the manifest with the same bytes.
    """
    # 1. the hour comes from the file name (GH Archive's hour has no leading zero)
    hour = datetime.strptime(data_path.name.removesuffix(".json.gz"), "%Y-%m-%d-%H")

    # 2. fingerprint of the compressed file
    with open(data_path, "rb") as f:
        sha256 = hashlib.file_digest(f, "sha256").hexdigest()

    manifest = {
        "file": data_path.name,
        "hour": f"{hour:%Y-%m-%dT%H}:00:00Z",
        "records": records,
        "bytes": data_path.stat().st_size,
        "sha256": sha256,
    }

    # 3. same atomic write as download_hour: temp file first, then rename.
    #    One JSON object on one line, because read_files reads JSON Lines by default.
    path = manifest_path(data_path)
    tmp_path = path.with_name(path.name + ".part")
    try:
        tmp_path.write_text(
            json.dumps(manifest, sort_keys=True) + "\n", encoding="utf-8"
        )
    except BaseException:
        # 4. write failed -> remove the half-written temp file, then re-raise
        tmp_path.unlink(missing_ok=True)
        raise
    tmp_path.replace(path)
    return path


@dataclass(frozen=True)
class RangeResult:
    downloaded: list[Path]
    missing: list[datetime]


def download_range(start: datetime, end: datetime, dest_dir: Path) -> RangeResult:
    """Download every hour from start to end (both included) into dest_dir.

    Returns the downloaded file paths and the hours that returned 404. A 404
    usually means the hour isn't published yet, so it is skipped instead of
    failing the whole range. Any other HTTP or network error is raised.
    """
    downloaded = []
    missing = []
    for dt in iter_hours(start, end):
        try:
            downloaded.append(download_hour(dt, dest_dir))
        except requests.HTTPError as e:
            # only "not found" is expected; anything else should fail loudly
            if e.response is not None and e.response.status_code == 404:
                missing.append(dt)
            else:
                raise
    return RangeResult(downloaded=downloaded, missing=missing)
