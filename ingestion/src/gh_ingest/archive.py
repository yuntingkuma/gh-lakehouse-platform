import gzip
import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import requests


def build_url(dt: datetime) -> str:
    # give a datetime and it will return the GH archive downloading url
    # :02d means if it only have one digit,
    # a zero will be automatically added to the front
    return f"https://data.gharchive.org/{dt.year}-{dt.month:02d}-{dt.day:02d}-{dt.hour}.json.gz"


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
    repo_name: str
    created_at: datetime


def parse_event(raw: dict) -> Event:
    # according to GH archive's JSON structure to extract the feature
    # transform to Event element
    return Event(
        id=raw["id"],
        type=raw["type"],
        actor_login=raw["actor"]["login"],
        repo_name=raw["repo"]["name"],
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
