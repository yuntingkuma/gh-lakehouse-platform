import datetime
import gzip
import json
import sys
from pathlib import Path

import pytest
import requests

import gh_ingest.__main__ as cli
from gh_ingest.__main__ import parse_args
from gh_ingest.archive import RangeResult, write_manifest


def test_parse_args_start_only_means_one_hour():
    args = parse_args(["--start", "2026-10-01T05"])

    assert args.start == datetime.datetime(2026, 10, 1, 5)
    assert args.end == args.start
    assert args.dest == Path("data")


def test_parse_args_start_and_end():
    args = parse_args(
        ["--start", "2026-10-19T22", "--end", "2026-10-20T01", "--dest", "/tmp/gh"]
    )

    assert args.start == datetime.datetime(2026, 10, 19, 22)
    assert args.end == datetime.datetime(2026, 10, 20, 1)
    assert args.dest == Path("/tmp/gh")


@pytest.mark.parametrize(
    "argv",
    [
        pytest.param([], id="nothing-given"),
        pytest.param(["--start", "yesterday"], id="bad-format"),
        pytest.param(["--date", "2026-10-01", "--hour", "5"], id="old-flags-removed"),
        pytest.param(
            ["--start", "2026-10-20T01", "--end", "2026-10-19T22"],
            id="start-after-end",
        ),
        pytest.param(["--start", "2026-10-19T05:30"], id="not-on-the-hour"),
        # fromisoformat accepts offsets; 05+09:00 is not 05 UTC
        pytest.param(["--start", "2026-10-01T05+09:00"], id="with-timezone"),
        pytest.param(
            ["--start", "2026-10-01T05+00:00", "--end", "2026-10-01T06"],
            id="mixed-timezone",
        ),
    ],
)
def test_parse_args_rejects_bad_input(argv):
    with pytest.raises(SystemExit) as exc_info:
        parse_args(argv)
    assert exc_info.value.code == 2


# main() looks up download_range in gh_ingest.__main__, so patch it there
def write_events(path, types):
    """Write a tiny .json.gz file with one event per type."""
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for i, event_type in enumerate(types):
            event = {
                "id": str(i),
                "type": event_type,
                "actor": {"login": "octocat"},
                "repo": {"name": "octocat/Hello-World"},
                "created_at": "2026-10-01T05:00:00Z",
            }
            f.write(json.dumps(event) + "\n")
    return path


def test_main_counts_events_across_files(tmp_path, monkeypatch, capsys):
    files = [
        write_events(tmp_path / "2026-10-01-5.json.gz", ["PushEvent", "PushEvent"]),
        write_events(tmp_path / "2026-10-01-6.json.gz", ["PushEvent", "WatchEvent"]),
    ]
    monkeypatch.setattr(
        cli,
        "download_range",
        lambda *args, **kwargs: RangeResult(downloaded=files, missing=[]),
    )
    monkeypatch.setattr(sys, "argv", ["gh-ingest", "--start", "2026-10-01T05"])

    cli.main()

    out = capsys.readouterr().out.splitlines()
    assert out[0].split() == ["PushEvent", "3"]
    assert out[1].split() == ["WatchEvent", "1"]


def test_main_exits_1_when_hours_are_missing(monkeypatch, capsys):
    missing_hour = datetime.datetime(2026, 10, 1, 6)
    monkeypatch.setattr(
        cli,
        "download_range",
        lambda *args, **kwargs: RangeResult(downloaded=[], missing=[missing_hour]),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        ["gh-ingest", "--start", "2026-10-01T05", "--end", "2026-10-01T06"],
    )

    with pytest.raises(SystemExit) as exc_info:
        cli.main()
    assert exc_info.value.code == 1

    assert "2026-10-01T06" in capsys.readouterr().err


def run_main(monkeypatch, files):
    """Run main() with download_range replaced by a fixed list of files."""
    monkeypatch.setattr(
        cli,
        "download_range",
        lambda *args, **kwargs: RangeResult(downloaded=files, missing=[]),
    )
    monkeypatch.setattr(sys, "argv", ["gh-ingest", "--start", "2026-10-01T05"])
    cli.main()


def read_manifest(path):
    return json.loads(path.read_text(encoding="utf-8"))


def test_manifest_counts_last_record_without_newline(tmp_path, monkeypatch):
    # like 2026-10-31-22: no newline after the last record
    path = write_events(tmp_path / "2026-10-01-5.json.gz", ["PushEvent"] * 3)
    raw = gzip.decompress(path.read_bytes()).rstrip(b"\n")
    path.write_bytes(gzip.compress(raw))

    run_main(monkeypatch, [path])

    # 3 records, although wc -l would say 2
    assert read_manifest(tmp_path / "2026-10-01-5.manifest.json")["records"] == 3


def test_manifest_content(tmp_path, monkeypatch):
    path = write_events(tmp_path / "2026-10-01-5.json.gz", ["PushEvent", "WatchEvent"])

    run_main(monkeypatch, [path])

    manifest = read_manifest(tmp_path / "2026-10-01-5.manifest.json")
    assert manifest["file"] == "2026-10-01-5.json.gz"
    assert manifest["hour"] == "2026-10-01T05:00:00Z"
    assert manifest["records"] == 2
    assert manifest["bytes"] == path.stat().st_size
    assert len(manifest["sha256"]) == 64


def test_manifest_same_hour_twice(tmp_path, monkeypatch):
    path = write_events(tmp_path / "2026-10-01-5.json.gz", ["PushEvent"])

    run_main(monkeypatch, [path])
    first = (tmp_path / "2026-10-01-5.manifest.json").read_bytes()
    run_main(monkeypatch, [path])

    assert sorted(p.name for p in tmp_path.glob("*.manifest.json*")) == [
        "2026-10-01-5.manifest.json"
    ]
    assert (tmp_path / "2026-10-01-5.manifest.json").read_bytes() == first


def test_manifest_written_for_existing_file(tmp_path, monkeypatch):
    write_events(tmp_path / "2026-10-01-5.json.gz", ["PushEvent"])

    def no_network(*args, **kwargs):
        raise AssertionError("an existing file must not be downloaded again")

    monkeypatch.setattr(requests, "get", no_network)
    monkeypatch.setattr(
        sys, "argv", ["gh-ingest", "--start", "2026-10-01T05", "--dest", str(tmp_path)]
    )

    cli.main()
    assert read_manifest(tmp_path / "2026-10-01-5.manifest.json")["records"] == 1


def test_no_manifest_for_missing_hour(tmp_path, monkeypatch):
    class NotFound:
        status_code = 404

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def raise_for_status(self):
            raise requests.HTTPError(response=self)

    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: NotFound())
    monkeypatch.setattr(
        sys, "argv", ["gh-ingest", "--start", "2026-10-01T05", "--dest", str(tmp_path)]
    )

    with pytest.raises(SystemExit) as exc_info:
        cli.main()
    assert exc_info.value.code == 1
    assert list(tmp_path.glob("*.manifest.json")) == []


def test_manifest_write_failure_leaves_nothing(tmp_path, monkeypatch):
    path = write_events(tmp_path / "2026-10-01-5.json.gz", ["PushEvent"])

    # fail after writing: failing before would pass even without the cleanup
    real_write_text = Path.write_text

    def write_then_fail(self, *args, **kwargs):
        real_write_text(self, *args, **kwargs)
        raise OSError("disk full")

    monkeypatch.setattr(Path, "write_text", write_then_fail)

    with pytest.raises(OSError):
        write_manifest(path, 1)

    assert list(tmp_path.glob("*.manifest.json*")) == []
