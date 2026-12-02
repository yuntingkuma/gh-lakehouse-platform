import datetime
import gzip
import json

import pytest
import requests

from gh_ingest.archive import (
    build_url,
    download_hour,
    download_range,
    iter_events,
    iter_hours,
    parse_event,
)


@pytest.mark.parametrize(
    "dt, expected_url",
    [
        pytest.param(
            datetime.datetime(2026, 10, 19, 15),
            "https://data.gharchive.org/2026-10-19-15.json.gz",
            id="two-digit-hour",
        ),
        pytest.param(
            datetime.datetime(2026, 10, 19, 5),
            "https://data.gharchive.org/2026-10-19-5.json.gz",
            id="single-digit-hour",
        ),
        pytest.param(
            datetime.datetime(2026, 1, 5, 9),
            "https://data.gharchive.org/2026-01-05-9.json.gz",
            id="single-digit-month-day",
        ),
    ],
)
def test_build_url(dt, expected_url):
    assert build_url(dt) == expected_url


def test_iter_events(tmp_path):
    mock_events = [{"id": "1", "type": "PushEvent"}, {"id": "2", "type": "WatchEvent"}]

    fake_gz_path = tmp_path / "fake_archive.json.gz"

    with gzip.open(fake_gz_path, "wt", encoding="utf-8") as f:
        for event in mock_events:
            f.write(json.dumps(event) + "\n")

    results = list(iter_events(fake_gz_path))

    assert len(results) == 2
    assert results[0] == {
        "id": "1",
        "type": "PushEvent",
    }
    assert results[1] == {
        "id": "2",
        "type": "WatchEvent",
    }


def test_parse_event_success():
    raw_event = {
        "id": "123456789",
        "type": "PushEvent",
        "actor": {"login": "octocat"},
        "repo": {"name": "octocat/Hello-World"},
        "created_at": "2026-10-01T05:00:00Z",
    }

    event_obj = parse_event(raw_event)

    assert event_obj.id == "123456789"
    assert event_obj.type == "PushEvent"
    assert event_obj.actor_login == "octocat"
    assert event_obj.repo_name == "octocat/Hello-World"

    expected_dt = datetime.datetime(2026, 10, 1, 5, 0, 0, tzinfo=datetime.UTC)
    assert event_obj.created_at == expected_dt

    assert event_obj.created_at.tzinfo is not None
    assert event_obj.created_at.tzinfo == datetime.UTC


def test_parse_event_missing_field_raises_error():
    broken_raw_event = {
        "id": "123456789",
        "type": "PushEvent",
        "repo": {"name": "octocat/Hello-World"},
        "created_at": "2026-10-01T05:00:00Z",
    }

    with pytest.raises(KeyError):
        parse_event(broken_raw_event)


def test_parse_event_empty_repo():
    # real ForkEvents have "repo": {}, e.g. 17627174416 in 2026-10-19-17
    raw_event = {
        "id": "17627174416",
        "type": "ForkEvent",
        "actor": {"login": "octocat"},
        "repo": {},
        "created_at": "2026-10-19T17:34:53Z",
    }

    assert parse_event(raw_event).repo_name is None


def test_download_hour_file_already_exists(tmp_path, monkeypatch):
    dt = datetime.datetime(2026, 10, 19, 5)

    existing_file_path = tmp_path / "2026-10-19-5.json.gz"
    original_content = "files already exists!"
    existing_file_path.write_text(original_content, encoding="utf-8")

    def mock_strict_get(*args, **kwargs):
        pytest.fail(
            "Error! Test failed: The file already exists, "
            "yet the program still secretly calls "
            "`requests.get` and attempts to access the network!"
        )

    monkeypatch.setattr(requests, "get", mock_strict_get)

    returned_path = download_hour(dt, dest_dir=tmp_path)

    assert returned_path == existing_file_path

    assert returned_path.read_text(encoding="utf-8") == original_content


class MockHalfBrokenResponse:
    """Fake `requests.Response` whose connection drops partway through the download."""

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size=1024):
        yield b"partial data..."
        raise requests.ConnectionError("Connection dropped mid-download!")


def test_download_hour_cleanup_on_failure(tmp_path, monkeypatch):
    dt = datetime.datetime(2026, 10, 19, 5)

    def mock_get(*args, **kwargs):
        return MockHalfBrokenResponse()

    monkeypatch.setattr(requests, "get", mock_get)

    with pytest.raises(requests.ConnectionError):
        download_hour(dt, dest_dir=tmp_path)

    remaining_files = list(tmp_path.iterdir())
    assert remaining_files == [], f"Error! Leftover files found: {remaining_files}"


class MockSuccessResponse:
    """Fake `requests.Response` that streams every chunk without errors."""

    def __init__(self, chunks):
        self.chunks = chunks

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size=1024):
        yield from self.chunks


def test_download_hour_success(tmp_path, monkeypatch):
    dt = datetime.datetime(2026, 10, 19, 5)

    chunks = [b"first chunk|", b"second chunk|", b"third chunk"]

    def mock_get(*args, **kwargs):
        return MockSuccessResponse(chunks)

    monkeypatch.setattr(requests, "get", mock_get)

    returned_path = download_hour(dt, dest_dir=tmp_path)

    assert returned_path.exists()

    assert returned_path.read_bytes() == b"".join(chunks)

    assert list(tmp_path.iterdir()) == [returned_path]


@pytest.mark.parametrize(
    "start, end, expected",
    [
        pytest.param(
            datetime.datetime(2026, 10, 19, 5),
            datetime.datetime(2026, 10, 19, 5),
            [datetime.datetime(2026, 10, 19, 5)],
            id="single-hour",
        ),
        pytest.param(
            datetime.datetime(2026, 10, 19, 22),
            datetime.datetime(2026, 10, 20, 1),
            [
                datetime.datetime(2026, 10, 19, 22),
                datetime.datetime(2026, 10, 19, 23),
                datetime.datetime(2026, 10, 20, 0),
                datetime.datetime(2026, 10, 20, 1),
            ],
            id="crosses-midnight",
        ),
        pytest.param(
            datetime.datetime(2026, 10, 31, 23),
            datetime.datetime(2026, 11, 1, 1),
            [
                datetime.datetime(2026, 10, 31, 23),
                datetime.datetime(2026, 11, 1, 0),
                datetime.datetime(2026, 11, 1, 1),
            ],
            id="crosses-month",
        ),
        pytest.param(
            datetime.datetime(2026, 12, 31, 23),
            datetime.datetime(2027, 1, 1, 0),
            [datetime.datetime(2026, 12, 31, 23), datetime.datetime(2027, 1, 1, 0)],
            id="crosses-year",
        ),
        pytest.param(
            datetime.datetime(2028, 2, 28, 23),
            datetime.datetime(2028, 2, 29, 0),
            [datetime.datetime(2028, 2, 28, 23), datetime.datetime(2028, 2, 29, 0)],
            id="leap-day",
        ),
        pytest.param(
            datetime.datetime(2027, 2, 28, 23),
            datetime.datetime(2027, 3, 1, 0),
            [datetime.datetime(2027, 2, 28, 23), datetime.datetime(2027, 3, 1, 0)],
            id="non-leap-year",
        ),
    ],
)
def test_iter_hours(start, end, expected):
    assert list(iter_hours(start, end)) == expected


def test_iter_hours_start_after_end_raises():
    with pytest.raises(ValueError):
        iter_hours(
            datetime.datetime(2026, 10, 19, 6), datetime.datetime(2026, 10, 19, 5)
        )


def test_iter_hours_not_on_the_hour_raises():
    with pytest.raises(ValueError):
        iter_hours(
            datetime.datetime(2026, 10, 19, 5, 30), datetime.datetime(2026, 10, 19, 6)
        )


TOKYO = datetime.timezone(datetime.timedelta(hours=9))


@pytest.mark.parametrize(
    "start, end",
    [
        # 05:00 in Tokyo is 20:00 UTC the day before, not 05 UTC
        pytest.param(
            datetime.datetime(2026, 10, 1, 5, tzinfo=TOKYO),
            datetime.datetime(2026, 10, 1, 5, tzinfo=TOKYO),
            id="both-with-timezone",
        ),
        # aware and naive mixed: ValueError, not TypeError
        pytest.param(
            datetime.datetime(2026, 10, 1, 5, tzinfo=datetime.UTC),
            datetime.datetime(2026, 10, 1, 6),
            id="only-start-with-timezone",
        ),
    ],
)
def test_iter_hours_with_timezone_raises(start, end):
    with pytest.raises(ValueError):
        iter_hours(start, end)


class MockErrorResponse:
    """Fake `requests.Response` for a request that failed with an HTTP status code."""

    def __init__(self, status_code):
        self.status_code = status_code

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    def raise_for_status(self):
        raise requests.HTTPError(f"{self.status_code} error", response=self)


def test_download_range_skips_missing_hour(tmp_path, monkeypatch):
    start = datetime.datetime(2026, 10, 19, 22)
    missing_hour = datetime.datetime(2026, 10, 19, 23)
    end = datetime.datetime(2026, 10, 20, 0)

    def mock_get(url, *args, **kwargs):
        if url == build_url(missing_hour):
            return MockErrorResponse(404)
        return MockSuccessResponse([b"data"])

    monkeypatch.setattr(requests, "get", mock_get)

    result = download_range(start, end, dest_dir=tmp_path)

    assert result.missing == [missing_hour]

    assert [p.name for p in result.downloaded] == [
        "2026-10-19-22.json.gz",
        "2026-10-20-0.json.gz",
    ]
    assert all(p.exists() for p in result.downloaded)

    assert sorted(tmp_path.iterdir()) == sorted(result.downloaded)


def test_download_range_raises_on_server_error(tmp_path, monkeypatch):
    def mock_get(url, *args, **kwargs):
        return MockErrorResponse(500)

    monkeypatch.setattr(requests, "get", mock_get)

    with pytest.raises(requests.HTTPError):
        download_range(
            datetime.datetime(2026, 10, 19, 5),
            datetime.datetime(2026, 10, 19, 5),
            dest_dir=tmp_path,
        )
