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


# --- Test 1: build_url ---
@pytest.mark.parametrize(
    "dt, expected_url",
    [
        # Standard scenario (two-digit hours)
        pytest.param(
            datetime.datetime(2026, 10, 19, 15),
            "https://data.gharchive.org/2026-10-19-15.json.gz",
            id="two-digit-hour",
        ),
        # Most prone to error: no leading zero for hours
        pytest.param(
            datetime.datetime(2026, 10, 19, 5),
            "https://data.gharchive.org/2026-10-19-5.json.gz",
            id="single-digit-hour",
        ),
        # Months and days must include a leading zero
        pytest.param(
            datetime.datetime(2026, 1, 5, 9),
            "https://data.gharchive.org/2026-01-05-9.json.gz",
            id="single-digit-month-day",
        ),
    ],
)
def test_build_url(dt, expected_url):
    # assert that the result is exactly the same
    # as the expected URL you have written out.
    assert build_url(dt) == expected_url


# --- Test 2: iter_events ---
def test_iter_events(tmp_path):
    # 1. Prepare the dummy data to be written (2 event dict)
    mock_events = [{"id": "1", "type": "PushEvent"}, {"id": "2", "type": "WatchEvent"}]

    # 2. Create a dummy .json.gz file path in tmp_path
    fake_gz_path = tmp_path / "fake_archive.json.gz"

    # 3. Open the file using gzip.open in text-write mode
    # then convert the dictionary into a JSON string and write it to the file
    with gzip.open(fake_gz_path, "wt", encoding="utf-8") as f:
        for event in mock_events:
            f.write(json.dumps(event) + "\n")

    # 4. Call iter_events to read this dummy file
    # wrap the generator's result in list()
    results = list(iter_events(fake_gz_path))

    # 5. Verify the results (adding [0] and [1] indices)
    # Check if the number of entries is 2
    assert len(results) == 2
    # The first entry must be correct.
    assert results[0] == {
        "id": "1",
        "type": "PushEvent",
    }
    # The second entry must also be correct.
    assert results[1] == {
        "id": "2",
        "type": "WatchEvent",
    }


# --- Test 3: parse_event (normal case) ---
def test_parse_event_success():
    # 1. Create a dummy raw event dictionary
    raw_event = {
        "id": "123456789",
        "type": "PushEvent",
        "actor": {"login": "octocat"},
        "repo": {"name": "octocat/Hello-World"},
        "created_at": "2026-10-01T05:00:00Z",
    }

    # 2. Call function to convert the raw dictionary into an `Event` dataclass
    event_obj = parse_event(raw_event)

    # 3. Check 3 things

    # Check A: Verify basic field values and the `type` value
    assert event_obj.id == "123456789"
    assert event_obj.type == "PushEvent"
    assert event_obj.actor_login == "octocat"
    assert event_obj.repo_name == "octocat/Hello-World"

    # Check B: created_at is equal to a manually written UTC datetime
    expected_dt = datetime.datetime(2026, 10, 1, 5, 0, 0, tzinfo=datetime.UTC)
    assert event_obj.created_at == expected_dt

    # Check C: created_at.tzinfo is not `None` and is UTC timezone.
    assert event_obj.created_at.tzinfo is not None
    assert event_obj.created_at.tzinfo == datetime.UTC


# --- Test 4a: parse_event (missing field; expected to throw an error) ---
def test_parse_event_missing_field_raises_error():
    # 1. create a piece of raw data that intentionally lacks the 'actor' field
    broken_raw_event = {
        "id": "123456789",
        "type": "PushEvent",
        "repo": {"name": "octocat/Hello-World"},
        "created_at": "2026-10-01T05:00:00Z",
    }

    # 2. Using pytest.raises for assertions:
    # When force the parsing of this malformed data, a `KeyError` must be raised
    with pytest.raises(KeyError):
        parse_event(broken_raw_event)


# --- Test 4b: parse_event (empty repo, as in real ForkEvents) ---
def test_parse_event_empty_repo():
    # Real ForkEvents (e.g. 17627174416 in 2026-10-19-17) have "repo": {}
    raw_event = {
        "id": "17627174416",
        "type": "ForkEvent",
        "actor": {"login": "octocat"},
        "repo": {},
        "created_at": "2026-10-19T17:34:53Z",
    }

    # Parsed instead of raising KeyError, so the file can still be counted
    assert parse_event(raw_event).repo_name is None


# --- Test 5: download_hour ---
# (File already exists → Should return immediately;
# must not access the network under any circumstances)
def test_download_hour_file_already_exists(tmp_path, monkeypatch):
    # 1. Prepare the timestamp (e.g., 2026-10-19 05:00)
    dt = datetime.datetime(2026, 10, 19, 5)

    # 2. Create a dummy file within `tmp_path`
    # Note: Based on the `build_url` rules,
    # the filename for item #5 should be "2026-10-19-5.json.gz"
    existing_file_path = tmp_path / "2026-10-19-5.json.gz"
    original_content = "files already exists!"
    existing_file_path.write_text(original_content, encoding="utf-8")

    # 3. Write an strict mock `get` function.
    # If download_hour call `requests.get`, crash the test immediately
    def mock_strict_get(*args, **kwargs):
        pytest.fail(
            "Error! Test failed: The file already exists, "
            "yet the program still secretly calls "
            "`requests.get` and attempts to access the network!"
        )

    # 4. Use `monkeypatch` to replace the real `requests.get`
    # with our strict mock function
    monkeypatch.setattr(requests, "get", mock_strict_get)

    # 5. Call `download_hour`,
    # passing `tmp_path` as the destination directory (`dest_dir`)
    returned_path = download_hour(dt, dest_dir=tmp_path)

    # 6. Check A: Is the returned path correct?
    # (It must be the path to the existing file.)
    assert returned_path == existing_file_path

    # 7. Check B: Has the file content remained completely untouched?
    # (Confirm that it has not been overwritten or cleared.)
    assert returned_path.read_text(encoding="utf-8") == original_content


# --- Test 6: download_hour ---
# (Download fails midway → must not leave any leftover files behind)
class MockHalfBrokenResponse:
    """Fake `requests.Response` whose connection drops partway through the download."""

    # Context-manager support, so it works with `with requests.get(...) as resp:`
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    # Pretend the request succeeded (status code OK)
    def raise_for_status(self):
        pass

    # Yield one chunk successfully (download_hour writes it to the .part file),
    # then simulate a dropped connection before the second chunk
    def iter_content(self, chunk_size=1024):
        yield b"partial data..."
        raise requests.ConnectionError("Connection dropped mid-download!")


def test_download_hour_cleanup_on_failure(tmp_path, monkeypatch):
    # 1. Prepare the timestamp
    dt = datetime.datetime(2026, 10, 19, 5)

    # 2. Replace the real `requests.get` with one that returns the half-broken response
    def mock_get(*args, **kwargs):
        return MockHalfBrokenResponse()

    monkeypatch.setattr(requests, "get", mock_get)

    # 3. The ConnectionError raised mid-download must propagate to the caller
    with pytest.raises(requests.ConnectionError):
        download_hour(dt, dest_dir=tmp_path)

    # 4. The destination directory must be empty: no .part file and no final file
    remaining_files = list(tmp_path.iterdir())
    assert remaining_files == [], f"Error! Leftover files found: {remaining_files}"


# --- Test 7: download_hour ---
# (Download succeeds → final file exists with full content, no .part left behind)
class MockSuccessResponse:
    """Fake `requests.Response` that streams every chunk without errors."""

    def __init__(self, chunks):
        self.chunks = chunks

    # Context-manager support, so it works with `with requests.get(...) as resp:`
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    # Pretend the request succeeded (status code OK)
    def raise_for_status(self):
        pass

    # Yield every chunk normally, no exception at the end
    def iter_content(self, chunk_size=1024):
        yield from self.chunks


def test_download_hour_success(tmp_path, monkeypatch):
    # 1. Prepare the timestamp
    dt = datetime.datetime(2026, 10, 19, 5)

    # 2. Keep the chunks in a list so we can compare against them later
    chunks = [b"first chunk|", b"second chunk|", b"third chunk"]

    # 3. Replace the real `requests.get` with one that returns the successful response
    def mock_get(*args, **kwargs):
        return MockSuccessResponse(chunks)

    monkeypatch.setattr(requests, "get", mock_get)

    # 4. Call download_hour
    returned_path = download_hour(dt, dest_dir=tmp_path)

    # Check A: the returned path really points to a file
    assert returned_path.exists()

    # Check B: the file content equals all chunks joined together
    assert returned_path.read_bytes() == b"".join(chunks)

    # Check C: no leftover .part file; the only file is the returned one
    assert list(tmp_path.iterdir()) == [returned_path]


# --- Test 8: iter_hours ---
# (end is inclusive; crossing midnight / month / year / leap day is handled by datetime)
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


# --- Test 9: iter_hours (bad input; raised when called, not when iterated) ---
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
        # 05:00 in Tokyo is 20:00 UTC the day before; must not be read as 05 UTC
        pytest.param(
            datetime.datetime(2026, 10, 1, 5, tzinfo=TOKYO),
            datetime.datetime(2026, 10, 1, 5, tzinfo=TOKYO),
            id="both-with-timezone",
        ),
        # mixing aware and naive must give a ValueError, not a TypeError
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


# --- Test 10: download_range ---
# (A 404 hour is skipped and reported; any other HTTP error is raised)
class MockErrorResponse:
    """Fake `requests.Response` for a request that failed with an HTTP status code."""

    def __init__(self, status_code):
        self.status_code = status_code

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    # Like the real one: raise HTTPError with this response attached
    def raise_for_status(self):
        raise requests.HTTPError(f"{self.status_code} error", response=self)


def test_download_range_skips_missing_hour(tmp_path, monkeypatch):
    # 1. Three hours; the middle one doesn't exist on GH Archive yet
    start = datetime.datetime(2026, 10, 19, 22)
    missing_hour = datetime.datetime(2026, 10, 19, 23)
    end = datetime.datetime(2026, 10, 20, 0)

    # 2. 404 for the missing hour's URL, success for every other URL
    def mock_get(url, *args, **kwargs):
        if url == build_url(missing_hour):
            return MockErrorResponse(404)
        return MockSuccessResponse([b"data"])

    monkeypatch.setattr(requests, "get", mock_get)

    result = download_range(start, end, dest_dir=tmp_path)

    # Check A: exactly the 404 hour is reported as missing
    assert result.missing == [missing_hour]

    # Check B: the other two hours were downloaded and really exist
    assert [p.name for p in result.downloaded] == [
        "2026-10-19-22.json.gz",
        "2026-10-20-0.json.gz",
    ]
    assert all(p.exists() for p in result.downloaded)

    # Check C: nothing else in the folder (no .part left by the 404)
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
