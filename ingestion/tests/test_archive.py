import datetime
import gzip
import json

import pytest
import requests

from gh_ingest.archive import build_url, download_hour, iter_events, parse_event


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


# --- Test 4: parse_event (missing field; expected to throw an error) ---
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
