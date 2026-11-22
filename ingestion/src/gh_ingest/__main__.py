import argparse
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path

from gh_ingest.archive import (
    download_range,
    iter_events,
    iter_hours,
    parse_event,
    write_manifest,
)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    # argv=None makes argparse read sys.argv; tests pass a list instead
    # 1. define the CLI options
    parser = argparse.ArgumentParser(
        description="Download a range of GH Archive hours and count events by type"
    )
    parser.add_argument(
        "--start",
        required=True,
        type=datetime.fromisoformat,
        help="first hour in UTC, e.g. 2026-10-19T05",
    )
    parser.add_argument(
        "--end",
        type=datetime.fromisoformat,
        default=None,
        help="last hour in UTC, inclusive (default: same as --start)",
    )
    parser.add_argument(
        "--dest",
        type=Path,
        default=Path("data"),
        help="download directory (default: data)",
    )
    args = parser.parse_args(argv)

    # 2. no --end means a single hour
    if args.end is None:
        args.end = args.start

    # 3. reuse iter_hours' checks (start after end, not on the hour). It validates
    # when called, so nothing is iterated here. parser.error prints the usage and
    # exits with code 2, like any other argparse error, instead of a traceback.
    try:
        iter_hours(args.start, args.end)
    except ValueError as e:
        parser.error(str(e))

    return args


def main() -> None:
    args = parse_args()

    # 1. download every hour in the range (or reuse existing files)
    result = download_range(args.start, args.end, args.dest)

    # 2. count each event type across all downloaded files, and write each file's
    #    manifest from the same pass (files that already existed get one too)
    counts = Counter()
    for path in result.downloaded:
        file_counts = Counter(parse_event(raw).type for raw in iter_events(path))
        counts.update(file_counts)
        write_manifest(path, file_counts.total())

    # 3. print from most to least
    for event_type, n in counts.most_common():
        print(f"{event_type:<30} {n:>8,}")

    # 4. report missing hours and exit non-zero so a scheduler notices
    if result.missing:
        hours = ", ".join(f"{dt:%Y-%m-%dT%H}" for dt in result.missing)
        print(f"Missing {len(result.missing)} hour(s) (404): {hours}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
