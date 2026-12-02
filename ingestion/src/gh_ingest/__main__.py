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

    if args.end is None:
        args.end = args.start

    # reuse iter_hours' validation; parser.error exits 2 with the usage, not a traceback
    try:
        iter_hours(args.start, args.end)
    except ValueError as e:
        parser.error(str(e))

    return args


def main() -> None:
    args = parse_args()

    result = download_range(args.start, args.end, args.dest)

    # one pass per file: count the types and write its manifest
    counts = Counter()
    for path in result.downloaded:
        file_counts = Counter(parse_event(raw).type for raw in iter_events(path))
        counts.update(file_counts)
        write_manifest(path, file_counts.total())

    for event_type, n in counts.most_common():
        print(f"{event_type:<30} {n:>8,}")

    # exit non-zero so a scheduler notices the missing hours
    if result.missing:
        hours = ", ".join(f"{dt:%Y-%m-%dT%H}" for dt in result.missing)
        print(f"Missing {len(result.missing)} hour(s) (404): {hours}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
