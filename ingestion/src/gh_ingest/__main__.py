import argparse
from collections import Counter
from datetime import date, datetime, time
from pathlib import Path

from gh_ingest.archive import download_hour, iter_events, parse_event


def main() -> None:
    # 1. define the CLI options
    parser = argparse.ArgumentParser(
        description="Download one hour of GH Archive and count events by type"
    )
    parser.add_argument(
        "--date", required=True, type=date.fromisoformat, help="e.g. 2026-10-01"
    )
    parser.add_argument(
        "--hour",
        required=True,
        type=int,
        choices=range(24),
        metavar="HOUR",
        help="0-23",
    )
    parser.add_argument(
        "--dest",
        type=Path,
        default=Path("data"),
        help="download directory (default: data)",
    )
    args = parser.parse_args()

    # 2. combine date + hour into one datetime
    dt = datetime.combine(args.date, time(hour=args.hour))

    # 3. download (or reuse the existing file)
    path = download_hour(dt, args.dest)

    # 4. count each event type
    counts = Counter(parse_event(raw).type for raw in iter_events(path))

    # 5. print from most to least
    for event_type, n in counts.most_common():
        print(f"{event_type:<30} {n:>8,}")


if __name__ == "__main__":
    main()
