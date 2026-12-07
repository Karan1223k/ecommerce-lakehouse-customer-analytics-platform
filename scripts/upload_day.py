"""Simulate the store delivering daily files: upload one day (or a range) to Databricks.

Examples:
    uv run python scripts/upload_day.py --date 2019-10-01
    uv run python scripts/upload_day.py --start 2019-10-01 --end 2019-10-07
    uv run python scripts/upload_day.py --date 2019-10-01 --mode full --force
"""

import argparse
import time
from datetime import date, timedelta

from ecom_lakehouse.common.config import DATA_MODE
from ecom_lakehouse.common.databricks import client
from ecom_lakehouse.landing.upload import MODES, deliver_day


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--date", type=date.fromisoformat, help="one day, YYYY-MM-DD")
    g.add_argument("--start", type=date.fromisoformat, help="first day of a range")
    p.add_argument("--end", type=date.fromisoformat, help="last day of a range (inclusive)")
    p.add_argument("--mode", choices=MODES, default=DATA_MODE, help="sample or full data")
    p.add_argument("--force", action="store_true", help="upload even if already delivered")
    args = p.parse_args()

    if args.start and not args.end:
        p.error("--start needs --end")
    first, last = (args.date, args.date) if args.date else (args.start, args.end)

    w = client()
    day = first
    while day <= last:
        t = time.time()
        status = deliver_day(w, day, args.mode, force=args.force)
        print(f"{day}  [{args.mode}]  {status:<8}  {time.time() - t:.1f}s")
        day += timedelta(days=1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
