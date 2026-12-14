"""Load a range of days into Snowflake, build the finance models and reconcile every day.

The daily DAG does the same thing one day at a time. This is for catching up history.

    make snowflake-backfill START=2019-10-01 END=2019-11-30
"""

import argparse
import csv
import os
import subprocess
from datetime import date, timedelta
from pathlib import Path

from ecom_lakehouse.export.snowflake import (
    PROJECT_ROOT,
    databricks_conn,
    load_day,
    reconcile,
    snowflake_conn,
)


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--start", type=date.fromisoformat, required=True)
    p.add_argument("--end", type=date.fromisoformat, required=True)
    p.add_argument("--reconcile-only", action="store_true", help="skip loading and dbt")
    p.add_argument("--csv", default="reports/snowflake_reconciliation.csv")
    args = p.parse_args()

    dbx, sf = databricks_conn(), snowflake_conn()
    try:
        d = args.start
        while d <= args.end and not args.reconcile_only:
            load_day(d, dbx, sf)
            d += timedelta(days=1)

        key = PROJECT_ROOT / os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]
        env = {**os.environ, "SNOWFLAKE_PRIVATE_KEY_ABS": str(key)}
        if not args.reconcile_only:
            subprocess.run(["dbt", "build", "--profiles-dir", "."],
                           cwd=PROJECT_ROOT / "dbt/finance", env=env, check=True)

        rows = reconcile(args.start, args.end, dbx, sf)
    finally:
        dbx.close()
        sf.close()

    out = PROJECT_ROOT / args.csv
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["day", "check", "databricks", "snowflake", "matches"])
        w.writerows([r.day, r.check_name, r.databricks, r.snowflake, r.matches] for r in rows)

    bad = [r for r in rows if not r.matches]
    days = len({r.day for r in rows})
    print(f"{len(rows)} checks over {days} days, {len(bad)} mismatches -> {Path(args.csv)}")
    for r in bad[:20]:
        print(f"  {r.day} {r.check_name}: databricks={r.databricks} snowflake={r.snowflake}")
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
