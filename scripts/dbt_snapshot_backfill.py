"""Replay the product snapshot one simulated day at a time, so SCD2 history has daily versions.

In production the snapshot runs once a day as part of the pipeline. For the historical data
we replay it: one `dbt snapshot --vars '{as_of: <day>}'` per day, oldest first.

    uv run python scripts/dbt_snapshot_backfill.py --start 2019-10-01 --end 2019-11-30
"""

import argparse
import subprocess
import time
from datetime import date, timedelta

from ecom_lakehouse.common.config import PROJECT_ROOT

DBT_DIR = PROJECT_ROOT / "dbt" / "lakehouse"


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--start", type=date.fromisoformat, required=True)
    p.add_argument("--end", type=date.fromisoformat, required=True)
    p.add_argument("--target", default="dev")
    args = p.parse_args()

    day, total = args.start, time.time()
    while day <= args.end:
        t = time.time()
        cmd = ["dbt", "snapshot", "--profiles-dir", ".", "--target", args.target,
               "--vars", f"{{as_of: '{day}'}}"]
        if args.target != "dev":  # separate artifacts folder, so it can run beside a dev run
            cmd += ["--target-path", f"target_{args.target}"]
        result = subprocess.run(cmd, cwd=DBT_DIR, capture_output=True, text=True)
        if result.returncode != 0:
            print(result.stdout[-3000:])
            print(f"{day} FAILED")
            return 1
        print(f"{day} ok {time.time() - t:.0f}s", flush=True)
        day += timedelta(days=1)
    print(f"done in {(time.time() - total) / 60:.1f} min")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
