"""Wipe everything the pipeline built on Databricks, so a replay starts from nothing.

Drops the Bronze/Silver/Gold tables, quality results, the dbt schemas, the Bronze checkpoint
and the delivered files + receipts for one mode. Local files in data/ are never touched,
and everything removed here gets rebuilt by replaying the days.

    uv run python scripts/reset_env.py --mode sample --yes
"""

import argparse

from ecom_lakehouse.common.databricks import CATALOG, client, run_sql, warehouse_id

TABLES = [
    "bronze.events",
    "silver.events",
    "silver.events_quarantine",
    "silver.sessions",
    "ops.silver_batch_log",
    "ops.silver_stage",
    "quality.dq_results",
]
DBT_SCHEMAS = ["gold", "staging", "snapshots"]


def remove_dir(w, path: str) -> int:
    n = 0
    try:
        entries = list(w.files.list_directory_contents(path))
    except Exception:
        return 0
    for e in entries:
        if e.is_directory:
            n += remove_dir(w, e.path)
        else:
            w.files.delete(e.path)
            n += 1
    w.files.delete_directory(path)
    return n


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=["sample", "full"], required=True)
    p.add_argument("--yes", action="store_true", help="really do it")
    args = p.parse_args()
    if not args.yes:
        print("This deletes the pipeline's tables and delivered files. Add --yes to go ahead.")
        return 1

    w = client()
    wid = warehouse_id(w)
    for t in TABLES:
        run_sql(w, f"DROP TABLE IF EXISTS {CATALOG}.{t}", wid)
        print(f"dropped {CATALOG}.{t}")
    for s in DBT_SCHEMAS:
        run_sql(w, f"DROP SCHEMA IF EXISTS {CATALOG}.{s} CASCADE", wid)
        print(f"dropped schema {CATALOG}.{s}")

    vol = f"/Volumes/{CATALOG}"
    for path in (
        f"{vol}/ops/checkpoints/bronze_events_{args.mode}",
        f"{vol}/landing/raw_events/{args.mode}",
        f"{vol}/landing/control/{args.mode}",
    ):
        print(f"removed {remove_dir(w, path)} files from {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
