"""Pull the gold tables down to Parquet in bi/exports/, for Tableau and the analysis notebooks.

Everything in gold except fct_events (110M rows). The marts already summarise it, and the
notebooks run on a laptop with DuckDB, so they don't need every click.

Usage: uv run --env-file .env python scripts/export_bi.py [--tables dim_user,mart_rfm]
"""

import argparse
import time
from pathlib import Path

import pyarrow.parquet as pq

from ecom_lakehouse.common.databricks import CATALOG
from ecom_lakehouse.export.snowflake import databricks_conn

TABLES = [
    "dim_date", "dim_category", "dim_product", "dim_user", "known_events",
    "fct_orders", "mart_daily_kpis", "mart_funnel", "mart_cohort_retention", "mart_rfm",
]
OUT = Path("bi/exports")
BATCH = 500_000


def export(cur, table: str) -> tuple[int, float]:
    cur.execute(f"SELECT * FROM {CATALOG}.gold.{table}")
    path = OUT / f"{table}.parquet"
    tmp = path.with_suffix(".parquet.tmp")
    rows, writer = 0, None
    try:
        while True:
            batch = cur.fetchmany_arrow(BATCH)
            if batch.num_rows == 0:
                break
            if writer is None:
                writer = pq.ParquetWriter(tmp, batch.schema, compression="zstd")
            writer.write_table(batch)
            rows += batch.num_rows
    finally:
        if writer:
            writer.close()
    tmp.replace(path)  # only swap in a finished file
    return rows, path.stat().st_size / 1e6


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--tables", help="comma separated, default all")
    args = p.parse_args()
    tables = args.tables.split(",") if args.tables else TABLES
    OUT.mkdir(parents=True, exist_ok=True)
    with databricks_conn() as conn, conn.cursor() as cur:
        for t in tables:
            start = time.time()
            rows, mb = export(cur, t)
            print(f"{t:<24}{rows:>12,} rows {mb:>8.1f} MB  {time.time() - start:5.0f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
