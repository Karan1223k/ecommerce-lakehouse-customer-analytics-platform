"""Pull the gold tables down to Parquet in bi/exports/, for Tableau and the analysis notebooks.

Everything in gold except fct_events (110M rows), plus a few summaries of fct_events that the
marts don't cover (funnel by brand and price band, per-buyer behaviour, hourly counts). The
notebooks run on a laptop with DuckDB, so they get those instead of every click.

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
# A "funnel" here is per session and per thing: did the session view it, cart it, buy it.
FUNNEL = """
    WITH s AS (
        SELECT session_key, {key} AS k,
               max(event_type = 'view') AS v, max(event_type = 'cart') AS c,
               max(event_type = 'purchase') AS p
        FROM {catalog}.gold.fct_events GROUP BY 1, 2
    )
    SELECT k AS {name}, count_if(v) AS sessions_viewed, count_if(c) AS sessions_carted,
           count_if(p) AS sessions_purchased, count_if(c AND NOT p) AS sessions_cart_abandoned,
           count_if(p AND NOT c) AS sessions_bought_without_cart
    FROM s GROUP BY 1
"""
PRICE_BAND = """CASE WHEN price < 10 THEN '01 under $10' WHEN price < 50 THEN '02 $10-50'
    WHEN price < 100 THEN '03 $50-100' WHEN price < 250 THEN '04 $100-250'
    WHEN price < 500 THEN '05 $250-500' WHEN price < 1000 THEN '06 $500-1000'
    ELSE '07 $1000+' END"""
EXTRACTS = {
    "funnel_overall": FUNNEL.format(key="'all'", name="scope", catalog=CATALOG),
    "funnel_by_category": FUNNEL.format(key="category_main", name="category_main",
                                        catalog=CATALOG),
    "funnel_by_brand": FUNNEL.format(key="brand", name="brand", catalog=CATALOG),
    "funnel_by_price_band": FUNNEL.format(key=PRICE_BAND, name="price_band", catalog=CATALOG),
    # behaviour for everyone who bought at least once, for the segmentation
    "buyer_behaviour": f"""
        SELECT user_id,
               count_if(event_type = 'view') AS views,
               count_if(event_type = 'cart') AS carts,
               count_if(event_type = 'purchase') AS purchased_items,
               count(DISTINCT session_key) AS sessions,
               count(DISTINCT event_date) AS active_days,
               count(DISTINCT category_main) AS categories,
               count(DISTINCT brand) AS brands,
               avg(CASE WHEN event_type = 'view' THEN price END) AS avg_viewed_price
        FROM {CATALOG}.gold.fct_events
        WHERE user_id IN (SELECT user_id FROM {CATALOG}.gold.mart_rfm)
        GROUP BY 1""",
    "hourly_events": f"""
        SELECT date_trunc('HOUR', event_time) AS hour, event_type, count(*) AS events
        FROM {CATALOG}.gold.fct_events GROUP BY 1, 2""",
}
OUT = Path("bi/exports")
BATCH = 500_000


def export(cur, table: str) -> tuple[int, float]:
    cur.execute(EXTRACTS.get(table) or f"SELECT * FROM {CATALOG}.gold.{table}")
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
    tables = args.tables.split(",") if args.tables else TABLES + list(EXTRACTS)
    OUT.mkdir(parents=True, exist_ok=True)
    with databricks_conn() as conn, conn.cursor() as cur:
        for t in tables:
            start = time.time()
            rows, mb = export(cur, t)
            print(f"{t:<24}{rows:>12,} rows {mb:>8.1f} MB  {time.time() - start:5.0f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
