"""Export a small, real slice of Silver as Parquet fixtures for offline dbt runs (DuckDB, CI).

Every 20th sampled user (user_id % 20 = 0) with their full history, so sessions, orders and
cohorts stay complete. About 0.1% of the full data. No secrets end up in the files.

    uv run python scripts/export_ci_fixtures.py
"""

import os

import pyarrow.parquet as pq
from databricks import sql

from ecom_lakehouse.common.config import PROJECT_ROOT, require
from ecom_lakehouse.common.databricks import CATALOG

OUT = PROJECT_ROOT / "tests" / "fixtures"
QUERIES = {
    "silver_events": f"SELECT * FROM {CATALOG}.silver.events WHERE user_id % 20 = 0",
    "silver_sessions": f"SELECT * FROM {CATALOG}.silver.sessions WHERE user_id % 20 = 0",
}


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    with sql.connect(
        server_hostname=require("DATABRICKS_HOST").replace("https://", ""),
        http_path=require("DATABRICKS_WAREHOUSE_HTTP_PATH"),
        access_token=require("DATABRICKS_TOKEN"),
    ) as conn, conn.cursor() as cur:
        for name, query in QUERIES.items():
            cur.execute(query)
            table = cur.fetchall_arrow()
            path = OUT / f"{name}.parquet"
            pq.write_table(table, path, compression="zstd")
            print(f"{name}: {table.num_rows:,} rows -> {path.relative_to(PROJECT_ROOT)} "
                  f"({os.path.getsize(path) / 1e6:.1f} MB)")


if __name__ == "__main__":
    main()
