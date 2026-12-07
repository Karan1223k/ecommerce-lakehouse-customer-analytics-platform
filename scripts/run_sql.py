"""Run a SQL file on the Databricks SQL warehouse, one statement at a time.

Usage: uv run python scripts/run_sql.py databricks/sql/00_setup.sql
"""

import sys
from pathlib import Path

from ecom_lakehouse.common.databricks import client, run_sql, split_sql, warehouse_id


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__)
        return 2
    statements = split_sql(Path(sys.argv[1]).read_text())
    w = client()
    wid = warehouse_id(w)
    for i, stmt in enumerate(statements, 1):
        first_line = stmt.splitlines()[0][:80]
        rows = run_sql(w, stmt, wid)
        print(f"[{i}/{len(statements)}] OK  {first_line}" + (f"  -> {rows}" if rows else ""))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
