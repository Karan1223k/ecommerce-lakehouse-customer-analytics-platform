"""Writes what the full run took and what it would have cost on a paid plan.

    uv run python scripts/run_log.py --since 2026-12-15T00:00:00

reports/full_run_log.csv   one row per day: rows, minutes per step (from Airflow)
reports/full_run_cost.csv  compute units per date and product, at Databricks list price
The billing table lags by a few hours, so run it again the day after for the final cost.
"""

import argparse
import csv
import json
import urllib.request
from datetime import UTC, datetime

from ecom_lakehouse.common.config import PROJECT_ROOT
from ecom_lakehouse.common.databricks import CATALOG, client, run_sql, warehouse_id

AIRFLOW = "http://localhost:8080"
STEPS = [
    "deliver", "wait_for_receipt", "bronze_silver_quality", "dbt_build",
    "snowflake_load", "snowflake_dbt", "snowflake_reconcile", "kpi_report",
]

COST_SQL = """
SELECT u.usage_date, u.sku_name, round(sum(u.usage_quantity), 3) AS units,
       round(sum(u.usage_quantity * p.pricing.default), 2) AS list_price_usd
FROM system.billing.usage u
LEFT JOIN system.billing.list_prices p
  ON p.sku_name = u.sku_name AND p.cloud = u.cloud AND p.currency_code = 'USD'
 AND u.usage_start_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
WHERE u.usage_start_time >= TIMESTAMP'{since}'
GROUP BY 1, 2 ORDER BY 1, 2
"""


def airflow_get(path: str, token: str) -> dict:
    req = urllib.request.Request(AIRFLOW + path, headers={"Authorization": f"Bearer {token}"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)


def day_durations(since: datetime) -> dict[str, dict]:
    """day -> minutes per task, for the latest successful run of each day since `since`."""
    with urllib.request.urlopen(f"{AIRFLOW}/auth/token", timeout=30) as r:
        token = json.load(r)["access_token"]
    days, offset = {}, 0
    while True:
        base = "/api/v2/dags/ecom_daily/dagRuns"
        page = airflow_get(f"{base}?limit=100&offset={offset}&state=success", token)
        for run in page["dag_runs"]:
            started = run["start_date"]
            if not run["logical_date"] or datetime.fromisoformat(started) < since:
                continue
            tis = airflow_get(f"{base}/{run['dag_run_id']}/taskInstances", token)
            mins = {t["task_id"]: (t["duration"] or 0) / 60 for t in tis["task_instances"]}
            took = datetime.fromisoformat(run["end_date"]) - datetime.fromisoformat(started)
            days[run["logical_date"][:10]] = {"total": took.total_seconds() / 60, **mins}
        offset += len(page["dag_runs"])
        if not page["dag_runs"] or offset >= page["total_entries"]:
            return days


def write(name: str, header: list[str], rows: list) -> None:
    out = PROJECT_ROOT / "reports" / name
    with out.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    print(f"{len(rows)} rows -> reports/{name}")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--since", type=datetime.fromisoformat, required=True, help="UTC start time")
    since = p.parse_args().since
    w = client()
    wid = warehouse_id(w)

    log = run_sql(
        w,
        "SELECT batch_date, rows_in, rows_valid, rows_duplicate, rows_quarantined "
        f"FROM {CATALOG}.ops.silver_batch_log ORDER BY 1",
        wid,
    )
    days = day_durations(since.astimezone() if since.tzinfo else since.replace(tzinfo=UTC))
    rows = [
        [*r, *(round(days.get(r[0], {}).get(k, 0), 2) for k in ("total", *STEPS))] for r in log
    ]
    write(
        "full_run_log.csv",
        ["day", "rows_in", "rows_valid", "rows_duplicate", "rows_quarantined", "total_min",
         *(f"{s}_min" for s in STEPS)],
        rows,
    )
    cost = run_sql(w, COST_SQL.format(since=since.strftime("%Y-%m-%d %H:%M:%S")), wid)
    write("full_run_cost.csv", ["date", "product", "units", "list_price_usd"], cost)
    print(f"list price so far: ${sum(float(c[3] or 0) for c in cost):.2f}")


if __name__ == "__main__":
    main()
