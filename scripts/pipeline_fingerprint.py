"""Save or compare a fingerprint of what the pipeline built: row counts and totals per table.

Used to check that a replay through Airflow rebuilds exactly what was built by hand.

    uv run python scripts/pipeline_fingerprint.py save before.json
    uv run python scripts/pipeline_fingerprint.py compare before.json
"""

import json
import sys

from ecom_lakehouse.common.databricks import CATALOG, client, run_sql, warehouse_id

C = CATALOG
CHECKS = {
    "bronze rows": f"SELECT count(*) FROM {C}.bronze.events",
    "silver events": f"SELECT count(*) FROM {C}.silver.events",
    "silver distinct event ids": f"SELECT count(DISTINCT event_id) FROM {C}.silver.events",
    "quarantined": f"SELECT count(*) FROM {C}.silver.events_quarantine",
    "sessions": f"SELECT count(*) FROM {C}.silver.sessions",
    "session revenue": f"SELECT cast(sum(revenue) AS string) FROM {C}.silver.sessions",
    "sessions converted": f"SELECT sum(cast(is_converted AS int)) FROM {C}.silver.sessions",
    "batch log days": f"SELECT count(*) FROM {C}.ops.silver_batch_log",
    "fct_events": f"SELECT count(*) FROM {C}.gold.fct_events",
    "fct_orders": f"SELECT count(*) FROM {C}.gold.fct_orders",
    "order revenue": f"SELECT cast(sum(revenue) AS string) FROM {C}.gold.fct_orders",
    "buyers": f"SELECT count(*) FROM {C}.gold.dim_user WHERE is_buyer",
    "users": f"SELECT count(*) FROM {C}.gold.dim_user",
    "product versions": f"SELECT count(*) FROM {C}.gold.dim_product",
    "products": f"SELECT count(DISTINCT product_id) FROM {C}.gold.dim_product",
    "events without product version":
        f"SELECT count(*) FROM {C}.gold.fct_events WHERE product_key IS NULL",
    "kpi days": f"SELECT count(*) FROM {C}.gold.mart_daily_kpis",
    "kpi revenue": f"SELECT cast(sum(revenue) AS string) FROM {C}.gold.mart_daily_kpis",
    "funnel rows": f"SELECT count(*) FROM {C}.gold.mart_funnel",
    "cohort rows": f"SELECT count(*) FROM {C}.gold.mart_cohort_retention",
    "rfm buyers": f"SELECT count(*) FROM {C}.gold.mart_rfm",
    "rfm segments": f"SELECT concat_ws(',', sort_array(collect_list(concat(segment, '=', n)))) "
                    f"FROM (SELECT segment, count(*) n FROM {C}.gold.mart_rfm GROUP BY 1)",
}


def fingerprint() -> dict:
    w = client()
    wid = warehouse_id(w)
    out = {}
    for name, sql in CHECKS.items():
        try:
            out[name] = run_sql(w, sql, wid)[0][0]
        except Exception as e:  # table missing
            out[name] = f"error: {str(e)[:80]}"
    return out


def main() -> int:
    action, path = sys.argv[1], sys.argv[2]
    now = fingerprint()
    if action == "save":
        with open(path, "w") as f:
            json.dump(now, f, indent=2)
        for k, v in now.items():
            print(f"{k:32} {v}")
        return 0
    with open(path) as f:
        before = json.load(f)
    bad = 0
    for k, v in before.items():
        same = now.get(k) == v
        bad += not same
        print(f"{'ok  ' if same else 'DIFF'} {k:32} before={v}  now={now.get(k)}")
    print("all match" if not bad else f"{bad} differences")
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
