# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Data quality gate
# MAGIC
# MAGIC Runs after Silver. For every newly processed delivery day it checks:
# MAGIC
# MAGIC | Check | Rule | On failure |
# MAGIC |---|---|---|
# MAGIC | `receipt_rows_match` | Bronze rows = rows in the delivery receipt | fail |
# MAGIC | `silver_reconciles` | in = valid + duplicates + quarantined | fail |
# MAGIC | `quarantine_rate` | <= 1% (warn), > 5% fails | warn / fail |
# MAGIC | `event_id_unique` | no repeated `event_id` | fail |
# MAGIC | `events_on_delivery_day` | every event is dated on its delivery day | fail |
# MAGIC | `purchases_present` | at least one purchase, even on a sale day | fail (only reviewed days like Nov 15 warn) |
# MAGIC | `volume_total/view/purchase/cart` | within ±30% (full) / ±40% (sample) of the previous 7 normal days | fail (known events and carts only warn) |
# MAGIC
# MAGIC Results go to `quality.dq_results`. Any **fail** sends a Slack alert and stops the job.

# COMMAND ----------

dbutils.widgets.text("catalog", "ecom")
dbutils.widgets.text("repo_root", "")
dbutils.widgets.text("suffix", "")
dbutils.widgets.text("mode", "sample")  # which receipts folder to compare against
dbutils.widgets.text("batch_dates", "")  # optional, comma separated; default = days not yet checked
dbutils.widgets.text("run_id", "")

catalog = dbutils.widgets.get("catalog")
repo_root = dbutils.widgets.get("repo_root")
suffix = dbutils.widgets.get("suffix").strip()
mode = dbutils.widgets.get("mode").strip()
batch_dates_arg = dbutils.widgets.get("batch_dates").strip()
run_id = dbutils.widgets.get("run_id").strip()

# COMMAND ----------

import json
import os
import sys
import uuid
from datetime import date

sys.path.insert(0, f"{repo_root}/src")
from ecom_lakehouse.common.alerts import format_dq_message, send_slack
from ecom_lakehouse.quality.checks import (
    VOLUME_THRESHOLD,
    days_to_check,
    run_checks,
    save_results,
    summarize,
)
from ecom_lakehouse.silver.transform import SilverTables

t = SilverTables.for_catalog(catalog, suffix)
dq_table = f"{catalog}.quality.dq_results{suffix}"
run_id = run_id or str(uuid.uuid4())

if batch_dates_arg:
    dates = [date.fromisoformat(d.strip()) for d in batch_dates_arg.split(",")]
else:
    dates = days_to_check(spark, t.batch_log, dq_table)  # never-passed days, so retries recheck
threshold = VOLUME_THRESHOLD.get(mode, VOLUME_THRESHOLD["full"])


def read_receipt(d: date) -> int | None:
    path = f"/Volumes/{catalog}/landing/control/{mode}/{d.isoformat()}.json"
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return int(json.load(f)["rows"])


print(f"run {run_id}: checking {len(dates)} day(s), volume threshold ±{threshold:.0%}")

# COMMAND ----------

if dates:
    results = run_checks(spark, t, dates, receipts={d: read_receipt(d) for d in dates},
                         volume_threshold=threshold)
    save_results(spark, dq_table, run_id, results)
else:
    results = []
summary = summarize(results)
print(summary)

display(spark.sql(f"""
    SELECT run_date, check_name, status, observed, expected, details
    FROM {dq_table} WHERE run_id = '{run_id}' AND status IN ('fail', 'warn')
    ORDER BY status, run_date, check_name
""") if dates else spark.createDataFrame([], "x string"))

# COMMAND ----------

# MAGIC %md ### Alert and gate

# COMMAND ----------

try:
    webhook = dbutils.secrets.get("ecom", "slack_webhook_url")
except Exception:
    webhook = None  # Slack not set up: the message is printed instead

days = f"{dates[0]}..{dates[-1]}" if len(dates) > 1 else (str(dates[0]) if dates else "-")
label = f"{catalog}{suffix} · {days}"
result = {"run_id": run_id, "days_checked": len(dates), "summary": summary,
          "failed": [f"{r.run_date} {r.check_name}" for r in results if r.status == "fail"]}

if summary["fail"]:
    msg = format_dq_message(
        results, f":rotating_light: *Data quality gate FAILED* ({label}). The pipeline stopped.")
    result["slack_sent"] = send_slack(msg, webhook)
    raise Exception(f"Quality gate failed: {json.dumps(result)}")

if summary["warn"]:
    msg = format_dq_message(
        results, f":large_yellow_circle: *Data quality: passed with warnings* ({label})")
    result["slack_sent"] = send_slack(msg, webhook)

dbutils.notebook.exit(json.dumps(result))
