# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: clean events, quarantine and sessions
# MAGIC
# MAGIC Processes every delivery day in Bronze that is not yet in Silver.
# MAGIC
# MAGIC * **Clean:** trim and lower-case text, `unknown` for missing brand or category, DECIMAL price, UTC `event_date`.
# MAGIC * **Quarantine:** price <= 0, missing session or key fields, a bad event type or rescued data go to `silver.events_quarantine` with the reasons.
# MAGIC * **Deduplicate:** `event_id` = sha256 of the source columns, and MERGE on it is insert-only, so reruns add 0 rows.
# MAGIC * **Sessions:** one row per `(user_id, user_session)`. A session touched by a new day is recomputed, so visits that cross midnight are correct.
# MAGIC
# MAGIC The logic lives in `src/ecom_lakehouse/silver/transform.py` (unit-tested locally).

# COMMAND ----------

dbutils.widgets.text("catalog", "ecom")
dbutils.widgets.text("repo_root", "")
dbutils.widgets.text("suffix", "")
dbutils.widgets.text("batch_dates", "")  # optional, comma separated: reprocess these days

catalog = dbutils.widgets.get("catalog")
repo_root = dbutils.widgets.get("repo_root")
suffix = dbutils.widgets.get("suffix").strip()
batch_dates_arg = dbutils.widgets.get("batch_dates").strip()

# COMMAND ----------

import json
import sys
import time
from datetime import date

sys.path.insert(0, f"{repo_root}/src")
from ecom_lakehouse.silver.transform import SilverTables, run_silver

t = SilverTables.for_catalog(catalog, suffix)
dates = [date.fromisoformat(d.strip()) for d in batch_dates_arg.split(",")] if batch_dates_arg else None

start = time.time()
result = run_silver(spark, t, batch_dates=dates)
result["seconds"] = round(time.time() - start, 1)
print(json.dumps(result, indent=2, default=str))

# COMMAND ----------

# MAGIC %md ### Reconciliation: Bronze rows = valid + duplicates + quarantined

# COMMAND ----------

recon = spark.sql(f"""
    SELECT l.batch_date, b.bronze_rows, l.rows_in, l.rows_valid, l.rows_duplicate,
           l.rows_quarantined, l.rows_inserted,
           b.bronze_rows = l.rows_valid + l.rows_duplicate + l.rows_quarantined AS balanced
    FROM {t.batch_log} l
    JOIN (SELECT _batch_date, count(*) AS bronze_rows FROM {t.bronze} GROUP BY 1) b
      ON b._batch_date = l.batch_date
    ORDER BY l.batch_date
""")
display(recon)
result["all_balanced"] = all(r.balanced for r in recon.collect())

# COMMAND ----------

# MAGIC %md ### Table sizes and quarantine reasons

# COMMAND ----------

result["tables"] = {
    name: spark.table(tbl).count()
    for name, tbl in [("events", t.events), ("quarantine", t.quarantine), ("sessions", t.sessions)]
}
reasons = spark.sql(f"""
    SELECT reason, count(*) AS rows
    FROM {t.quarantine} LATERAL VIEW explode(quarantine_reasons) x AS reason
    GROUP BY reason ORDER BY rows DESC
""")
display(reasons)
result["quarantine_reasons"] = {r.reason: r.rows for r in reasons.collect()}

# Throwaway intermediate table, not needed after the run.
spark.sql(f"DROP TABLE IF EXISTS {t.stage}")

# COMMAND ----------

dbutils.notebook.exit(json.dumps(result, default=str))
