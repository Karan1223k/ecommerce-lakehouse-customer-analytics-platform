# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Bad day demo: build a broken delivery to prove the gate stops it
# MAGIC
# MAGIC Builds separate `_dqdemo` tables (the real tables are never touched):
# MAGIC * **Oct 1 – 21:** real sample data, the normal history
# MAGIC * **Oct 22:** a deliberately broken day
# MAGIC   * 80% of purchases are missing (a broken checkout tracker)
# MAGIC   * 8% of views have a price of 0 (a bad price feed)
# MAGIC   * so fewer rows arrive than the delivery receipt promised
# MAGIC
# MAGIC The next task in the job (`05_quality_gate`) must FAIL on Oct 22 and send a Slack alert.

# COMMAND ----------

dbutils.widgets.text("catalog", "ecom")
dbutils.widgets.text("repo_root", "")
catalog = dbutils.widgets.get("catalog")
repo_root = dbutils.widgets.get("repo_root")

import json
import os
import shutil
import sys

sys.path.insert(0, f"{repo_root}/src")
from ecom_lakehouse.silver.transform import SilverTables, run_silver

SUFFIX, BAD_DAY = "_dqdemo", "2019-10-22"
t = SilverTables.for_catalog(catalog, SUFFIX)

# COMMAND ----------

# Start clean.
for tbl in [t.bronze, t.events, t.quarantine, t.sessions, t.stage, t.batch_log,
            f"{catalog}.quality.dq_results{SUFFIX}"]:
    spark.sql(f"DROP TABLE IF EXISTS {tbl}")

# Normal history: Oct 1 - 21.
spark.sql(f"""
    CREATE TABLE {t.bronze} AS
    SELECT * FROM {catalog}.bronze.events
    WHERE _batch_date BETWEEN '2019-10-01' AND '2019-10-21'
""")

# The bad day.
spark.sql(f"""
    INSERT INTO {t.bronze}
    SELECT event_time, event_type, product_id, category_id, category_code, brand,
           CASE WHEN event_type = 'view' AND abs(hash(user_session, event_time)) % 100 < 8
                THEN 0.0 ELSE price END AS price,
           user_id, user_session, _rescued_data, _source_file, _file_modified_at,
           _batch_date, _ingested_at
    FROM {catalog}.bronze.events
    WHERE _batch_date = '{BAD_DAY}'
      AND NOT (event_type = 'purchase' AND abs(hash(user_session, event_time)) % 10 < 8)
""")

# Receipts: what the store says it sent (the real counts, including the rows that went missing).
src_dir = f"/Volumes/{catalog}/landing/control/sample"
dst_dir = f"/Volumes/{catalog}/landing/control/dqdemo"
os.makedirs(dst_dir, exist_ok=True)
for day in range(1, 23):
    name = f"2019-10-{day:02d}.json"
    shutil.copyfile(f"{src_dir}/{name}", f"{dst_dir}/{name}")

silver = run_silver(spark, t)
bad = next(b for b in silver["batches"] if b["date"] == BAD_DAY)
with open(f"{dst_dir}/{BAD_DAY}.json") as f:
    promised = json.load(f)["rows"]

result = {"bad_day": BAD_DAY, "rows_promised": promised, "rows_arrived": bad["rows_in"],
          "quarantined": bad["quarantined"], "days_in_silver": len(silver["batches"])}
print(json.dumps(result, indent=2))
dbutils.notebook.exit(json.dumps(result))
