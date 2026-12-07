# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze demo: malformed rows are rescued, not lost
# MAGIC
# MAGIC Delivers a deliberately broken file to a separate demo folder and runs the **same Bronze
# MAGIC ingestion code** on it. Values that don't fit the schema become NULL in their column, and the
# MAGIC original text is kept in `_rescued_data`, so the row survives and can be inspected or repaired.
# MAGIC
# MAGIC Uses its own folder, table and checkpoint, so the real Bronze table is never touched.
# MAGIC Safe to rerun: the demo is reset each time.

# COMMAND ----------

dbutils.widgets.text("catalog", "ecom")
dbutils.widgets.text("repo_root", "")
catalog = dbutils.widgets.get("catalog")
repo_root = dbutils.widgets.get("repo_root")

# COMMAND ----------

import gzip
import json
import os
import sys

sys.path.insert(0, f"{repo_root}/src")
from ecom_lakehouse.bronze.ingest import checkpoint_path, run_bronze

source = f"/Volumes/{catalog}/landing/raw_events/demo_bad/"
table = f"{catalog}.bronze.events_rescue_demo"
checkpoint = checkpoint_path(catalog, "bronze_rescue_demo")

# Reset the demo so it can be rerun
spark.sql(f"DROP TABLE IF EXISTS {table}")
dbutils.fs.rm(checkpoint, True)
dbutils.fs.rm(source, True)

rows = [
    "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session",
    # 1. good row
    "2019-10-01 08:00:00 UTC,view,1004767,2053013555631882655,electronics.smartphone,samsung,254.82,512541013,d1fd5d3e-0a3f-4b1f-8d3a-1f2e3c4d5e6f",
    # 2. price is text
    "2019-10-01 08:00:05 UTC,cart,1004767,2053013555631882655,electronics.smartphone,samsung,two hundred,512541013,d1fd5d3e-0a3f-4b1f-8d3a-1f2e3c4d5e6f",
    # 3. product_id and user_id are not numbers
    "2019-10-01 08:00:09 UTC,view,SKU-1004767,2053013555631882655,,apple,999.99,user_42,a6b7c8d9-0a3f-4b1f-8d3a-1f2e3c4d5e6f",
    # 4. timestamp in the wrong format
    "01/10/2019 08:01,purchase,1004767,2053013555631882655,electronics.smartphone,samsung,254.82,512541013,d1fd5d3e-0a3f-4b1f-8d3a-1f2e3c4d5e6f",
    # 5. an extra, unexpected column
    "2019-10-01 08:02:00 UTC,view,1005115,2053013555631882655,electronics.smartphone,apple,949.0,512541013,d1fd5d3e-0a3f-4b1f-8d3a-1f2e3c4d5e6f,EXTRA",
]
os.makedirs(f"{source}dt=2019-10-01", exist_ok=True)
with gzip.open(f"{source}dt=2019-10-01/events_bad.csv.gz", "wt") as f:
    f.write("\n".join(rows) + "\n")

result = run_bronze(spark, source=source, table=table, checkpoint=checkpoint)
print(json.dumps(result, indent=2))

# COMMAND ----------

demo = spark.sql(f"""
    SELECT event_time, event_type, product_id, price, user_id, _rescued_data
    FROM {table} ORDER BY coalesce(event_time, timestamp'2100-01-01')
""")
display(demo)

# COMMAND ----------

rescued = demo.filter("_rescued_data IS NOT NULL").collect()
result["rows_in_file"] = len(rows) - 1
result["rows_with_rescued_data"] = len(rescued)
result["rescued_examples"] = [r._rescued_data for r in rescued]
dbutils.notebook.exit(json.dumps(result))
