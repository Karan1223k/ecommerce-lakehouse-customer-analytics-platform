# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: incremental ingestion with Auto Loader
# MAGIC
# MAGIC Loads every newly delivered daily file from the landing Volume into `ecom.bronze.events`.
# MAGIC
# MAGIC * **Incremental:** the checkpoint remembers processed files, so a rerun loads 0 rows.
# MAGIC * **Schema enforced:** values that don't fit their type go to `_rescued_data`, never dropped.
# MAGIC * **Lineage:** `_source_file`, `_file_modified_at`, `_batch_date`, `_ingested_at`.
# MAGIC
# MAGIC The logic lives in `src/ecom_lakehouse/bronze/ingest.py` (unit-tested locally); this notebook only calls it.

# COMMAND ----------

dbutils.widgets.text("catalog", "ecom")
dbutils.widgets.dropdown("mode", "sample", ["sample", "full"])
dbutils.widgets.text("repo_root", "")

catalog = dbutils.widgets.get("catalog")
mode = dbutils.widgets.get("mode")
repo_root = dbutils.widgets.get("repo_root")

# COMMAND ----------

import json
import sys

sys.path.insert(0, f"{repo_root}/src")
from ecom_lakehouse.bronze.ingest import checkpoint_path, landing_path, run_bronze

result = run_bronze(
    spark,
    source=landing_path(catalog, mode),
    table=f"{catalog}.bronze.events",
    checkpoint=checkpoint_path(catalog, f"bronze_events_{mode}"),
)
result["mode"] = mode
print(json.dumps(result, indent=2))

# COMMAND ----------

# MAGIC %md ### Rows per delivery day

# COMMAND ----------

summary = spark.sql(f"""
    SELECT _batch_date,
           count(*)                                         AS rows,
           count(_rescued_data)                             AS rescued_rows,
           count(DISTINCT _source_file)                     AS files,
           max(_ingested_at)                                AS last_loaded
    FROM {catalog}.bronze.events
    GROUP BY _batch_date ORDER BY _batch_date
""")
display(summary)
result["days"] = [
    {"date": str(r._batch_date), "rows": r.rows, "rescued": r.rescued_rows} for r in summary.collect()
]

# COMMAND ----------

dbutils.notebook.exit(json.dumps(result))
