# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Delta time travel: undo a bad load
# MAGIC
# MAGIC Delta keeps every version of a table. This demo:
# MAGIC 1. copies `silver.events` into a demo table (version 0)
# MAGIC 2. simulates a bad load: a bug multiplies purchase prices by 100 (version 1) and another deletes rows (version 2)
# MAGIC 3. reads the table **as it was** at version 0, to find what changed
# MAGIC 4. `RESTORE`s version 0 and checks that revenue and row counts match the original exactly
# MAGIC
# MAGIC It works on a copy, so the real `silver.events` is never touched.

# COMMAND ----------

dbutils.widgets.text("catalog", "ecom")
catalog = dbutils.widgets.get("catalog")
demo = f"{catalog}.silver.events_time_travel_demo"

import json


def stats(sql_from: str) -> dict:
    r = spark.sql(f"""
        SELECT count(*) AS rows,
               CAST(sum(CASE WHEN event_type = 'purchase' THEN price END) AS DOUBLE) AS revenue
        FROM {sql_from}
    """).first()
    return {"rows": r.rows, "revenue": round(r.revenue or 0, 2)}

# COMMAND ----------

# MAGIC %md ### 1. Start from a copy of silver.events (version 0)

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {demo}")
spark.sql(f"CREATE TABLE {demo} AS SELECT * FROM {catalog}.silver.events")
original = stats(demo)
print("original", original)

# COMMAND ----------

# MAGIC %md ### 2. A bad load: two buggy writes

# COMMAND ----------

spark.sql(f"UPDATE {demo} SET price = price * 100 WHERE event_type = 'purchase'")
spark.sql(f"DELETE FROM {demo} WHERE brand = 'unknown'")
broken = stats(demo)
print("after bad load", broken)

display(spark.sql(f"DESCRIBE HISTORY {demo}").select("version", "timestamp", "operation", "operationMetrics"))

# COMMAND ----------

# MAGIC %md ### 3. Look back: what did the table look like before?

# COMMAND ----------

v0 = stats(f"{demo} VERSION AS OF 0")
print("version 0", v0)

# Which rows did the DELETE remove? Compare the current table with version 0.
missing = spark.sql(f"""
    SELECT count(*) FROM (
        SELECT event_id FROM {demo} VERSION AS OF 0
        EXCEPT
        SELECT event_id FROM {demo}
    )
""").first()[0]
print("rows missing compared with version 0:", missing)

# COMMAND ----------

# MAGIC %md ### 4. Undo: RESTORE to version 0

# COMMAND ----------

spark.sql(f"RESTORE TABLE {demo} TO VERSION AS OF 0")
restored = stats(demo)
print("restored", restored)
assert restored == original, "restore did not bring back the original data"

history = [
    {"version": r.version, "operation": r.operation}
    for r in spark.sql(f"DESCRIBE HISTORY {demo}").orderBy("version").collect()
]
display(spark.sql(f"DESCRIBE HISTORY {demo}").select("version", "timestamp", "operation"))

# COMMAND ----------

result = {
    "original": original,
    "after_bad_load": broken,
    "version_0": v0,
    "rows_missing_vs_v0": missing,
    "restored": restored,
    "restore_matches_original": restored == original,
    "history": history,
}
spark.sql(f"DROP TABLE IF EXISTS {demo}")
dbutils.notebook.exit(json.dumps(result))
