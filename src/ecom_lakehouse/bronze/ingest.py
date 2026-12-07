"""Bronze layer: load delivered daily files into Delta incrementally, losing nothing.

- Auto Loader (`cloudFiles`) picks up only files it hasn't seen before. The checkpoint
  remembers processed files, so a rerun loads 0 new rows.
- The schema is enforced. A value that doesn't fit its type (for example price = "abc") becomes
  NULL in its column, and the original text is kept in `_rescued_data`, so nothing is silently lost.
- Every row is tagged with the file it came from, the file's delivery time, the day it belongs
  to and when it was loaded.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

SOURCE_SCHEMA = StructType(
    [
        StructField("event_time", TimestampType()),
        StructField("event_type", StringType()),
        StructField("product_id", LongType()),
        StructField("category_id", LongType()),
        StructField("category_code", StringType()),
        StructField("brand", StringType()),
        StructField("price", DoubleType()),
        StructField("user_id", LongType()),
        StructField("user_session", StringType()),
    ]
)

# Options shared by Auto Loader (Databricks) and the plain CSV reader (local tests).
CSV_OPTIONS = {
    "header": "true",
    "timestampFormat": "yyyy-MM-dd HH:mm:ss z",  # "2019-10-01 00:00:00 UTC"
    "mode": "PERMISSIVE",
}
RESCUED_COLUMN = "_rescued_data"

BRONZE_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    event_time        TIMESTAMP COMMENT 'Event time (UTC)',
    event_type        STRING    COMMENT 'view | cart | purchase',
    product_id        BIGINT,
    category_id       BIGINT,
    category_code     STRING,
    brand             STRING,
    price             DOUBLE,
    user_id           BIGINT,
    user_session      STRING,
    _rescued_data     STRING    COMMENT 'Raw values that did not fit the schema (JSON)',
    _source_file      STRING    COMMENT 'Landing file the row came from',
    _file_modified_at TIMESTAMP COMMENT 'When the file was delivered',
    _batch_date       DATE      COMMENT 'Delivery day, from the dt= folder',
    _ingested_at      TIMESTAMP COMMENT 'When the row was loaded into Bronze'
)
CLUSTER BY (_batch_date)
COMMENT 'Raw REES46 events, loaded incrementally by Auto Loader. Nothing removed.'
"""


def landing_path(catalog: str, mode: str) -> str:
    return f"/Volumes/{catalog}/landing/raw_events/{mode}/"


def checkpoint_path(catalog: str, name: str) -> str:
    return f"/Volumes/{catalog}/ops/checkpoints/{name}"


def add_metadata(df: DataFrame) -> DataFrame:
    """Add lineage columns from the hidden `_metadata` column every file source provides."""
    if "dt" in df.columns:  # folder name read as a column by plain (non Auto Loader) readers
        df = df.drop("dt")
    return (
        df.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn(
            "_batch_date",
            F.to_date(F.regexp_extract(F.col("_metadata.file_path"), r"dt=(\d{4}-\d{2}-\d{2})", 1)),
        )
        .withColumn("_ingested_at", F.current_timestamp())
    )


def read_landing_stream(spark: SparkSession, source: str) -> DataFrame:
    """Auto Loader stream over the landing folder (Databricks only)."""
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.partitionColumns", "")  # we derive _batch_date ourselves
        .option("rescuedDataColumn", RESCUED_COLUMN)
        .option("pathGlobFilter", "*.csv.gz")
    )
    for key, value in CSV_OPTIONS.items():
        reader = reader.option(key, value)
    return reader.schema(SOURCE_SCHEMA).load(source)


def run_bronze(spark: SparkSession, source: str, table: str, checkpoint: str) -> dict:
    """Load every not-yet-seen file under `source` into `table`, then stop."""
    spark.sql(BRONZE_DDL.format(table=table))
    before = spark.table(table).count()

    query = (
        add_metadata(read_landing_stream(spark, source))
        .writeStream.option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .toTable(table)
    )
    query.awaitTermination()

    after = spark.table(table).count()
    return {
        "table": table,
        "rows_before": before,
        "rows_loaded": after - before,
        "rows_after": after,
    }
