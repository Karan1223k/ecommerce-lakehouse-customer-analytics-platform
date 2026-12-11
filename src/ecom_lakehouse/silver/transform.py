"""Silver layer: turn raw Bronze rows into clean, trustworthy, deduplicated events and sessions.

Rules (see docs/DECISIONS.md):
- event_id = sha256 of the 9 source columns (D15). Same event delivered twice = same id.
- Text is trimmed and lower-cased; missing brand / category become 'unknown'; price is DECIMAL.
- A row is quarantined (kept in silver.events_quarantine with the reasons, never deleted) if it has
  rescued data, a missing key field, an unknown event type, a missing session (D17) or a
  price <= 0 or null (D16).
- Exact duplicates are removed, keeping one copy.
- silver.events is written with MERGE on event_id, insert-only, so reprocessing a day never
  creates duplicates.
- silver.sessions has one row per (user_id, user_session) (D26). Sessions touched by a batch are
  recomputed from silver.events, so a visit that crosses midnight is correct after both days
  load (D27).
"""

from dataclasses import dataclass
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from ecom_lakehouse.quality.constraints import (
    EVENTS_CONSTRAINTS,
    SESSIONS_CONSTRAINTS,
    apply_constraints,
)

SOURCE_COLUMNS = [
    "event_time", "event_type", "product_id", "category_id", "category_code",
    "brand", "price", "user_id", "user_session",
]
EVENT_TYPES = ("view", "cart", "purchase")
UNKNOWN = "unknown"


@dataclass(frozen=True)
class SilverTables:
    bronze: str
    events: str
    quarantine: str
    sessions: str
    stage: str
    batch_log: str

    @classmethod
    def for_catalog(cls, catalog: str, suffix: str = "") -> "SilverTables":
        return cls(
            bronze=f"{catalog}.bronze.events{suffix}",
            events=f"{catalog}.silver.events{suffix}",
            quarantine=f"{catalog}.silver.events_quarantine{suffix}",
            sessions=f"{catalog}.silver.sessions{suffix}",
            stage=f"{catalog}.ops.silver_stage{suffix}",
            batch_log=f"{catalog}.ops.silver_batch_log{suffix}",
        )


EVENTS_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    event_id          STRING        NOT NULL COMMENT 'sha256 of the 9 source columns',
    event_time        TIMESTAMP     NOT NULL COMMENT 'Event time (UTC)',
    event_date        DATE          NOT NULL COMMENT 'UTC date of event_time',
    event_type        STRING        NOT NULL COMMENT 'view | cart | purchase',
    product_id        BIGINT        NOT NULL,
    category_id       BIGINT,
    category_code     STRING        NOT NULL COMMENT 'unknown when missing',
    category_main     STRING        NOT NULL COMMENT 'First level of category_code',
    brand             STRING        NOT NULL COMMENT 'unknown when missing',
    price             DECIMAL(12,2) NOT NULL COMMENT 'Always > 0',
    user_id           BIGINT        NOT NULL,
    user_session      STRING        NOT NULL,
    _batch_date       DATE          COMMENT 'Delivery day the row arrived in',
    _source_file      STRING,
    _silver_loaded_at TIMESTAMP
)
USING DELTA
CLUSTER BY (event_date, event_type)
COMMENT 'Clean, deduplicated events. One row per real event.'
"""

QUARANTINE_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    event_id           STRING,
    quarantine_reasons ARRAY<STRING> COMMENT 'Why the row was not trusted',
    event_time         TIMESTAMP,
    event_type         STRING,
    product_id         BIGINT,
    category_id        BIGINT,
    category_code      STRING,
    brand              STRING,
    price              DOUBLE,
    user_id            BIGINT,
    user_session       STRING,
    _rescued_data      STRING,
    _batch_date        DATE,
    _source_file       STRING,
    _quarantined_at    TIMESTAMP
)
USING DELTA
CLUSTER BY (_batch_date)
COMMENT 'Rows that failed a Silver rule. Kept for review, never deleted.'
"""

SESSIONS_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    user_id          BIGINT        NOT NULL,
    user_session     STRING        NOT NULL,
    session_start    TIMESTAMP     NOT NULL,
    session_end      TIMESTAMP     NOT NULL,
    session_date     DATE          NOT NULL COMMENT 'UTC date of session_start',
    duration_seconds BIGINT        NOT NULL,
    n_events         BIGINT        NOT NULL,
    n_views          BIGINT        NOT NULL,
    n_carts          BIGINT        NOT NULL,
    n_purchases      BIGINT        NOT NULL,
    n_products       BIGINT        NOT NULL COMMENT 'Distinct products touched',
    revenue          DECIMAL(14,2) NOT NULL COMMENT 'Sum of purchase prices',
    is_converted     BOOLEAN       NOT NULL COMMENT 'At least one purchase (an order, D14)',
    _updated_at      TIMESTAMP
)
USING DELTA
CLUSTER BY (session_date)
COMMENT 'One row per visit, keyed by (user_id, user_session).'
"""

BATCH_LOG_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    batch_date        DATE NOT NULL,
    rows_in           BIGINT,
    rows_quarantined  BIGINT,
    rows_duplicate    BIGINT,
    rows_valid        BIGINT COMMENT 'rows_in - rows_quarantined - rows_duplicate',
    rows_inserted     BIGINT COMMENT 'New rows MERGEd into silver.events (0 on a rerun)',
    processed_at      TIMESTAMP
)
USING DELTA
COMMENT 'One row per delivery day processed into Silver, for reconciliation.'
"""


# --------------------------------------------------------------------------- cleaning rules


def event_id_col() -> Column:
    """Null-safe, time-zone-independent hash of the 9 source columns."""
    parts = []
    for c in SOURCE_COLUMNS:
        value = F.unix_micros(F.col(c)) if c == "event_time" else F.col(c)
        parts.append(F.coalesce(value.cast("string"), F.lit("\\N")))
    return F.sha2(F.concat_ws("|", *parts), 256)


def _clean_text(c: str) -> Column:
    v = F.lower(F.trim(F.col(c)))
    return F.when(v == "", None).otherwise(v)


def quarantine_reasons_col() -> Column:
    checks = [
        (F.col("_rescued_data").isNotNull(), "rescued_data"),
        (F.col("event_time").isNull(), "missing_event_time"),
        (F.col("product_id").isNull(), "missing_product_id"),
        (F.col("user_id").isNull(), "missing_user_id"),
        (F.col("user_session").isNull(), "missing_user_session"),
        (~F.coalesce(F.col("event_type").isin(*EVENT_TYPES), F.lit(False)), "bad_event_type"),
        (F.coalesce(F.col("price") <= 0, F.lit(True)), "price_not_positive"),
    ]
    flags = [F.when(cond, F.lit(name)) for cond, name in checks]
    return F.filter(F.array(*flags), lambda x: x.isNotNull())


def clean_events(bronze: DataFrame) -> DataFrame:
    """Apply the Silver rules to Bronze rows. Adds event_id and quarantine_reasons."""
    df = bronze
    for c in ("event_type", "category_code", "brand", "user_session"):
        df = df.withColumn(c, _clean_text(c))
    # event_id is computed AFTER trimming, so " Apple" and "apple" count as the same event.
    return (
        df.withColumn("event_id", event_id_col())
        .withColumn("quarantine_reasons", quarantine_reasons_col())
        .withColumn("event_date", F.to_date("event_time"))
    )


def to_silver_events(valid: DataFrame) -> DataFrame:
    """Shape valid (non-quarantined) rows to the silver.events schema, one row per event_id."""
    return (
        valid.dropDuplicates(["event_id"])
        .select(
            "event_id",
            "event_time",
            "event_date",
            "event_type",
            "product_id",
            "category_id",
            F.coalesce("category_code", F.lit(UNKNOWN)).alias("category_code"),
            F.coalesce(F.split("category_code", r"\.")[0], F.lit(UNKNOWN)).alias("category_main"),
            F.coalesce("brand", F.lit(UNKNOWN)).alias("brand"),
            F.col("price").cast("decimal(12,2)").alias("price"),
            "user_id",
            "user_session",
            "_batch_date",
            "_source_file",
            F.current_timestamp().alias("_silver_loaded_at"),
        )
    )


def to_quarantine(bad: DataFrame) -> DataFrame:
    return bad.dropDuplicates(["event_id"]).select(
        "event_id", "quarantine_reasons", *SOURCE_COLUMNS, "_rescued_data", "_batch_date",
        "_source_file", F.current_timestamp().alias("_quarantined_at"),
    )


def build_sessions(events: DataFrame) -> DataFrame:
    """Aggregate events to one row per (user_id, user_session)."""
    is_type = lambda t: F.when(F.col("event_type") == t, 1).otherwise(0)  # noqa: E731
    return (
        events.groupBy("user_id", "user_session")
        .agg(
            F.min("event_time").alias("session_start"),
            F.max("event_time").alias("session_end"),
            F.count("*").alias("n_events"),
            F.sum(is_type("view")).alias("n_views"),
            F.sum(is_type("cart")).alias("n_carts"),
            F.sum(is_type("purchase")).alias("n_purchases"),
            F.countDistinct("product_id").alias("n_products"),
            F.coalesce(
                F.sum(F.when(F.col("event_type") == "purchase", F.col("price"))),
                F.lit(0),
            ).cast("decimal(14,2)").alias("revenue"),
        )
        .withColumn("session_date", F.to_date("session_start"))
        .withColumn(
            "duration_seconds",
            F.unix_timestamp("session_end") - F.unix_timestamp("session_start"),
        )
        .withColumn("is_converted", F.col("n_purchases") > 0)
        .withColumn("_updated_at", F.current_timestamp())
    )


# --------------------------------------------------------------------------- pipeline


def create_tables(spark: SparkSession, t: SilverTables) -> None:
    spark.sql(EVENTS_DDL.format(table=t.events))
    spark.sql(QUARANTINE_DDL.format(table=t.quarantine))
    spark.sql(SESSIONS_DDL.format(table=t.sessions))
    spark.sql(BATCH_LOG_DDL.format(table=t.batch_log))
    apply_constraints(spark, t.events, EVENTS_CONSTRAINTS)
    apply_constraints(spark, t.sessions, SESSIONS_CONSTRAINTS)


def pending_batches(spark: SparkSession, t: SilverTables) -> list[date]:
    """Delivery days in Bronze that have not been processed into Silver yet."""
    bronze = spark.table(t.bronze).select("_batch_date").distinct()
    done = spark.table(t.batch_log).select(F.col("batch_date").alias("_batch_date"))
    rows = bronze.join(done, "_batch_date", "left_anti").orderBy("_batch_date").collect()
    return [r._batch_date for r in rows if r._batch_date is not None]


def _merge_insert_only(spark: SparkSession, source: DataFrame, target: str, on: str) -> int:
    view = f"src_{abs(hash(target))}"
    source.createOrReplaceTempView(view)
    cols = ", ".join(source.columns)
    out = spark.sql(f"""
        MERGE INTO {target} t USING {view} s ON {on}
        WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({", ".join("s." + c for c in source.columns)})
    """).collect()
    return int(out[0]["num_inserted_rows"]) if out else 0


def _merge_upsert(spark: SparkSession, source: DataFrame, target: str, keys: list[str]) -> dict:
    view = f"src_{abs(hash(target))}"
    source.createOrReplaceTempView(view)
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    out = spark.sql(f"""
        MERGE INTO {target} t USING {view} s ON {on}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    r = out[0] if out else None
    return {
        "updated": int(r["num_updated_rows"]) if r else 0,
        "inserted": int(r["num_inserted_rows"]) if r else 0,
    }


def run_silver(
    spark: SparkSession, t: SilverTables, batch_dates: list[date] | None = None
) -> dict:
    """Process delivery days from Bronze into Silver.

    batch_dates=None processes every day not yet in the batch log. Passing dates explicitly
    reprocesses them; MERGE makes that safe (0 new rows if nothing changed).
    """
    spark.conf.set("spark.sql.session.timeZone", "UTC")  # event_date is a UTC date
    create_tables(spark, t)

    dates = batch_dates if batch_dates is not None else pending_batches(spark, t)
    if not dates:
        return {"batches": [], "message": "nothing to process"}

    # 1. Clean once and materialise to a stage table. Serverless compute can't cache, so every
    #    later step reads this table instead of re-reading and re-cleaning Bronze.
    bronze = spark.table(t.bronze).where(F.col("_batch_date").isin(dates))
    clean_events(bronze).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        t.stage
    )
    stage = spark.table(t.stage)
    valid = stage.where(F.size("quarantine_reasons") == 0)
    bad = stage.where(F.size("quarantine_reasons") > 0)

    # 2. Reconciliation counts per delivery day: in = quarantined + duplicate + valid.
    counts = {
        r._batch_date: r
        for r in stage.groupBy("_batch_date")
        .agg(
            F.count("*").alias("rows_in"),
            F.sum(F.when(F.size("quarantine_reasons") > 0, 1).otherwise(0)).alias("quarantined"),
            F.countDistinct(
                F.when(F.size("quarantine_reasons") == 0, F.col("event_id"))
            ).alias("valid"),
        )
        .collect()
    }

    # 3. MERGE: insert only events we have never seen. event_date in the join lets Delta skip
    #    files thanks to liquid clustering.
    silver_events = to_silver_events(valid)
    inserted = _merge_insert_only(
        spark, silver_events, t.events,
        on="t.event_date = s.event_date AND t.event_id = s.event_id",
    )
    quarantined_new = _merge_insert_only(
        spark, to_quarantine(bad), t.quarantine, on="t.event_id = s.event_id"
    )

    # 4. Sessions: recompute every session this batch touched from ALL of silver.events, so a
    #    session that started yesterday and continued today ends up with the right totals.
    touched = valid.select("user_id", "user_session").distinct()
    affected = spark.table(t.events).join(touched, ["user_id", "user_session"], "left_semi")
    sessions = _merge_upsert(
        spark, build_sessions(affected), t.sessions, keys=["user_id", "user_session"]
    )

    # 5. Batch log. MERGE so reprocessing a day replaces its log row.
    log_rows = []
    for d in dates:
        c = counts.get(d)
        rows_in = c.rows_in if c else 0
        q = c.quarantined if c else 0
        v = c.valid if c else 0
        log_rows.append((d, rows_in, q, rows_in - q - v, v))
    log_df = spark.createDataFrame(
        log_rows, "batch_date date, rows_in long, rows_quarantined long, rows_duplicate long, "
        "rows_valid long",
    ).withColumn("rows_inserted", F.lit(None).cast("long")).withColumn(
        "processed_at", F.current_timestamp()
    )
    if len(dates) == 1:  # per-day insert count is only exact for a single-day run
        log_df = log_df.withColumn("rows_inserted", F.lit(inserted).cast("long"))
    _merge_upsert(spark, log_df, t.batch_log, keys=["batch_date"])

    return {
        "batches": [
            {"date": str(d), "rows_in": n, "quarantined": q, "duplicates": dup, "valid": v}
            for d, n, q, dup, v in log_rows
        ],
        "events_inserted": inserted,
        "quarantine_inserted": quarantined_new,
        "sessions_inserted": sessions["inserted"],
        "sessions_updated": sessions["updated"],
    }
