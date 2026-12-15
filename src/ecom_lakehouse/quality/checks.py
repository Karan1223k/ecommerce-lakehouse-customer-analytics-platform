"""Data quality checks that run after every Silver load, and the gate that stops a bad run.

Each check returns a CheckResult with a status:
  pass    - fine
  warn    - unusual but explained (a known event, or a metric we know is unreliable)
  fail    - stops the pipeline and sends an alert
  skipped - not enough history yet to judge

Thresholds come from the data, not guesses. Running the volume rule on all 61 real days
(full data and the 2% sample) raises no false failures for views, purchases or total, and
catches the Nov 15 purchase outage (see docs/DECISIONS.md D47-D50).
"""

from collections.abc import Iterable
from dataclasses import asdict, dataclass
from datetime import date, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Days we already know are unusual. The volume check warns instead of failing on these, and they
# are left out of the baseline so they don't distort the days after them.
KNOWN_EVENTS: dict[date, str] = {
    date(2019, 11, 4): "National Unity Day (public holiday in Russia): traffic +32%",
    date(2019, 11, 14): "Mid-November sale starts",
    date(2019, 11, 15): "Mid-November sale; purchase tracking outage (0 purchases logged)",
    date(2019, 11, 16): "Mid-November sale peak",
    date(2019, 11, 17): "Mid-November sale; purchases include the Nov 15 backlog",
    date(2019, 11, 29): "Black Friday",
}

EVENT_TYPES = ("view", "cart", "purchase")
# D19: ±30% on full data. Measured worst normal day: 27% (full), 35% (2% sample: purchase counts
# are small and driven by fewer buyers), so the sample gets 40% (D49).
VOLUME_THRESHOLD = {"full": 0.30, "sample": 0.40}
BASELINE_DAYS = 7
# Carts only warn: cart tracking changes in steps several times (D30), so a jump there says
# more about the tracking than about the business.
WARN_ONLY_METRICS = {"cart"}
# A day with no purchases at all fails, even on a known event day. On a store doing ~20k orders a
# day that's a broken tracker or a half-delivered file, not a quiet day. The only way past it is
# to look into it and add the day here with the reason, so it then warns instead (D86).
REVIEWED_ZERO_PURCHASE_DAYS: dict[date, str] = {
    date(2019, 11, 15): "purchases missing from the source file itself (checked raw CSV), "
                        "can't be recovered",
}
QUARANTINE_WARN, QUARANTINE_FAIL = 0.01, 0.05

DQ_RESULTS_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    run_id      STRING    COMMENT 'One id per gate run',
    run_date    DATE      COMMENT 'Delivery day that was checked',
    check_name  STRING,
    status      STRING    COMMENT 'pass | warn | fail | skipped',
    observed    DOUBLE,
    expected    STRING,
    details     STRING,
    checked_at  TIMESTAMP
)
USING DELTA
CLUSTER BY (run_date)
COMMENT 'Result of every data quality check, one row per check per day per run.'
"""


@dataclass(frozen=True)
class CheckResult:
    run_date: date
    check_name: str
    status: str
    observed: float | None
    expected: str
    details: str = ""


# --------------------------------------------------------------------------- pure checks


def check_receipt(d: date, bronze_rows: int, receipt_rows: int | None) -> CheckResult:
    """Bronze must hold exactly the rows the delivery receipt says were sent."""
    if receipt_rows is None:
        return CheckResult(d, "receipt_rows_match", "fail", bronze_rows, "a receipt",
                           "no delivery receipt found for this day")
    ok = bronze_rows == receipt_rows
    return CheckResult(
        d, "receipt_rows_match", "pass" if ok else "fail", bronze_rows, f"= {receipt_rows}",
        "" if ok else f"{receipt_rows - bronze_rows:+,} rows differ from the receipt",
    )


def check_reconciliation(
    d: date, bronze_rows: int, rows_in: int, valid: int, duplicates: int, quarantined: int
) -> CheckResult:
    """Every Bronze row is accounted for: in = valid + duplicates + quarantined."""
    total = valid + duplicates + quarantined
    ok = bronze_rows == rows_in == total
    return CheckResult(
        d, "silver_reconciles", "pass" if ok else "fail", total, f"= {bronze_rows}",
        "" if ok else f"bronze={bronze_rows} in={rows_in} valid+dup+quarantined={total}",
    )


def check_quarantine_rate(d: date, rows_in: int, quarantined: int) -> CheckResult:
    rate = quarantined / rows_in if rows_in else 0.0
    status = "fail" if rate > QUARANTINE_FAIL else "warn" if rate > QUARANTINE_WARN else "pass"
    return CheckResult(
        d, "quarantine_rate", status, round(rate, 6),
        f"<= {QUARANTINE_WARN:.0%} (fail > {QUARANTINE_FAIL:.0%})",
        f"{quarantined:,} of {rows_in:,} rows quarantined",
    )


def check_zero(d: date, name: str, observed: int, details: str) -> CheckResult:
    return CheckResult(d, name, "pass" if observed == 0 else "fail", observed, "= 0",
                       "" if observed == 0 else details)


def check_purchases_present(d: date, purchases: int) -> CheckResult:
    if purchases > 0:
        return CheckResult(d, "purchases_present", "pass", purchases, "> 0", "")
    reviewed = REVIEWED_ZERO_PURCHASE_DAYS.get(d)
    if reviewed:
        return CheckResult(d, "purchases_present", "warn", 0, "> 0",
                           f"0 purchases, reviewed: {reviewed}")
    return CheckResult(d, "purchases_present", "fail", 0, "> 0",
                       "0 purchases logged. Look into it; if it's real, add the day to "
                       "REVIEWED_ZERO_PURCHASE_DAYS")


def check_volume(
    d: date, daily: dict[date, dict[str, int]], threshold: float = VOLUME_THRESHOLD["full"]
) -> list[CheckResult]:
    """Compare the day's row count (total and per event type) with the trailing baseline.

    The baseline is the average of the previous 7 days that are not known events.
    """
    history = sorted(x for x in daily if x < d and x not in KNOWN_EVENTS)[-BASELINE_DAYS:]
    known = KNOWN_EVENTS.get(d)
    today = daily.get(d, {})
    results = []
    for metric in ("total", *EVENT_TYPES):
        name = f"volume_{metric}"
        observed = sum(today.values()) if metric == "total" else today.get(metric, 0)
        if len(history) < BASELINE_DAYS:
            results.append(CheckResult(d, name, "skipped", observed, "7 days of history",
                                       f"only {len(history)} baseline days"))
            continue
        values = [
            sum(daily[h].values()) if metric == "total" else daily[h].get(metric, 0)
            for h in history
        ]
        baseline = sum(values) / len(values)
        change = (observed - baseline) / baseline if baseline else 0.0
        expected = f"{baseline:,.0f} ± {threshold:.0%}"
        detail = f"{change:+.0%} vs {history[0]}..{history[-1]} average"
        if abs(change) <= threshold:
            status = "pass"
        elif known:
            status, detail = "warn", f"{detail}; known event: {known}"
        elif metric in WARN_ONLY_METRICS:
            status, detail = "warn", f"{detail}; carts only warn (tracking changes, D30)"
        else:
            status = "fail"
        results.append(CheckResult(d, name, status, observed, expected, detail))
    return results


# --------------------------------------------------------------------------- run on tables


def daily_counts(spark: SparkSession, events: str, start: date, end: date) -> dict:
    rows = (
        spark.table(events)
        .where(F.col("event_date").between(start, end))
        .groupBy("event_date", "event_type")
        .count()
        .collect()
    )
    out: dict[date, dict[str, int]] = {}
    for r in rows:
        out.setdefault(r.event_date, {})[r.event_type] = r["count"]
    return out


def run_checks(
    spark: SparkSession,
    tables,  # SilverTables
    dates: Iterable[date],
    receipts: dict[date, int | None],
    volume_threshold: float = VOLUME_THRESHOLD["full"],
) -> list[CheckResult]:
    dates = sorted(dates)
    bronze = {
        r._batch_date: r["count"]
        for r in spark.table(tables.bronze).where(F.col("_batch_date").isin(dates))
        .groupBy("_batch_date").count().collect()
    }
    log = {
        r.batch_date: r
        for r in spark.table(tables.batch_log).where(F.col("batch_date").isin(dates)).collect()
    }
    per_batch = {
        r._batch_date: r
        for r in spark.table(tables.events).where(F.col("_batch_date").isin(dates))
        .groupBy("_batch_date")
        .agg(
            F.count("*").alias("rows"),
            F.countDistinct("event_id").alias("ids"),
            F.sum(F.when(F.col("event_date") != F.col("_batch_date"), 1).otherwise(0))
            .alias("wrong_day"),
        )
        .collect()
    }
    daily = daily_counts(spark, tables.events, dates[0] - timedelta(days=30), dates[-1])

    results: list[CheckResult] = []
    for d in dates:
        b = bronze.get(d, 0)
        results.append(check_receipt(d, b, receipts.get(d)))
        lg = log.get(d)
        if lg is None:
            results.append(CheckResult(d, "silver_reconciles", "fail", None, "a batch log row",
                                       "day was never processed into Silver"))
        else:
            results.append(check_reconciliation(
                d, b, lg.rows_in, lg.rows_valid, lg.rows_duplicate, lg.rows_quarantined))
            results.append(check_quarantine_rate(d, lg.rows_in, lg.rows_quarantined))
        pb = per_batch.get(d)
        dup_ids = (pb.rows - pb.ids) if pb else 0
        wrong_day = (pb.wrong_day or 0) if pb else 0
        results.append(check_zero(d, "event_id_unique", dup_ids, f"{dup_ids:,} repeated event_ids"))
        results.append(check_zero(d, "events_on_delivery_day", wrong_day,
                                  f"{wrong_day:,} events dated outside their delivery day"))
        results.append(check_purchases_present(d, daily.get(d, {}).get("purchase", 0)))
        results.extend(check_volume(d, daily, volume_threshold))
    return results


def save_results(spark: SparkSession, table: str, run_id: str, results: list[CheckResult]) -> None:
    spark.sql(DQ_RESULTS_DDL.format(table=table))
    rows = [{**asdict(r), "run_id": run_id,
             "observed": None if r.observed is None else float(r.observed)} for r in results]
    df = spark.createDataFrame(
        rows,
        "run_date date, check_name string, status string, observed double, expected string, "
        "details string, run_id string",
    ).withColumn("checked_at", F.current_timestamp())
    df.select("run_id", "run_date", "check_name", "status", "observed", "expected", "details",
              "checked_at").write.format("delta").mode("append").saveAsTable(table)


def days_to_check(spark: SparkSession, batch_log: str, dq_table: str) -> list[date]:
    """Processed days that have never passed the gate.

    A day only counts as checked once a run had no failures for it, so a retry after a failed
    gate checks the day again instead of skipping it.
    """
    logged = {r.batch_date for r in spark.table(batch_log).select("batch_date").collect()}
    if not spark.catalog.tableExists(dq_table):
        return sorted(logged)
    passed = {
        r.run_date
        for r in spark.table(dq_table)
        .groupBy("run_id", "run_date")
        .agg(F.sum(F.when(F.col("status") == "fail", 1).otherwise(0)).alias("fails"))
        .where("fails = 0")
        .collect()
    }
    return sorted(logged - passed)


def summarize(results: list[CheckResult]) -> dict:
    counts = {s: 0 for s in ("pass", "warn", "fail", "skipped")}
    for r in results:
        counts[r.status] += 1
    return counts
