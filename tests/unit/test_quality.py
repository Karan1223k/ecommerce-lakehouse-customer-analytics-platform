"""Quality checks, constraints and alerts."""

from datetime import date, datetime, timedelta

import pytest

from ecom_lakehouse.common.alerts import format_dq_message, send_slack
from ecom_lakehouse.quality.checks import (
    CheckResult,
    check_purchases_present,
    check_quarantine_rate,
    check_receipt,
    check_reconciliation,
    check_volume,
    days_to_check,
    run_checks,
    save_results,
    summarize,
)
from ecom_lakehouse.quality.constraints import existing_constraints
from ecom_lakehouse.silver.transform import SilverTables, run_silver

D = date(2019, 10, 20)


def normal_history(end: date, days: int = 10, view=1000, cart=50, purchase=20):
    return {
        end - timedelta(days=i): {"view": view, "cart": cart, "purchase": purchase}
        for i in range(1, days + 1)
    }


def by_name(results):
    return {r.check_name: r for r in results}


# --------------------------------------------------------------------------- receipt / recon


def test_receipt_match_and_mismatch():
    assert check_receipt(D, 100, 100).status == "pass"
    r = check_receipt(D, 95, 100)
    assert r.status == "fail" and "+5 rows" in r.details
    assert check_receipt(D, 100, None).status == "fail"


def test_reconciliation():
    assert check_reconciliation(D, 100, 100, 90, 4, 6).status == "pass"
    assert check_reconciliation(D, 100, 100, 90, 4, 5).status == "fail"
    assert check_reconciliation(D, 101, 100, 90, 4, 6).status == "fail"


@pytest.mark.parametrize(("q", "status"), [(5, "pass"), (30, "warn"), (60, "fail")])
def test_quarantine_rate(q, status):
    assert check_quarantine_rate(D, 1000, q).status == status


# --------------------------------------------------------------------------- volume


def test_volume_needs_seven_days_of_history():
    daily = normal_history(D, days=6)
    daily[D] = {"view": 1000, "cart": 50, "purchase": 20}
    assert {r.status for r in check_volume(D, daily)} == {"skipped"}


def test_volume_normal_day_passes():
    daily = normal_history(D)
    daily[D] = {"view": 1100, "cart": 45, "purchase": 22}
    assert {r.status for r in check_volume(D, daily)} == {"pass"}


def test_purchase_outage_fails_on_a_normal_day():
    daily = normal_history(D)
    daily[D] = {"view": 1000, "cart": 50, "purchase": 0}
    r = by_name(check_volume(D, daily))
    assert r["volume_purchase"].status == "fail"
    assert "-100%" in r["volume_purchase"].details
    assert r["volume_view"].status == "pass"


def test_nov15_outage_is_caught_but_only_warns_because_it_is_known():
    nov15 = date(2019, 11, 15)
    daily = normal_history(nov15)
    daily[nov15] = {"view": 3000, "cart": 300, "purchase": 0}
    r = by_name(check_volume(nov15, daily))
    assert r["volume_purchase"].status == "warn"
    assert "outage" in r["volume_purchase"].details


def test_zero_purchases_fail_even_on_a_sale_day():
    assert check_purchases_present(D, 20).status == "pass"
    assert check_purchases_present(D, 0).status == "fail"
    # Black Friday is a known event, but zero purchases there still has to stop the run
    assert check_purchases_present(date(2019, 11, 29), 0).status == "fail"


def test_reviewed_zero_purchase_day_only_warns():
    r = check_purchases_present(date(2019, 11, 15), 0)
    assert r.status == "warn" and "reviewed" in r.details


def test_cart_jump_only_warns():
    daily = normal_history(D)
    daily[D] = {"view": 1000, "cart": 200, "purchase": 20}
    assert by_name(check_volume(D, daily))["volume_cart"].status == "warn"


def test_known_event_days_are_left_out_of_the_baseline():
    # Nov 18 follows the sale. With sale days in the baseline it would look like a big drop.
    nov18 = date(2019, 11, 18)
    daily = normal_history(date(2019, 11, 14), days=10)
    for d in (date(2019, 11, 14), date(2019, 11, 15), date(2019, 11, 16), date(2019, 11, 17)):
        daily[d] = {"view": 4000, "cart": 400, "purchase": 80}
    daily[nov18] = {"view": 1000, "cart": 50, "purchase": 20}
    assert {r.status for r in check_volume(nov18, daily)} == {"pass"}


def test_threshold_is_configurable():
    daily = normal_history(D)
    daily[D] = {"view": 1350, "cart": 50, "purchase": 20}  # +35% views
    assert by_name(check_volume(D, daily, 0.30))["volume_view"].status == "fail"
    assert by_name(check_volume(D, daily, 0.40))["volume_view"].status == "pass"


def test_summarize():
    rs = [CheckResult(D, "a", "pass", 1, ""), CheckResult(D, "b", "fail", 1, "")]
    assert summarize(rs) == {"pass": 1, "warn": 0, "fail": 1, "skipped": 0}


# --------------------------------------------------------------------------- alerts


def test_slack_message_lists_failures_first():
    rs = [
        CheckResult(D, "volume_cart", "warn", 1, "", "carts up"),
        CheckResult(D, "receipt_rows_match", "fail", 1, "", "-5 rows"),
        CheckResult(D, "event_id_unique", "pass", 0, ""),
    ]
    msg = format_dq_message(rs, "DQ gate failed", run_url="https://x")
    lines = msg.splitlines()
    assert lines[0] == "DQ gate failed"
    assert "receipt_rows_match" in lines[1] and "volume_cart" in lines[2]
    assert "event_id_unique" not in msg
    assert "https://x" in lines[-1]


def test_slack_without_webhook_prints_instead(monkeypatch, capsys):
    monkeypatch.delenv("SLACK_WEBHOOK_URL", raising=False)
    assert send_slack("hello") is False
    assert "hello" in capsys.readouterr().out


def test_slack_posts_json(monkeypatch):
    sent = {}

    class Resp:
        def raise_for_status(self):
            pass

    def fake_post(url, json, timeout):
        sent.update(url=url, json=json)
        return Resp()

    monkeypatch.setattr("ecom_lakehouse.common.alerts.requests.post", fake_post)
    assert send_slack("hi", webhook_url="https://hooks.example/abc") is True
    assert sent == {"url": "https://hooks.example/abc", "json": {"text": "hi"}}


# --------------------------------------------------------------------------- on tables

BRONZE_SCHEMA = (
    "event_time timestamp, event_type string, product_id long, category_id long, "
    "category_code string, brand string, price double, user_id long, user_session string, "
    "_rescued_data string, _source_file string, _file_modified_at timestamp, "
    "_batch_date date, _ingested_at timestamp"
)


@pytest.fixture()
def tables(spark):
    db = "quality_test"
    spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
    spark.sql(f"CREATE DATABASE {db}")
    yield SilverTables(*(f"{db}.{n}" for n in
                         ["bronze", "events", "quarantine", "sessions", "stage", "batch_log"]))
    spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def load_day(spark, t, d: date, n: int = 20):
    ts = datetime(d.year, d.month, d.day, 12)
    rows = [(ts + timedelta(seconds=i), "view" if i % 4 else "purchase", i, 1, "a.b", "x",
             10.0, i, f"s{i}", None, f"dt={d}/f.csv.gz", ts, d, ts) for i in range(n)]
    spark.createDataFrame(rows, BRONZE_SCHEMA).write.format("delta").mode("append").saveAsTable(
        t.bronze)


def test_constraints_reject_bad_rows(spark, tables):
    load_day(spark, tables, D)
    run_silver(spark, tables)
    assert {"price_positive", "event_type_valid"} <= existing_constraints(spark, tables.events)
    with pytest.raises(Exception, match="(?i)constraint"):
        spark.sql(f"""INSERT INTO {tables.events} SELECT event_id || 'x', event_time, event_date,
            event_type, product_id, category_id, category_code, category_main, brand,
            CAST(0 AS DECIMAL(12,2)), user_id, user_session, _batch_date, _source_file,
            _silver_loaded_at FROM {tables.events} LIMIT 1""")
    # Running Silver again doesn't try to add the constraints twice.
    run_silver(spark, tables, batch_dates=[D])


def test_run_checks_end_to_end(spark, tables):
    load_day(spark, tables, D)
    run_silver(spark, tables)
    good = by_name(run_checks(spark, tables, [D], receipts={D: 20}))
    assert good["receipt_rows_match"].status == "pass"
    assert good["silver_reconciles"].status == "pass"
    assert good["event_id_unique"].status == "pass"
    assert good["events_on_delivery_day"].status == "pass"
    assert good["volume_total"].status == "skipped"

    bad = by_name(run_checks(spark, tables, [D], receipts={D: 25}))
    assert bad["receipt_rows_match"].status == "fail"

    save_results(spark, "quality_test.dq_results", "run-1", list(good.values()))
    assert spark.table("quality_test.dq_results").where("run_id = 'run-1'").count() == len(good)


def test_a_failed_day_is_checked_again_on_retry(spark, tables):
    load_day(spark, tables, D)
    run_silver(spark, tables)
    dq = "quality_test.dq_results"
    assert days_to_check(spark, tables.batch_log, dq) == [D]  # no results yet

    save_results(spark, dq, "run-1", run_checks(spark, tables, [D], receipts={D: 99}))  # fails
    assert days_to_check(spark, tables.batch_log, dq) == [D]  # retry must check it again

    save_results(spark, dq, "run-2", run_checks(spark, tables, [D], receipts={D: 20}))  # passes
    assert days_to_check(spark, tables.batch_log, dq) == []
