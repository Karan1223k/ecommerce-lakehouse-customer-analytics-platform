"""Silver rules and the full Silver pipeline, run on local Delta tables."""

from datetime import date, datetime
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from ecom_lakehouse.silver.transform import (
    SilverTables,
    build_sessions,
    clean_events,
    run_silver,
    to_silver_events,
)

BRONZE_SCHEMA = (
    "event_time timestamp, event_type string, product_id long, category_id long, "
    "category_code string, brand string, price double, user_id long, user_session string, "
    "_rescued_data string, _source_file string, _file_modified_at timestamp, "
    "_batch_date date, _ingested_at timestamp"
)
D1, D2 = date(2019, 10, 1), date(2019, 10, 2)


def row(t, etype="view", product=1, price=10.0, user=100, session="s1", brand="apple",
        category="electronics.smartphone", rescued=None, batch=D1):
    return (t, etype, product, 55, category, brand, price, user, session, rescued,
            f"dt={batch}/events.csv.gz", t, batch, t)


def bronze(spark, rows):
    return spark.createDataFrame(rows, BRONZE_SCHEMA)


T0 = datetime(2019, 10, 1, 10, 0, 0)


# --------------------------------------------------------------------------- rules


def test_event_id_is_stable_and_ignores_lineage_columns(spark):
    a = row(T0)
    b = row(T0, batch=D2)  # same event, delivered on another day
    df = clean_events(bronze(spark, [a, b]))
    ids = [r.event_id for r in df.collect()]
    assert ids[0] == ids[1] and len(ids[0]) == 64


def test_event_id_is_null_safe(spark):
    # Without null-safe hashing, (brand=NULL, category='x') and (brand='x', category=NULL)
    # would produce the same string and collide.
    a = row(T0, brand=None, category="x")
    b = row(T0, brand="x", category=None)
    ids = {r.event_id for r in clean_events(bronze(spark, [a, b])).collect()}
    assert len(ids) == 2


def test_text_is_trimmed_and_lowercased_before_hashing(spark):
    a = row(T0, brand="Apple ", etype=" VIEW")
    b = row(T0, brand="apple", etype="view")
    df = clean_events(bronze(spark, [a, b]))
    rows = df.collect()
    assert rows[0].brand == "apple" and rows[0].event_type == "view"
    assert rows[0].event_id == rows[1].event_id


@pytest.mark.parametrize(
    ("kwargs", "reason"),
    [
        ({"price": 0.0}, "price_not_positive"),
        ({"price": -5.0}, "price_not_positive"),
        ({"price": None}, "price_not_positive"),
        ({"session": None}, "missing_user_session"),
        ({"session": "  "}, "missing_user_session"),
        ({"user": None}, "missing_user_id"),
        ({"product": None}, "missing_product_id"),
        ({"etype": "refund"}, "bad_event_type"),
        ({"rescued": '{"price":"abc"}'}, "rescued_data"),
    ],
)
def test_quarantine_reasons(spark, kwargs, reason):
    r = clean_events(bronze(spark, [row(T0, **kwargs)])).first()
    assert reason in r.quarantine_reasons


def test_good_row_has_no_quarantine_reasons(spark):
    assert clean_events(bronze(spark, [row(T0)])).first().quarantine_reasons == []


def test_missing_brand_and_category_become_unknown(spark):
    df = to_silver_events(clean_events(bronze(spark, [row(T0, brand=None, category=None)])))
    r = df.first()
    assert (r.brand, r.category_code, r.category_main) == ("unknown", "unknown", "unknown")


def test_category_main_and_decimal_price(spark):
    r = to_silver_events(clean_events(bronze(spark, [row(T0, price=35.79)]))).first()
    assert r.category_main == "electronics"
    assert r.price == Decimal("35.79")


def test_duplicates_are_removed(spark):
    df = to_silver_events(clean_events(bronze(spark, [row(T0), row(T0), row(T0)])))
    assert df.count() == 1


def test_sessions_aggregate(spark):
    rows = [
        row(T0, "view", product=1),
        row(datetime(2019, 10, 1, 10, 5), "cart", product=1),
        row(datetime(2019, 10, 1, 10, 9), "purchase", product=1, price=20.5),
        row(datetime(2019, 10, 1, 10, 9, 30), "purchase", product=2, price=4.5),
    ]
    events = to_silver_events(clean_events(bronze(spark, rows)))
    s = build_sessions(events).first()
    assert (s.n_events, s.n_views, s.n_carts, s.n_purchases, s.n_products) == (4, 1, 1, 2, 2)
    assert s.revenue == Decimal("25.00")
    assert s.duration_seconds == 570
    assert s.is_converted is True


# --------------------------------------------------------------------------- pipeline


@pytest.fixture()
def tables(spark):
    db = "silver_test"
    spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
    spark.sql(f"CREATE DATABASE {db}")
    t = SilverTables(
        bronze=f"{db}.bronze_events", events=f"{db}.events",
        quarantine=f"{db}.events_quarantine", sessions=f"{db}.sessions",
        stage=f"{db}.stage", batch_log=f"{db}.batch_log",
    )
    yield t
    spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def append_bronze(spark, t, rows):
    bronze(spark, rows).write.format("delta").mode("append").saveAsTable(t.bronze)


def test_pipeline_reconciles_and_is_idempotent(spark, tables):
    day1 = [
        row(T0, product=1),
        row(T0, product=1),  # duplicate
        row(datetime(2019, 10, 1, 11), "purchase", product=2, price=99.0),
        row(datetime(2019, 10, 1, 12), product=3, price=0.0),  # quarantined
        row(datetime(2019, 10, 1, 13), product=4, session=None),  # quarantined
    ]
    append_bronze(spark, tables, day1)

    first = run_silver(spark, tables)
    assert first["batches"] == [
        {"date": "2019-10-01", "rows_in": 5, "quarantined": 2, "duplicates": 1, "valid": 2}
    ]
    assert first["events_inserted"] == 2
    assert spark.table(tables.events).count() == 2
    assert spark.table(tables.quarantine).count() == 2

    # Nothing pending: the batch log knows Oct 1 is done.
    assert run_silver(spark, tables)["message"] == "nothing to process"

    # Forced reprocess of the same day: MERGE inserts nothing new.
    again = run_silver(spark, tables, batch_dates=[D1])
    assert again["events_inserted"] == 0
    assert spark.table(tables.events).count() == 2
    assert spark.table(tables.quarantine).count() == 2
    log = spark.table(tables.batch_log).collect()
    assert len(log) == 1 and log[0].rows_inserted == 0


def test_session_crossing_midnight_is_updated_by_next_day(spark, tables):
    late = datetime(2019, 10, 1, 23, 58)
    early = datetime(2019, 10, 2, 0, 3)
    append_bronze(spark, tables, [row(late, "view", batch=D1)])
    run_silver(spark, tables)
    s = spark.table(tables.sessions).first()
    assert s.n_events == 1 and s.is_converted is False

    append_bronze(spark, tables, [row(early, "purchase", price=50.0, batch=D2)])
    out = run_silver(spark, tables)
    assert out["sessions_updated"] == 1 and out["sessions_inserted"] == 0

    sessions = spark.table(tables.sessions).collect()
    assert len(sessions) == 1
    s = sessions[0]
    assert (s.n_events, s.n_purchases, s.is_converted) == (2, 1, True)
    assert s.session_date == D1  # a session belongs to the day it started
    assert s.duration_seconds == 300
    assert s.revenue == Decimal("50.00")


def test_same_session_id_for_two_users_is_two_sessions(spark, tables):
    append_bronze(spark, tables, [row(T0, user=1, session="shared"), row(T0, user=2, session="shared")])
    run_silver(spark, tables)
    assert spark.table(tables.sessions).count() == 2


def test_event_date_is_utc(spark, tables):
    append_bronze(spark, tables, [row(datetime(2019, 10, 1, 23, 30))])
    run_silver(spark, tables)
    assert spark.table(tables.events).select(F.col("event_date")).first()[0] == D1
