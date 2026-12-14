"""Databricks vs Snowflake comparison."""

from datetime import date
from decimal import Decimal

from ecom_lakehouse.export.snowflake import _norm, compare

D1, D2 = date(2019, 10, 1), date(2019, 11, 15)


def test_same_numbers_in_different_types_match():
    # Databricks sends strings like '132968.04', Snowflake sends Decimal('132968.040')
    dbx = {D1: (320, "132968.04", 400, "132968.04")}
    sf = {D1: (320, Decimal("132968.040"), 400, Decimal("132968.04"), 320, Decimal("132968.04"))}
    rows = compare(dbx, sf, [D1])
    assert len(rows) == 6
    assert all(r.matches for r in rows)


def test_one_cent_off_is_a_mismatch():
    dbx = {D1: (320, "132968.04", 400, "132968.04")}
    sf = {D1: (320, "132968.03", 400, "132968.04", 320, "132968.04")}
    bad = [r for r in compare(dbx, sf, [D1]) if not r.matches]
    assert [r.check_name for r in bad] == ["order revenue"]


def test_missing_day_on_one_side_fails():
    dbx = {D1: (320, "132968.04", 400, "132968.04")}
    rows = compare(dbx, {}, [D1])
    assert not any(r.matches for r in rows)


def test_day_with_no_orders_on_either_side_passes():
    rows = compare({}, {}, [D2])
    assert all(r.matches and r.databricks == "0" for r in rows)


def test_norm():
    assert _norm(None) == "0"
    assert _norm("10.50") == "10.5"
    assert _norm(Decimal("10.00")) == "10"
    assert _norm(589) == "589"
