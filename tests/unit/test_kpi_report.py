"""The Slack KPI message."""

from datetime import date

from ecom_lakehouse.export.kpi_report import DailyKpis, format_message


def kpis(**over):
    base = dict(
        day=date(2019, 10, 8), day_name="Tuesday", revenue=60000.0, orders=480, sessions=12000,
        buyers=470, aov=125.0, conversion=0.04, is_known_event=False, event_name=None,
        reliable=True, base_revenue=50000.0, base_orders=400.0, base_sessions=12000.0,
    )
    base.update(over)
    return DailyKpis(**base)


def test_normal_day():
    msg = format_message(kpis())
    assert msg.splitlines()[0] == "*Daily numbers for Tue 08 Oct 2019*"
    assert "Revenue $60,000 (+20% vs last week)" in msg
    assert "Orders 480 (+20% vs last week), from 470 buyers" in msg
    assert "Conversion 4.00%" in msg
    assert "warning" not in msg


def test_unreliable_day_is_called_out():
    msg = format_message(kpis(orders=0, revenue=0.0, reliable=False, is_known_event=True,
                              event_name="purchase tracking outage", aov=None, conversion=0.0))
    assert ":warning: Don't trust today's numbers: purchase tracking outage." in msg
    assert "Average order" not in msg


def test_known_event_gets_a_note():
    msg = format_message(kpis(is_known_event=True, event_name="Black Friday"))
    assert msg.endswith("Note: Black Friday.")


def test_no_baseline_yet():
    msg = format_message(kpis(base_revenue=None, base_orders=None, base_sessions=None))
    assert "vs last week" not in msg
