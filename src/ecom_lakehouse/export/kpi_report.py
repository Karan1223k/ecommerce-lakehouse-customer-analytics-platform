"""The daily KPI message posted to Slack at the end of each ecom_daily run."""

from dataclasses import dataclass
from datetime import date

from ecom_lakehouse.common.databricks import CATALOG, run_sql

QUERY = """
WITH d AS (
    SELECT * FROM {catalog}.gold.mart_daily_kpis WHERE date_day = DATE'{day}'
),
base AS (
    SELECT avg(revenue) AS revenue, avg(orders) AS orders, avg(sessions) AS sessions
    FROM {catalog}.gold.mart_daily_kpis
    WHERE date_day BETWEEN DATE'{day}' - INTERVAL 7 DAYS AND DATE'{day}' - INTERVAL 1 DAY
      AND NOT is_known_event
)
SELECT d.date_day, d.day_name, d.revenue, d.orders, d.sessions, d.buyers,
       d.avg_order_value, d.session_conversion_rate, d.is_known_event, d.event_name,
       d.kpis_reliable, base.revenue, base.orders, base.sessions
FROM d CROSS JOIN base
"""


@dataclass
class DailyKpis:
    day: date
    day_name: str
    revenue: float
    orders: int
    sessions: int
    buyers: int
    aov: float | None
    conversion: float | None
    is_known_event: bool
    event_name: str | None
    reliable: bool
    base_revenue: float | None
    base_orders: float | None
    base_sessions: float | None


def _num(v):
    return None if v is None else float(v)


def fetch(w, day: date, warehouse_id: str) -> DailyKpis | None:
    rows = run_sql(w, QUERY.format(catalog=CATALOG, day=day.isoformat()), warehouse_id)
    if not rows:
        return None
    r = rows[0]
    return DailyKpis(
        day=date.fromisoformat(r[0]), day_name=r[1], revenue=float(r[2]), orders=int(r[3]),
        sessions=int(r[4]), buyers=int(r[5]), aov=_num(r[6]), conversion=_num(r[7]),
        is_known_event=r[8] == "true", event_name=r[9], reliable=r[10] == "true",
        base_revenue=_num(r[11]), base_orders=_num(r[12]), base_sessions=_num(r[13]),
    )


def _vs(value: float, base: float | None) -> str:
    if not base:
        return ""
    return f" ({(value - base) / base:+.0%} vs last week)"


def format_message(k: DailyKpis) -> str:
    lines = [f"*Daily numbers for {k.day:%a %d %b %Y}*"]
    lines.append(f"Revenue ${k.revenue:,.0f}{_vs(k.revenue, k.base_revenue)}")
    lines.append(f"Orders {k.orders:,}{_vs(k.orders, k.base_orders)}, from {k.buyers:,} buyers")
    lines.append(f"Visits {k.sessions:,}{_vs(k.sessions, k.base_sessions)}")
    if k.conversion is not None:
        lines.append(f"Conversion {k.conversion:.2%} of visits ended in an order")
    if k.aov is not None:
        lines.append(f"Average order ${k.aov:,.2f}")
    if not k.reliable:
        lines.append(f":warning: Don't trust today's numbers: {k.event_name}.")
    elif k.is_known_event:
        lines.append(f"Note: {k.event_name}.")
    return "\n".join(lines)
