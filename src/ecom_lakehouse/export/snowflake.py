"""The finance copy in Snowflake: load a day of orders from Databricks and check both sides match.

Per day:
  1. read that day's orders and purchased items from the Gold tables on Databricks (as Arrow,
     so the types survive)
  2. write them to Parquet, PUT them on the internal stage
  3. delete that day in Snowflake and COPY the files in, in one transaction, so a rerun never
     doubles anything
An order can get more items after midnight (even days later), which changes an older order. So
each day also brings along any older order that today's purchases touched, and replaces it.
Reconciliation compares row counts and revenue per day on both sides with zero tolerance.
"""

import os
import tempfile
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import pyarrow.parquet as pq

from ecom_lakehouse.common.databricks import CATALOG

PROJECT_ROOT = Path(__file__).resolve().parents[3]

# Snowflake table -> (Databricks query for one day, date column, Snowflake DDL)
TABLES = {
    "orders": (
        """SELECT order_id, user_id, order_time, order_date, items, distinct_products,
                  revenue, order_number, is_first_order
           FROM {catalog}.gold.fct_orders
           WHERE order_date = DATE'{day}'
              OR order_id IN (SELECT session_key FROM {catalog}.gold.fct_events
                              WHERE event_type = 'purchase' AND event_date = DATE'{day}')""",
        "order_date",
        """CREATE TABLE IF NOT EXISTS raw.orders (
               order_id STRING NOT NULL, user_id BIGINT, order_time TIMESTAMP_NTZ,
               order_date DATE, items BIGINT, distinct_products BIGINT,
               revenue NUMBER(14, 2), order_number BIGINT, is_first_order BOOLEAN,
               _loaded_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP())""",
    ),
    "order_lines": (
        """SELECT event_id, event_time, event_date, session_key AS order_id, user_id,
                  product_id, category_main, brand, price
           FROM {catalog}.gold.fct_events
           WHERE event_type = 'purchase' AND event_date = DATE'{day}'""",
        "event_date",
        """CREATE TABLE IF NOT EXISTS raw.order_lines (
               event_id STRING NOT NULL, event_time TIMESTAMP_NTZ, event_date DATE,
               order_id STRING, user_id BIGINT, product_id BIGINT, category_main STRING,
               brand STRING, price NUMBER(12, 2),
               _loaded_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP())""",
    ),
}

RECON_DDL = """CREATE TABLE IF NOT EXISTS audit.reconciliation (
    checked_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(), day DATE, check_name STRING,
    databricks STRING, snowflake STRING, matches BOOLEAN)"""


def snowflake_conn():
    import snowflake.connector

    key = os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]
    if not os.path.isabs(key):
        key = str(PROJECT_ROOT / key)
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        authenticator="SNOWFLAKE_JWT",
        private_key_file=key,
        role=os.environ.get("SNOWFLAKE_ROLE", "FINANCE_LOADER"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "FINANCE_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "FINANCE"),
        schema="RAW",
        session_parameters={"TIMEZONE": "UTC", "QUERY_TAG": "ecom_finance"},
    )


def databricks_conn():
    from databricks import sql

    return sql.connect(
        server_hostname=os.environ["DATABRICKS_HOST"].replace("https://", "").rstrip("/"),
        http_path=os.environ["DATABRICKS_WAREHOUSE_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
    )


def create_tables(sf) -> None:
    cur = sf.cursor()
    for _, _, ddl in TABLES.values():
        cur.execute(ddl)
    cur.execute(RECON_DDL)


def load_day(day: date, dbx=None, sf=None, log=print) -> dict[str, int]:
    """Copy one day of orders and order lines into Snowflake. Safe to rerun."""
    own_dbx, own_sf = dbx is None, sf is None
    dbx = dbx or databricks_conn()
    sf = sf or snowflake_conn()
    loaded = {}
    try:
        create_tables(sf)
        with tempfile.TemporaryDirectory() as tmp:
            for name, (query, date_col, _) in TABLES.items():
                with dbx.cursor() as cur:
                    cur.execute(query.format(catalog=CATALOG, day=day.isoformat()))
                    table = cur.fetchall_arrow()
                path = Path(tmp) / f"{name}_{day.isoformat()}.parquet"
                pq.write_table(table, path)
                stage_dir = f"@raw.gold_stage/{name}/{day.isoformat()}"
                s = sf.cursor()
                s.execute(f"REMOVE {stage_dir}/")
                s.execute(f"PUT 'file://{path}' {stage_dir}/ AUTO_COMPRESS=FALSE OVERWRITE=TRUE")
                s.execute("BEGIN")
                s.execute(f"DELETE FROM raw.{name} WHERE {date_col} = %s", (day,))
                if table.num_rows:
                    if name == "orders":  # older orders that got more items today
                        s.execute(
                            "DELETE FROM raw.orders WHERE order_id IN (SELECT $1:order_id::string "
                            f"FROM {stage_dir}/ (FILE_FORMAT => 'raw.parquet_ff'))"
                        )
                    s.execute(
                        f"COPY INTO raw.{name} FROM {stage_dir}/ "
                        "FILE_FORMAT = (FORMAT_NAME = raw.parquet_ff) "
                        "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE FORCE = TRUE"
                    )
                    # COPY doesn't apply column defaults, so stamp the load time here
                    s.execute(
                        f"UPDATE raw.{name} SET _loaded_at = CURRENT_TIMESTAMP() "
                        "WHERE _loaded_at IS NULL"
                    )
                s.execute("COMMIT")
                loaded[name] = table.num_rows
                log(f"{day} {name}: {table.num_rows:,} rows loaded")
    finally:
        if own_dbx:
            dbx.close()
        if own_sf:
            sf.close()
    return loaded


# ---- reconciliation -------------------------------------------------------------------------

DBX_RECON = """
SELECT coalesce(o.d, l.d), o.orders, o.revenue, l.lines, l.line_revenue
FROM (SELECT order_date AS d, count(*) AS orders, cast(sum(revenue) AS string) AS revenue
      FROM {catalog}.gold.fct_orders WHERE order_date BETWEEN DATE'{start}' AND DATE'{end}'
      GROUP BY 1) o
FULL JOIN (SELECT event_date AS d, count(*) AS lines, cast(sum(price) AS string) AS line_revenue
      FROM {catalog}.gold.fct_events
      WHERE event_type = 'purchase' AND event_date BETWEEN DATE'{start}' AND DATE'{end}'
      GROUP BY 1) l ON o.d = l.d
"""

SF_RECON = """
SELECT coalesce(o.d, l.d, f.d), o.orders, o.revenue, l.lines, l.line_revenue,
       f.orders, f.revenue
FROM (SELECT order_date AS d, count(*) AS orders, sum(revenue)::string AS revenue
      FROM raw.orders WHERE order_date BETWEEN %(start)s AND %(end)s GROUP BY 1) o
FULL JOIN (SELECT event_date AS d, count(*) AS lines, sum(price)::string AS line_revenue
      FROM raw.order_lines WHERE event_date BETWEEN %(start)s AND %(end)s GROUP BY 1) l
  ON o.d = l.d
FULL JOIN (SELECT order_date AS d, orders, revenue::string AS revenue
      FROM marts.fin_daily_revenue WHERE order_date BETWEEN %(start)s AND %(end)s) f
  ON coalesce(o.d, l.d) = f.d
"""


@dataclass
class ReconRow:
    day: date
    check_name: str
    databricks: str
    snowflake: str

    @property
    def matches(self) -> bool:
        return self.databricks == self.snowflake


def _norm(v) -> str:
    """Numbers come back as different types from each side. Compare them as plain decimals."""
    if v is None:
        return "0"
    s = str(v)
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s or "0"


def compare(dbx_rows: dict, sf_rows: dict, days: list[date]) -> list[ReconRow]:
    """dbx_rows: day -> (orders, revenue, lines, line_revenue)
    sf_rows: day -> (orders, revenue, lines, line_revenue, mart_orders, mart_revenue)"""
    out = []
    for d in days:
        a = dbx_rows.get(d, (0, 0, 0, 0))
        b = sf_rows.get(d, (0, 0, 0, 0, 0, 0))
        pairs = [
            ("orders", a[0], b[0]),
            ("order revenue", a[1], b[1]),
            ("order lines", a[2], b[2]),
            ("line revenue", a[3], b[3]),
            ("mart orders", a[0], b[4]),
            ("mart revenue", a[1], b[5]),
        ]
        out += [ReconRow(d, name, _norm(x), _norm(y)) for name, x, y in pairs]
    return out


def reconcile(start: date, end: date, dbx=None, sf=None) -> list[ReconRow]:
    """Compare Databricks Gold with Snowflake raw and marts for every day in the range,
    save the results to audit.reconciliation and return them."""
    own_dbx, own_sf = dbx is None, sf is None
    dbx = dbx or databricks_conn()
    sf = sf or snowflake_conn()
    try:
        with dbx.cursor() as cur:
            cur.execute(DBX_RECON.format(catalog=CATALOG, start=start, end=end))
            dbx_rows = {_as_date(r[0]): tuple(r[1:]) for r in cur.fetchall()}
        s = sf.cursor()
        s.execute(SF_RECON, {"start": start, "end": end})
        sf_rows = {_as_date(r[0]): tuple(r[1:]) for r in s.fetchall()}
        # every calendar day, so a day with no orders (Nov 15) is still checked as 0 = 0
        days = sorted({start + timedelta(n) for n in range((end - start).days + 1)}
                      | set(dbx_rows) | set(sf_rows))
        rows = compare(dbx_rows, sf_rows, days)
        create_tables(sf)
        s.execute("DELETE FROM audit.reconciliation WHERE day BETWEEN %s AND %s", (start, end))
        s.executemany(
            "INSERT INTO audit.reconciliation (day, check_name, databricks, snowflake, matches) "
            "VALUES (%s, %s, %s, %s, %s)",
            [(r.day, r.check_name, r.databricks, r.snowflake, r.matches) for r in rows],
        )
        return rows
    finally:
        if own_dbx:
            dbx.close()
        if own_sf:
            sf.close()


def _as_date(v) -> date:
    return v if isinstance(v, date) else date.fromisoformat(str(v)[:10])
