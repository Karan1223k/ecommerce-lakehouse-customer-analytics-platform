"""Bits the ecom_daily DAG needs: Slack alerts, the deadline callback and a receipt sensor.

Lives in plugins/ because Airflow puts that folder on the path for every component,
including the triggerer that runs deadline callbacks.
"""

import asyncio
import os
import subprocess

from airflow.sdk import BaseSensorOperator

from ecom_lakehouse.common.alerts import send_slack
from ecom_lakehouse.common.databricks import CATALOG, client, run_sql, warehouse_id

UI = os.getenv("AIRFLOW__API__BASE_URL", "http://localhost:8080")


def run_link(dag_id: str, run_id: str) -> str:
    return f"{UI}/dags/{dag_id}/runs/{run_id}"


def notify_failure(context) -> None:
    """on_failure_callback: post which task broke, for which day, and a link to the run."""
    ti = context["ti"]
    day = context.get("ds") or f"run {ti.run_id}"  # manual runs can have no date
    send_slack(
        f":x: Airflow task `{ti.task_id}` failed for {day} "
        f"(try {ti.try_number}). <{run_link(ti.dag_id, ti.run_id)}|Open the run>"
    )


async def deadline_missed(**kwargs) -> None:
    """Deadline Alert callback (runs in the triggerer): the day is taking too long."""
    context = kwargs.get("context") or {}
    dag_run = context.get("dag_run")
    day = getattr(dag_run, "logical_date", None)
    minutes = kwargs.get("minutes", "?")
    text = (
        f":hourglass: ecom_daily for {day:%Y-%m-%d} has been running for more than "
        f"{minutes} minutes."
        if day
        else f":hourglass: an ecom_daily run passed its {minutes} minute deadline."
    )
    await asyncio.to_thread(send_slack, text)


class ReceiptSensor(BaseSensorOperator):
    """Waits until the day's delivery receipt exists in the control Volume.

    The receipt is written only after the data file is fully uploaded (D33), so once it
    exists the file is safe to load.
    """

    template_fields = ("day", "data_mode")

    def __init__(self, *, day: str, data_mode: str, **kwargs):
        super().__init__(**kwargs)
        self.day = day
        self.data_mode = data_mode

    def poke(self, context) -> bool:
        path = f"/Volumes/{CATALOG}/landing/control/{self.data_mode}/{self.day}.json"
        try:
            client().files.get_metadata(path)
        except Exception:  # not there yet
            self.log.info("No receipt yet at %s", path)
            return False
        self.log.info("Receipt found: %s", path)
        return True


DBT_BIN = "/home/airflow/dbt/bin/dbt"
DBT_DIR = "/opt/project/dbt/lakehouse"
# Artifacts go to /tmp so they don't clash with dbt runs on the host (same project folder).
DBT_PATHS = [
    "--profiles-dir", ".", "--target-path", "/tmp/dbt/target", "--log-path", "/tmp/dbt/logs",
]


def snapshot_is_past(day: str) -> bool:
    """True if the product snapshot already has versions from after `day`.

    Replaying an older day on top of a newer snapshot would record the old prices as fresh
    changes and corrupt the history, so in that case the snapshot is skipped.
    """
    w = client()
    try:
        rows = run_sql(
            w, f"SELECT max(dbt_valid_from) FROM {CATALOG}.snapshots.snap_product", warehouse_id(w)
        )
    except Exception:  # table doesn't exist yet: first run
        return False
    latest = rows[0][0] if rows and rows[0][0] else None
    return latest is not None and latest[:10] > day


def run_dbt_daily(day: str, log) -> None:
    """dbt build for one day: snapshot (unless it's already past this day) and all models."""
    cmd = [DBT_BIN, "build", "--vars", f"{{as_of: '{day}'}}", *DBT_PATHS]
    if snapshot_is_past(day):
        log.info("Snapshot already has later versions than %s, so it is skipped this run", day)
        cmd += ["--exclude", "snap_product"]
    log.info("Running: %s", " ".join(cmd))
    proc = subprocess.run(cmd, cwd=DBT_DIR, capture_output=True, text=True)
    for line in proc.stdout.splitlines():
        log.info(line)
    if proc.returncode != 0:
        raise RuntimeError(f"dbt build failed for {day} (exit {proc.returncode})")


def run_dbt_finance(log) -> None:
    """dbt build for the finance project on Snowflake (small, so it rebuilds everything)."""
    cmd = [
        DBT_BIN, "build", "--profiles-dir", ".",
        "--target-path", "/tmp/dbt_finance/target", "--log-path", "/tmp/dbt_finance/logs",
    ]
    proc = subprocess.run(cmd, cwd="/opt/project/dbt/finance", capture_output=True, text=True)
    for line in proc.stdout.splitlines():
        log.info(line)
    if proc.returncode != 0:
        raise RuntimeError(f"dbt build for finance failed (exit {proc.returncode})")
