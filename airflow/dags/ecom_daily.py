"""ecom_daily: everything for one simulated day, start to finish.

deliver the day's file -> wait for its receipt -> Databricks job (Bronze -> Silver -> quality
gate) -> dbt (snapshot + build) -> Snowflake steps if switched on -> Slack KPI message

The schedule covers the dataset's two months. Runs are one at a time (max_active_runs=1)
because each day builds on the one before it (sessions across midnight, product history).
Replaying history: airflow backfill create --dag-id ecom_daily --from-date 2019-10-01 ...
"""

import os
from datetime import date, datetime, timedelta

from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import AsyncCallback, DeadlineAlert, DeadlineReference, Param, dag, task

from ecom_helpers import ReceiptSensor, notify_failure

MODE = os.getenv("DATA_MODE", "sample")
SNOWFLAKE_ENABLED = os.getenv("SNOWFLAKE_ENABLED", "false").lower() == "true"
DEADLINE_MINUTES = 45

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "on_failure_callback": notify_failure,
}


@dag(
    dag_id="ecom_daily",
    schedule="@daily",
    start_date=datetime(2019, 10, 1),
    end_date=datetime(2019, 11, 30),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ecom", MODE],
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(minutes=DEADLINE_MINUTES),
        callback=AsyncCallback(
            "ecom_helpers.deadline_missed", kwargs={"minutes": DEADLINE_MINUTES}
        ),
    ),
    # Lets me fail a run on purpose to check that retries and Slack alerts work.
    params={"break_delivery": Param(False, type="boolean")},
    doc_md=__doc__,
)
def ecom_daily():
    @task
    def deliver(ds=None, params=None) -> str:
        if params and params.get("break_delivery"):
            raise RuntimeError(f"break_delivery is on, failing the delivery of {ds} on purpose")

        from ecom_lakehouse.common.databricks import client
        from ecom_lakehouse.landing.upload import deliver_day

        return deliver_day(client(), date.fromisoformat(ds), MODE)

    # reschedule mode frees the worker slot between checks
    wait_for_receipt = ReceiptSensor(
        task_id="wait_for_receipt",
        day="{{ ds }}",
        data_mode=MODE,
        mode="reschedule",
        poke_interval=30,
        timeout=30 * 60,
    )

    # Bronze -> Silver -> quality gate. A failed gate fails this task, so nothing after it
    # runs on bad data. One retry only: the gate would fail the same way again.
    pipeline = DatabricksRunNowOperator(
        task_id="bronze_silver_quality",
        job_name="ecom_pipeline",
        polling_period_seconds=15,
        retries=1,
    )

    # dbt runs from its own virtualenv inside the image (see airflow/Dockerfile).
    @task
    def dbt_build(ds=None) -> None:
        import logging

        from ecom_helpers import run_dbt_daily

        run_dbt_daily(ds, logging.getLogger("dbt"))

    snowflake_enabled = ShortCircuitOperator(
        task_id="snowflake_enabled",
        python_callable=lambda: SNOWFLAKE_ENABLED,
        ignore_downstream_trigger_rules=False,  # only skip the Snowflake branch
    )
    snowflake_finance = EmptyOperator(task_id="snowflake_finance")  # filled in Phase 9

    @task(trigger_rule="none_failed")
    def kpi_report(ds=None) -> str:
        from ecom_lakehouse.common.alerts import send_slack
        from ecom_lakehouse.common.databricks import client, warehouse_id
        from ecom_lakehouse.export.kpi_report import fetch, format_message

        w = client()
        kpis = fetch(w, date.fromisoformat(ds), warehouse_id(w))
        if kpis is None:
            raise ValueError(f"No KPI row for {ds} in gold.mart_daily_kpis")
        text = format_message(kpis)
        send_slack(text)
        return text

    delivered = deliver()
    built = dbt_build()
    report = kpi_report()
    delivered >> wait_for_receipt >> pipeline >> built >> snowflake_enabled
    snowflake_enabled >> snowflake_finance >> report
    built >> report


ecom_daily()
