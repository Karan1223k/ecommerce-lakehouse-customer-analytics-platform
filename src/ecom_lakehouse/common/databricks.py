"""Databricks connection helpers."""

import os
import re

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

from ecom_lakehouse.common.config import require

CATALOG = os.getenv("ECOM_CATALOG", "ecom")


def client() -> WorkspaceClient:
    return WorkspaceClient(host=require("DATABRICKS_HOST"), token=require("DATABRICKS_TOKEN"))


def warehouse_id(w: WorkspaceClient) -> str:
    """Use DATABRICKS_WAREHOUSE_ID if set, otherwise the workspace's only warehouse."""
    if wid := os.getenv("DATABRICKS_WAREHOUSE_ID"):
        return wid
    warehouses = list(w.warehouses.list())
    if not warehouses:
        raise RuntimeError("No SQL warehouse found in the workspace.")
    return warehouses[0].id


def split_sql(text: str) -> list[str]:
    """Split a SQL file into statements, dropping comment-only lines."""
    no_comments = "\n".join(
        line for line in text.splitlines() if not line.strip().startswith("--")
    )
    return [s.strip() for s in re.split(r";\s*(?:\n|$)", no_comments) if s.strip()]


def run_sql(w: WorkspaceClient, statement: str, wid: str | None = None) -> list[list]:
    """Run one statement on the SQL warehouse and return its rows."""
    wid = wid or warehouse_id(w)
    resp = w.statement_execution.execute_statement(
        warehouse_id=wid, statement=statement, wait_timeout="50s"
    )
    while resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        resp = w.statement_execution.get_statement(resp.statement_id)
    if resp.status.state != StatementState.SUCCEEDED:
        msg = resp.status.error.message if resp.status.error else resp.status.state
        raise RuntimeError(f"SQL failed: {msg}\n{statement}")
    return resp.result.data_array or [] if resp.result else []
