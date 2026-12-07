"""Deliver one day of events to the Databricks landing Volume.

Each day is delivered in two steps:
  1. the data file goes to
     /Volumes/<catalog>/landing/raw_events/<mode>/dt=<date>/events_<date>.csv.gz
  2. after its size is verified, a receipt goes to
     /Volumes/<catalog>/landing/control/<mode>/<date>.json

The receipt is the "delivery complete" signal: Bronze ingestion and the Airflow sensor only
trust a day once its receipt exists. Delivery is idempotent: when a receipt with the same
sha256 already exists, nothing is uploaded again.
"""

import csv
import hashlib
import io
import json
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound

from ecom_lakehouse.common.config import DAILY_DIR, SAMPLE_DIR
from ecom_lakehouse.common.databricks import CATALOG

MODES = ("sample", "full")


@dataclass(frozen=True)
class Receipt:
    date: str
    mode: str
    file: str
    rows: int
    bytes: int
    sha256: str
    delivered_at: str


def local_file(day: date, mode: str) -> Path:
    base = SAMPLE_DIR if mode == "sample" else DAILY_DIR
    return base / f"events_{day.isoformat()}.csv.gz"


def data_path(day: date, mode: str, catalog: str = CATALOG) -> str:
    d = day.isoformat()
    return f"/Volumes/{catalog}/landing/raw_events/{mode}/dt={d}/events_{d}.csv.gz"


def receipt_path(day: date, mode: str, catalog: str = CATALOG) -> str:
    return f"/Volumes/{catalog}/landing/control/{mode}/{day.isoformat()}.json"


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def expected_rows(day: date, mode: str) -> int:
    """Row count for the day, from the local manifest written in Phase 2."""
    base = SAMPLE_DIR if mode == "sample" else DAILY_DIR
    name = f"events_{day.isoformat()}.csv.gz"
    with open(base / "manifest.csv") as f:
        for row in csv.DictReader(f):
            if row.get("file") == name:
                return int(row["sample_rows"] if mode == "sample" else row["rows"])
    raise KeyError(f"{name} not in {base / 'manifest.csv'}")


def needs_upload(existing: Receipt | None, sha256: str, force: bool) -> bool:
    """Upload unless the same content was already delivered."""
    return force or existing is None or existing.sha256 != sha256


def read_receipt(w: WorkspaceClient, path: str) -> Receipt | None:
    try:
        body = w.files.download(path).contents.read()
    except NotFound:
        return None
    return Receipt(**json.loads(body))


def deliver_day(w: WorkspaceClient, day: date, mode: str, force: bool = False) -> str:
    """Deliver one day. Returns 'uploaded', 'replaced' or 'skipped'."""
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}")
    src = local_file(day, mode)
    if not src.exists():
        raise FileNotFoundError(f"{src} not found. Run `make data` first.")

    digest = sha256_of(src)
    existing = read_receipt(w, receipt_path(day, mode))
    if not needs_upload(existing, digest, force):
        return "skipped"

    target = data_path(day, mode)
    with open(src, "rb") as f:
        w.files.upload(target, f, overwrite=True)

    size = w.files.get_metadata(target).content_length
    if size != src.stat().st_size:
        raise RuntimeError(f"Size mismatch for {target}: {size} != {src.stat().st_size}")

    receipt = Receipt(
        date=day.isoformat(),
        mode=mode,
        file=target,
        rows=expected_rows(day, mode),
        bytes=size,
        sha256=digest,
        delivered_at=datetime.now(UTC).isoformat(timespec="seconds"),
    )
    w.files.upload(
        receipt_path(day, mode),
        io.BytesIO(json.dumps(asdict(receipt), indent=2).encode()),
        overwrite=True,
    )
    return "uploaded" if existing is None else "replaced"
