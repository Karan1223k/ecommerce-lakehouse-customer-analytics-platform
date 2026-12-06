"""Project settings loaded from the .env file."""

import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[3]
load_dotenv(PROJECT_ROOT / ".env")

DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
DAILY_DIR = DATA_DIR / "daily"
SAMPLE_DIR = DATA_DIR / "sample"

DATA_MODE = os.getenv("DATA_MODE", "sample")
SNOWFLAKE_ENABLED = os.getenv("SNOWFLAKE_ENABLED", "false").lower() == "true"


def require(name: str) -> str:
    """Return an environment variable, or fail with a clear message if it's missing."""
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"{name} is not set. Add it to your .env file.")
    return value
