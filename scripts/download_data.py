"""Download the REES46 October and November 2019 files from Kaggle into data/raw/."""

import os
import sys
import time

from ecom_lakehouse.common.config import RAW_DIR, require

DATASET = "mkechinov/ecommerce-behavior-data-from-multi-category-store"
FILES = ["2019-Oct.csv", "2019-Nov.csv"]


def main() -> int:
    os.environ["KAGGLE_API_TOKEN"] = require("KAGGLE_API_TOKEN")
    from kaggle.api.kaggle_api_extended import KaggleApi  # import after the token is set

    api = KaggleApi()
    api.authenticate()
    RAW_DIR.mkdir(parents=True, exist_ok=True)

    missing = [f for f in FILES if not (RAW_DIR / f).exists()]
    if not missing:
        print("Raw files already downloaded. Nothing to do.")
        return 0

    start = time.time()
    print(f"Downloading {DATASET} to {RAW_DIR} ...")
    api.dataset_download_files(DATASET, path=str(RAW_DIR), unzip=True, quiet=False)

    for f in FILES:
        path = RAW_DIR / f
        if not path.exists():
            print(f"ERROR: {f} not found after download", file=sys.stderr)
            return 1
        print(f"{f}: {path.stat().st_size / 1e9:.2f} GB")
    print(f"Done in {(time.time() - start) / 60:.1f} min")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
