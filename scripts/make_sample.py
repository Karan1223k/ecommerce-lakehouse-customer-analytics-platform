"""Build the development sample from the daily files.

A user is in the sample when crc32(user_id) % 100 < PCT. Sampling by user, not by row, keeps
each sampled shopper's whole history together, so sessions, funnels and cohorts still make sense.
The hash is deterministic, so the same users are picked every time.

Output:
    data/sample/events_YYYY-MM-DD.csv.gz
    data/sample/manifest.csv
"""

import argparse
import csv
import gzip
import time
import zlib
from concurrent.futures import ProcessPoolExecutor
from functools import partial
from pathlib import Path

from ecom_lakehouse.common.config import DAILY_DIR, SAMPLE_DIR

COMPRESS_LEVEL = 5


def in_sample(user_id: bytes, pct: int) -> bool:
    return zlib.crc32(user_id) % 100 < pct


def sample_file(src: Path, pct: int) -> tuple[str, int, int]:
    dest = SAMPLE_DIR / src.name
    kept = total = 0
    with gzip.open(src, "rb") as fin, gzip.open(dest, "wb", compresslevel=COMPRESS_LEVEL) as fout:
        fout.write(fin.readline())  # header
        buf = []
        for line in fin:
            total += 1
            # columns: event_time,event_type,product_id,category_id,category_code,
            #          brand,price,user_id,user_session
            user_id = line.rsplit(b",", 2)[1]
            if in_sample(user_id, pct):
                buf.append(line)
                kept += 1
                if len(buf) >= 5_000:
                    fout.write(b"".join(buf))
                    buf.clear()
        fout.write(b"".join(buf))
    return src.name, total, kept


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pct", type=int, default=2, help="percent of users to keep")
    args = parser.parse_args()

    start = time.time()
    SAMPLE_DIR.mkdir(parents=True, exist_ok=True)
    files = sorted(DAILY_DIR.glob("events_2*.csv.gz"))
    if not files:
        raise SystemExit("No daily files found. Run scripts/split_daily.py first.")

    with ProcessPoolExecutor() as pool:
        results = list(pool.map(partial(sample_file, pct=args.pct), files))

    with open(SAMPLE_DIR / "manifest.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["file", "source_rows", "sample_rows"])
        w.writerows(results)

    total = sum(r[1] for r in results)
    kept = sum(r[2] for r in results)
    print(f"Sampled {kept:,} of {total:,} rows ({kept / total:.2%}) from {len(files)} days")
    print(f"Finished in {(time.time() - start) / 60:.1f} min")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
