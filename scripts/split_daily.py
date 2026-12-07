"""Split the monthly REES46 CSVs into one gzipped CSV per day, plus a manifest.

The files are read as a stream, line by line, so memory use stays small. Each line is copied
byte for byte; nothing is parsed or cleaned here, because cleaning belongs to the Silver layer.
The day comes from the first 10 characters of event_time ("2019-10-01 00:00:00 UTC").

Output:
    data/daily/events_YYYY-MM-DD.csv.gz
    data/daily/manifest.csv   (date, file, rows, bytes, sha256)
"""

import csv
import gzip
import hashlib
import re
import shutil
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from ecom_lakehouse.common.config import DAILY_DIR, RAW_DIR

SOURCES = ["2019-Oct.csv", "2019-Nov.csv"]
DATE_RE = re.compile(rb"^\d{4}-\d{2}-\d{2}$")
UNPARSED = "unparsed"
COMPRESS_LEVEL = 5
BUFFER_LINES = 5_000


def split_one(source: str) -> tuple[str, bytes, dict[str, int], int]:
    """Split one monthly file into per-day part files. Returns (source, header, counts, total)."""
    tag = source.split(".")[0]
    writers: dict[str, gzip.GzipFile] = {}
    buffers: dict[str, list[bytes]] = {}
    counts: Counter[str] = Counter()
    total = 0

    def flush(day: str) -> None:
        writers[day].write(b"".join(buffers[day]))
        buffers[day].clear()

    with open(RAW_DIR / source, "rb", buffering=16 * 1024 * 1024) as f:
        header = f.readline()
        for line in f:
            total += 1
            day_b = line[:10]
            day = day_b.decode() if DATE_RE.match(day_b) else UNPARSED
            if day not in writers:
                part = DAILY_DIR / f"events_{day}.part-{tag}.csv.gz"
                writers[day] = gzip.open(part, "wb", compresslevel=COMPRESS_LEVEL)
                writers[day].write(header)
                buffers[day] = []
            buffers[day].append(line)
            counts[day] += 1
            if len(buffers[day]) >= BUFFER_LINES:
                flush(day)

    for day in writers:
        flush(day)
        writers[day].close()
    return source, header, dict(counts), total


def merge_parts(day: str) -> Path:
    """Combine the part files of one day into a single file with one header."""
    parts = sorted(DAILY_DIR.glob(f"events_{day}.part-*.csv.gz"))
    final = DAILY_DIR / f"events_{day}.csv.gz"
    if len(parts) == 1:
        parts[0].rename(final)
        return final
    with gzip.open(final, "wb", compresslevel=COMPRESS_LEVEL) as out:
        for i, part in enumerate(parts):
            with gzip.open(part, "rb") as src:
                header = src.readline()
                if i == 0:
                    out.write(header)
                shutil.copyfileobj(src, out, 16 * 1024 * 1024)
            part.unlink()
    return final


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(16 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> int:
    start = time.time()
    DAILY_DIR.mkdir(parents=True, exist_ok=True)
    for old in DAILY_DIR.glob("events_*.csv.gz"):
        old.unlink()  # rerunning always rebuilds from scratch

    with ProcessPoolExecutor(max_workers=len(SOURCES)) as pool:
        results = list(pool.map(split_one, SOURCES))

    headers = {r[1] for r in results}
    if len(headers) != 1:
        raise SystemExit(f"Source files have different headers: {headers}")

    counts: Counter[str] = Counter()
    source_total = 0
    for source, _, c, total in results:
        counts.update(c)
        source_total += total
        print(f"{source}: {total:,} rows")

    days = sorted(counts)
    with ProcessPoolExecutor() as pool:
        files = list(pool.map(merge_parts, days))
        hashes = list(pool.map(sha256, files))

    manifest = DAILY_DIR / "manifest.csv"
    with open(manifest, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["date", "file", "rows", "bytes", "sha256"])
        for day, path, digest in zip(days, files, hashes, strict=True):
            w.writerow([day, path.name, counts[day], path.stat().st_size, digest])

    split_total = sum(counts.values())
    print(f"Days written: {len([d for d in days if d != UNPARSED])}")
    if UNPARSED in counts:
        print(f"Unparsed rows (no valid date): {counts[UNPARSED]:,}")
    print(f"Source rows: {source_total:,} | rows in daily files: {split_total:,}")
    print(f"Finished in {(time.time() - start) / 60:.1f} min")
    return 0 if split_total == source_total else 1


if __name__ == "__main__":
    raise SystemExit(main())
