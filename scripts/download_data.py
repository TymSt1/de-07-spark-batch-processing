"""
Download NYC Yellow Taxi Trip Data (Parquet format).
Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

Downloads 3 months of data (~3-10M rows per month).
Total: ~10-30M rows — enough to demonstrate Spark at scale.
"""

import os
import urllib.request
import sys

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

# 3 months of 2023 data (recent, stable schema)
MONTHS = [
    "2023-01",
    "2023-02",
    "2023-03",
]

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
OUTPUT_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "data", "raw")


def download_file(url: str, dest: str) -> None:
    """Download a file with progress reporting."""
    if os.path.exists(dest):
        size_mb = os.path.getsize(dest) / (1024 * 1024)
        print(f"  Already exists: {os.path.basename(dest)} ({size_mb:.1f} MB) — skipping")
        return

    print(f"  Downloading: {os.path.basename(dest)}...")

    def progress_hook(block_num, block_size, total_size):
        downloaded = block_num * block_size
        if total_size > 0:
            pct = min(downloaded / total_size * 100, 100)
            mb = downloaded / (1024 * 1024)
            total_mb = total_size / (1024 * 1024)
            sys.stdout.write(f"\r    {mb:.1f} / {total_mb:.1f} MB ({pct:.0f}%)")
            sys.stdout.flush()

    urllib.request.urlretrieve(url, dest, reporthook=progress_hook)
    size_mb = os.path.getsize(dest) / (1024 * 1024)
    print(f"\n    Done: {size_mb:.1f} MB")


def main():
    print("=" * 60)
    print("NYC Yellow Taxi Data Downloader")
    print("=" * 60)

    os.makedirs(OUTPUT_DIR, exist_ok=True)

    total_size = 0
    for month in MONTHS:
        filename = f"yellow_tripdata_{month}.parquet"
        url = f"{BASE_URL}/{filename}"
        dest = os.path.join(OUTPUT_DIR, filename)

        print(f"\n[{month}]")
        download_file(url, dest)

        if os.path.exists(dest):
            total_size += os.path.getsize(dest)

    total_mb = total_size / (1024 * 1024)
    print(f"\n{'=' * 60}")
    print(f"Complete! Total: {total_mb:.1f} MB in {OUTPUT_DIR}")
    print(f"Files: {len(MONTHS)} months of Yellow Taxi data")
    print(f"{'=' * 60}")


if __name__ == "__main__":
    main()