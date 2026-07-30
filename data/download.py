"""
NYC TLC Trip Data Downloader

Downloads Yellow Taxi trip data from NYC TLC website.
Supports multiple years to meet ≥10GB / ≥20M records requirement.

Usage:
    python data/download.py                      # Download 2022 + 2023 (default)
    python data/download.py --years 2022 2023    # Specify years
    python data/download.py --years 2023         # Only 2023
    python data/download.py --output data/raw    # Custom output dir
"""

import argparse
import sys
from pathlib import Path
from urllib.request import urlretrieve
from urllib.error import URLError
import time


# NYC TLC data base URL
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"

# Months to download (1-12)
MONTHS = list(range(1, 13))

# Taxi zone lookup URL
TAXI_ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"


def download_file(url: str, dest: Path, retries: int = 3) -> bool:
    """Download a file with retry logic."""
    filename = dest.name
    for attempt in range(retries):
        try:
            print(f"  Downloading {filename} (attempt {attempt + 1}/{retries})...")
            urlretrieve(url, str(dest))
            size_mb = dest.stat().st_size / (1024 * 1024)
            print(f"  ✅ {filename} — {size_mb:.1f} MB")
            return True
        except URLError as e:
            print(f"  ⚠️  Attempt {attempt + 1} failed: {e}")
            if attempt < retries - 1:
                wait = 5 * (attempt + 1)
                print(f"  Waiting {wait}s before retry...")
                time.sleep(wait)
    print(f"  ❌ Failed to download {filename} after {retries} attempts")
    return False


def download_trip_data(year: int, output_dir: Path) -> list[Path]:
    """Download all 12 months of trip data for a given year."""
    output_dir.mkdir(parents=True, exist_ok=True)
    downloaded = []

    print(f"\n{'='*60}")
    print(f"Downloading NYC TLC Yellow Taxi data for {year}")
    print(f"Output: {output_dir}")
    print(f"{'='*60}\n")

    for month in MONTHS:
        filename = f"yellow_tripdata_{year}-{month:02d}.parquet"
        filepath = output_dir / filename

        if filepath.exists():
            size_mb = filepath.stat().st_size / (1024 * 1024)
            print(f"  ⏭️  {filename} already exists ({size_mb:.1f} MB) — skipping")
            downloaded.append(filepath)
            continue

        url = f"{BASE_URL}/{filename}"
        if download_file(url, filepath):
            downloaded.append(filepath)
        else:
            print(f"  ❌ Could not download {filename}")

    return downloaded


def download_taxi_zone_lookup(output_dir: Path) -> Path | None:
    """Download the taxi zone lookup CSV."""
    output_dir.mkdir(parents=True, exist_ok=True)
    filepath = output_dir / "taxi_zone_lookup.csv"

    if filepath.exists():
        print(f"  ⏭️  taxi_zone_lookup.csv already exists — skipping")
        return filepath

    print(f"\nDownloading taxi zone lookup...")
    if download_file(TAXI_ZONE_URL, filepath):
        return filepath
    return None


def print_summary(downloaded: list[Path], zone_file: Path | None, years: list[int]):
    """Print download summary."""
    print(f"\n{'='*60}")
    print("DOWNLOAD SUMMARY")
    print(f"{'='*60}")

    total_files = len(downloaded)
    total_size_gb = sum(f.stat().st_size for f in downloaded) / (1024 * 1024 * 1024)
    total_size_mb = total_size_gb * 1024

    # Estimate records (each file ~3-3.5M records for 2022/2023)
    estimated_records = total_files * 3_500_000

    print(f"  Years downloaded:  {', '.join(str(y) for y in years)}")
    print(f"  Trip data files:   {total_files}/{len(years) * 12}")
    print(f"  Total size:        {total_size_mb:.1f} MB ({total_size_gb:.2f} GB)")
    print(f"  Est. records:      ~{estimated_records:,.0f} ({estimated_records/1_000_000:.0f}M)")
    print(f"  Zone lookup:       {'✅' if zone_file else '❌'}")

    # Check requirements
    print(f"\n  Requirements check:")
    if total_size_gb >= 10:
        print(f"    ✅ ≥10GB requirement MET ({total_size_gb:.2f} GB)")
    else:
        print(f"    ❌ ≥10GB requirement NOT MET ({total_size_gb:.2f} GB)")

    if estimated_records >= 20_000_000:
        print(f"    ✅ ≥20M records requirement MET (~{estimated_records/1_000_000:.0f}M)")
    else:
        print(f"    ❌ ≥20M records requirement NOT MET (~{estimated_records/1_000_000:.0f}M)")

    if downloaded:
        print(f"\n  Files location: {downloaded[0].parent}")
    print()


def main():
    parser = argparse.ArgumentParser(description="Download NYC TLC trip data")
    parser.add_argument(
        "--years", type=int, nargs="+", default=[2023],
        help="Years to download (default: 2023)"
    )
    parser.add_argument(
        "--output", type=str, default="data/raw",
        help="Output directory (default: data/raw)"
    )
    args = parser.parse_args()

    output_dir = Path(args.output)
    all_downloaded = []

    # Download trip data for each year
    for year in args.years:
        downloaded = download_trip_data(year, output_dir)
        all_downloaded.extend(downloaded)

    # Download taxi zone lookup
    zone_file = download_taxi_zone_lookup(output_dir)

    # Print summary
    print_summary(all_downloaded, zone_file, args.years)


if __name__ == "__main__":
    main()
