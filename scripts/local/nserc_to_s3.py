#!/usr/bin/env python3
"""
NSERC Awards to S3 Data Pipeline
=================================

This script downloads NSERC (Natural Sciences and Engineering Research Council of Canada)
award data from Canada's Open Government Portal, processes it into parquet files,
and uploads to S3 for Databricks ingestion.

Data Source: https://open.canada.ca/data/en/dataset/c1b0f627-8c29-427c-ab73-33968ad9176e
Output: s3://openalex-ingest/awards/nserc/

What this script does:
1. Downloads NSERC award files for fiscal years 1991-2025 (FY2010-2019 use NSERC's other file names)
2. Downloads Co-Applicants and Partners files for each year; stops if any year is missing
3. Combines all years into single dataframes per file type
4. Keeps every fiscal-year row: NSERC publishes one row per award per fiscal year, and
   notebooks/awards/CreateNSERCAwards sums them into one award per ApplicationID (oxjob #2587)
5. Converts to parquet format
6. Uploads to S3

Output Files:
- nserc_awards.parquet (~746K fiscal-year rows, ~366K ApplicationIDs, FY1991-2025)
- nserc_coapplicants.parquet
- nserc_partners.parquet

Requirements:
    pip install pandas pyarrow requests openpyxl

    AWS CLI must be configured with credentials that have write access to:
    s3://openalex-ingest/awards/nserc/

Usage:
    python nserc_to_s3.py

    # Or with custom output directory:
    python nserc_to_s3.py --output-dir /path/to/output

Author: OpenAlex Team
"""

import argparse
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Optional

import pandas as pd
import requests

# --- Windows UTF-8 compatibility shim (fleet-fix 2026-05-22) ---
# Windows Python defaults to cp1252 for BOTH stdout-when-piped AND default
# file I/O (Path.write_text / open() without explicit encoding=). This
# crashes scrapers writing laureate names with non-ASCII chars (Polish ł,
# Turkish ğ, Greek μ, combining accents, zero-width spaces). Production
# runs on Linux/Databricks where UTF-8 is the default, but this fixes
# local validation on Windows without requiring contractors to set
# PYTHONUTF8=1 in their environment. See runbook §1.2.
import sys as _sys_utf8
try:
    _sys_utf8.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
    _sys_utf8.stderr.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
except (AttributeError, ValueError):
    pass

if _sys_utf8.platform == "win32":
    import builtins as _builtins_utf8
    import pathlib as _pathlib_utf8

    _orig_wt = _pathlib_utf8.Path.write_text
    def _wt(self, data, encoding=None, errors=None, newline=None):
        return _orig_wt(self, data, encoding=encoding or "utf-8", errors=errors, newline=newline)
    _pathlib_utf8.Path.write_text = _wt

    _orig_rt = _pathlib_utf8.Path.read_text
    def _rt(self, encoding=None, errors=None, newline=None):
        return _orig_rt(self, encoding=encoding or "utf-8", errors=errors, newline=newline)
    _pathlib_utf8.Path.read_text = _rt

    _orig_open = _builtins_utf8.open
    def _open_utf8(file, mode="r", buffering=-1, encoding=None, errors=None, newline=None, closefd=True, opener=None):
        if "b" not in mode and encoding is None:
            encoding = "utf-8"
        return _orig_open(file, mode, buffering, encoding, errors, newline, closefd, opener)
    _builtins_utf8.open = _open_utf8
# --- end shim ---

# =============================================================================
# Configuration
# =============================================================================

# Fiscal years to download (NSERC has data from 1991 onwards)
START_YEAR = 1991
END_YEAR = 2025

# S3 destination
S3_BUCKET = "openalex-ingest"
S3_PREFIX = "awards/nserc"

# Base URL for NSERC open data
NSERC_BASE_URL = "https://www.nserc-crsng.gc.ca/opendata"

# File types and their URL patterns, tried in order. The names vary by year range: FY2010-2019 are
# nserc_grt_fyr{year}_award/_partner/_co_applicant.csv, and FY2025's co-applicants file is "Co-APP"
# (the dataset's resource list: https://open.canada.ca/data/api/action/package_show?id=c1b0f627-8c29-427c-ab73-33968ad9176e).
FILE_TYPES = {
    "awards": {
        "url_patterns": ["NSERC_FY{year}_Expenditures", "nserc_grt_fyr{year}_award"],
        "output_name": "nserc_awards.parquet",
    },
    "coapplicants": {
        "url_patterns": ["NSERC_FY{year}_CO-APP", "NSERC_FY{year}_Co-APP", "nserc_grt_fyr{year}_co_applicant"],
        "output_name": "nserc_coapplicants.parquet",
    },
    "partners": {
        "url_patterns": ["NSERC_FY{year}_PARTNER", "nserc_grt_fyr{year}_partner"],
        "output_name": "nserc_partners.parquet",
    },
}

# SSL verification - NSERC's certificate sometimes has issues
SSL_VERIFY = False
if not SSL_VERIFY:
    import urllib3
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


# =============================================================================
# Download Functions
# =============================================================================

def year_of_file(path) -> int:
    """The fiscal year in an NSERC file name (NSERC_FY2023_..., nserc_grt_fyr2015_...)."""
    import re
    match = re.search(r"(?:FY|fyr)(\d{4})", Path(path).name, re.IGNORECASE)
    return int(match.group(1)) if match else -1


def download_file(url: str, output_path: Path, timeout: int = 120) -> bool:
    """
    Download a file from URL to local path.

    Args:
        url: URL to download from
        output_path: Local path to save file
        timeout: Request timeout in seconds

    Returns:
        True if download succeeded, False otherwise
    """
    try:
        response = requests.get(url, stream=True, timeout=timeout, verify=SSL_VERIFY)
        response.raise_for_status()

        with open(output_path, 'wb') as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
        return True
    except requests.exceptions.RequestException as e:
        return False


def download_year_file(year: int, file_type: str, output_dir: Path) -> Optional[Path]:
    """
    Download a single NSERC file for a given year and type.

    Args:
        year: Fiscal year (e.g., 2024)
        file_type: One of 'awards', 'coapplicants', 'partners'
        output_dir: Directory to save downloaded file

    Returns:
        Path to downloaded file, or None if download failed
    """
    config = FILE_TYPES[file_type]
    for pattern in config["url_patterns"]:
        base_name = pattern.format(year=year)
        for ext in (".csv", ".xlsx"):
            url = f"{NSERC_BASE_URL}/{base_name}{ext}"
            output_path = output_dir / f"{base_name}{ext}"

            if output_path.exists():
                return output_path

            if download_file(url, output_path):
                return output_path
            if output_path.exists():
                output_path.unlink()  # don't leave a partial or error page behind

    return None


def download_all_files(output_dir: Path, max_workers: int = 5) -> dict[str, list[Path]]:
    """
    Download all NSERC files for all years and types.

    Args:
        output_dir: Directory to save downloaded files
        max_workers: Maximum number of parallel downloads

    Returns:
        Dictionary mapping file type to list of downloaded file paths
    """
    print(f"\n{'='*60}")
    print(f"Step 1: Downloading NSERC data (FY{START_YEAR}-{END_YEAR})")
    print(f"{'='*60}")

    downloaded = {ft: [] for ft in FILE_TYPES}
    years = range(START_YEAR, END_YEAR + 1)

    # Create list of all download tasks
    tasks = [(year, file_type) for year in years for file_type in FILE_TYPES]

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {
            executor.submit(download_year_file, year, file_type, output_dir): (year, file_type)
            for year, file_type in tasks
        }

        for future in as_completed(futures):
            year, file_type = futures[future]
            try:
                path = future.result()
                if path:
                    downloaded[file_type].append(path)
                    print(f"  [OK] FY{year} {file_type}")
                else:
                    print(f"  [SKIP] FY{year} {file_type} - not available")
            except Exception as e:
                print(f"  [ERROR] FY{year} {file_type}: {e}")

    for file_type, paths in downloaded.items():
        print(f"\nDownloaded {len(paths)} {file_type} files")

    # A missing year would silently drop every award whose instalments sit in it (the January run lost
    # FY1991-94, FY2010-19 and FY2024 this way, oxjob #2587), so stop instead.
    # NSERC's own FY1992 co-applicants link is dead (404 on 7 Dec 2026), so a missing co-applicants file
    # only warns.
    missing = [(year, ft) for year, ft in tasks if not any(year_of_file(p) == year for p in downloaded[ft])]
    if missing:
        print(f"\n[WARN] Missing {len(missing)} files: {', '.join(f'FY{y} {ft}' for y, ft in sorted(missing))}")
    if any(ft != "coapplicants" for _, ft in missing):
        print("[ERROR] An awards or partners year is missing: stopping before anything is written.")
        sys.exit(1)

    return downloaded


# =============================================================================
# Processing Functions
# =============================================================================

def read_data_file(path: Path) -> pd.DataFrame:
    """
    Read a CSV or XLSX file into a DataFrame.

    Args:
        path: Path to the data file

    Returns:
        DataFrame with the file contents
    """
    if path.suffix.lower() == '.xlsx':
        return pd.read_excel(path, dtype=str)
    else:
        # Try different encodings. utf-8-sig first: it also reads plain UTF-8, and plain 'utf-8' would keep
        # the byte-order mark in the first header ('\ufeffapplicationid'), losing every row's ApplicationID.
        for encoding in ['utf-8-sig', 'cp1252', 'latin-1']:
            try:
                return pd.read_csv(path, dtype=str, encoding=encoding)
            except UnicodeDecodeError:
                continue
        raise ValueError(f"Could not read {path} with any supported encoding")


def clean_column_names(df: pd.DataFrame) -> pd.DataFrame:
    """
    Standardize column names to lowercase with underscores.

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with cleaned column names
    """
    df.columns = (df.columns
                  .str.replace('\ufeff', '')
                  .str.replace('"', '')
                  .str.strip()
                  .str.lower()
                  .str.replace(' ', '_')
                  .str.replace('-', '_')
                  .str.replace('é', 'e')
                  .str.replace('è', 'e')
                  .str.replace('à', 'a')
                  .str.replace('ô', 'o'))
    return df


def combine_files(file_paths: list[Path], file_type: str, output_dir: Path) -> Optional[Path]:
    """
    Combine multiple yearly files into a single parquet file.

    Args:
        file_paths: List of paths to yearly files
        file_type: Type of file ('awards', 'coapplicants', 'partners')
        output_dir: Directory to save output parquet

    Returns:
        Path to output parquet file, or None if no files to process
    """
    if not file_paths:
        return None

    print(f"\n{'='*60}")
    print(f"Processing {file_type} files")
    print(f"{'='*60}")

    dfs = []
    for path in sorted(file_paths, key=year_of_file):
        print(f"  [READ] {path.name}")
        try:
            df = read_data_file(path)
            df = clean_column_names(df)
        except Exception as e:
            print(f"  [ERROR] Failed to read {path.name}: {e}")
            sys.exit(1)
        if "applicationid" not in df.columns:
            print(f"  [ERROR] {path.name} has no ApplicationID column: {list(df.columns)[:5]}")
            sys.exit(1)
        df["applicationid"] = df["applicationid"].str.strip()
        # Every row carries its file's fiscal year: a blank fiscal year is filled from the file name, and
        # a row that names another year stops the run.
        file_year = str(year_of_file(path))
        fy_col = "fiscalyear_exercice_financier"
        if fy_col not in df.columns:
            df[fy_col] = None
        fy = df[fy_col].fillna("").astype(str).str.strip()
        wrong = (fy != "") & (fy != file_year)
        if wrong.any():
            print(f"  [ERROR] {path.name}: {int(wrong.sum())} rows name a fiscal year other than {file_year}")
            sys.exit(1)
        df[fy_col] = file_year
        dfs.append(df)

    if not dfs:
        return None

    print(f"\n  [COMBINE] Merging {len(dfs)} files...")
    combined = pd.concat(dfs, ignore_index=True)
    print(f"  Total records: {len(combined):,}")

    # No dedupe: every fiscal-year row stays. CreateNSERCAwards sums an application's rows into one
    # award (amount = every instalment published so far; dates span its first to last fiscal year).
    if file_type == "awards":
        print(f"  ApplicationIDs: {combined['applicationid'].nunique():,}")

    # Save to parquet
    output_name = FILE_TYPES[file_type]["output_name"]
    output_path = output_dir / output_name

    print(f"\n  [SAVE] Writing to {output_name}...")
    combined.to_parquet(output_path, index=False)

    size_mb = output_path.stat().st_size / (1024 * 1024)
    print(f"  Output file size: {size_mb:.1f} MB")

    return output_path


# =============================================================================
# S3 Upload
# =============================================================================

def upload_to_s3(local_path: Path, s3_key: str) -> bool:
    """
    Upload a file to S3.

    Args:
        local_path: Path to local file
        s3_key: S3 key (path within bucket)

    Returns:
        True if upload succeeded, False otherwise
    """
    s3_uri = f"s3://{S3_BUCKET}/{s3_key}"
    print(f"  [UPLOAD] {local_path.name} -> {s3_uri}")

    try:
        result = subprocess.run(
            ["aws", "s3", "cp", str(local_path), s3_uri],
            capture_output=True,
            text=True,
            check=True
        )
        return True
    except subprocess.CalledProcessError as e:
        print(f"  [ERROR] Upload failed: {e.stderr}")
        return False
    except FileNotFoundError:
        print(f"  [ERROR] AWS CLI not found")
        return False


def upload_all_to_s3(parquet_files: dict[str, Path]) -> bool:
    """
    Upload all parquet files to S3.

    Args:
        parquet_files: Dictionary mapping file type to local path

    Returns:
        True if all uploads succeeded, False otherwise
    """
    print(f"\n{'='*60}")
    print("Uploading to S3")
    print(f"{'='*60}")

    success = True
    for file_type, path in parquet_files.items():
        if path and path.exists():
            s3_key = f"{S3_PREFIX}/{path.name}"
            if not upload_to_s3(path, s3_key):
                success = False

    return success


# =============================================================================
# Main
# =============================================================================

def main():
    parser = argparse.ArgumentParser(
        description="Download NSERC award data and upload to S3"
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("./nserc_data"),
        help="Directory for downloaded/processed files (default: ./nserc_data)"
    )
    parser.add_argument(
        "--skip-download",
        action="store_true",
        help="Skip download step (use existing files)"
    )
    parser.add_argument(
        "--skip-upload",
        action="store_true",
        help="Skip S3 upload step"
    )
    args = parser.parse_args()

    # Create output directory
    args.output_dir.mkdir(parents=True, exist_ok=True)

    print("=" * 60)
    print("NSERC Awards to S3 Data Pipeline")
    print("=" * 60)
    print(f"Output directory: {args.output_dir.absolute()}")
    print(f"Fiscal years: {START_YEAR}-{END_YEAR}")
    print(f"S3 destination: s3://{S3_BUCKET}/{S3_PREFIX}/")

    # Step 1: Download
    if args.skip_download:
        # Find existing files
        downloaded = {
            ft: sorted({p for pattern in config["url_patterns"]
                        for p in args.output_dir.glob(pattern.replace("{year}", "*") + ".*")}, key=year_of_file)
            for ft, config in FILE_TYPES.items()
        }
    else:
        downloaded = download_all_files(args.output_dir)

    # Step 2: Process each file type
    parquet_files = {}
    for file_type, paths in downloaded.items():
        result = combine_files(paths, file_type, args.output_dir)
        if result:
            parquet_files[file_type] = result

    if not parquet_files:
        print("\n[ERROR] No files were processed!")
        sys.exit(1)

    # Step 3: Upload to S3
    if not args.skip_upload:
        success = upload_all_to_s3(parquet_files)
        if not success:
            print("\n[WARNING] Some S3 uploads failed. You can upload manually:")
            for file_type, path in parquet_files.items():
                if path:
                    print(f"  aws s3 cp {path} s3://{S3_BUCKET}/{S3_PREFIX}/{path.name}")

    print(f"\n{'='*60}")
    print("Pipeline complete!")
    print(f"{'='*60}")
    print(f"\nOutput files:")
    for file_type, path in parquet_files.items():
        if path:
            print(f"  {path.name}")
    print(f"\nNext step:")
    print(f"  In Databricks, run: notebooks/awards/CreateNSERCAwards.ipynb")


if __name__ == "__main__":
    main()