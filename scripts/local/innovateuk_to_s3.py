#!/usr/bin/env python3
"""
Innovate UK's funded projects: UKRI's Excel files to one parquet for the Awards job
====================================================================================

Data source: https://www.ukri.org/publications/innovate-uk-funded-projects-since-2004/
UKRI publishes one file of older projects and one of newer ones, and has changed both the file names and the year they split
at (7 Dec 2026: 2004 to FY2015-16, and FY2016-17 to present). So the files are arguments, in any order; every file is read.

What this script does:
1. Reads every Excel file named (one row per participant) and checks its columns
2. Keeps one row per project: the first lead participant's. A project that names no lead participant (54 on 7 Dec 2026) is
   kept without one: UKRI doesn't say which organisation leads, so we don't either
3. Gives each project its whole award, not the lead's part: award_amount is every partner's "Award Offered (£)" added up,
   withdrawn partners included (they had spent three quarters of theirs). organisations_json lists the partners, each with
   its role, country and award, for notebooks/awards/CreateInnovateUKRecipients.py. total_costs and actual_spend stay the lead's
4. Writes innovateuk_projects_<as-of>.parquet. Application Number stays on every row: papers print it as often as the
   project number, and nightly_grants/lib/iuk_ids.py matches on it
5. Uploads only with --upload, under that dated name. The Awards job's row in notebooks/awards/sources.csv is frozen at one
   object, so an upload changes nothing until that row names it, and the earlier object stays for an undo

Requirements: pip install pandas pyarrow openpyxl; for --upload, the AWS CLI with write access to s3://openalex-ingest/awards/innovateuk/

Usage:
    python innovateuk_to_s3.py --as-of 20261207 --output-dir out older.xlsx newer.xlsx
    python innovateuk_to_s3.py --as-of 20261207 --output-dir out older.xlsx newer.xlsx --upload
"""

import argparse
import json
import re
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from typing import Optional

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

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

# S3 destination: one object per UKRI publication date
S3_BUCKET = "openalex-ingest"
S3_PREFIX = "awards/innovateuk/"

# UKRI's column names (the same 27 in every file so far) to ours
COLUMN_MAPPING = {
    'Competition Reference': 'competition_reference',
    'Competition Title': 'competition_title',
    'Programme Title': 'programme_title',
    'Sector': 'sector',
    'Application Number': 'application_number',
    'Project Number': 'project_number',
    'Project Title': 'project_title',
    'Public Description': 'public_description',
    'Competition Year': 'competition_year',
    'Innovate UK Product Type': 'product_type',
    'Participant Name': 'participant_name',
    'Is Lead Participant': 'is_lead_participant',
    'CRN': 'company_registration_number',
    'Project Start Date': 'start_date',
    'Project End Date': 'end_date',
    'Award Offered (£)': 'award_amount',
    'Total Costs (£)': 'total_costs',
    'Actual Spend to Date (£)': 'actual_spend',
    'Participant Withdrawn From Project': 'participant_status',
    'Project Status': 'project_status',
    'Enterprise Size': 'enterprise_size',
    'Postcode': 'postcode',
    'Address Region': 'region',
    'Address LEP': 'lep',
    'Address Local Authority': 'local_authority',
    'In Multiple LEPs': 'in_multiple_leps',
    'Industrial Strategy Challenge Fund (ISCF)': 'is_iscf',
}

# UKRI's regions inside the UK; the others are 'Outside UK' (no country given), 'Channel Islands' and 'Unknown'
UK_REGIONS = {'London', 'South East', 'East of England', 'South West', 'North West', 'West Midlands', 'East Midlands', 'North East',
              'Yorkshire and The Humber', 'Scotland', 'Wales', 'Northern Ireland'}

# UKRI lists an early payment to a Catapult as a participant of its own ('ADVANCE ON GRANT FOR CATAPULT PROJECTS'): no
# organisation, and by its name part of the grant it was paid on, so it is neither a partner nor added to the award
ADVANCE = r'\bADVANCE ON GRANT\b'

# The fields that describe one participant, not the project
PARTICIPANT_COLUMNS = ['Participant Name', 'CRN', 'Award Offered (£)', 'Total Costs (£)', 'Actual Spend to Date (£)',
                       'Participant Withdrawn From Project', 'Enterprise Size', 'Postcode', 'Address Region', 'Address LEP',
                       'Address Local Authority', 'In Multiple LEPs']

# =============================================================================
# Processing Functions
# =============================================================================

def load_and_combine_excel(files: list) -> pd.DataFrame:
    """Every participant row of the named Excel files. Application Number is read as text: 00018181 keeps its zeros."""
    print(f"\n{'='*60}")
    print("Step 1: Loading Excel files")
    print(f"{'='*60}")

    frames = []
    for path in files:
        df = pd.read_excel(path, dtype={'Application Number': str})
        missing = sorted(set(COLUMN_MAPPING) - set(df.columns))
        if missing:
            raise SystemExit(f"[ERROR] {Path(path).name} lacks columns {missing}: UKRI changed the layout")
        print(f"  [LOAD] {Path(path).name}: {len(df):,} rows, {df['Project Number'].nunique():,} projects")
        frames.append(df)

    # UKRI splits its list by start year: a project in two files would have its awards added twice
    seen = pd.concat([f['Project Number'].dropna().drop_duplicates() for f in frames])
    if seen.duplicated().any():
        raise SystemExit(f"[ERROR] {seen.duplicated().sum()} projects are in more than one file")
    df = pd.concat(frames, ignore_index=True)
    award = df['Award Offered (£)']
    if (award.notna() & pd.to_numeric(award, errors='coerce').isna()).any():
        raise SystemExit("[ERROR] 'Award Offered (£)' holds text that is no number: the project's total would miss it")
    print(f"  [COMBINED] Total rows: {len(df):,}")
    return df


def project_awards(df: pd.DataFrame) -> pd.DataFrame:
    """Per project: award_amount (every partner's award added up; blank when UKRI gives none) and organisations_json (each
    partner once: a partner on two rows has their sum, and is the lead if either row is)."""
    d = df[~df['Participant Name'].fillna('').str.contains(ADVANCE, case=False)]
    d = pd.DataFrame({'project': d['Project Number'], 'name': d['Participant Name'].astype('string').str.split().str.join(' '),
                      'lead': d['Is Lead Participant'] == 'Yes', 'award': pd.to_numeric(d['Award Offered (£)'], errors='coerce'),
                      'country': d['Address Region'].map(lambda x: 'GB' if x in UK_REGIONS else None)})
    out = d.groupby('project')['award'].sum(min_count=1).to_frame('award_amount')
    d = d[d['name'].fillna('') != ''].sort_values('lead', ascending=False, kind='stable')
    d['key'] = d['name'].str.lower().str.replace(r'[^a-z0-9]+', ' ', regex=True).str.strip()
    g = d.groupby(['project', 'key'], sort=False).agg(name=('name', 'first'), lead=('lead', 'first'), country=('country', 'first'),
                                                      award=('award', lambda x: x.sum(min_count=1))).reset_index()
    orgs = {}
    for p in g.itertuples():
        orgs.setdefault(p.project, []).append({'role': 'lead' if p.lead else 'partner', 'name': p.name, 'country': None if pd.isna(p.country) else p.country,
                                               'award': None if pd.isna(p.award) else round(p.award, 2)})
    out['organisations_json'] = pd.Series({k: json.dumps(v, ensure_ascii=False, allow_nan=False) for k, v in orgs.items()}, dtype='object')
    return out


def process_to_project_level(df: pd.DataFrame) -> pd.DataFrame:
    """One row per project: the first lead participant's, or for a project with no lead, its first row without the
    participant's own fields."""
    print(f"\n{'='*60}")
    print("Step 2: Processing to project level")
    print(f"{'='*60}")

    df = df[df['Project Number'].notna()]
    lead = df[df['Is Lead Participant'] == 'Yes']
    print(f"  [DEDUPE] {lead['Project Number'].duplicated().sum()} second lead rows dropped (keeping first)")
    lead = lead.drop_duplicates(subset=['Project Number'], keep='first')

    no_lead = df[~df['Project Number'].isin(lead['Project Number'])].drop_duplicates(subset=['Project Number'], keep='first').copy()
    no_lead[PARTICIPANT_COLUMNS] = None
    print(f"  [NO LEAD] {len(no_lead)} projects name no lead participant: kept without one")

    out = pd.concat([lead, no_lead.astype({c: lead[c].dtype for c in PARTICIPANT_COLUMNS})], ignore_index=True)
    awards = project_awards(df)
    lead_sum = out['Award Offered (£)'].sum()
    out['Award Offered (£)'] = out['Project Number'].map(awards['award_amount'])
    out['organisations_json'] = out['Project Number'].map(awards['organisations_json'])
    print(f"  [AWARDS] £{lead_sum/1e9:.2f}bn to the leads, £{out['Award Offered (£)'].sum()/1e9:.2f}bn to all partners")
    print(f"  [RESULT] Unique projects: {len(out):,}")
    return out


def standardize_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    Standardize column names to snake_case.

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with standardized column names
    """
    print(f"\n{'='*60}")
    print("Step 3: Standardizing columns")
    print(f"{'='*60}")

    df = df.rename(columns=COLUMN_MAPPING)
    print(f"  [RENAMED] {len(COLUMN_MAPPING)} columns")

    # Convert dates to strings for Spark compatibility
    for col in ['start_date', 'end_date']:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors='coerce')
            df[col] = df[col].dt.strftime('%Y-%m-%d')
            df[col] = df[col].replace('NaT', None)

    # Add metadata
    df['ingested_at'] = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')

    return df


def save_parquet(df: pd.DataFrame, output_dir: Path, as_of: str) -> Path:
    """
    Save DataFrame to parquet with explicit schema.

    Args:
        df: Processed DataFrame
        output_dir: Output directory
        as_of: the day UKRI published the files, YYYYMMDD (names the object)

    Returns:
        Path to output parquet file
    """
    print(f"\n{'='*60}")
    print("Step 4: Saving to parquet")
    print(f"{'='*60}")

    output_path = output_dir / f"innovateuk_projects_{as_of}.parquet"

    # Define schema for Spark compatibility
    schema = pa.schema([
        ('competition_reference', pa.string()),
        ('competition_title', pa.string()),
        ('programme_title', pa.string()),
        ('sector', pa.string()),
        ('application_number', pa.string()),
        ('project_number', pa.int64()),
        ('project_title', pa.string()),
        ('public_description', pa.string()),
        ('competition_year', pa.string()),
        ('product_type', pa.string()),
        ('participant_name', pa.string()),
        ('is_lead_participant', pa.string()),
        ('company_registration_number', pa.string()),
        ('start_date', pa.string()),
        ('end_date', pa.string()),
        ('award_amount', pa.float64()),
        ('total_costs', pa.float64()),
        ('actual_spend', pa.float64()),
        ('participant_status', pa.string()),
        ('project_status', pa.string()),
        ('enterprise_size', pa.string()),
        ('postcode', pa.string()),
        ('region', pa.string()),
        ('lep', pa.string()),
        ('local_authority', pa.string()),
        ('in_multiple_leps', pa.string()),
        ('is_iscf', pa.string()),
        ('organisations_json', pa.string()),
        ('ingested_at', pa.string()),
    ])

    # Ensure correct column order
    df = df[[col.name for col in schema]]

    # Convert to pyarrow table and write
    table = pa.Table.from_pandas(df, schema=schema, preserve_index=False)
    pq.write_table(table, output_path)

    size_mb = output_path.stat().st_size / (1024 * 1024)
    print(f"  [SAVED] {output_path.name} ({size_mb:.1f} MB)")
    print(f"  [ROWS] {len(df):,} projects")

    return output_path


# =============================================================================
# S3 Upload
# =============================================================================

def find_aws_cli() -> Optional[str]:
    """Find AWS CLI executable path."""
    import shutil

    aws_path = shutil.which("aws")
    if aws_path:
        return aws_path

    common_paths = [
        Path.home() / "Library/Python/3.9/bin/aws",
        Path.home() / "Library/Python/3.10/bin/aws",
        Path.home() / "Library/Python/3.11/bin/aws",
        Path.home() / "Library/Python/3.12/bin/aws",
        Path("/usr/local/bin/aws"),
        Path("/opt/homebrew/bin/aws"),
    ]

    for path in common_paths:
        if path.exists():
            return str(path)

    return None


def upload_to_s3(local_path: Path) -> bool:
    """
    Upload the parquet file to S3.

    Args:
        local_path: Path to local parquet file

    Returns:
        True if upload succeeded
    """
    print(f"\n{'='*60}")
    print("Step 5: Uploading to S3")
    print(f"{'='*60}")

    s3_uri = f"s3://{S3_BUCKET}/{S3_PREFIX}{local_path.name}"
    print(f"  [UPLOAD] {local_path.name} -> {s3_uri}")

    aws_cmd = find_aws_cli()
    if not aws_cmd:
        print("  [ERROR] AWS CLI not found. Install with: pip install awscli")
        return False

    if subprocess.run([aws_cmd, "s3", "ls", s3_uri], capture_output=True).returncode == 0:
        print("  [ERROR] that object exists: jobs read it by name, so a new file needs a new date")
        return False

    try:
        result = subprocess.run(
            [aws_cmd, "s3", "cp", str(local_path), s3_uri],
            capture_output=True,
            text=True,
            check=True
        )
        print("  [SUCCESS] Upload complete!")
        return True

    except subprocess.CalledProcessError as e:
        print(f"  [ERROR] Upload failed: {e.stderr}")
        return False


# =============================================================================
# Main
# =============================================================================

def main():
    parser = argparse.ArgumentParser(description="Innovate UK's funded projects: UKRI's Excel files to one parquet")
    parser.add_argument("files", nargs="+", type=Path, help="UKRI's Excel files, all of them (older and newer projects)")
    parser.add_argument("--as-of", required=True, help="the day UKRI published them, YYYYMMDD")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--upload", action="store_true", help="also copy the parquet to S3 under its dated name")
    args = parser.parse_args()
    if not re.fullmatch(r"20\d{6}", args.as_of):
        parser.error("--as-of is YYYYMMDD")
    args.output_dir.mkdir(parents=True, exist_ok=True)

    df = standardize_columns(process_to_project_level(load_and_combine_excel(args.files)))
    parquet_path = save_parquet(df, args.output_dir, args.as_of)
    if args.upload and not upload_to_s3(parquet_path):
        sys.exit(1)
    if not args.upload:
        print("\nNot uploaded (no --upload).")
    print("\nNext: name the uploaded object in notebooks/awards/sources.csv (innovate_uk), CreateInnovateUKRecipients.py (OBJECT) and")
    print("nightly_grants/config.prod.json (iuk_ids.list), then rerun scripts/gen_awards_sql.py. A test holds the three equal.")


if __name__ == "__main__":
    main()
