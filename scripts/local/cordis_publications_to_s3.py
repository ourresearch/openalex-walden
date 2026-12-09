#!/usr/bin/env python3
"""The publications each EU project reported to the Commission, from CORDIS, to S3 (oxjob #2951).

CORDIS publishes, per Horizon 2020 and Horizon Europe project, the publications its beneficiaries reported in the EC's grant
system (projectPublications, open data: cordis.europa.eu/data/cordis-{h2020,HORIZON}projectPublications-csv.zip). OpenAIRE's
EC links come mostly from these same reports (#2847). Output: s3://openalex-ingest/awards/cordis_publications/
cordis_publications_<YYYY-MM-DD>.parquet, one row per listed publication (output_key: CORDIS's publication id), read by
notebooks/awards/CreateFunderReportedLinks.sql (sources cordis and erc, tier doi: the project number must be a CORDIS or ERC
award in raw).

Kept: rows of the "Project publication" collection whose project is a European grant agreement number (6 digits, or 101 + 6
digits: nih_fold.EU_NUMBER). About 150 rows whose quotes break the file's columns fail that test and are left out.
doi: the first DOI in the field, lower-cased, without zero-width characters or a resolver prefix; empty when the field holds
none, or only the project's own grant DOI (10.3030/<project>), which names the grant, not a publication.

Usage:
    python scripts/local/cordis_publications_to_s3.py --output-dir /tmp/cordis_publications [--skip-upload] [--raw-dir DIR]
--raw-dir: read the two zips from DIR instead of downloading them (each is written there when downloaded).
"""
import argparse
import csv
import datetime
import io
import re
import subprocess
import sys
import zipfile
from pathlib import Path

import pandas as pd
import requests

FILES = {"H2020": "cordis-h2020projectPublications-csv.zip", "HORIZON": "cordis-HORIZONprojectPublications-csv.zip"}
URL = "https://cordis.europa.eu/data/"
HEADERS = {"User-Agent": "openalex-grant-links"}
S3_PREFIX = "s3://openalex-ingest/awards/cordis_publications/"
MIN_ROWS = {"H2020": 450000, "HORIZON": 80000}   # 6 Nov 2026: 492,660 and 96,576 kept; fewer means a cut-short file
MIN_DOI_SHARE = 0.75                             # 6 Nov 2026: 82% of H2020 rows and 89% of Horizon Europe rows carry a DOI
EU_NUMBER = re.compile(r"^([0-9]{6}|101[0-9]{6})$")   # as notebooks/awards/nightly_grants/lib/nih_fold.py
DOI = re.compile(r"10\.[0-9]{4,9}/\S+")
INVISIBLE = dict.fromkeys(map(ord, "​‌‍⁠﻿­"))

csv.field_size_limit(50_000_000)


def norm_doi(value):
    m = DOI.search((value or "").translate(INVISIBLE).lower())
    if not m:
        return None
    doi = m.group(0).rstrip(".,;")
    return None if doi.startswith("10.3030/") else doi


def year(value):
    m = re.match(r"\s*((?:19|20)[0-9]{2})", value or "")
    return int(m.group(1)) if m else None


def rows(programme, zip_path):
    with zipfile.ZipFile(zip_path) as z, z.open("projectPublications.csv") as fb:
        for r in csv.DictReader(io.TextIOWrapper(fb, encoding="utf-8-sig", newline=""), delimiter=";"):
            project = (r.get("projectID") or "").strip()
            if (r.get("collection") or "").strip() != "Project publication" or not EU_NUMBER.match(project):
                continue
            yield {"output_key": (r.get("id") or "").strip(), "programme": programme, "project_id": project,
                   "doi": norm_doi(r.get("doi")), "title": (r.get("title") or "").strip() or None, "year": year(r.get("publishedYear")),
                   "published_as": (r.get("isPublishedAs") or "").strip() or None, "journal": (r.get("journalTitle") or "").strip() or None,
                   "authors": (r.get("authors") or "").strip() or None,
                   "content_update": (r.get("contentUpdateDate") or "").strip()[:10] or None}


def fetch(name, raw_dir):
    path = raw_dir / name
    if not path.exists():
        r = requests.get(URL + name, headers=HEADERS, timeout=600)
        r.raise_for_status()
        path.write_bytes(r.content)
    return path


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--output-dir", required=True)
    ap.add_argument("--raw-dir", help="read (or keep) the CORDIS zips here")
    ap.add_argument("--skip-upload", action="store_true")
    args = ap.parse_args()
    out = Path(args.output_dir); out.mkdir(parents=True, exist_ok=True)
    raw = Path(args.raw_dir) if args.raw_dir else out; raw.mkdir(parents=True, exist_ok=True)
    frames = []
    for programme, name in FILES.items():
        df = pd.DataFrame(rows(programme, fetch(name, raw)))
        share = df.doi.notna().mean() if len(df) else 0
        print(f"{programme}: {len(df)} publications kept, {share:.1%} with a DOI, {df.project_id.nunique() if len(df) else 0} projects")
        if len(df) < MIN_ROWS[programme] or share < MIN_DOI_SHARE:
            print(f"STOP, nothing written: {programme} gave {len(df)} rows (need {MIN_ROWS[programme]}) with {share:.1%} DOIs "
                  f"(need {MIN_DOI_SHARE:.0%})"); return 1
        frames.append(df)
    df = pd.concat(frames, ignore_index=True)
    if df.output_key.duplicated().any():
        print(f"STOP, nothing written: {df.output_key.duplicated().sum()} publication ids repeat"); return 1
    df["year"] = df["year"].astype("Int32")
    day = datetime.date.today().isoformat()
    path = out / f"cordis_publications_{day}.parquet"
    df.to_parquet(path, index=False)
    print(f"{len(df)} listed publications, {df.doi.notna().sum()} with a DOI, {df.project_id.nunique()} projects -> {path}")
    if args.skip_upload:
        print(f"--skip-upload: would copy {path} to {S3_PREFIX}{path.name}"); return 0
    subprocess.run(["aws", "s3", "cp", str(path), S3_PREFIX + path.name], check=True)
    print(f"UPLOADED {S3_PREFIX}{path.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
