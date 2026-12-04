#!/usr/bin/env python3
"""
NIH project abstracts (ExPORTER), to S3
=======================================

The NIH awards' description is the public health relevance statement (PHR), two or three sentences, and many records have
none. NIH ExPORTER publishes each funded application's full project summary in its yearly abstract files, FY1985-2025. This
script downloads them, keeps one text per application id and writes one parquet that the Awards job's NIH mapping
(notebooks/awards/sources/nih_exporter.sql) joins by application id: the description becomes the abstract, and a record
without one keeps its PHR (IAMHRF ask 2, oxjob #2427). The fiscal years in the files are closed, so the file is built once.

Output: s3://openalex-ingest/awards/nih/nih_abstracts.parquet
        columns application_id (string), abstract_text (string), fiscal_year (int, the file the text came from)

Download: https://reporter.nih.gov/exporter/abstracts/download/<FY> (one zip per year, one CSV of APPLICATION_ID,ABSTRACT_TEXT),
one at a time, a few seconds apart; files already in --zip-dir are not downloaded again. 30 of the 41 files are UTF-8 and 11
are Windows-1252 (21 Nov 2026), so each is decoded as UTF-8 and else as Windows-1252.

Usage:
    python nih_abstracts_to_s3.py --zip-dir ./nih_abstracts --output-dir ./nih_data            # download, build, upload
    python nih_abstracts_to_s3.py --zip-dir ./nih_abstracts --output-dir ./nih_data --skip-upload
"""

import argparse
import io
import re
import subprocess
import sys
import time
import zipfile
from pathlib import Path

import pandas as pd

FIRST_FY, LAST_FY = 1985, 2025
URL = "https://reporter.nih.gov/exporter/abstracts/download/{year}"
USER_AGENT = "openalex-walden nih_abstracts_to_s3"
PAUSE_S = 3
S3_URI = "s3://openalex-ingest/awards/nih/nih_abstracts.parquet"
MIN_CHARS = 40          # shorter texts are labels ("Aging", "Alcohol") or placeholders, not a summary: the PHR (if any) stays
PLACEHOLDER_MAX = 200   # placeholders are short; a longer text that mentions "not available" is a real summary
# NIH's stand-ins for a missing summary (25 Nov 2026: 10,292 ids, e.g. "ABSTRACT NOT PROVIDED" 5,256, "No Abstract Provided" 2,002,
# "SUBPROJECT ABSTRACT NOT AVAILABLE" 920, "N/A", "TBD", "this section left blank", "addressed in the overall component")
PLACEHOLDER = re.compile(r"(abstract|summary)s?( is| has been)? not (provided|available|applicable)|^(no|not) (abstract|summary|text)"
                         r"|^(not )?(available|applicable|provided)\.?$|^(n/?a|tbd|none|no text)\.?$|relevance \(see instructions\)"
                         r"|left blank|addressed in the overall|only required for the overall|no summary has been provided", re.I)


def download(zip_dir: Path, years=range(FIRST_FY, LAST_FY + 1), session=None, sleep=time.sleep) -> list[Path]:
    if session is None:
        import requests   # only for a real download; the tests pass a session
        session = requests.Session()
    paths = []
    for year in years:
        path = zip_dir / f"abstracts_{year}.zip"
        if not (path.exists() and zipfile.is_zipfile(path)):
            r = session.get(URL.format(year=year), headers={"User-Agent": USER_AGENT}, timeout=600)
            r.raise_for_status()
            path.write_bytes(r.content)
            if not zipfile.is_zipfile(path):
                sys.exit(f"[ERROR] {path.name}: not a zip file; delete it and run again")
            sleep(PAUSE_S)
        paths.append(path)
    return paths


def read_zip(path: Path, fiscal_year: int) -> pd.DataFrame:
    """The one CSV in an ExPORTER abstract zip, as application_id, abstract_text, fiscal_year; UTF-8, else Windows-1252."""
    with zipfile.ZipFile(path) as zf:
        names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if len(names) != 1:
            raise ValueError(f"{path.name}: expected one CSV, found {names}")
        raw = zf.read(names[0])
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        text = raw.decode("cp1252")   # strict: a byte cp1252 does not define stops the build instead of writing U+FFFD
    df = pd.read_csv(io.StringIO(text), dtype=str, keep_default_na=False)
    df.columns = [c.strip().lower() for c in df.columns]
    out = pd.DataFrame({"application_id": df["application_id"].str.strip(), "abstract_text": df["abstract_text"].str.strip()})
    out["fiscal_year"] = fiscal_year
    return out


def is_summary(text: str) -> bool:
    """A real project summary: at least MIN_CHARS characters and, when short, none of NIH's placeholder phrasings."""
    t = " ".join(text.split())
    return len(t) >= MIN_CHARS and not (len(t) < PLACEHOLDER_MAX and PLACEHOLDER.search(t))


def build(frames: list[pd.DataFrame]) -> pd.DataFrame:
    """One row per application id with a real summary: the newest fiscal year's, then the longest, then the text itself."""
    a = pd.concat(frames, ignore_index=True)
    a = a[a["application_id"].str.fullmatch(r"[0-9]+") & a["abstract_text"].map(is_summary)].copy()
    a["_len"] = a["abstract_text"].str.len()
    a = a.sort_values(["application_id", "fiscal_year", "_len", "abstract_text"], ascending=[True, False, False, True])
    a = a.drop_duplicates("application_id", keep="first").drop(columns="_len")
    a["fiscal_year"] = a["fiscal_year"].astype("int64")
    return a.sort_values("application_id", key=lambda s: s.astype("int64")).reset_index(drop=True)


def main():
    ap = argparse.ArgumentParser(description="NIH ExPORTER project abstracts, to S3")
    ap.add_argument("--zip-dir", type=Path, default=Path("./nih_abstracts"))
    ap.add_argument("--output-dir", type=Path, default=Path("./nih_data"))
    ap.add_argument("--skip-upload", action="store_true")
    args = ap.parse_args()
    args.zip_dir.mkdir(parents=True, exist_ok=True)
    args.output_dir.mkdir(parents=True, exist_ok=True)

    paths = download(args.zip_dir)
    frames = [read_zip(p, int(p.stem.split("_")[1])) for p in paths]
    df = build(frames)
    rows = sum(len(f) for f in frames)
    print(f"{len(paths)} files, {rows:,} rows; {len(df):,} application ids with an abstract "
          f"(median {int(df['abstract_text'].str.len().median()):,} characters)")
    out = args.output_dir / "nih_abstracts.parquet"
    df.to_parquet(out, index=False, row_group_size=100_000)   # ~25 row groups, so Spark reads it in parallel
    print(f"  [SAVE] {out} ({out.stat().st_size / 1e6:,.0f} MB)")
    if not args.skip_upload:
        subprocess.run(["aws", "s3", "cp", str(out), S3_URI], check=True)
        print(f"  [UPLOAD] {S3_URI}")
    print("Next: the Awards job's NIH mapping reads it at its next run (sources/nih_exporter.sql).")


if __name__ == "__main__":
    main()
