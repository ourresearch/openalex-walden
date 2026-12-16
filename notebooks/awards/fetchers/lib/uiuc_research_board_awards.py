"""Illinois Campus Research Board awards (University of Illinois Urbana-Champaign), monthly. No key needed.

The Campus Research Board (OVCR) lists its past awards on crb.research.illinois.edu/past-awards. That page reads a
public JSON API on researchboard.research.illinois.edu:
  1. GET /API/GetPastRBAwards.aspx?FY=All     -> the fiscal years it offers: [{"FY": "2014"}, ..., {"FY": "2027"}]
  2. GET /API/GetPastRBAwards.aspx?FY=<year>  -> that year's awards, one GET per listed year
Each award: LogID (the award number papers cite, e.g. RB24096), PI ("Family, Given"), FY, Title, AwardedBeckman
("True"/"False": designated an Arnold O. Beckman Award), SubCommittee, College, Department, Abstract and FinalReport
(both always null in the list; the page fetches them per award with ?LogID=, which this module does not call).
Every field is kept as published, one string column each, so walden's sources/uiuc_research_board.sql picks fields.
One request every 10 s: crb.research.illinois.edu's robots.txt sets Crawl-delay 10 (the API host has no robots.txt).
Fails closed on: a year list that is not contiguous or misses FIRST_FY; an award with fields other than FIELDS (a changed
API, for review); an award whose FY is not the year asked for; a LogID that is not RB + 5 digits or repeats; a blank
title or PI; a listed year other than the newest with no awards; fewer than MIN_ROWS awards in all.
The API's own total (awards per listed year) is recorded in the parquet footer (key openalex.funder_total) for the gate.
"""
import json
import re
import time
from datetime import datetime, timezone
from urllib.parse import urlencode

import pyarrow as pa
import pyarrow.parquet as pq

from award_fetch import check_disk, download, http_session, run
from award_schemas import UIUC_RESEARCH_BOARD_SCHEMA

API_URL = "https://researchboard.research.illinois.edu/API/GetPastRBAwards.aspx"
REQUEST_DELAY = 10         # seconds before each request after the first (Crawl-delay 10)
FIRST_FY = 2014            # the oldest year the API lists (FY2010-2013 answer an empty list)
MIN_ROWS = 1300            # measured 2026-11-30: 1,365 awards, FY2014-2027
LOG_ID = re.compile(r"RB[0-9]{5}")
# The API's field -> the parquet column; any other field (or a missing one) refuses the snapshot for review.
FIELDS = {
    "LogID": "log_id",
    "FY": "fiscal_year",
    "PI": "pi",
    "Title": "title",
    "AwardedBeckman": "awarded_beckman",
    "SubCommittee": "sub_committee",
    "College": "college",
    "Department": "department",
    "Abstract": "abstract",
    "FinalReport": "final_report",
}


def as_text(value):
    return None if value is None else str(value)


def get_json(session, directory, params):
    check_disk(directory)
    raw = directory / "page.json"
    download(session, f"{API_URL}?{urlencode(params)}", raw)
    try:
        return json.loads(raw.read_bytes().decode("utf-8-sig"))   # served as text/html
    finally:
        raw.unlink(missing_ok=True)


def fiscal_years(payload):
    if not isinstance(payload, list) or not payload or not all(isinstance(i, dict) and set(i) == {"FY"} for i in payload):
        raise ValueError("Research Board FY=All: not a list of {FY} items")
    years = sorted(int(i["FY"]) for i in payload if re.fullmatch(r"[0-9]{4}", str(i["FY"])))
    if len(years) != len(payload) or len(set(years)) != len(years):
        raise ValueError(f"Research Board FY=All: unreadable or repeated years {payload}")
    if years[0] > FIRST_FY or years != list(range(years[0], years[-1] + 1)):
        raise ValueError(f"Research Board FY=All lists {years}: expected every year from {FIRST_FY} without a gap")
    return years


def award_row(award, year, downloaded_at):
    if not isinstance(award, dict) or set(award) != set(FIELDS):
        keys = sorted(award) if isinstance(award, dict) else type(award).__name__
        raise ValueError(f"Research Board FY{year}: award fields changed ({keys}); review before loading")
    row = {column: as_text(award[field]) for field, column in FIELDS.items()}
    if row["fiscal_year"] != str(year):
        raise ValueError(f"Research Board FY{year}: award {row['log_id']} says FY {row['fiscal_year']}")
    if not LOG_ID.fullmatch(row["log_id"] or ""):
        raise ValueError(f"Research Board FY{year}: LogID {row['log_id']!r} is not RB + 5 digits")
    for column in ("title", "pi"):
        if not (row[column] or "").strip():
            raise ValueError(f"Research Board FY{year}: award {row['log_id']} has no {column}")
    row["source_url"] = f"{API_URL}?{urlencode({'FY': year})}"
    row["downloaded_at"] = downloaded_at
    return row


def fetch_rows(session, directory):
    downloaded_at = datetime.now(timezone.utc).isoformat()
    years = fiscal_years(get_json(session, directory, {"FY": "All"}))
    rows, per_year = {}, {}
    for year in years:
        time.sleep(REQUEST_DELAY)
        awards = get_json(session, directory, {"FY": year})
        if not isinstance(awards, list):
            raise ValueError(f"Research Board FY{year}: not a list")
        if not awards and year != years[-1]:
            raise ValueError(f"Research Board FY{year}: no awards for a year it lists; refusing a partial snapshot")
        for award in awards:
            row = award_row(award, year, downloaded_at)
            if row["log_id"] in rows:
                raise ValueError(f"Research Board FY{year}: LogID {row['log_id']} repeats "
                                 f"(also FY{rows[row['log_id']]['fiscal_year']})")
            rows[row["log_id"]] = row
        per_year[str(year)] = len(awards)
    if len(rows) < MIN_ROWS:
        raise ValueError(f"Research Board: {len(rows)} awards, fewer than {MIN_ROWS}; refusing a partial snapshot")
    print(f"Research Board: FY{years[0]}-FY{years[-1]}, {len(rows)} awards {per_year}", flush=True)
    return rows, per_year


def build(directory):
    output = directory / "uiuc_research_board.parquet"
    with http_session() as session:
        session.headers.update({"User-Agent": "OpenAlex-Ingest/1.0 (+https://openalex.org)",
                                "Accept": "application/json"})
        rows, per_year = fetch_rows(session, directory)
    schema = UIUC_RESEARCH_BOARD_SCHEMA.with_metadata({"openalex.funder_total": json.dumps(
        {"measure": "Research Board API awards per listed fiscal year", "value": sum(per_year.values()),
         "fiscal_years": per_year})})   # the gate compares rows with it
    pq.write_table(pa.Table.from_pylist([rows[k] for k in sorted(rows)], schema=schema), output)
    print(f"Research Board: {len(rows)} awards written "
          f"({sum(1 for r in rows.values() if r['awarded_beckman'] == 'True')} Beckman)", flush=True)
    return output


def main(target=None):
    # Ceiling on new awards per monthly run: the Board's largest fiscal year is 141 awards (FY2014); a year's
    # rounds can't add more than that.
    run("uiuc_research_board", build, UIUC_RESEARCH_BOARD_SCHEMA, target, ids=("log_id",), max_new=150)


if __name__ == "__main__":
    main()
