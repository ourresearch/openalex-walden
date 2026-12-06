"""Offline tests for the per-funder exports (notebooks/funders/curations/funder_exports.py, oxjob #3033): the Data health payload
and the suggested claims, from tiny DuckDB stand-ins of the served grants, the funding links and the name matcher's answers."""
import json
import pathlib
import sys
from datetime import datetime

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "curations"))

import funder_curations as fc
import funder_exports as fx

duckdb = pytest.importorskip("duckdb")
sqlglot = pytest.importorskip("sqlglot")

T = {k: k for k in fx.TABLES}
PERSON = "STRUCT(orcid VARCHAR, author STRUCT(id VARCHAR), affiliation STRUCT(name VARCHAR, ids STRUCT(id VARCHAR, type VARCHAR)[]))"


def duck(sql):
    return sqlglot.transpile(sql, read="spark", write="duckdb")[0]


def db():
    con = duckdb.connect()
    con.execute("CREATE OR REPLACE MACRO xxhash64(x) AS hash(x)")
    con.execute(f"""CREATE TABLE awards (id BIGINT, funder_id BIGINT, funder_award_id VARCHAR, display_name VARCHAR, description VARCHAR,
        amount DOUBLE, currency VARCHAR, start_date DATE, end_date DATE, start_year BIGINT, end_year BIGINT, funder_scheme VARCHAR,
        funding_type VARCHAR, lead_investigator STRUCT(family_name VARCHAR), investigators_full {PERSON}[],
        institution_awarded STRUCT(id VARCHAR, ror VARCHAR)[], doi VARCHAR, landing_page_url VARCHAR, funded_outputs_count BIGINT,
        provenance VARCHAR, created_date TIMESTAMP)""")
    full = [{"orcid": "0000-0001", "author": {"id": "https://openalex.org/A1"}, "affiliation": {"name": "Uni", "ids": [{"id": "r", "type": "ROR"}]}}]
    rows = [
        (1, 7, "MOP-123456", "A long enough grant title one", "d", 10.0, "CAD", None, None, 2019, 2022, "s", "grant", {"family_name": "X"},
         full, [{"id": "https://openalex.org/I1", "ror": "https://ror.org/1"}], "10.1/x", "https://x", 3, "cihr_opendata", datetime(2026, 10, 2)),
        (2, 7, "MOP 123456", "A long enough grant title two", None, None, None, None, None, 2019, None, None, None, None,
         [], [], None, None, 0, "crossref_work_funders", datetime(2026, 11, 5)),
        (3, 7, "XYZ", "A long enough grant title one", None, None, None, None, None, 2019, None, None, None, None,
         None, None, None, None, 0, "funder_upload", datetime(2026, 11, 6)),
        (4, 8, "MOP-999999", "Someone else's grant", None, None, None, None, None, 2020, None, None, None, None,
         None, None, None, None, 5, "nsf", datetime(2026, 11, 6)),
    ]
    con.executemany("INSERT INTO awards VALUES (" + ",".join("?" * 21) + ")", rows)
    con.execute("CREATE TABLE links (work_id BIGINT, target VARCHAR, funder_id BIGINT, award_id BIGINT, source VARCHAR, evidence VARCHAR, status VARCHAR)")
    con.executemany("INSERT INTO links VALUES (?, ?, ?, ?, ?, NULL, ?)", [
        (100, "award", 7, 1, "crossref_deposit", "served"), (100, "funder", 7, None, "fulltext", "served"),
        (101, "funder", 7, None, "fulltext", "served"), (102, "funder", 7, None, "person", "removed"),
        (103, "award", 8, 4, "funder_list", "served")])
    con.execute("CREATE TABLE funders (funder_id BIGINT, display_name VARCHAR, ror_id VARCHAR, merge_into_id BIGINT)")
    con.executemany("INSERT INTO funders VALUES (?, ?, ?, ?)", [(7, "CIHR", "https://ror.org/01gavpb45", None),
                    (9, "CIHR", None, None), (8, "NSF", None, None), (10, "Old", "https://ror.org/01gavpb45", 7)])
    con.execute("CREATE TABLE mentions (mention_id VARCHAR, work_id BIGINT, name_key VARCHAR)")
    con.execute("CREATE TABLE mention_numbers (mention_id VARCHAR, award_id VARCHAR)")
    con.execute("CREATE TABLE number_resolution (mention_id VARCHAR, award_id VARCHAR, funder_id BIGINT, kept BOOLEAN)")
    con.execute("CREATE TABLE resolution (mention_id VARCHAR, funder_id BIGINT)")
    con.executemany("INSERT INTO mentions VALUES (?, ?, ?)", [("m1", 100, "cihr"), ("m2", 101, "cihr"), ("m3", 104, "canadian health research")])
    con.executemany("INSERT INTO mention_numbers VALUES (?, ?)", [("m1", "MOP-123456"), ("m2", "PJT-1"), ("m3", "MOP-555555")])
    con.executemany("INSERT INTO number_resolution VALUES (?, ?, 7, true)", [("m1", "MOP-123456"), ("m2", "PJT-1")])
    con.executemany("INSERT INTO resolution VALUES (?, ?)", [("m1", 7), ("m2", 7), ("m3", None)])
    con.execute("CREATE TABLE patterns (funder_id BIGINT, pattern VARCHAR, regex VARCHAR, shape VARCHAR, curation_id VARCHAR, created TIMESTAMP)")
    con.execute("INSERT INTO patterns VALUES (7, 'MOP-123456', ?, ?, 'p', NULL)", [fc.pattern_regex("MOP-123456")[0], fc.pattern_shape("MOP-123456")])
    con.execute("CREATE TABLE names (name_key VARCHAR, raw_key VARCHAR, funder_id BIGINT, rule VARCHAR)")
    con.execute("INSERT INTO names VALUES ('canadian health research', 'x', 7, 'alternate')")
    con.execute("CREATE TABLE outcomes (curation_id VARCHAR, kind VARCHAR, property VARCHAR, funder_id BIGINT, outcome VARCHAR, reason VARCHAR, detail VARCHAR, effect_live BOOLEAN)")
    con.execute("INSERT INTO outcomes VALUES ('m', 'funder_field', 'merge_into', 7, 'held_unchecked', 'staff_review', 'https://openalex.org/F8', false)")
    return con


def payloads(con, sql):
    return {r[0]: json.loads(r[1]) for r in con.execute(duck(sql)).fetchall()}


def test_data_health_payload():
    con = db()
    con.execute(f"CREATE TABLE flags AS {duck(fx.flags_sql(T))}")
    h = payloads(con, fx.data_health_sql("flags", T, run_date="DATE '2026-12-07'"))[7]
    assert h["funder"] == "https://openalex.org/F7" and h["as_of"] == "2026-12-07"
    assert h["records"]["total"] == 3
    assert h["records"]["by_start_year"] == [{"year": 2019, "records": 3, "with_output": 1, "share_with_output": 0.3333}]
    assert [m["month"] for m in h["records"]["by_created_month"]] == ["2026-10", "2026-11"]
    assert {(p["source"], p["records"]) for p in h["by_provenance"]} == {("funder_data", 1), ("paper_metadata", 1), ("funder_upload", 1)}
    c = h["completeness"]
    assert list(c) == list(fx.FIELDS)
    assert c["title"] == 1.0 and c["amount"] == 0.3333 and c["investigator_orcid"] == 0.3333 and c["institution_ror"] == 0.3333
    assert h["completeness_counts"]["doi"] == 1
    assert h["works_naming_funder"] == {"works": 2, "with_number": 1, "share_with_number": 0.5}   # 102's funder was removed
    issues = h["issues"]
    assert issues["unresolved_numbers"] == {"count": 1, "top": [{"number": "PJT-1", "works": 1}]}
    groups = {g["reason"]: g["ids"] for g in issues["likely_duplicates"]["groups"]}
    assert groups == {"same_number": ["https://openalex.org/G1", "https://openalex.org/G2"],
                      "same_title_and_year": ["https://openalex.org/G1", "https://openalex.org/G3"]}
    assert issues["numbers_not_fitting_formats"]["count"] == 1 and issues["numbers_not_fitting_formats"]["checked"] == 3
    assert {(r["id"], r["reason"]) for r in issues["duplicate_funder_records"]} == {("https://openalex.org/F9", "same_name"),
                                                                                    ("https://openalex.org/F8", "merge_requested")}


def test_suggested_claims():
    con = db()
    s = payloads(con, fx.suggested_claims_sql(T))[7]
    assert s["grants"]["count"] == 1
    assert s["grants"]["top"][0]["award"] == "https://openalex.org/G4" and s["grants"]["top"][0]["current_funder"] == "https://openalex.org/F8"
    assert s["unresolved_numbers"] == {"count": 1, "top": [{"number": "MOP-555555", "works": 1, "reason": "curated_name"}]}


def test_link_sources_and_merge_statement_shape():
    con = db()
    rows = con.execute(duck(fx.link_sources_sql(T))).fetchall()
    assert len(rows) == 5 and {r[4] for r in rows} >= {"person", "fulltext"}
    m = fx.merge_exports_sql("tonight", T)
    assert "WHEN NOT MATCHED BY SOURCE THEN DELETE" in m and "x.changed_run_date=current_date()" in m
    nb = (ROOT / "FunderExports.py").read_text()
    assert nb.index("merge_exports_sql") < nb.index("INSERT INTO {T['runs']}")        # the run row is written last
