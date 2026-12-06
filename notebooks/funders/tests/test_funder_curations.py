"""Offline tests for the Funder Curations job (notebooks/funders/curations/funder_curations.py, oxjob #3033): the Spark SQL runs
on tiny DuckDB tables through sqlglot. Grant-number formats become safe regexes; the last curation per slot wins; an excluded
name beats an older alternate; a funder merge waits for staff; a reported grant is checked by a confirmation, the funder's
format or the reporter's own works, else held; an upload replaces the last one unless it would take too much away."""
import json
import pathlib
import sys
from datetime import datetime

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "curations"))
sys.path.insert(0, str(ROOT / "resolver"))

import funder_curations as fc
from funder_name_key import funder_name_key

duckdb = pytest.importorskip("duckdb")
sqlglot = pytest.importorskip("sqlglot")

T = {k: k for k in fc.TABLES}


def duck(sql):
    return sqlglot.transpile(sql, read="spark", write="duckdb")[0]


def db():
    con = duckdb.connect()
    con.create_function("funder_name_key", funder_name_key, ["VARCHAR"], "VARCHAR", null_handling="special")
    con.create_function("award_fits_format", lambda f, n: n is not None and n.upper().startswith("FITS"), ["BIGINT", "VARCHAR"], "BOOLEAN",
                        null_handling="special")
    con.execute("CREATE OR REPLACE MACRO xxhash64(x) AS hash(x)")
    con.execute("CREATE TABLE funders (funder_id BIGINT, display_name VARCHAR, ror_id VARCHAR, doi VARCHAR, merge_into_id BIGINT)")
    con.executemany("INSERT INTO funders VALUES (?, ?, ?, NULL, ?)",
                    [(1, "Canada Foundation for Innovation", "https://ror.org/000az4664", None), (2, "Austrian Science Fund", None, None),
                     (3, "CFI old record", None, 1)])
    con.execute("CREATE TABLE funder_field (curation_id VARCHAR, funder_id BIGINT, property VARCHAR, action VARCHAR, value VARCHAR, "
                "user_id VARCHAR, decided_by VARCHAR, created TIMESTAMP, watch_reason VARCHAR)")
    con.execute("CREATE TABLE author_award (curation_id VARCHAR, author_id BIGINT, property VARCHAR, action VARCHAR, value VARCHAR, "
                "award_id BIGINT, reported_funder_id BIGINT, reported_number VARCHAR, reported_title VARCHAR, user_id VARCHAR, "
                "decided_by VARCHAR, created TIMESTAMP, watch_reason VARCHAR)")
    con.execute("CREATE TABLE authors (id BIGINT, display_name VARCHAR, orcid VARCHAR)")
    con.executemany("INSERT INTO authors VALUES (?, ?, ?)", [(10, "Ana Researcher", None), (11, "Ben Other", "0000-0001-0000-0002")])
    con.execute("CREATE TABLE work_authors (work_id BIGINT, author_sequence INT, author_id BIGINT)")
    con.executemany("INSERT INTO work_authors VALUES (?, 0, ?)", [(500, 10), (501, 11)])
    con.execute("CREATE TABLE mentions (mention_id VARCHAR, work_id BIGINT, name_key VARCHAR)")
    con.execute("CREATE TABLE mention_numbers (mention_id VARCHAR, award_id VARCHAR)")
    con.execute("INSERT INTO mentions VALUES ('m1', 500, 'cfi')")
    con.execute("INSERT INTO mention_numbers VALUES ('m1', '3-4567')")
    con.execute("CREATE TABLE grobid (paper_id BIGINT, funder_id BIGINT, funder_award_id VARCHAR)")
    con.execute("INSERT INTO grobid VALUES (501, 2, 'P 31234-B30')")
    con.execute("CREATE TABLE funding_links (work_id BIGINT, target VARCHAR, evidence VARCHAR)")
    con.execute("INSERT INTO funding_links VALUES (500, 'award', 'NSERC RGPIN-2019-04213'), (500, 'funder', 'ZZ-1')")
    con.execute("CREATE TABLE upload (upload_id VARCHAR, funder_id BIGINT, row_number INT, funder_award_id VARCHAR, title VARCHAR, "
                "description VARCHAR, amount VARCHAR, currency VARCHAR, start_date DATE, end_date DATE, funder_scheme VARCHAR, "
                "funding_type VARCHAR, lead_investigator_given_name VARCHAR, lead_investigator_family_name VARCHAR, "
                "lead_investigator_orcid VARCHAR, institution_name VARCHAR, institution_ror VARCHAR, doi VARCHAR, "
                "landing_page_url VARCHAR, upload_agreed_at TIMESTAMP, upload_status VARCHAR, is_latest_upload BOOLEAN)")
    return con


def F(con, cid, funder, prop, action, value, day, kind="funder"):
    con.execute("INSERT INTO funder_field VALUES (?, ?, ?, ?, ?, 'u', ?, ?, NULL)", [cid, funder, prop, action, value, kind, datetime(2026, 12, day)])


def A(con, cid, author, value, day, action="add", kind="owner"):
    """A reported grant as users-api's view gives it: the JSON value, and its funder, number and title split out."""
    v = json.loads(value)
    funder = int(v["funder"].rsplit("F", 1)[1]) if v["funder"].rsplit("F", 1)[1].isdigit() else None
    con.execute("INSERT INTO author_award VALUES (?, ?, 'reported_awards', ?, ?, NULL, ?, ?, ?, 'u', ?, ?, NULL)",
                [cid, author, action, value, funder, v["number"], v["title"], kind, datetime(2026, 12, day)])


def keyed(con):
    sql = fc.funder_keyed_sql(T, key="funder_name_key")
    con.execute(f"CREATE OR REPLACE TABLE keyed AS {duck(sql)}")
    con.execute(f"CREATE OR REPLACE TABLE conflicts AS {duck(fc.name_conflicts_sql('keyed'))}")
    con.execute("CREATE OR REPLACE TABLE bad (curation_id VARCHAR, reason VARCHAR)")


# ---------- formats ----------
def test_an_example_number_becomes_a_shape_and_a_regex_that_agree():
    regex, why = fc.pattern_regex("P 31234-B30")
    assert why is None and regex == "^P[ ._/-]?[0-9]{5}[ ._/-]?B[0-9]{2}$"
    for number, ok in (("P31234-B30", True), ("p 31234 b30", True), ("P 3123-B30", False), ("X 31234-B30", False)):
        assert fc.fits(regex, number) is ok
        shape = __import__("re").sub("[0-9]", "9", __import__("re").sub("[ ._/-]", "", number.strip().upper()))
        assert (shape == fc.pattern_shape("P 31234-B30")) is ok, number


def test_a_regex_format_is_checked_before_it_runs_on_every_number():
    assert fc.pattern_regex("re:MOP-[0-9]{6}") == ("(?i)^(?:MOP-[0-9]{6})$", None)
    assert fc.pattern_regex("re:(a+)+")[1] == "unsafe_regex"
    assert fc.pattern_regex("re:(?<=x)y")[1] == "unsupported_regex"
    assert fc.pattern_regex("re:it's")[1] == "unsupported_regex"
    assert fc.pattern_regex("re:[0-9")[1] == "invalid_regex"
    assert fc.pattern_regex("re:" + "9" * 300)[1] == "too_long"
    assert fc.pattern_shape("re:MOP") is None


# ---------- funder curations ----------
def test_names_last_wins_and_an_excluded_name_beats_an_older_alternate():
    con = db()
    F(con, "alt1", 1, "alternate_names", "add", "Fondation canadienne pour l'innovation", 1)
    F(con, "alt2", 3, "alternate_names", "add", "CFI Canada", 1)                     # on the merged record: lands on 1
    F(con, "alt2rm", 1, "alternate_names", "remove", "cfi  canada", 2)              # same key, newer: removes it
    F(con, "alt3", 1, "alternate_names", "add", "Innovation Fund", 1)
    F(con, "ex1", 1, "excluded_names", "add", "innovation fund", 2)                 # newer exclusion of the same key
    F(con, "staff", 1, "excluded_names", "add", "CFI", 1, kind="staff")
    F(con, "nofunder", 99, "alternate_names", "add", "Nobody", 1)
    F(con, "blank", 1, "alternate_names", "add", "   ", 1)
    keyed(con)
    names = con.execute(duck(fc.names_sql("keyed", "conflicts")) + " ORDER BY 1").fetchall()
    assert [(n[0], n[2], n[3], n[4]) for n in names] == [
        ("cfi", 1, "excluded", "staff"),
        ("fondation canadienne pour linnovation", 1, "alternate", "funder"),
        ("innovation fund", 1, "excluded", "funder")]
    out = {r[0]: r[3:] for r in con.execute(duck(fc.funder_outcomes_sql("keyed", "conflicts", "bad"))).fetchall()}
    assert out["alt1"][1:3] == ("applied", None)
    assert out["alt2"][1:4] == ("outranked", "by_curation", "alt2rm")
    assert out["alt2rm"][1:3] == ("applied", "removed")
    assert out["alt3"][1:4] == ("outranked", "by_curation", "ex1")
    assert out["nofunder"][1:3] == ("rejected", "funder_not_found")
    assert out["blank"][1:3] == ("rejected", "invalid_value")


def test_descriptions_and_formats_last_wins_and_a_funder_merge_waits_for_staff():
    con = db()
    F(con, "d1", 1, "description", "replace", "Old text", 1)
    F(con, "d2", 1, "description", "replace", "New text", 2)
    F(con, "p1", 2, "award_id_patterns", "add", "P 31234-B30", 1)
    F(con, "p2", 2, "award_id_patterns", "add", "re:(a+)+", 1)
    F(con, "m1", 3, "merge_into", "add", "https://openalex.org/F2", 1)
    F(con, "m2", 2, "merge_into", "add", "https://openalex.org/F2", 1)                # into itself
    keyed(con)
    assert con.execute(duck(fc.descriptions_sql("keyed"))).fetchall()[0][:2] == (1, "New text")
    winners = sorted(r[1] for r in con.execute(duck(fc.pattern_winners_sql("keyed"))).fetchall())
    assert winners == ["P 31234-B30", "re:(a+)+"]
    con.execute("INSERT INTO bad VALUES ('p2', 'invalid_pattern:unsafe_regex')")
    out = {r[0]: r[3:] for r in con.execute(duck(fc.funder_outcomes_sql("keyed", "conflicts", "bad"))).fetchall()}
    assert out["d1"][1:4] == ("outranked", "by_curation", "d2")
    assert out["p1"][1] == "applied" and out["p2"][1:3] == ("rejected", "invalid_pattern:unsafe_regex")
    assert out["m1"][1:4] == ("held_unchecked", "staff_review", "https://openalex.org/F2")
    assert out["m2"][1:3] == ("rejected", "invalid_target")


# ---------- reported grants ----------
def reported(con):
    con.execute(f"CREATE OR REPLACE TABLE rk AS {duck(fc.reported_keyed_sql(T))}")
    con.execute("CREATE TABLE IF NOT EXISTS patterns (funder_id BIGINT, regex VARCHAR)")
    con.execute(f"CREATE OR REPLACE TABLE checks AS {duck(fc.reported_checks_sql('rk', 'patterns', T, fits_format='award_fits_format'))}")
    return {r[0]: r for r in con.execute("SELECT curation_id, status, checked_by, reason, raw_id, detail FROM checks").fetchall()}


def rep(funder, number, title="T"):
    return '{"funder": "https://openalex.org/F%d", "number": "%s", "title": "%s"}' % (funder, number, title)


def test_a_reported_grant_is_checked_only_when_a_check_passes_else_held():
    con = db()
    con.execute("CREATE TABLE patterns (funder_id BIGINT, regex VARCHAR)")
    con.execute("INSERT INTO patterns VALUES (2, ?)", [fc.pattern_regex("P 31234-B30")[0]])
    A(con, "inworks", 10, rep(1, "3-4567"), 1)                 # its number is in the reporter's own work's funding note
    A(con, "format", 10, rep(2, "P 99999-B11"), 1)             # fits FWF's format
    A(con, "udf", 10, rep(1, "FITS-1"), 1)                     # fits the format award_fits_format knows
    A(con, "nothing", 10, rep(1, "ZZ-1"), 1)                   # fits nothing, in no work's grant numbers: held
    A(con, "inside", 10, rep(1, "RGPIN 2019 04213"), 1)        # 6+ characters, inside a number the work's links wrote
    A(con, "notmine", 10, rep(2, "P 31234-B30x"), 1)           # Ben's work has P 31234-B30, not Ana's
    A(con, "confirm0", 11, rep(1, "ZZ-2"), 1)                  # Ben reports, CFI confirms the same row
    A(con, "confirm1", 11, rep(1, "zz 2"), 2, kind="staff")
    A(con, "gone", 11, rep(1, "ZZ-3"), 1)
    A(con, "gone2", 11, rep(1, "ZZ-3"), 2, action="remove")
    A(con, "nofunder", 11, rep(77, "1"), 1)
    got = reported(con)
    assert got["inworks"][1:3] == ("checked", "number_in_works")
    assert got["format"][1:3] == ("checked", "number_format")
    assert got["udf"][1:3] == ("checked", "number_format")
    assert got["nothing"][1:4] == ("held", None, "no_check_passed")
    assert got["inside"][1:3] == ("checked", "number_in_works")
    assert got["notmine"][1] == "held"
    assert got["confirm0"][1:4] == ("outranked", None, "by_curation") and got["confirm0"][5] == "confirm1"
    assert got["confirm1"][1:3] == ("checked", "confirmed")
    assert got["gone"][1] == "outranked" and got["gone2"][1:4] == ("removed", None, "removed")
    assert got["nofunder"][1:4] == ("rejected", None, "funder_not_found")
    # the checked ones are researcher grant rows, every reporter on them, keyed as the Awards job keys a funder's number
    con.execute(f"CREATE TABLE r AS {duck(fc.researcher_raw_sql('checks', 'rk', T))}")
    rows = {r[0]: r for r in con.execute("SELECT funder_award_id, provenance, priority, investigators, id, funder_id FROM r").fetchall()}
    assert set(rows) == {"3-4567", "P 99999-B11", "FITS-1", "zz 2", "RGPIN 2019 04213"}
    assert rows["3-4567"][1:3] == ("researcher", 0)
    assert rows["3-4567"][3][0]["family_name"] == "Researcher" and rows["3-4567"][3][0]["given_name"] == "Ana"
    assert rows["3-4567"][4] == got["inworks"][4]


def test_a_funder_curators_confirming_row_checks_a_reported_grant_and_the_owners_alone_does_not():
    """users-api's author view says who wrote a row (decided_by owner | funder | staff); a curator of the grant's funder may
    write the researcher's reported grant again, for its own funder: that confirms it, whatever the number looks like."""
    con = db()
    A(con, "owner_only", 10, rep(1, "QQ-77"), 1)                                   # fits nothing, in no work
    A(con, "own", 11, rep(1, "QQ-78"), 1)
    A(con, "funder_ok", 11, rep(1, "qq 78"), 2, kind="funder")                     # CFI's curator confirms Ben's report
    A(con, "own2", 10, rep(2, "ZZ-9"), 1)
    A(con, "funder_then_owner", 10, rep(2, "ZZ-9"), 3, kind="funder")             # FWF confirms, then Ana re-saves it
    A(con, "owner_again", 10, rep(2, "ZZ 9"), 4)
    got = reported(con)
    assert got["owner_only"][1:4] == ("held", None, "no_check_passed")
    assert got["funder_ok"][1:3] == ("checked", "confirmed") and got["own"][1] == "outranked"
    assert got["owner_again"][1:3] == ("checked", "confirmed")                     # a confirmation stays with the slot
    assert {r[0] for r in con.execute("SELECT curation_id FROM checks WHERE status = 'checked'").fetchall()} == {"funder_ok", "owner_again"}


# ---------- uploads ----------
def upload(con, uid, funder, day, numbers):
    """An agreed grants upload; the funder's newer ones become its latest (users-api's is_latest_upload)."""
    con.execute("UPDATE upload SET is_latest_upload = false WHERE funder_id = ?", [funder])
    con.executemany("INSERT INTO upload VALUES (?, ?, ?, ?, ?, NULL, ?, 'CAD', DATE '2020-01-01', NULL, NULL, NULL, 'Ana', 'Lead', NULL, "
                    "'Uni', 'https://ror.org/0abc', NULL, NULL, ?, 'agreed', true)",
                    [(uid, funder, i, n, f"Title {n}", "100", datetime(2026, 12, day)) for i, n in enumerate(numbers)])


def cur_table(con):
    con.execute(duck(f"CREATE TABLE cur {fc.RAW_DDL}"))


def load(con):
    con.execute(f"CREATE OR REPLACE TABLE d AS {duck(fc.upload_decisions_sql(T, 'cur'))}")
    con.execute(f"CREATE OR REPLACE TABLE nr AS {duck(fc.upload_raw_sql('d', T, 'cur'))}")
    dec = {r[0]: r[2:5] for r in con.execute("SELECT * FROM d").fetchall()}
    rows = sorted((r[0], r[1]) for r in con.execute("SELECT funder_id, funder_award_id FROM nr").fetchall())
    return dec, rows


def test_uploads_create_awards_and_a_newer_full_upload_replaces_the_older():
    con = db()
    cur_table(con)
    upload(con, "u1", 1, 1, ["A1", "A2", "A2", " "])
    dec, rows = load(con)
    assert dec["u1"] == ("loaded", None, 4) and rows == [(1, "A1"), (1, "A2")]
    r = con.execute("SELECT provenance, priority, amount, start_year, lead_investigator.affiliation.ids[1].id FROM nr WHERE funder_award_id='A1'").fetchone()
    assert r == ("funder_upload", 3, 100.0, 2020, "https://ror.org/0abc")
    # the newer upload replaces it (A2 goes, A3 comes); a funder with no new upload keeps its rows
    con.execute("INSERT INTO cur SELECT * FROM nr")
    con.execute("INSERT INTO cur (funder_id, funder_award_id, provenance) VALUES (2, 'P1', 'funder_upload')")
    upload(con, "u2", 3, 2, ["A1", "A3"])                      # filed under the merged record: it is the same funder
    dec, rows = load(con)
    assert dec["u2"][0] == "loaded" and rows == [(1, "A1"), (1, "A3"), (2, "P1")]


def test_an_upload_that_would_take_away_too_much_is_held_and_the_loaded_rows_stay():
    con = db()
    cur_table(con)
    con.execute("INSERT INTO cur (funder_id, funder_award_id, provenance) SELECT 1, 'N' || range, 'funder_upload' FROM range(2500)")
    upload(con, "u0", 1, 1, ["X"])                              # older: no longer the funder's latest
    upload(con, "u3", 1, 3, ["N1"])
    dec, rows = load(con)
    assert dec == {"u3": ("failed", "would_remove_2499_loaded_grants", 1)}
    assert len(rows) == 2500
    upload(con, "u4", 2, 4, ["   "])
    dec, _ = load(con)
    assert dec["u4"][:2] == ("failed", "no_readable_rows")


def test_curated_rows_an_upload_holds_are_not_repeated_by_a_report():
    con = db()
    con.execute("CREATE TABLE up_rows (funder_id BIGINT, funder_award_id VARCHAR, src VARCHAR)")
    con.execute("CREATE TABLE re_rows (funder_id BIGINT, funder_award_id VARCHAR, src VARCHAR)")
    con.execute("INSERT INTO up_rows VALUES (1, 'A1', 'upload')")
    con.execute("INSERT INTO re_rows VALUES (1, 'a1 ', 'researcher'), (1, 'B2', 'researcher')")
    got = sorted(con.execute(duck(fc.curated_raw_sql("SELECT * FROM re_rows", "SELECT * FROM up_rows"))).fetchall())
    assert got == [(1, "A1", "upload"), (1, "B2", "researcher")]


def test_the_notebook_creates_every_table_it_writes():
    nb = (ROOT / "FunderCurations.py").read_text()
    for key in ("names", "patterns", "descriptions", "outcomes", "checks", "loads"):
        assert key in fc.DDL
    assert "fc.RAW_DDL" in nb and "for key, cols in fc.DDL.items()" in nb
    assert 'raise RuntimeError("FUNDER CURATIONS' in nb


# ---------- the Funder Names job: excluded names and formats ----------
def run_views(con, path):
    for stmt in (ROOT / "resolver" / path).read_text().split(";\n"):
        body = "\n".join(l for l in stmt.splitlines() if not l.strip().startswith("--")).strip()
        if body:
            con.execute(duck(body.replace("CREATE OR REPLACE TEMP VIEW", "CREATE OR REPLACE VIEW")))


def resolver_db():
    con = duckdb.connect()
    con.execute("CREATE TABLE funder_mentions (mention_id VARCHAR, source VARCHAR, record_id VARCHAR, name_key VARCHAR, leaf_key VARCHAR)")
    con.executemany("INSERT INTO funder_mentions VALUES (?, 'crossref', ?, ?, ?)", [
        ("m1", "r1", "aha", None), ("m2", "r2", "american heart association", None), ("m3", "r3", "nih nhlbi", "aha"),
        ("m4", "r4", "austrian science fund", None), ("m5", "r4", "fonds", None)])
    con.execute("CREATE TABLE funder_mention_resolution (mention_id VARCHAR, source VARCHAR, record_id VARCHAR, funder_id BIGINT, hold_reason VARCHAR)")
    con.executemany("INSERT INTO funder_mention_resolution VALUES (?, 'crossref', ?, ?, NULL)",
                    [("m1", "r1", 1), ("m2", "r2", 1), ("m3", "r3", 1), ("m4", "r4", 2), ("m5", "r4", 3)])
    con.execute("CREATE TABLE funder_curated_names (name_key VARCHAR, raw_key VARCHAR, funder_id BIGINT, rule VARCHAR)")
    con.execute("INSERT INTO funder_curated_names VALUES ('aha', 'aha', 1, 'excluded'), ('aha', 'a.h.a.', 1, 'excluded'), ('fonds', 'fonds', 2, 'alternate')")
    con.execute("CREATE TABLE funder_mention_number_resolution (mention_id VARCHAR, award_id VARCHAR, funder_id BIGINT, kept BOOLEAN, reason VARCHAR)")
    con.executemany("INSERT INTO funder_mention_number_resolution VALUES (?, ?, ?, false, ?)", [
        ("m4", "P 31234-B30", 2, "held: cross-listed"), ("m5", "P 31234-B30", 3, "held: cross-listed"),
        ("m4", "XX1", 2, "held: cross-listed"), ("m4", "P 11111-B11", 2, "held: another funder on the record owns it")])
    con.execute("CREATE TABLE funder_curated_number_patterns (funder_id BIGINT, regex VARCHAR)")
    con.execute("INSERT INTO funder_curated_number_patterns VALUES (2, ?)", [fc.pattern_regex("P 31234-B30")[0]])
    return con


def test_an_excluded_name_blocks_the_match_whatever_answered_it():
    con = resolver_db()
    run_views(con, "funder_curations_names.sql")
    assert sorted(r[0] for r in con.execute("SELECT * FROM fc_excluded_mentions").fetchall()) == ["m1", "m3"]   # as written, and as a leaf


def test_a_cross_listed_number_that_fits_one_funders_format_is_kept_for_it():
    con = resolver_db()
    run_views(con, "funder_curations_numbers.sql")
    # P 31234-B30 is listed under FWF (2) and another funder (3) on r4: only FWF has the format; XX1 fits nothing; a number another
    # funder owns by its registry stays held
    assert con.execute("SELECT * FROM fc_pattern_numbers").fetchall() == [("m4", "P 31234-B30")]


def generator():
    import importlib.util
    spec = importlib.util.spec_from_file_location("gen", ROOT.parents[1] / "scripts" / "build_funder_resolver_notebook.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_switched_off_the_funder_names_job_is_unchanged_and_on_it_reads_the_curations_in_the_right_places():
    import subprocess
    gen = generator()
    subprocess.run([sys.executable, str(ROOT.parents[1] / "scripts" / "build_funder_resolver_notebook.py"), "--check"], check=True)
    assert json.loads((ROOT / "curations" / "rollout.json").read_text())["funder_names"] is False    # prod: off
    off = gen.build(on=False)
    assert not any("funder_curated" in t or "oxjob #3033" in t for t in off)                       # main's three notebooks
    res, num, fn = gen.build(on=True)
    assert "CREATE TABLE IF NOT EXISTS openalex.funders.funder_curated_names" in fn
    assert "CREATE TABLE IF NOT EXISTS openalex.funders.funder_curated_number_patterns" in fn
    own = res.index("CREATE OR REPLACE TABLE openalex.funders.funder_resolver_own_names")
    assert own < res.index("funder_curated_names WHERE rule = 'alternate')", own)
    assert res.index("CREATE OR REPLACE TABLE openalex.funders.funder_resolver_names") < res.index("MERGE INTO openalex.funders.funder_resolver_names")
    assert res.index("CREATE OR REPLACE TABLE openalex.funders.funder_resolver_lookup") < res.index("MERGE INTO openalex.funders.funder_resolver_lookup")
    assert res.index("MERGE INTO openalex.funders.funder_resolver_names") < res.index("funder_resolver_loose_names AS")
    assert (num.index("the final answers are not this run") < num.index("MERGE INTO openalex.funders.funder_mention_resolution")
            < num.index("funder_resolver_step_fr_record_funders AS") < num.index("MERGE INTO openalex.funders.funder_mention_number_resolution"))
    # removing the switch's additions from the on-text gives the off-text: the switch adds statements and changes nothing else
    assert len(res) > len(off[0]) and len(num) > len(off[1]) and len(fn) > len(off[2])


def test_the_check_run_writes_only_its_own_copies():
    import re
    check = (ROOT / "FunderCurationsCheck.sql").read_text()
    assert check == generator().check_notebook()
    targets = re.findall(r"^(?:MERGE INTO|CREATE OR REPLACE TABLE) (\S+)", check, re.M)
    assert targets and all(t.startswith("openalex.funders.fcheck_") for t in targets), targets
    ddl = re.findall(r"^CREATE TABLE IF NOT EXISTS (\S+)", check, re.M)
    assert ddl == ["openalex.funders.funder_curated_names", "openalex.funders.funder_curated_number_patterns"]
    # every statement the switch adds is in the check, on a copy
    res, num, _ = generator().build(on=True)
    for stmt in ("UNION ALL SELECT name_key, raw_key, funder_id, false FROM openalex.funders.funder_curated_names",
                 "cur AS (SELECT DISTINCT regexp_replace(raw_key, ' +', ' ') raw_key", "WHEN MATCHED THEN DELETE",
                 "t.hold_reason = 'excluded_by_funder'", "t.reason = 'fits the funder''s own format'"):
        assert stmt in check and (stmt in res or stmt in num)
