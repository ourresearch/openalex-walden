"""iuk_ids.py (oxjob #2014): a paper-only record of Innovate UK that prints a project's Application Number, or its Project Number
in other words, folds into the project. Off unless config iuk_ids. Offline: the rendered SQL, and the rule run in DuckDB through
sqlglot on real rows of UKRI's 7 Dec 2026 list and real numbers printed by papers (12 Dec 2026)."""
import csv
import json
import pathlib

import duckdb
import pytest
import sqlglot

from test_nih_fold import RecordingC, load

ROOT = pathlib.Path(__file__).resolve().parents[1]
LIST = "s3://openalex-ingest/awards/innovateuk/innovateuk_projects_20261207.parquet"
ON = {"iuk_ids": {"list": LIST}}
ii = load("ii_t", ROOT / "lib" / "iuk_ids.py")
IUK = ii.IUK

KTP, CRD = ii.KTP_TYPE, "Collaborative R&D"
PROJECTS = [  # Project Number, Application Number, product type
    (104689, "00018181", CRD), (105014, "00022714", "Feasibility Studies"), (131770, "44781_321208", "Feasibility Studies"),
    (132071, "56436-414320", "Feasibility Studies"), (508345, "00008633", KTP), (508746, "00009043", KTP), (511066, "00010860", KTP),
    (104478, "00012947", CRD),       # not a KTP: papers printing KTP12947 mean another grant
    (10112072, "10112072", CRD), (48717, "48717", CRD), (100812, "BP110G", CRD), (133465, None, CRD), (10011439, "10011439", CRD),
    (900001, "77777-111111", CRD), (900002, "77777-111111", CRD),   # one Application Number on two projects
    (900003, "00102360", CRD), (102360, None, CRD)]                 # an Application Number that is another project's number


def spark(con, sql):
    return con.execute(sqlglot.transpile(sql, read="spark", write="duckdb")[0]).fetchall()


def read(numbers, projects=PROJECTS, not_held=()):
    """{printed number: the project it folds into, or None}, by the three statements the Nightly runs. `not_held`: on the list, no
    record of ours yet."""
    con = duckdb.connect()
    con.execute("CREATE TABLE list(project_number BIGINT, application_number VARCHAR, product_type VARCHAR)")
    con.executemany("INSERT INTO list VALUES (?,?,?)", [list(p) for p in projects])
    con.execute("CREATE TABLE own AS SELECT project_number+5000000000 stable_id, CAST(project_number AS VARCHAR) number FROM list")
    con.executemany("DELETE FROM own WHERE number=CAST(? AS VARCHAR)", [[p] for p in not_held or (0,)])
    con.execute("CREATE TABLE shells(award_key VARCHAR)")
    con.executemany("INSERT INTO shells VALUES (?)", [[n] for n in numbers])
    for name, sql in (("keys", ii.keys_sql("list", "own")), ("reads", ii.reads_sql("SELECT award_key FROM shells")),
                      ("targets", ii.targets_sql("reads", "keys"))):
        con.execute(f"CREATE TABLE {name} AS " + sqlglot.transpile(sql, read="spark", write="duckdb")[0])
    got = {k: t - 5000000000 for k, n, t in con.execute("SELECT award_key, n, target_id FROM targets").fetchall() if n == 1}
    return {n: got.get(n) for n in numbers}


FOLDS = [
    ("KTP008633", 508345), ("ktp 8633", 508345), ("KTP: 000010860", 511066), ("KTP Programme (KTP009043)", 508746),
    ("Knowledge Transfer Partnerships Ref: KTP010860", 511066), ("44781-321208", 131770), ("56436‐414320", 132071),
    ("TS 56436 - 414320", 132071), ("104689 / Application number: 18181", 104689), ("105014/22714", 105014),
    ("Innovate UK project 104689", 104689), ("UKRI10112072", 10112072), ("Innovate UK 2019, 105014", 105014)]
HELD = [
    "101120727",                        # nine digits: an EU number, never cut to project 10112072
    "REMEDY 48717", "18181", "8633",    # under 6 digits with no KTP and no pair
    "KTP508345",                        # its Project Number is no KTP number
    "KTP12947",                         # a KTP number; 104478's Application Number, and 104478 is no KTP
    "133465, KTP0096256", "ref 10011439, KTP number 13031",   # a second number the project doesn't explain
    "104689, 105014", "100812-RG58176", "56436-414320. TP No: 13207",
    "77777-111111", "102360A",          # two projects answer
    "10011439- TS /Z012007/1", "EP/104689/1", "G104689",       # a research council's number
    "NIHR104689", "104689/Z/14/Z", "WT104689MA",               # NIHR's, Wellcome's
    "RF\\ERE\\104689", "RF\\\\ERE\\\\104689",                  # the Royal Society's
    "KTP", "Smart Grant"]


def test_numbers_that_fold():
    assert read([n for n, _ in FOLDS]) == dict(FOLDS)


def test_numbers_that_stay():
    assert read(HELD) == dict.fromkeys(HELD)


def test_a_project_we_do_not_hold_yet_still_counts():
    """77777-111111 is two projects' Application Number: holding only one of them doesn't make it that one's."""
    assert read(["77777-111111", "Innovate UK 900002", "Innovate UK 900001"], not_held=[900002]) == {
        "77777-111111": None, "Innovate UK 900002": None, "Innovate UK 900001": 900001}


def build(config):
    mod = load("ba_ii", ROOT / "lib" / "build_awards.py")
    c = RecordingC(extra=("migration_manifest",), config={"package_root": str(ROOT), **config})
    mod.prepare(c); mod.allocate(c); mod.plan(c)
    return c, [n for n, _ in c.statements], dict(c.statements)


def test_off_renders_as_before_and_on_adds_one_route():
    _, off, q0 = build({})
    assert not [n for n in off if n.lower().startswith("iuk_")] and "fwf AS" not in q0["shell_targets"]
    _, _, f = build({"fwf_ids": {"aliases_on": []}})
    _, names, both = build({"fwf_ids": {"aliases_on": []}, **ON})
    route = f" UNION ALL SELECT s.observation_key,t.n,t.target_id FROM shells s JOIN dev.lab.ngr_s_iuk_targets t ON t.award_key=s.award_key WHERE s.funder_id={IUK}"
    assert both["shell_targets"].replace(route, "") == f["shell_targets"] != both["shell_targets"], "FWF's route is unchanged"
    c, names, q = build(ON)
    assert names.index("iuk_own") < names.index("iuk_keys") < names.index("iuk_targets") < names.index("shell_targets")
    assert "source_rank=1" in q["iuk_own"] and "IUK_LIST_COVERS_OWN" in c.checks
    assert "coalesce(g.n,0)=0 AND coalesce(h.n,0)=0 AND coalesce(fr.n,0)=1 THEN fr.target_id" in q["shell_targets"], "the last route"


def test_the_list_is_the_object_the_awards_job_reads():
    rows = {r["source"]: r for r in csv.DictReader(open(ROOT.parent / "sources.csv", encoding="utf-8"))}
    cfg = json.load(open(ROOT / "config.prod.json")).get("iuk_ids")
    assert rows["innovate_uk"]["s3_path"] == LIST
    assert cfg is None or cfg == {"list": rows["innovate_uk"]["s3_path"]}


@pytest.mark.parametrize("bad", ["s3://openalex-ingest/awards/nsf/x.parquet", "s3://openalex-ingest/awards/innovateuk/", "openalex.awards.x"])
def test_the_list_must_be_one_innovate_uk_object(bad):
    with pytest.raises(ValueError):
        build({"iuk_ids": {"list": bad}})


def test_a_dev_check_may_read_its_own_copy():
    sql = str(build({"iuk_ids": {"list": "openalex_dev.rohan_lab.iuk_list"}}))
    assert "FROM openalex_dev.rohan_lab.iuk_list s LEFT JOIN" in sql and "read_files" not in sql
