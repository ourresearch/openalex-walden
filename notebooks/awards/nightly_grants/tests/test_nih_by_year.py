"""NIH amounts by year (oxjob #2326 decision 6): each NIH project record lists its funded year records, adding up to `amount`.

Wiring tests need nothing but pytest; the SQL tests run the fold's own statements in DuckDB (skipped without duckdb/sqlglot)."""
import json

import pytest

from test_nih_fold import ROOT, RecordingC
from test_award_country import Fixture, PAYLOAD
import award_country
import award_investigators
import create_api
import nih_fold
import org_id_rors
import sync_awards

PREFIX = "s3://openalex-ingest/awards/nih_reporter/"
CONFIG = json.loads((ROOT / "config.prod.json").read_text())


def fold(**settings):
    c = RecordingC(extra=("migration_manifest",), nih=True, config={"nih_fold": settings})
    c.nih = True
    nih_fold.project(c)
    return c


def test_prod_config_lists_the_years_from_the_nih_feed_the_awards_job_reads():
    # the code ships first with the switch off; the one-line switch (kit step `switch`) follows the mapping PUT
    by_year = dict(CONFIG["nih_fold"])
    assert by_year in ({"amount": "sum"}, {"amount": "sum", "by_year": PREFIX})
    sources = (ROOT.parents[1] / "awards" / "sources.csv").read_text()
    assert f"nih_exporter,3," in sources and f",{PREFIX}," in sources     # same prefix as the Awards job's nih_exporter row


def test_off_by_default_and_only_on_top_of_the_sum():
    c = fold(amount="sum")
    assert "nih_by_year" not in dict(c.statements) and "NIH_BY_YEAR_ADDS_UP" not in c.checks
    assert nih_fold.by_year_relation(c) == nih_fold.EMPTY_BY_YEAR
    for bad in ({"amount": "null", "by_year": PREFIX}, {"amount": "elected", "by_year": PREFIX},
                {"amount": "sum", "by_year": "openalex.awards.nih_grants_raw"}, {"amount": "sum", "by_year": PREFIX.rstrip("/")}):
        with pytest.raises(RuntimeError, match="NIH_FOLD_SETTINGS"):
            fold(**bad)


def test_without_nih_pairs_the_field_is_empty_for_every_award():
    c = RecordingC(config={"nih_fold": {"amount": "sum", "by_year": PREFIX}})
    c.nih = False                       # no NIH pair in the list tonight: the fold does not run
    assert nih_fold.by_year_relation(c) == nih_fold.EMPTY_BY_YEAR


def test_on_the_list_reads_the_summed_rows_and_every_object_of_the_feed():
    c = fold(amount="sum", by_year=PREFIX)
    q = dict(c.statements)
    assert nih_fold.by_year_relation(c) == "dev.lab.ngr_s_nih_by_year"
    fy = q["nih_fiscal_year"]
    assert f"read_files('{PREFIX}*.parquet',format=>'parquet')" in fy
    # every object, not only the newest: the Nightly reads the feed outside the Awards job's content gate, so it must not
    # depend on which object that gate took (a held or cut-short newer object, or one landing after the 13:30 run)
    assert "max_by(_metadata.file_path" not in fy and "_metadata.file_path=" not in fy.replace(" ", "")
    assert "max_by(fiscal_year,o)" in fy and "struct(_metadata.file_modification_time,_metadata.file_path) o" in fy
    assert "(subproject_id IS NULL OR trim(subproject_id)='')" in fy and "AND fy IS NOT NULL" in fy
    assert "nih_fiscal_year_objects_disagree" in c.counts and "NIH_FISCAL_YEAR_OBJECTS_FUSE" in c.checks
    by = q["nih_by_year"]
    assert "FROM dev.lab.ngr_s_nih_obs o JOIN dev.lab.ngr_s_nih_year_cost y USING(observation_key)" in by   # the sum's own rows
    assert "LEFT JOIN dev.lab.ngr_s_nih_fiscal_year f ON f.number=o.number" in by
    assert {"NIH_BY_YEAR_ADDS_UP", "NIH_BY_YEAR_ONLY_PROJECTS", "NIH_BY_YEAR_FISCAL_YEAR_FUSE"} <= set(c.checks)
    assert {"nih_by_year_projects", "nih_by_year_entries", "nih_by_year_no_fiscal_year", "nih_by_year_no_cost",
            "nih_fiscal_year_twice"} <= set(c.counts)
    names = [n for n, _ in c.statements]
    assert names.index("awards_candidate") < names.index("nih_by_year") < names.index("NIH_BY_YEAR_ADDS_UP")
    # the amount itself is untouched by the switch
    assert q["awards_candidate"] == dict(fold(amount="sum").statements)["awards_candidate"]


def test_a_pinned_object_is_read_as_named():
    """If a bad weekly object lands, by_year can name the last good one (as a frozen Awards row names its object)."""
    obj = PREFIX + "2026-11-18.parquet"
    fy = dict(fold(amount="sum", by_year=obj).statements)["nih_fiscal_year"]
    assert f"FROM read_files('{obj}',format=>'parquet') WHERE (subproject_id IS NULL" in fy and "max_by" not in fy
    pinned = fold(amount="sum", by_year=obj)
    assert "nih_fiscal_year_objects_disagree" not in pinned.counts and "NIH_FISCAL_YEAR_OBJECTS_FUSE" not in pinned.checks


# ---------- the fiscal year per number, over the feed's objects, in DuckDB ----------

def fiscal_years(objects):
    """Run the prefix's nih_fiscal_year statement in DuckDB over planted objects: {path: (mtime, [(number, fy, subproject)])}."""
    duckdb = pytest.importorskip("duckdb")
    sqlglot = pytest.importorskip("sqlglot")
    con = duckdb.connect()
    con.execute("""CREATE TABLE feed (full_project_num VARCHAR, fy VARCHAR, subproject_id VARCHAR,
        _metadata STRUCT(file_path VARCHAR, file_modification_time TIMESTAMP))""")
    for path, (mtime, rows) in objects.items():
        for number, fy, sub in rows:
            con.execute("INSERT INTO feed VALUES (?, ?, ?, {'file_path': ?, 'file_modification_time': ?::TIMESTAMP})",
                        [number, fy, sub, PREFIX + path, mtime])
    sql = dict(fold(amount="sum", by_year=PREFIX).statements)["nih_fiscal_year"]
    sql = sql.replace(f"read_files('{PREFIX}*.parquet',format=>'parquet')", "feed")
    rows = con.execute(sqlglot.transpile(sql, read="spark", write="duckdb")[0]).fetchall()
    return {n: (fy, years, objs) for n, fy, years, objs in rows}


def test_a_number_keeps_its_year_whichever_object_the_awards_gate_took():
    nov = ("2026-11-18 00:00:00", [("5R01CA000001-02", "2012", None), ("1R01CA000001-01", "2011", None),
                                   ("5U01HL000003-04", "2026", None), ("5U01HL000003-04", "2025", None),    # two years: max, as before
                                   ("U54CA000009-01", "2019", "0005"), ("  ", "2020", None)])               # sub-project, blank: not read
    # a later weekly object, cut short (the gate holds it): it lacks two numbers and adds a new year record
    dec = ("2026-12-14 06:30:00", [("5R01CA000001-02", "2012", None), ("5R01CA000002-01", "2027", None)])
    years = fiscal_years({"2026-11-18.parquet": nov, "2026-12-14.parquet": dec})
    assert years == {"5R01CA000001-02": (2012, 1, 1), "1R01CA000001-01": (2011, 1, 1), "5U01HL000003-04": (2026, 2, 1),
                     "5R01CA000002-01": (2027, 1, 1)}
    # today's rule would have read only the newest object: two of the numbers raw holds would lose their year
    assert set(years) - {n for n, _, _ in dec[1]} == {"1R01CA000001-01", "5U01HL000003-04"}


def test_the_newest_object_listing_a_number_gives_its_year_and_the_disagreement_is_counted():
    # NIH re-dates a few numbers (75N93019C00052-P00029-9999-1: FY2025 in the 2025 file, FY2026 in the 18 Nov 2026 file)
    nov = ("2026-11-18 00:00:00", [("75N93019C00052-P00029-9999-1", "2025", None)])
    dec = ("2026-12-14 06:30:00", [("75N93019C00052-P00029-9999-1", "2026", None)])
    assert fiscal_years({"2026-11-18.parquet": nov, "2026-12-14.parquet": dec}) == {"75N93019C00052-P00029-9999-1": (2026, 1, 2)}
    tie = ("2026-11-18 00:00:00", [("75N93019C00052-P00029-9999-1", "2024", None)])   # same time: the path decides (z... sorts last)
    assert fiscal_years({"2026-11-18.parquet": nov, "z-2026-11-18.parquet": tie}) == {"75N93019C00052-P00029-9999-1": (2024, 1, 2)}


def test_a_newer_object_without_a_year_does_not_take_one_away():
    nov = ("2026-11-18 00:00:00", [("5R01CA000001-02", "2012", None)])
    dec = ("2026-12-14 06:30:00", [("5R01CA000001-02", None, None)])
    assert fiscal_years({"2026-11-18.parquet": nov, "2026-12-14.parquet": dec}) == {"5R01CA000001-02": (2012, 1, 1)}


def fuse_fails(disagree, total):
    """Run NIH_FISCAL_YEAR_OBJECTS_FUSE in DuckDB over a nih_fiscal_year of `total` numbers, `disagree` of them changing year."""
    duckdb = pytest.importorskip("duckdb")
    sqlglot = pytest.importorskip("sqlglot")
    con = duckdb.connect()
    con.execute("CREATE TABLE fy AS SELECT 'N' || i::VARCHAR number, CASE WHEN i < ? THEN 2 ELSE 1 END object_years FROM range(?) t(i)",
                [disagree, total])
    sql = dict(fold(amount="sum", by_year=PREFIX).statements)["NIH_FISCAL_YEAR_OBJECTS_FUSE"].replace("dev.lab.ngr_s_nih_fiscal_year", "fy")
    return bool(con.execute(sqlglot.transpile(sql, read="spark", write="duckdb")[0]).fetchall())


def test_the_fuse_stops_a_night_whose_newer_object_changes_many_years():
    assert not fuse_fails(44, 2_400_000) and not fuse_fails(100, 5_000)   # NIH's own re-dating; the 100 floor
    assert fuse_fails(24_001, 2_400_000) and fuse_fails(101, 5_000)        # past max(100, 1%): a newer object with wrong years


def test_disagreeing_objects_are_counted_from_the_per_number_count():
    seen = {}

    class C(RecordingC):
        def count(self, name, relation):
            seen[name] = relation; return super().count(name, relation)
    c = C(extra=("migration_manifest",), nih=True, config={"nih_fold": {"amount": "sum", "by_year": PREFIX}})
    c.nih = True
    nih_fold.project(c)
    assert seen["nih_fiscal_year_objects_disagree"] == "(SELECT number FROM dev.lab.ngr_s_nih_fiscal_year WHERE object_years>1) x"


def test_api_payload_serves_the_list_and_hashes_it_only_when_present():
    src = (ROOT / "lib/create_api.py").read_text()
    assert "template.replace('{AMOUNTS_BY_YEAR}',nih_fold.by_year_relation(c))" in src
    assert "COALESCE(aby.amounts_by_year, ARRAY()) AS amounts_by_year" in PAYLOAD
    assert "LEFT JOIN {AMOUNTS_BY_YEAR} aby ON aby.id = oa.id" in PAYLOAD
    cols = set(create_api.FLOW_COLUMNS) | set(create_api.LINK_COLUMNS) | {"recipients_full"} | set(create_api.ENRICH_COLUMNS)
    old = create_api.hash_expression("h", cols)
    assert create_api.hash_expression("h", cols | {"amounts_by_year"}) == (
        f"CASE WHEN coalesce(size(amounts_by_year),0)=0 THEN {old} "
        f"ELSE xxhash64(concat_ws('|',CAST(({old}) AS STRING),to_json(amounts_by_year))) END")


def test_sync_refuses_until_the_list_is_mapped_once_the_switch_is_on():
    from test_nightly_grants import _field_mapping
    want = {"amounts_by_year.year": "integer", "amounts_by_year.amount": "double", "amounts_by_year.currency": "keyword",
            "amounts_by_year.funder_award_id": "keyword"}
    on, off = {"nih_fold": {"amount": "sum", "by_year": PREFIX}}, {"nih_fold": {"amount": "sum"}}
    assert {f: m["type"] for f, m in sync_awards.required_mappings(on).items() if f.startswith("amounts_by_year")} == want
    assert sync_awards.required_mappings(off) == sync_awards.AWARD_FIELD_MAPPINGS == sync_awards.required_mappings({})
    by_year = {"nih_fold": dict(CONFIG["nih_fold"])}
    assert sync_awards.required_mappings(by_year) == sync_awards.required_mappings(on if "by_year" in CONFIG["nih_fold"] else off)
    live = _field_mapping()                                                   # today's index: no amounts_by_year yet
    assert sync_awards.mapping_mismatches(live, "awards-v4", sync_awards.required_mappings(off)) == []   # the code lands first
    assert sync_awards.mapping_mismatches(live, "awards-v4", sync_awards.required_mappings(on)) == sorted(want)   # the switch waits
    for f, t in want.items():
        live["awards-v4"]["mappings"][f] = {"full_name": f, "mapping": {f.split(".")[-1]: {"type": t}}}
    assert sync_awards.mapping_mismatches(live, "awards-v4", sync_awards.required_mappings(on)) == []
    live["awards-v4"]["mappings"]["amounts_by_year.amount"]["mapping"]["amount"] = {"type": "float"}   # dynamic mapping's guess
    assert sync_awards.mapping_mismatches(live, "awards-v4", sync_awards.required_mappings(on)) == ["amounts_by_year.amount"]
    patch = (ROOT.parents[1] / "elastic" / "PatchAwardAmountsByYearMapping.py").read_text()
    assert '"type": "nested"' in patch and all(f'"{f.split(".")[1]}": {{"type": "{t}"}}' in patch for f, t in want.items())


# ---------- the fold's own SQL in DuckDB ----------

def duck():
    duckdb = pytest.importorskip("duckdb")
    sqlglot = pytest.importorskip("sqlglot")
    con = duckdb.connect()
    con.execute("CREATE TABLE nih_choice (stable_id BIGINT)")
    con.execute("CREATE TABLE nih_obs (stable_id BIGINT, observation_key VARCHAR, number VARCHAR)")
    con.execute("CREATE TABLE nih_year_cost (observation_key VARCHAR, amount DOUBLE, currency VARCHAR)")
    con.execute("CREATE TABLE nih_fiscal_year (number VARCHAR, fiscal_year INTEGER, fiscal_years BIGINT)")
    con.execute("CREATE TABLE awards_candidate (id BIGINT, amount DOUBLE)")
    # project 1: three years, one an S1 supplement in the same fiscal year; shows its sum
    # project 2: held back (an in-house year with no cost): lists both years, amount null
    # project 3: a year the NIH object lacks: listed with year null, last
    rows = [(1, "k1", "5R01CA000001-02", 300.0, 2012), (1, "k2", "1R01CA000001-01", 200.0, 2011), (1, "k3", "3R01CA000001-02S1", 50.0, 2012),
            (2, "k4", "ZIAAI000002-01", None, 2005), (2, "k5", "ZIAAI000002-03", 900.0, 2008),
            (3, "k6", "5U01HL000003-04", 70.0, None), (3, "k7", "5U01HL000003-03", 60.0, 2020)]
    for sid, key, number, amount, fy in rows:
        con.execute("INSERT INTO nih_obs VALUES (?, ?, ?)", [sid, key, number])
        con.execute("INSERT INTO nih_year_cost VALUES (?, ?, 'USD')", [key, amount])
        if fy is not None:
            con.execute("INSERT INTO nih_fiscal_year VALUES (?, ?, 1)", [number, fy])
    con.execute("INSERT INTO nih_obs VALUES (1, 'k8', '5R01CA000001-02')")   # a twin the one-per-number pick dropped: not listed
    con.executemany("INSERT INTO nih_choice VALUES (?)", [(1,), (2,), (3,)])
    con.executemany("INSERT INTO awards_candidate VALUES (?, ?)", [(1, 550.0), (2, None), (3, 130.0), (4, 6000.0)])
    c = fold(amount="sum", by_year=PREFIX)
    q = dict(c.statements)

    def run(name):
        sql = sqlglot.transpile(q[name].replace("dev.lab.ngr_s_", ""), read="spark", write="duckdb")[0]
        return con.execute(sql).fetchall()
    return con, run, q, sqlglot


def test_each_project_lists_its_summed_years_in_order():
    """By fiscal year, then by the yearly number (a supplement 3...S1 sorts before its year's 5...); a year the object lacks last."""
    con, run, q, sqlglot = duck()
    lists = {i: [(e["year"], e["amount"], e["currency"], e["funder_award_id"]) for e in l] for i, l in run("nih_by_year")}
    assert lists == {
        1: [(2011, 200.0, "USD", "1r01ca000001-01"), (2012, 50.0, "USD", "3r01ca000001-02s1"), (2012, 300.0, "USD", "5r01ca000001-02")],
        2: [(2005, None, "USD", "ziaai000002-01"), (2008, 900.0, "USD", "ziaai000002-03")],
        3: [(2020, 60.0, "USD", "5u01hl000003-03"), (None, 70.0, "USD", "5u01hl000003-04")],
    }
    # a shown amount equals its list's sum; a held-back project (null amount) may list a year with no cost
    con.execute("CREATE TABLE nih_by_year AS " + sqlglot.transpile(q["nih_by_year"].replace("dev.lab.ngr_s_", ""), read="spark", write="duckdb")[0])
    assert run("NIH_BY_YEAR_ADDS_UP") == []
    assert run("NIH_BY_YEAR_ONLY_PROJECTS") == []


def test_the_gate_stops_a_list_that_does_not_add_up():
    con, run, q, sqlglot = duck()
    con.execute("CREATE TABLE nih_by_year AS " + sqlglot.transpile(q["nih_by_year"].replace("dev.lab.ngr_s_", ""), read="spark", write="duckdb")[0])
    con.execute("UPDATE awards_candidate SET amount = 551 WHERE id = 1")       # a total from other rows than the list
    con.execute("UPDATE awards_candidate SET amount = 900 WHERE id = 2")       # shown although a listed year has no cost
    con.execute("INSERT INTO nih_choice VALUES (5)"); con.execute("INSERT INTO awards_candidate VALUES (5, 10)")   # amount, no list
    assert sorted(r[0] for r in run("NIH_BY_YEAR_ADDS_UP")) == [1, 2, 5]


def test_the_fuse_stops_a_night_whose_object_lacks_the_years():
    con, run, q, sqlglot = duck()
    con.execute("CREATE TABLE nih_by_year AS " + sqlglot.transpile(q["nih_by_year"].replace("dev.lab.ngr_s_", ""), read="spark", write="duckdb")[0])
    assert run("NIH_BY_YEAR_FISCAL_YEAR_FUSE") == []                           # 1 of 7 entries without a year: under 100
    con.execute("""INSERT INTO nih_by_year SELECT 100 + i, [{'year': NULL::INTEGER, 'amount': 1.0, 'currency': 'USD',
        'funder_award_id': 'x' || i::VARCHAR}] FROM range(120) t(i)""")      # a wrong object: 121 of 127 without a year
    assert run("NIH_BY_YEAR_FISCAL_YEAR_FUSE") == [(121, 127)]


def test_payload_serves_the_list_for_its_project_and_empty_for_every_other_award():
    f = Fixture()
    project, other = f.award("nih_exporter"), f.award("crossref_work")
    f.con.execute(f"""CREATE TABLE nih_by_year AS SELECT {project}::BIGINT id,
        [{{'year': 2011, 'amount': 200.0, 'currency': 'USD', 'funder_award_id': '1r01ca000001-01'}}] amounts_by_year""")
    sql = f.sqlglot.transpile(PAYLOAD.replace("{AWARDS}", "awards").replace("{ANSWERS}", "answers")
                              .replace("{COUNTRY_LOOKUP}", award_country.lookup_relation_sql(ROOT))
                              .replace("{INVESTIGATOR_LINKS}", award_investigators.EMPTY_LINKS).replace("{ORG_ID_RORS}", f"({org_id_rors.EMPTY})").replace("{LEAD_ORGANISATION_SOURCES}", "NULL")
                              .replace("{AMOUNTS_BY_YEAR}", "nih_by_year"), read="spark", write="duckdb")[0]
    rows = dict(f.con.execute(f"SELECT id, amounts_by_year FROM ({sql})").fetchall())
    assert rows[project] == [{"year": 2011, "amount": 200.0, "currency": "USD", "funder_award_id": "1r01ca000001-01"}]
    assert rows[other] == []
