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
    by_year = {k: v for k, v in CONFIG["nih_fold"].items() if k != "alternate_ids"}   # the old numbers' own switch (IAMHRF ask 3)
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


def test_on_the_list_reads_the_summed_rows_and_the_newest_object():
    c = fold(amount="sum", by_year=PREFIX)
    q = dict(c.statements)
    assert nih_fold.by_year_relation(c) == "dev.lab.ngr_s_nih_by_year"
    fy = q["nih_fiscal_year"]
    assert f"read_files('{PREFIX}*.parquet',format=>'parquet')" in fy
    # the Awards job's pin rule for a prefix row: newest modification time, then path
    assert "max_by(_metadata.file_path,struct(_metadata.file_modification_time,_metadata.file_path))" in fy
    assert "(subproject_id IS NULL OR trim(subproject_id)='')" in fy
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
    by_year = {"nih_fold": {k: v for k, v in CONFIG["nih_fold"].items() if k != "alternate_ids"}}   # IAMHRF ask 3's own switch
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
                              .replace("{INVESTIGATOR_LINKS}", award_investigators.EMPTY_LINKS).replace("{ORG_ID_RORS}", f"({org_id_rors.EMPTY})")
                              .replace("{AMOUNTS_BY_YEAR}", "nih_by_year"), read="spark", write="duckdb")[0]
    rows = dict(f.con.execute(f"SELECT id, amounts_by_year FROM ({sql})").fetchall())
    assert rows[project] == [{"year": 2011, "amount": 200.0, "currency": "USD", "funder_award_id": "1r01ca000001-01"}]
    assert rows[other] == []
