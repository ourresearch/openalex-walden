"""Old year-specific NIH numbers (oxjob #2326, IAMHRF ask 3): each NIH project record lists every number bound to it, other than
the one it shows, as alternate_funder_award_ids, so the API's funder_award_id filter finds the project by 5R01DE022069-03.

Wiring tests need nothing but pytest; the SQL tests run the fold's own statements in DuckDB (skipped without duckdb/sqlglot)."""
import json
import os

import pytest

from test_nih_fold import ROOT, RecordingC
from test_award_relations import FakeC, Frame
import create_api
import nih_fold
import sync_awards

CONFIG = json.loads((ROOT / "config.prod.json").read_text())
ALT = nih_fold.ALTERNATE_IDS
NOTEBOOK = ROOT.parents[1] / "elastic" / "PatchAwardAlternateNumbersMapping.py"


class CountingC(RecordingC):
    def count(self, name, relation):
        self.counts[name] = " ".join(relation.split())
        return 0


def fold(alternate_ids=None, **settings):
    config = {"nih_fold": {"amount": "sum", **settings}}
    if alternate_ids is not None:
        config["alternate_ids"] = alternate_ids          # top-level: one switch for every list (funder_twin's too)
    c = CountingC(extra=("migration_manifest",), nih=True, config=config)
    c.nih = True
    nih_fold.project(c)
    return c


def test_the_name_is_one_constant():
    """A rename (Rohan + Kyle confirm the name) is one line: nih_fold.ALTERNATE_IDS. Every other reader takes it from there."""
    assert ALT == "alternate_funder_award_ids"
    for path in [ROOT / "lib" / f for f in ("create_api.py", "sync_awards.py")] + [ROOT / "sql/api_payload.sql", NOTEBOOK]:
        assert ALT not in path.read_text(), path
    assert create_api.ALTERNATE_IDS_COLUMN is ALT and set(sync_awards.ALTERNATE_IDS_FIELD_MAPPINGS) == {ALT, ALT + ".lower"}


def test_prod_config_switch():
    # the code ships first with the switch off; the one-line switch (kit step `switch`) follows the mapping run
    assert CONFIG.get("alternate_ids", False) in (False, True) and "alternate_ids" not in CONFIG["nih_fold"]


def test_off_by_default_and_a_switch_is_a_boolean():
    c = fold()
    assert "nih_alternate_ids" not in dict(c.statements) and "NIH_ALTERNATE_IDS_SHAPE" not in c.checks
    assert "nih_core_shared_other_sources" not in c.counts
    assert nih_fold.alternate_ids_relation(c) == nih_fold.EMPTY_ALTERNATE_IDS
    for bad in ("yes", 1):
        with pytest.raises(RuntimeError, match="ALTERNATE_IDS_SETTING"):
            fold(alternate_ids=bad)
    with pytest.raises(RuntimeError, match="NIH_FOLD_SETTINGS"):       # the old place is refused, not ignored
        nih_fold.settings(RecordingC(config={"nih_fold": {"amount": "sum", "alternate_ids": True}}))


def test_without_nih_pairs_the_field_is_empty_for_every_award():
    c = RecordingC(config={"nih_fold": {"amount": "sum"}, "alternate_ids": True})
    c.nih = False                       # no NIH pair in the list tonight: the fold does not run
    assert nih_fold.alternate_ids_relation(c) == nih_fold.EMPTY_ALTERNATE_IDS


def test_on_the_list_reads_the_bindings_after_the_projection():
    c = fold(alternate_ids=True)
    q = dict(c.statements)
    assert nih_fold.alternate_ids_relation(c) == "dev.lab.ngr_s_nih_alternate_ids"
    alt = q["nih_alternate_ids"]
    assert ("FROM dev.lab.ngr_s_bindings_final b JOIN (SELECT stable_id FROM dev.lab.ngr_s_nih_choice UNION ALL "
            "SELECT id FROM dev.lab.ngr_s_awards_candidate_before_nih WHERE nih_unlisted_primary IS NOT NULL) n USING(stable_id)") in alt
    assert "FROM dev.lab.ngr_s_awards_candidate a JOIN" in alt      # the number the project shows tonight is left out
    assert "NIH_ALTERNATE_IDS_SHAPE" in c.checks
    assert {"nih_alternate_ids_projects", "nih_alternate_ids_numbers", "nih_alternate_ids_shared"} <= set(c.counts)
    names = [n for n, _ in c.statements]
    assert names.index("awards_candidate") < names.index("nih_alternate_ids") < names.index("NIH_ALTERNATE_IDS_SHAPE")
    # Only the number projection also changes: without searchable alternates keep the unlisted year on display.
    off = dict(fold().statements)
    assert {k for k, v in off.items() if q[k] != v} == {"awards_candidate_before_nih", "awards_candidate"}
    assert "nih_unlisted_primary" not in off["awards_candidate"] and "nih_unlisted_primary" in q["awards_candidate"]
    assert set(q) - set(off) == {"NIH_CORE_UNIQUE", "nih_alternate_ids", "NIH_ALTERNATE_IDS_SHAPE"}


def test_both_lists_together():
    c = fold(alternate_ids=True, by_year="s3://openalex-ingest/awards/nih_reporter/")
    q = dict(c.statements)
    assert "nih_by_year" in q and "nih_alternate_ids" in q


# ---------- the fold's own SQL in DuckDB ----------

def duck():
    duckdb = pytest.importorskip("duckdb")
    sqlglot = pytest.importorskip("sqlglot")
    con = duckdb.connect()
    con.execute("CREATE TABLE nih_choice (stable_id BIGINT)")
    con.execute("CREATE TABLE awards_candidate_before_nih (id BIGINT, nih_unlisted_primary VARCHAR)")
    con.execute("CREATE TABLE bindings_final (stable_id BIGINT, observation_key VARCHAR, payload STRUCT(funder_award_id VARCHAR))")
    con.execute("CREATE TABLE awards_candidate (id BIGINT, funder_award_id VARCHAR)")
    # project 1 shows R01DE022069 (IAMHRF's example): its years, a case twin, a paper-side legacy spelling, its own number in other
    # case and with spaces around it, blanks
    # project 2 shows only its own number: no list
    # award 3 is not a project (a FY2026 year served as its own record): never listed, though bindings hold numbers for it
    rows = [(1, "5R01DE022069-03"), (1, "5r01de022069-03"), (1, "1r01de022069-01a1"), (1, "5r01de022069-02"), (1, "DE 22069"),
            (1, "R01 DE022069"), (1, " r01de022069 "), (1, "R01DE022069"), (1, ""), (1, None), (1, "  "), (1, " 5r01de022069-04"),
            (2, "U01HL000003"), (3, "1R01DE022069-11"), (3, "5r01de022069-03")]
    for i, (sid, number) in enumerate(rows):
        con.execute("INSERT INTO bindings_final VALUES (?, ?, {'funder_award_id': ?})", [sid, f"k{i}", number])
    con.executemany("INSERT INTO nih_choice VALUES (?)", [(1,), (2,)])
    con.executemany("INSERT INTO awards_candidate VALUES (?, ?)", [(1, "R01DE022069"), (2, "U01HL000003"), (3, "1R01DE022069-11"),
                                                                    (4, "5R01DE022069-02")])   # another award shows a year's number
    q = dict(fold(alternate_ids=True).statements)

    def sql(name):
        return sqlglot.transpile(q[name].replace("dev.lab.ngr_s_", ""), read="spark", write="duckdb")[0]

    def run(name):
        return con.execute(sql(name)).fetchall()
    return con, run, sql


def test_each_project_lists_its_other_numbers_once_each_sorted():
    con, run, sql = duck()
    assert dict(run("nih_alternate_ids")) == {
        1: ["1r01de022069-01a1", "5R01DE022069-03", "5r01de022069-02", "5r01de022069-04", "DE 22069", "R01 DE022069"]}


def test_the_shape_gate_stops_a_list_with_the_shown_number_a_twin_or_a_non_project():
    con, run, sql = duck()
    con.execute("CREATE TABLE nih_alternate_ids AS " + sql("nih_alternate_ids"))
    assert run("NIH_ALTERNATE_IDS_SHAPE") == []
    con.execute(f"INSERT INTO nih_alternate_ids VALUES (2, ['u01hl000003']), (3, ['x']), (5, ['a', 'A'])")
    assert sorted(r[0] for r in run("NIH_ALTERNATE_IDS_SHAPE")) == [2, 3, 5]


def test_a_list_or_a_sentence_stays_off_the_list_but_a_thousands_comma_does_not():
    con, run, sql = duck()
    for i, n in enumerate(["R01HL114805, R01HL136431", "DA032555; DA035804", "R01EB029767,R01EB029363", "U01MH124631,",
                           "CER-1511-32,910", "NIH Grant No. U01 TR002004 (REACH project) 2019"]):
        con.execute("INSERT INTO bindings_final VALUES (1, ?, {'funder_award_id': ?})", [f"j{i}", n])
    listed = dict(run("nih_alternate_ids"))[1]
    assert "U01MH124631," in listed and "CER-1511-32,910" in listed
    assert not {"R01HL114805, R01HL136431", "DA032555; DA035804", "R01EB029767,R01EB029363"} & set(listed)
    assert not [x for x in listed if x.startswith("NIH Grant No.")]


def test_counts_include_old_numbers_another_award_shows():
    import sqlglot
    con, run, sql = duck()
    con.execute("CREATE TABLE nih_alternate_ids AS " + sql("nih_alternate_ids"))
    c = fold(alternate_ids=True)
    n = lambda name: con.execute("SELECT count(*) FROM " + sqlglot.transpile(
        c.counts[name].replace("dev.lab.ngr_s_", ""), read="spark", write="duckdb")[0]).fetchone()[0]
    assert (n("nih_alternate_ids_projects"), n("nih_alternate_ids_numbers"), n("nih_alternate_ids_shared")) == (1, 6, 1)
    # the one shared: 5r01de022069-02 is award 4's shown number, so the filter finds both (an ambiguous number)


# ---------- the payload, the hash and the sync ----------

def test_payload_serves_the_list_for_its_project_and_empty_for_every_other_award():
    duckdb = pytest.importorskip("duckdb")
    sqlglot = pytest.importorskip("sqlglot")
    con = duckdb.connect()
    con.execute("CREATE TABLE payload AS SELECT * FROM (VALUES (1, 'R01DE022069'), (2, 'x')) t(id, funder_award_id)")
    con.execute(f"CREATE TABLE lists AS SELECT 1::BIGINT id, ['5R01DE022069-03'] {ALT}")
    sql = sqlglot.transpile(create_api.with_alternate_ids("SELECT * FROM payload", "lists").replace(":rid", "'run'"),
                            read="spark", write="duckdb")[0]
    rows = {i: (alt, rid) for i, _, alt, rid in con.execute(sql).fetchall()}
    assert rows == {1: (["5R01DE022069-03"], "run"), 2: ([], "run")}
    empty = sqlglot.transpile(create_api.with_alternate_ids("SELECT * FROM payload", nih_fold.EMPTY_ALTERNATE_IDS).replace(":rid", "'run'"),
                              read="spark", write="duckdb")[0]
    assert [r[2] for r in con.execute(empty).fetchall()] == [[], []]


def test_create_api_joins_tonights_lists_and_hashes_them_only_when_present():
    assert "c.artifact('api_payload',with_alternate_ids(template,nih_fold.alternate_ids_relation(c)))" in (ROOT / "lib/create_api.py").read_text()
    c = FakeC(prev_cols=["id", "display_name"], config={"nih_fold": {"amount": "sum"}, "alternate_ids": True})
    c.sql = lambda st, params=None: Frame(cols=c.prev_cols) if "LIMIT 0" in st else Frame()
    create_api.run(c)                   # no NIH pair, no funder_twin row tonight: the empty relation, so [] on every award
    a = dict(c.artifacts)
    payload = next(q for n, q in c.artifacts if n == "api_payload")   # the first; the research flag rebuilds it with a.*
    assert payload.endswith(f"LEFT JOIN {nih_fold.EMPTY_ALTERNATE_IDS} alt ON alt.id=a.id")
    assert f"COALESCE(alt.{ALT},ARRAY()) {ALT},:rid release_id" in payload and a["api_payload"].startswith("SELECT a.*,")
    assert f"coalesce(size({ALT}),0)=0" not in a["previous_api_hash"]   # yesterday's table without the column hashes as before
    cols = set(create_api.FLOW_COLUMNS) | set(create_api.LINK_COLUMNS) | {"recipients_full"} | set(create_api.ENRICH_COLUMNS) | {"amounts_by_year"}
    old = create_api.hash_expression("h", cols)
    assert create_api.hash_expression("h", cols | {ALT}) == (
        f"CASE WHEN coalesce(size({ALT}),0)=0 THEN {old} ELSE xxhash64(concat_ws('|',CAST(({old}) AS STRING),to_json({ALT}))) END")


def test_an_empty_list_keeps_the_hash_and_a_list_changes_it():
    duckdb = pytest.importorskip("duckdb")
    sqlglot = pytest.importorskip("sqlglot")
    # the wrapper's own logic, with xxhash64 read as length: an empty list gives the base value back, a list another one
    expr = create_api.hash_expression("length(display_name)", {"display_name", ALT}).replace("xxhash64(", "length(")
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t AS SELECT * FROM (VALUES (1, 'abc', []::VARCHAR[]), (2, 'abc', ['5r01de022069-03'])) v(id, display_name, {ALT})")
    rows = dict(con.execute(sqlglot.transpile(f"SELECT id,{expr} h FROM t", read="spark", write="duckdb")[0]).fetchall())
    assert rows[1] == 3 and rows[2] != 3


def test_sync_refuses_until_the_list_is_mapped_with_its_lower_copy():
    from test_nightly_grants import _field_mapping
    on, off = {"nih_fold": {"amount": "sum"}, "alternate_ids": True}, {"nih_fold": {"amount": "sum"}}
    assert sync_awards.required_mappings(on)[ALT] == {"type": "keyword"}
    assert sync_awards.required_mappings(on)[ALT + ".lower"] == {"type": "keyword", "normalizer": "lower"}
    assert sync_awards.required_mappings(off) == sync_awards.AWARD_FIELD_MAPPINGS
    live = _field_mapping()                                                   # today's index: no list yet
    assert sync_awards.mapping_mismatches(live, "awards-v4", sync_awards.required_mappings(off)) == []   # the code lands first
    assert sync_awards.mapping_mismatches(live, "awards-v4", sync_awards.required_mappings(on)) == [ALT, ALT + ".lower"]
    live["awards-v4"]["mappings"][ALT] = {"full_name": ALT, "mapping": {ALT: {"type": "keyword"}}}
    live["awards-v4"]["mappings"][ALT + ".lower"] = {"full_name": ALT + ".lower", "mapping": {"lower": {"type": "keyword"}}}
    assert sync_awards.mapping_mismatches(live, "awards-v4", sync_awards.required_mappings(on)) == [ALT + ".lower"]   # no normalizer
    live["awards-v4"]["mappings"][ALT + ".lower"]["mapping"]["lower"]["normalizer"] = "lower"
    assert sync_awards.mapping_mismatches(live, "awards-v4", sync_awards.required_mappings(on)) == []
    # a normalizer on a field whose required mapping names none is not compared (no other field's check changes)
    live["awards-v4"]["mappings"]["keywords.id"]["mapping"]["id"]["normalizer"] = "lower"
    assert sync_awards.mapping_mismatches(live, "awards-v4", sync_awards.required_mappings(on)) == []


def test_the_mapping_notebook_copies_the_funder_award_id_mapping_and_reads_the_constant():
    nb = NOTEBOOK.read_text()
    lib = os.path.normpath(os.path.join(NOTEBOOK.parent, "..", "awards", "nightly_grants", "lib"))
    assert 'sys.path.insert(0, os.path.join(os.getcwd(), "..", "awards", "nightly_grants", "lib"))' in nb and os.path.isdir(lib)
    assert "from nih_fold import ALTERNATE_IDS" in nb and 'LIKE = "awards-v4", ALTERNATE_IDS, "funder_award_id"' in nb
    assert 'lower.get("normalizer") == "lower"' in nb and "put_mapping(index=AWARDS_INDEX" in nb
