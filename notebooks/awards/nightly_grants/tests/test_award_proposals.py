"""Proposal links on awards (oxjob #2933): proposals/award_proposals.csv served as each award's `proposals` list.

Wiring tests need nothing but pytest; the SQL tests run the module's own statements in DuckDB (skipped without duckdb/sqlglot)."""
import csv
import json
import shutil

import pytest

from test_award_relations import ROOT, FakeC, Frame
import award_proposals
import create_api
import sync_awards

CONFIG = json.loads((ROOT / "config.prod.json").read_text())
FIELD = award_proposals.FIELD
NOTEBOOK = ROOT.parents[1] / "elastic" / "PatchAwardProposalsMapping.py"


def crosswalk(tmp_path, rows):
    (tmp_path / "proposals").mkdir()
    with open(tmp_path / "proposals" / "award_proposals.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=award_proposals.COLUMNS, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    return tmp_path


def row(**kw):
    return {"funder_id": "4320306076", "funder_award_id": "1546719", "url": "https://doi.org/10.6084/m9.figshare.1",
            "work_id": "W1", "source": "ogrants", "source_id": "ross-ibarra_jeff_2015", "asserted_by": "reviewer", **kw}


# ---------- the crosswalk file ----------

def test_the_shipped_crosswalk_validates():
    rows = award_proposals.read_rows(ROOT)
    assert len(rows) == 194                                            # reviewed 7 Dec 2026, re-checked 8-9 Dec: 110 OGrants, 38 DataCite, 1 curated (9 Dec: 3 gone links dropped); 10 Dec: +34 OGrants, +11 DataCite
    by_source = {s: sum(r["source"] == s for r in rows) for s in award_proposals.SOURCES}
    assert by_source == {"ogrants": 144, "datacite_proposal": 49, "curated": 1}
    assert len({(r["funder_id"], r["funder_award_id"].lower()) for r in rows}) == 190
    assert not any("grfp" in r["source_id"].lower() or "csgf" in r["source_id"].lower() for r in rows)


@pytest.mark.parametrize("bad", [dict(funder_id="F4320306076"), dict(funder_award_id=" 1546719"), dict(funder_award_id=""),
                                 dict(url="ftp://x"), dict(url="https://x/it's"), dict(url="https://x/a b"),
                                 dict(work_id="https://openalex.org/W1"), dict(source="grfp"), dict(asserted_by="matcher"),
                                 dict(source_id=""), dict(funder_id="\uff14\uff13"), dict(source_id="a${x}"),
                                 dict(funder_award_id="1\n2")])
def test_a_bad_row_stops_the_read(tmp_path, bad):
    with pytest.raises(RuntimeError, match="PROPOSALS_ROW_INVALID"):
        award_proposals.read_rows(crosswalk(tmp_path, [row(**bad)]))


def test_a_row_twice_or_an_empty_file_stops_the_read(tmp_path):
    with pytest.raises(RuntimeError, match="PROPOSALS_ROW_TWICE"):        # the same number in another case is the same key
        award_proposals.read_rows(crosswalk(tmp_path, [row(), row(funder_award_id="1546719".upper(), source_id="again")]))
    shutil.rmtree(tmp_path / "proposals")
    with pytest.raises(RuntimeError, match="PROPOSALS_EMPTY"):
        award_proposals.read_rows(crosswalk(tmp_path, []))


# ---------- the switch ----------

def test_prod_config_ships_the_switch_off_and_a_switch_is_a_boolean():
    assert CONFIG["award_proposals"] in (False, True)                   # the code lands off; the switch follows the mapping run
    c = FakeC(config={})
    assert award_proposals.relation(c) == award_proposals.EMPTY and not c.artifacts
    for bad in ("yes", 1):
        with pytest.raises(RuntimeError, match="AWARD_PROPOSALS_SETTING"):
            award_proposals.relation(FakeC(config={"award_proposals": bad}))


def test_on_it_resolves_each_key_against_tonights_awards():
    c = FakeC(config={"award_proposals": True})
    assert award_proposals.relation(c) == "dev.lab.ngr_s_award_proposals"
    q = dict(c.artifacts)
    assert "LEFT JOIN dev.lab.ngr_s_awards_candidate a ON a.funder_id=CAST(p.funder_id AS BIGINT)" in q["award_proposals_resolved"]
    assert "WHERE awards=1 GROUP BY id" in q["award_proposals"]
    assert "AWARD_PROPOSALS_ONE_URL_EACH" in c.checks
    assert set(c.counts) == {"award_proposals_rows", "award_proposals_unresolved", "award_proposals_ambiguous", "award_proposals_awards"}


# ---------- the SQL, in DuckDB ----------

def test_one_award_per_key_case_blind_sorted_and_ambiguous_keys_attach_to_none(tmp_path):
    duckdb = pytest.importorskip("duckdb")
    sqlglot = pytest.importorskip("sqlglot")
    root = crosswalk(tmp_path, [
        row(url="https://b.org/2", work_id=""),                          # award 1, two documents, served sorted by url
        row(url="https://a.org/1", source="datacite_proposal", source_id="10.5281/zenodo.1"),
        row(funder_award_id="r01ai117408", url="https://c.org/x", source_id="li"),   # NIH number in another case: award 2
        row(funder_award_id="0000001", url="https://d.org/x", source_id="none"),     # no award tonight
        row(funder_award_id="TWICE", url="https://e.org/x", source_id="twice"),       # two awards: attaches to none
        row(funder_id="4320311904", url="https://f.org/x", source_id="other funder"),  # same number, another funder: none
    ])
    con = duckdb.connect()
    con.execute("CREATE TABLE awards_candidate AS SELECT * FROM (VALUES (1::BIGINT, 4320306076::BIGINT, '1546719'), "
                "(2, 4320306076, ' R01AI117408'), (3, 4320306076, 'twice'), (4, 4320306076, 'TWICE'), (5, 4320306076, 'x')) "
                "t(id, funder_id, funder_award_id)")
    c = FakeC(config={"award_proposals": True})
    c.config["package_root"] = str(root)
    award_proposals.relation(c)
    for name, q in c.artifacts:
        q = q.replace("dev.lab.ngr_s_awards_candidate", "awards_candidate").replace("dev.lab.ngr_s_", "")
        con.execute(f"CREATE TABLE {name} AS " + sqlglot.transpile(q, read="spark", write="duckdb")[0])
    got = {i: p for i, p in con.execute(f"SELECT id, {FIELD} FROM award_proposals").fetchall()}
    assert set(got) == {1, 2}
    assert got[1] == [{"url": "https://a.org/1", "work_id": "https://openalex.org/W1", "source": "datacite_proposal", "asserted_by": "reviewer"},
                      {"url": "https://b.org/2", "work_id": None, "source": "ogrants", "asserted_by": "reviewer"}]
    assert [p["url"] for p in got[2]] == ["https://c.org/x"]
    awards = dict(con.execute("SELECT url, awards FROM award_proposals_resolved").fetchall())
    assert awards["https://d.org/x"] == 0 and awards["https://e.org/x"] == 2 and awards["https://f.org/x"] == 0
    # the payload: the list for its award, [] for every other award
    con.execute("CREATE TABLE payload AS SELECT * FROM (VALUES (1::BIGINT), (5)) t(id)")
    sql = sqlglot.transpile(award_proposals.attach("SELECT * FROM payload", "award_proposals"), read="spark", write="duckdb")[0]
    rows = dict(con.execute(sql).fetchall())
    assert len(rows[1]) == 2 and rows[5] == []
    empty = sqlglot.transpile(award_proposals.attach("SELECT * FROM payload", award_proposals.EMPTY), read="spark", write="duckdb")[0]
    assert [r[1] for r in con.execute(empty).fetchall()] == [[], []]


def test_the_shipped_crosswalk_runs_as_sql():
    duckdb = pytest.importorskip("duckdb")
    sqlglot = pytest.importorskip("sqlglot")
    sql = sqlglot.transpile(f"SELECT count(*), count(DISTINCT url) FROM {award_proposals.values_sql(ROOT)}", read="spark", write="duckdb")[0]
    assert duckdb.connect().execute(sql).fetchone() == (194, 194)


# ---------- create_api, the hash and the sync ----------

def test_create_api_attaches_the_list_before_the_old_numbers_and_hashes_it_only_when_present():
    text = (ROOT / "lib/create_api.py").read_text()
    assert text.index("award_proposals.attach(template,award_proposals.relation(c))") < text.index("c.artifact('api_payload',with_alternate_ids(")
    c = FakeC(prev_cols=["id", "display_name"], config={"award_proposals": False})
    c.sql = lambda st, params=None: Frame(cols=c.prev_cols) if "LIMIT 0" in st else Frame()
    create_api.run(c)
    payload = next(q for n, q in c.artifacts if n == "api_payload")
    assert f"COALESCE(pr.{FIELD},ARRAY()) {FIELD} FROM (" in payload and f"LEFT JOIN {award_proposals.EMPTY} pr ON pr.id=a.id" in payload
    a = dict(c.artifacts)
    assert f"coalesce(size({FIELD}),0)=0" not in a["previous_api_hash"]    # yesterday's table without the column hashes as before
    assert a["new_api_hash"].startswith(f"SELECT id,CASE WHEN coalesce(size({FIELD}),0)=0 THEN ")
    old = create_api.hash_expression("h", {"display_name"})
    assert create_api.hash_expression("h", {"display_name", FIELD}) == (
        f"CASE WHEN coalesce(size({FIELD}),0)=0 THEN {old} ELSE xxhash64(concat_ws('|',CAST(({old}) AS STRING),to_json({FIELD}))) END")


def test_an_empty_list_keeps_the_hash_and_a_list_changes_it():
    duckdb = pytest.importorskip("duckdb")
    sqlglot = pytest.importorskip("sqlglot")
    expr = create_api.hash_expression("length(display_name)", {"display_name", FIELD}).replace("xxhash64(", "length(")
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t AS SELECT * FROM (VALUES (1, 'abc', []::STRUCT(url VARCHAR)[]), "
                f"(2, 'abc', [{{'url': 'https://a.org'}}])) v(id, display_name, {FIELD})")
    rows = dict(con.execute(sqlglot.transpile(f"SELECT id,{expr} h FROM t", read="spark", write="duckdb")[0]).fetchall())
    assert rows[1] == 3 and rows[2] != 3


def test_sync_refuses_until_the_list_is_mapped_once_the_switch_is_on():
    from test_nightly_grants import _field_mapping
    want = {f"{FIELD}.{leaf}": "keyword" for leaf in ("url", "work_id", "source", "asserted_by")}
    on, off = {"award_proposals": True}, {"award_proposals": False}
    assert {f: m["type"] for f, m in sync_awards.required_mappings(on).items() if f.startswith(FIELD + ".")} == want
    assert sync_awards.required_mappings(off) == sync_awards.AWARD_FIELD_MAPPINGS
    live = _field_mapping()                                                   # today's index: no proposals yet
    assert sync_awards.mapping_mismatches(live, "awards-v4", sync_awards.required_mappings(off)) == []   # the code lands first
    assert sync_awards.mapping_mismatches(live, "awards-v4", sync_awards.required_mappings(on)) == sorted(want)   # the switch waits
    for f, t in want.items():
        live["awards-v4"]["mappings"][f] = {"full_name": f, "mapping": {f.split(".")[-1]: {"type": t}}}
    assert sync_awards.mapping_mismatches(live, "awards-v4", sync_awards.required_mappings(on)) == []
    live["awards-v4"]["mappings"][f"{FIELD}.url"]["mapping"]["url"] = {"type": "text"}   # dynamic mapping's guess
    assert sync_awards.mapping_mismatches(live, "awards-v4", sync_awards.required_mappings(on)) == [f"{FIELD}.url"]
    patch = NOTEBOOK.read_text()
    assert "from award_proposals import FIELD" in patch and '"nested"' not in patch
    assert 'for leaf in ("asserted_by", "source", "url", "work_id")' in patch and '{"type": "keyword"}' in patch
