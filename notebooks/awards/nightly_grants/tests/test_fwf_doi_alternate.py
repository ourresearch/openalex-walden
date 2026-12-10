"""FWF's grant DOI as an alternate id on FWF's own record (fwf_ids rule 4, DOI-ID-CARD option B, oxjob #1765, 10 Dec 2026):
G9000049967 shows P36672 and lists 10.55776/P36672 in alternate_funder_award_ids, so awards?filter=funder_award_id:10.55776/P36672
finds it. Only a DOI that is exactly 10.55776/<the shown number>, and only when no other served award answers to it (its number,
DOI, or another alternate list: the 10.55776/F65 placeholders, #3124) or is listed already.

Wiring tests need nothing but pytest; the SQL tests run the statements in DuckDB (skipped without duckdb/sqlglot)."""
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))

import fwf_ids
import nih_fold
from test_funder_twin import C

ALT = nih_fold.ALTERNATE_IDS
ON = {"alternate_ids": True, "fwf_ids": {"aliases_on": [], "doi_alternate": True}}


def lists(config, ft=False, nih=False):
    c = C(listed=ft, extra=("migration_manifest",), config=config)
    c.nih = nih
    rel = nih_fold.alternate_ids_relation(c)
    return c, rel, dict(c.statements)


def test_off_unless_both_switches():
    for config in ({}, {"alternate_ids": True}, {"alternate_ids": True, "fwf_ids": {"aliases_on": []}},
                   {"alternate_ids": False, "fwf_ids": {"doi_alternate": True}}, {"fwf_ids": {"doi_alternate": True}}):
        c, rel, q = lists(config)
        assert rel == nih_fold.EMPTY_ALTERNATE_IDS and not [n for n in q if "fwf" in n.lower()], config


def test_on_alone_serves_fwf_list_with_its_gate_and_counts():
    c, rel, q = lists(ON)
    assert rel == "dev.lab.ngr_s_fwf_alternate_ids"
    assert {"fwf_doi_own", "fwf_doi_held", "fwf_alternate_ids"} <= set(q) and "FWF_ALTERNATE_IDS_SHAPE" in c.checks
    assert set(c.counts) == {"fwf_alternate_ids_records", "fwf_alternate_ids_held"}
    assert "ALTERNATE_IDS_ONE_LIST" not in c.checks


def test_with_other_lists_their_values_and_awards_are_checked():
    c, rel, q = lists(ON, ft=True, nih=True)
    assert rel.count("UNION ALL") == 2 and "ALTERNATE_IDS_ONE_LIST" in c.checks
    held = q["fwf_doi_held"]
    for x in ("dev.lab.ngr_s_nih_alternate_ids", "dev.lab.ngr_s_ft_alternate_ids"):
        assert f"FROM {x} l LATERAL VIEW explode(l.{ALT})" in held, "a DOI must not be another list's value"
        assert f"JOIN {x} l ON l.id=o.id" in held, "an award on another list is held, not served twice"


def test_create_api_is_unchanged():
    assert "c.artifact('api_payload',with_alternate_ids(template,nih_fold.alternate_ids_relation(c)))" in (ROOT / "lib/create_api.py").read_text()


def test_prod_config_turns_it_on():
    import json
    cfg = json.loads((ROOT / "config.prod.json").read_text())
    assert cfg["alternate_ids"] is True and cfg["fwf_ids"]["doi_alternate"] is True


# ---------- the statements in DuckDB ----------

def duck():
    duckdb = pytest.importorskip("duckdb")
    sqlglot = pytest.importorskip("sqlglot")
    con = duckdb.connect()
    con.execute("CREATE TABLE awards_candidate (id BIGINT, funder_id BIGINT, funder_award_id VARCHAR, doi VARCHAR)")
    con.execute("CREATE TABLE fwf_own (stable_id BIGINT, fid VARCHAR)")
    F, ERC = fwf_ids.FWF, 4320338335
    con.executemany("INSERT INTO awards_candidate VALUES (?, ?, ?, ?)", [
        (1, F, "P36672", "https://doi.org/10.55776/p36672"),   # listed
        (2, F, "F65", "https://doi.org/10.55776/f65"),          # held: ERC record 9 shows 10.55776/F65 as its number
        (3, F, "P1", "https://doi.org/10.55776/p2"),            # DOI isn't 10.55776/<number>: not listed
        (4, F, "Y4", "https://doi.org/10.55776/y4"),            # held: record 10 carries the same DOI
        (5, F, "P5", "https://doi.org/10.55776/p5"),            # not FWF's own (no rank-1 record): not listed
        (6, F, "P6", None),                                     # no DOI: not listed
        (7, F, " W1214 ", "10.55776/W1214"),                    # listed, the number as shown, trimmed
        (8, F, "P8", "https://doi.org/10.55776/p8"),            # held: on another list already
        (9, ERC, "10.55776/F65", None), (10, ERC, "X", "https://doi.org/10.55776/Y4"), (11, ERC, "Z", None)])
    con.executemany("INSERT INTO fwf_own VALUES (?, ?)", [(i, "x") for i in (1, 2, 3, 4, 6, 7, 8)])
    con.execute(f"CREATE TABLE other_alternate_ids AS SELECT * FROM (VALUES (8::BIGINT, ['q']), (11::BIGINT, ['10.55776/p1'])) t(id, {ALT})")

    def sql(statement):
        return sqlglot.transpile(statement.replace("dev.lab.ngr_s_", ""), read="spark", write="duckdb")[0]
    return con, sql


def build(con, sql, others=()):
    c = C(listed=False, extra=("migration_manifest",), config=ON)
    rel = fwf_ids.alternate_ids(c, others=others)
    q = dict(c.statements)
    for name in ("fwf_doi_own", "fwf_doi_held", "fwf_alternate_ids"):
        con.execute(f"CREATE OR REPLACE TABLE {name} AS " + sql(q[name]))
    return rel, q


def test_own_records_list_their_doi_unless_another_award_answers_to_it():
    con, sql = duck()
    rel, q = build(con, sql, others=("other_alternate_ids",))
    assert dict(con.execute(f"SELECT id, {ALT} FROM fwf_alternate_ids").fetchall()) == {1: ["10.55776/P36672"], 7: ["10.55776/W1214"]}
    assert sorted(r[0] for r in con.execute("SELECT id FROM fwf_doi_held").fetchall()) == [2, 4, 8]
    assert con.execute(sql(q["FWF_ALTERNATE_IDS_SHAPE"])).fetchall() == []


def test_a_value_on_another_list_holds_the_doi():
    con, sql = duck()
    con.execute("UPDATE awards_candidate SET doi = 'https://doi.org/10.55776/p1' WHERE id = 3")   # P1's DOI, but record 11 lists it
    build(con, sql, others=("other_alternate_ids",))
    assert 3 in [r[0] for r in con.execute("SELECT id FROM fwf_doi_held").fetchall()]
    assert 3 not in [r[0] for r in con.execute("SELECT id FROM fwf_alternate_ids").fetchall()]


def test_the_shape_gate_catches_a_wrong_row():
    con, sql = duck()
    rel, q = build(con, sql)
    con.execute(f"INSERT INTO fwf_alternate_ids VALUES (9, ['10.55776/F65']), (1, ['P36672']), (7, ['10.55776/W1214', 'x'])")
    assert sorted(r[0] for r in con.execute(sql(q["FWF_ALTERNATE_IDS_SHAPE"])).fetchall()) == [1, 7, 9]
