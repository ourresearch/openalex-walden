"""The copies' numbers on the record they retired into (funder_twin.alternate_ids, oxjob #1501, IAMHRF card item 6): after the
merge the copy redirects and the funder's record shows its own number ("rcn-foriss-251112"), so the record lists the numbers its
copies served ("251112", "NFR 251112/F20") as alternate_funder_award_ids, by the NIH projects' rule and SQL
(nih_fold.alternate_ids_list). One top-level switch, config alternate_ids, turns on every list.

Wiring tests need nothing but pytest; the SQL tests run the statements in DuckDB (skipped without duckdb/sqlglot)."""
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))

import funder_twin
import nih_fold
from test_funder_twin import C, FT

ALT = nih_fold.ALTERNATE_IDS
TARGETS = f"(SELECT DISTINCT target_id stable_id FROM migration_manifest_v WHERE evidence_class='{FT}')"


def lists(listed, switch, nih=False):
    c = C(listed=listed, extra=("migration_manifest",), config={} if switch is None else {"alternate_ids": switch})
    c.nih = nih
    rel = nih_fold.alternate_ids_relation(c)      # create_api's one call: builds funder_twin's list when it is on
    return c, rel, dict(c.statements)


def test_off_unless_the_switch_and_a_listed_pair():
    for listed, switch in ((True, None), (True, False), (False, True)):
        c, rel, q = lists(listed, switch)
        assert rel == nih_fold.EMPTY_ALTERNATE_IDS and "ft_alternate_ids" not in q and not c.checks and not c.counts
    c, rel, q = lists(True, None)
    assert c.statements == [], "switch off: not even the manifest probe"


def test_on_the_records_the_class_retires_into_get_a_list():
    c, rel, q = lists(True, True)
    assert rel == "dev.lab.ngr_s_ft_alternate_ids"
    assert f"FROM dev.lab.ngr_s_bindings_final b JOIN {TARGETS} n USING(stable_id)" in q["ft_alternate_ids"]
    assert "FROM dev.lab.ngr_s_awards_candidate a JOIN" in q["ft_alternate_ids"]   # the number the record shows tonight is left out
    assert f"LEFT JOIN {TARGETS} n ON n.stable_id=l.id" in q["FT_ALTERNATE_IDS_SHAPE"]
    assert set(c.counts) == {"ft_alternate_ids_records", "ft_alternate_ids_numbers", "ft_alternate_ids_shared"}
    assert "ALTERNATE_IDS_ONE_LIST" not in c.checks


def test_one_sql_for_both_target_sets():
    """NIH's list and this one differ only in their names and target set."""
    c, rel, q = lists(True, True)
    n = C(listed=False, extra=("migration_manifest",), config={"alternate_ids": True})
    nih_fold.alternate_ids_list(n, "nih_alternate_ids", n.r + "nih_choice", "projects")
    nq = dict(n.statements)
    swap = lambda s: s.replace("ft_alternate_ids", "nih_alternate_ids").replace(TARGETS, "dev.lab.ngr_s_nih_choice")
    assert swap(q["ft_alternate_ids"]) == nq["nih_alternate_ids"]
    assert swap(q["FT_ALTERNATE_IDS_SHAPE"]) == nq["NIH_ALTERNATE_IDS_SHAPE"]


def test_create_api_is_unchanged():
    assert "c.artifact('api_payload',with_alternate_ids(template,nih_fold.alternate_ids_relation(c)))" in (ROOT / "lib/create_api.py").read_text()
    assert "funder_twin" not in (ROOT / "lib/create_api.py").read_text()


def test_both_lists_are_served_and_gated():
    c, rel, q = lists(True, True, nih=True)
    assert rel == f"(SELECT id,{ALT} FROM dev.lab.ngr_s_nih_alternate_ids UNION ALL SELECT id,{ALT} FROM dev.lab.ngr_s_ft_alternate_ids)"
    assert "ALTERNATE_IDS_ONE_LIST" in c.checks
    c, rel, q = lists(False, True, nih=True)
    assert rel == "dev.lab.ngr_s_nih_alternate_ids" and "ALTERNATE_IDS_ONE_LIST" not in c.checks


# ---------- the statements in DuckDB ----------

def duck():
    duckdb = pytest.importorskip("duckdb")
    sqlglot = pytest.importorskip("sqlglot")
    con = duckdb.connect()
    con.execute("CREATE TABLE migration_manifest_v (loser_id BIGINT, target_id BIGINT, evidence_class VARCHAR)")
    con.execute("CREATE TABLE bindings_final (stable_id BIGINT, observation_key VARCHAR, payload STRUCT(funder_award_id VARCHAR))")
    con.execute("CREATE TABLE awards_candidate (id BIGINT, funder_award_id VARCHAR)")
    # record 10 (Project Bank) took two copies: their spellings, one in other case, one with spaces; its own number; blanks.
    # record 11 took one copy whose number it already shows (no list). Award 12 is another class's target; 13 a copy elsewhere.
    con.executemany("INSERT INTO migration_manifest_v VALUES (?, ?, ?)",
                    [(1, 10, FT), (2, 10, FT), (3, 11, FT), (4, 12, "PUBLIC_SHELL_REGISTRY_TWIN")])
    rows = [(10, "rcn-foriss-251112"), (10, "251112"), (10, "NFR 251112/F20"), (10, "nfr 251112/f20"), (10, " 251112 "),
            (10, ""), (10, None), (11, "rcn-foriss-300001"), (12, "999"), (13, "251112")]
    for i, (sid, number) in enumerate(rows):
        con.execute("INSERT INTO bindings_final VALUES (?, ?, {'funder_award_id': ?})", [sid, f"k{i}", number])
    con.executemany("INSERT INTO awards_candidate VALUES (?, ?)",
                    [(10, "rcn-foriss-251112"), (11, "rcn-foriss-300001"), (12, "x"), (13, "251112")])

    def sql(statement):
        return sqlglot.transpile(statement.replace("dev.lab.ngr_s_", ""), read="spark", write="duckdb")[0]
    return con, sql


def test_the_record_lists_its_copies_numbers_once_each_sorted():
    con, sql = duck()
    c, rel, q = lists(True, True)
    assert dict(con.execute(sql(q["ft_alternate_ids"])).fetchall()) == {10: ["251112", "NFR 251112/F20"]}
    con.execute("CREATE TABLE ft_alternate_ids AS " + sql(q["ft_alternate_ids"]))
    assert con.execute(sql(q["FT_ALTERNATE_IDS_SHAPE"])).fetchall() == []
    con.execute("INSERT INTO ft_alternate_ids VALUES (13, ['x']), (11, ['RCN-FORISS-300001'])")   # not a target; the shown number
    assert sorted(r[0] for r in con.execute(sql(q["FT_ALTERNATE_IDS_SHAPE"])).fetchall()) == [11, 13]


def test_an_award_on_two_lists_stops_the_run():
    con, sql = duck()
    c, rel, q = lists(True, True, nih=True)
    con.execute(f"CREATE TABLE nih_alternate_ids AS SELECT * FROM (VALUES (1::BIGINT, ['x']), (10::BIGINT, ['y'])) t(id, {ALT})")
    con.execute("CREATE TABLE ft_alternate_ids AS " + sql(q["ft_alternate_ids"]))
    assert con.execute(sql(q["ALTERNATE_IDS_ONE_LIST"])).fetchall() == [(10,)]
    assert sorted(con.execute(sql(f"SELECT id FROM {rel} u")).fetchall()) == [(1,), (10,), (10,)]
