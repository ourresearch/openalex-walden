"""A grant on two of a funder's lists under two numbers is served once (lib/feed_twin.py, oxjob #3301). The rule runs as real SQL on
DuckDB (through sqlglot); the build around it is the rendered one."""
import csv
import sys
import types
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))
import award_source_rank  # noqa: E402
import feed_twin  # noqa: E402
from test_nih_fold import RecordingC, load  # noqa: E402

duckdb = pytest.importorskip("duckdb")
sqlglot = pytest.importorskip("sqlglot")
AEI = 4320335598


def build(extra):
    mod = load("ba_fd", ROOT / "lib" / "build_awards.py")
    c = RecordingC(extra=extra)
    mod.prepare(c); mod.allocate(c); mod.plan(c)
    return [n for n, _ in c.statements], dict(c.statements)


def test_off_renders_nothing():
    names, q = build(("migration_manifest",))
    assert not [n for n in names if n.startswith("fd_") or n.startswith("FEED_TWIN") or n == "migration_with_feed_twins"]
    assert feed_twin.FEED_TWIN_CLASS not in q["MIGRATION_LOSER_NEVER_PUBLIC"]
    c = RecordingC(extra=("migration_manifest",))
    feed_twin.link_conservation(c)
    assert not c.statements


def test_the_list_without_the_manifest_is_off():
    c = RecordingC(extra=("feed_twins",))
    feed_twin.link_conservation(c)
    assert not feed_twin.on(c) and not c.statements


def test_on_the_proven_pairs_pass_every_retirement_gate():
    names, q = build(("migration_manifest", "feed_twins"))
    assert f"'{feed_twin.FEED_TWIN_CLASS}'" in q["MIGRATION_LOSER_NEVER_PUBLIC"], "its losers are public ids"
    for gate in ("MIGRATION_LOSER_ACTIVE_ENTITY", "MIGRATION_LOSER_BOUND", "MIGRATION_LOSER_NO_NATIVE", "MIGRATION_TARGET_ACTIVE",
                 "MIGRATION_TARGET_DIRECT", "MIGRATION_SAME_FUNDER", "retirements_manifest"):
        assert "migration_with_feed_twins" in q[gate], gate
        assert names.index("migration_with_feed_twins") < names.index(gate)
    assert names.index("retirements_rule") < names.index("fd_pairs")
    assert all(f"'{reason}'" in q["fd_held"] for reason in feed_twin.HELD_REASONS)
    c = RecordingC(extra=("migration_manifest", "feed_twins"))
    feed_twin.link_conservation(c)
    assert f"evidence_class='{feed_twin.FEED_TWIN_CLASS}'" in dict(c.statements)["fd_applied"]
    assert {"FEED_TWIN_NO_LOSER_LINKS", "FEED_TWIN_MAPPED_LINKS_PRESERVED", "FEED_TWIN_TARGET_LINKS_PRESERVED"} <= set(c.checks)


def test_aeis_own_record_wins_the_shared_id():
    assert award_source_rank.rank("bdns_aei", 31, AEI) == 3 and award_source_rank.rank("aei_finder", 99, AEI) == 1
    assert award_source_rank.rank("bdns_aei", 31, 4320322930) == 1, "for AEI only"


class Stop(Exception):
    pass


class DuckC:
    def __init__(self):
        self.db, self.r, self.p, self.counts = duckdb.connect(), "", "", {}

    def _run(self, q):
        return self.db.execute(sqlglot.transpile(q, read="databricks", write="duckdb")[0])

    def has_extra(self, name):
        return True

    def artifact(self, name, q, params=None):
        self._run(f"CREATE OR REPLACE TABLE {name} AS {q}")
        return name

    def zero(self, gate, q):
        if self._run(q).fetchall():
            raise Stop(gate)

    def count(self, name, relation):
        self.counts[name] = self._run(f"SELECT count(*) FROM {relation}").fetchone()[0]
        return self.counts[name]

    def sql(self, q):
        rel = self._run(q); cols = [d[0] for d in rel.description]
        rows = [type("Row", (), dict(zip(cols, r))) for r in rel.fetchall()]
        return type("Frame", (), {"collect": lambda self: rows})()


def run(bindings, listed=(("SB1", "PID2021-1OB-I00"),), rule_retirements=(), manifest=(), native=(), status=(), applied=(), rule="aei_bdns", funder=AEI):
    """The pairs added for tonight, the held reasons and the counts. bindings: (stable_id, provenance, number, amount[, funder])."""
    c = DuckC()
    ex = c.db.execute
    ex("CREATE TABLE feed_twins_v (rule VARCHAR, loser_number VARCHAR, target_number VARCHAR)")
    for lo, ta in listed:
        ex("INSERT INTO feed_twins_v VALUES (?, ?, ?)", [rule, lo, ta])
    ex("CREATE TABLE b0 (stable_id BIGINT, prov VARCHAR, award_key VARCHAR, amount DOUBLE, source_funder_id BIGINT)")
    for b in bindings:
        ex("INSERT INTO b0 VALUES (?, ?, lower(?), ?, ?)", (list(b) + [funder])[:5])
    ex("""CREATE TABLE bindings AS SELECT stable_id, award_key, source_funder_id, prov NOT LIKE '%work_funders' is_direct,
        {'provenance': prov, 'amount': amount, 'currency': 'EUR'} payload FROM b0""")
    ex(f"CREATE TABLE funder_canon AS SELECT * FROM (VALUES ({funder}, {funder}), (7, 7)) t(funder_id, canonical_funder_id)")
    ex("CREATE TABLE ownership_plan AS SELECT DISTINCT stable_id, source_funder_id funder_id FROM b0")
    ex("CREATE TABLE entities_allocated AS SELECT DISTINCT stable_id, 'ACTIVE' status FROM b0")
    for i in status:
        ex("UPDATE entities_allocated SET status='GONE' WHERE stable_id=?", [i])
    ex("CREATE TABLE retirements_rule (old_id BIGINT, canonical_id BIGINT)")
    ex("CREATE TABLE mm (loser_id BIGINT, target_id BIGINT, evidence_class VARCHAR, evidence_json VARCHAR)")
    ex("CREATE TABLE award_keys (stable_id BIGINT, key_type VARCHAR)")
    for row in rule_retirements:
        ex("INSERT INTO retirements_rule VALUES (?, ?)", row)
    for row in manifest:
        ex("INSERT INTO mm VALUES (?, ?, 'OTHER', NULL)", row)
    for i in native:
        ex("INSERT INTO award_keys VALUES (?, 'NATIVE')", [i])
    ex("CREATE TABLE migration_manifest_v AS SELECT * FROM mm")
    for row in applied:                               # an earlier night's pair: in the manifest, no longer pending
        ex("INSERT INTO migration_manifest_v VALUES (?, ?, 'OTHER', NULL)", row)
    feed_twin.add(c, "mm")
    added = ex(f"SELECT loser_id, target_id FROM migration_with_feed_twins WHERE evidence_class='{feed_twin.FEED_TWIN_CLASS}' ORDER BY 1").fetchall()
    return added, {r for _, r in ex("SELECT * FROM fd_held").fetchall()}, c.counts


BDNS, OWN = (5, "bdns_aei", "SB1", 100.0), (9000000001, "aei_finder", "PID2021-1OB-I00", 100.0)


def test_a_pair_retires_the_night_its_record_is_created():
    added, held, counts = run([BDNS, OWN], manifest=[(1, 2)])
    assert added == [(5, 9000000001)] and not held
    assert (counts["fd_waiting"], counts["fd_applied"], counts["fd_pending_pairs"]) == (0, 0, 1)


def test_the_next_night_the_pair_is_applied():
    added, held, counts = run([(9000000001,) + BDNS[1:], OWN])
    assert added == [] and not held and counts["fd_applied"] == 1


def test_a_record_not_loaded_yet_waits_and_stops_nothing():
    listed = [(f"SB{i}", f"PID2021-{i}OB-I00") for i in range(500)]
    added, held, counts = run([(i, "bdns_aei", f"SB{i}", 1.0) for i in range(500)], listed=listed)
    assert added == [] and not held and counts["fd_waiting"] == 500


@pytest.mark.parametrize("reason,bindings,kw", [
    ("AMOUNT", [BDNS, OWN[:3] + (90.0,)], {}),
    ("AMOUNT", [BDNS[:3] + (None,), OWN], {}),
    ("NOT_UNIQUE", [BDNS, OWN, (6, "bdns_aei", "SB1", 100.0)], {}),
    ("LOSER_SHARED", [BDNS, OWN, (5, "crossref_work_funders", "SB1", None)], {}),
    ("LOSER_NATIVE", [BDNS, OWN], {"native": [5]}),
    ("LOSER_RETIRING", [BDNS, OWN], {"rule_retirements": [(5, 8)]}),
    ("LOSER_RETIRING", [BDNS, OWN], {"manifest": [(5, 8)]}),
    ("LOSER_IS_TARGET", [BDNS, OWN], {"rule_retirements": [(8, 5)]}),
    ("LOSER_IS_TARGET", [BDNS, OWN], {"manifest": [(8, 5)]}),
    ("MANIFEST_TARGET", [BDNS, OWN], {"applied": [(8, 5)]}),
    ("TARGET_RETIRING", [BDNS, OWN], {"manifest": [(9000000001, 8)]}),
    ("NOT_ACTIVE", [BDNS, OWN], {"status": [5]}),
    ("FUNDER", [BDNS, OWN, (5, "crossref_work_funders", "x", None, 7)], {}),
])
def test_a_failed_proof_holds_the_pair(reason, bindings, kw):
    added, held, _ = run(bindings, **kw)
    assert added == [] and reason in held


TELETHON = {"rule": "telethon_epmc", "funder": 4320321179, "listed": [("telethon-816786", "0860C")]}


@pytest.mark.parametrize("amounts", [(100.0, 90.0), (None, 100.0), (None, None), (100.0, 100.0)])
def test_a_list_paired_on_title_and_lead_needs_no_equal_amount(amounts):
    """Telethon's website copy and the list Telethon registers with Europe PMC: the copy goes whatever its amount."""
    rows = [(5, "telethon", "telethon-816786", amounts[0]), (9000000001, "europepmc_grants", "0860C", amounts[1])]
    assert run(rows, **TELETHON)[:2] == ([(5, 9000000001)], set())
    assert run(rows + [(6, "telethon", "telethon-816786", 1.0)], **TELETHON)[1] == {"NOT_UNIQUE"}      # every other proof still holds


def test_a_number_under_another_funder_is_not_the_pair():
    added, _, counts = run([BDNS, OWN + (7,)])
    assert added == [] and counts["fd_waiting"] == 1


@pytest.mark.parametrize("listed,gate", [
    ([("SB1", "PID1"), ("SB1", "PID2")], "FEED_TWIN_ONE_TO_ONE"), ([("SB1", "PID1"), ("SB2", "pid1")], "FEED_TWIN_ONE_TO_ONE"),
    ([("", "PID1")], "FEED_TWIN_LISTED_SHAPE"), ([("SB1", "SB1")], "FEED_TWIN_LISTED_SHAPE")])
def test_a_bad_list_stops_the_run(listed, gate):
    with pytest.raises(Stop, match=gate):
        run([BDNS, OWN], listed=listed)


def test_many_failures_stop_the_run():
    n = 101
    rows = [(i, "bdns_aei", f"SB{i}", 1.0) for i in range(n)] + [(9000 + i, "aei_finder", f"PID{i}", 2.0) for i in range(n)]
    with pytest.raises(Stop, match="FEED_TWIN_HELD_FUSE"):
        run(rows, listed=[(f"SB{i}", f"PID{i}") for i in range(n)])


FIELDS = ("provenance", "start_date", "start_year", "funding_type", "updated_date")


def filled(own, copies, on=True):
    """The served record after fill(). own: its (start_date, start_year, funding_type); copies: (stable_id, provenance, start_date, funding_type)."""
    c = DuckC(); ex = c.db.execute
    c.has_extra = lambda name: on
    c.spark = types.SimpleNamespace(table=lambda name: types.SimpleNamespace(
        schema={"payload": types.SimpleNamespace(dataType=types.SimpleNamespace(fieldNames=lambda: list(FIELDS)))}))
    ex(f"CREATE TABLE fd_rules AS SELECT 'aei_bdns' rule, {AEI} funder_id, 'bdns_aei' loser_feed, 'aei_finder' target_feed")
    ex(f"CREATE TABLE funder_canon AS SELECT {AEI} funder_id, {AEI} canonical_funder_id")
    row = "{'provenance': ?, 'start_date': CAST(? AS DATE), 'start_year': CAST(? AS INT), 'funding_type': ?, 'updated_date': DATE '2026-12-15'}"
    ex(f"CREATE TABLE meta AS SELECT CAST(1 AS BIGINT) stable_id, {row} payload", ["aei_finder", *own])
    ex("CREATE TABLE bindings_final (stable_id BIGINT, observation_key VARCHAR, source_funder_id BIGINT, is_direct BOOLEAN, payload "
       "STRUCT(provenance VARCHAR, start_date DATE, start_year INT, funding_type VARCHAR, updated_date DATE))")
    for i, (sid, prov, day, kind) in enumerate(copies):
        ex(f"INSERT INTO bindings_final SELECT ?, ?, {AEI}, true, {row}", [sid, f"o{i}", prov, day, None, kind])
    out = feed_twin.fill(c, "meta")
    p = ex(f"SELECT payload FROM {out}").fetchall()
    assert len(p) == 1 and tuple(p[0][0]) == FIELDS, "one row a grant, fields in order"
    return out, (p[0][0]["start_date"], p[0][0]["start_year"], p[0][0]["funding_type"]), c.counts


@pytest.mark.parametrize("own,copy,want", [
    ((None, 2022, "grant"), ("2023-06-19", "grant"), (date(2023, 6, 19), 2023, "grant")),             # the date and its year
    ((None, 2022, "grant"), ("2023-06-19", "loan"), (date(2023, 6, 19), 2023, "loan")),
    ((None, 2022, "infrastructure"), ("2022-12-01", "loan"), (date(2022, 12, 1), 2022, "loan")),
    ((None, 2022, "fellowship"), ("2023-06-19", "loan"), (date(2023, 6, 19), 2023, "fellowship")),    # a precise type stays
    ((None, 2022, "center"), ("2023-06-19", "grant"), (date(2023, 6, 19), 2023, "center")),
    ((None, 2022, "grant"), (None, "grant"), (None, 2022, "grant")),                                  # no date: the call year stays
    (("2023-09-01", 2023, "grant"), ("2024-06-19", "grant"), (date(2023, 9, 1), 2023, "grant")),      # the record's own date wins
])
def test_the_copy_gives_its_date_and_its_loan(own, copy, want):
    out, got, counts = filled(own, [(1, "bdns_aei", *copy)])
    assert out == "award_metadata_fd_filled" and got == want
    assert counts == {"fd_start_date_fills": int(own[0] is None and copy[0] is not None), "fd_loan_fills": int(want[2] == "loan")}


def test_only_the_copy_fills_and_only_its_own_grant():
    own = (None, 2022, "grant")
    assert filled(own, [(2, "bdns_aei", "2023-06-19", "loan")])[1] == own, "another grant's copy"
    assert filled(own, [(1, "crossref_work", "2023-06-19", "loan")])[1] == own, "another source on the same grant"


def test_the_build_fills_after_the_election_and_before_the_served_record():
    mod = load("ba_fd_fill", ROOT / "lib" / "build_awards.py")
    c = RecordingC(extra=("migration_manifest", "feed_twins"))
    mod.run(c)
    names, q = [n for n, _ in c.statements], dict(c.statements)
    assert names.index("award_metadata") < names.index("fd_donors") < names.index("award_metadata_fd_filled") < names.index("awards_candidate")
    assert "award_metadata_fd_filled m JOIN" in dict(c.statements[:names.index("awards_candidate") + 1])["awards_candidate"]


def test_off_fills_nothing():
    assert filled((None, 2022, "grant"), [(1, "bdns_aei", "2023-06-19", "loan")], on=False)[0] == "meta"


def test_the_copy_loses_the_election_once_both_rows_sit_on_one_grant():
    """From the night after the redirect the copy's row binds to the funder's record, whose fields come from the row that wins: never the copy."""
    path = Path(award_source_rank.SOURCES_CSV)
    priority = {r["source"]: int(r["priority"]) for r in csv.DictReader(open(path, newline="", encoding="utf-8"))}
    copy_number = {"nihr_epmc": "15/01/2019"}   # a rule that lists only some of its feed's rows: what their numbers look like
    for name, x in feed_twin.FEED_TWIN_RULES.items():
        place = lambda feed, number=None: (award_source_rank.rank(feed, priority[feed], x["funder_id"], number=number), -priority[feed])
        assert place(x["target_feed"]) < place(x["loser_feed"], copy_number.get(name)), name
