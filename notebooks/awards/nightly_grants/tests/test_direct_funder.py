"""A grant with a record of its own takes its funder from that record (oxjob #2014, 2 Dec 2026).

When a funder's own record moves a grant to another funder (GtR's UKRI-wide programmes: a council's grant becomes UKRI's, GCRF's
or the Newton Fund's, proven by its native key), papers still name the council and bind to the grant through the council's key the
grant already owned. Those mentions don't make the grant ambiguous or move its funder back; a grant with no record of its own is
decided by all its bindings, as before. The plan statements run on DuckDB over a small night of dev.lab tables.
"""
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))

from test_nih_fold import render

UKRI, EPSRC, GCRF = 4320314731, 4320334626, 4320316481
GRANT, SHELL = 101, 9500000001
NULL_AS_VALUE = "to_json(named_struct('f',f.canonical_funder_id),map('ignoreNullFields','false'))"
PLAN = ("ownership_plan", "ENTITY_FUNDER_AMBIGUOUS", "ownership_changes", "DIRECT_CORRECTION_UNPROVEN", "NORMALIZATION_COVERAGE",
        "bound_observations")


def obs(key, stable_id, funder, direct, award_key="ep/x1", native=None):
    return dict(key=key, stable_id=stable_id, funder=funder, direct=direct, award_key=award_key, native=native)


class Night:
    def __init__(self, bindings, before, kinds=None):
        duckdb = pytest.importorskip("duckdb")
        self.sqlglot = pytest.importorskip("sqlglot")
        self.db = db = duckdb.connect()
        db.execute("ATTACH ':memory:' AS dev"); db.execute("CREATE SCHEMA dev.lab")
        r = "dev.lab.ngr_s_"
        self.table(r + "bindings", "observation_key VARCHAR,stable_id BIGINT,staging_id BIGINT,source_funder_id BIGINT,award_key VARCHAR,"
                   "namespace VARCHAR,source_record_id VARCHAR,is_direct BOOLEAN,priority INT,source_rank INT,family VARCHAR",
                   [(b["key"], b["stable_id"], None, b["funder"], b["award_key"], "ns", b["key"], b["direct"], 30, 1, "raw") for b in bindings])
        self.table(r + "lookup", "observation_key VARCHAR,native_hit VARCHAR", [(b["key"], b["native"]) for b in bindings])
        self.table(r + "funder_canon", "funder_id BIGINT,canonical_funder_id BIGINT", [(f, f) for f in (UKRI, EPSRC, GCRF)])
        kinds = kinds or {}
        self.table(r + "entities_allocated", "stable_id BIGINT,entity_kind VARCHAR",
                   [(s, kinds.get(s, "DIRECT")) for s in sorted({b["stable_id"] for b in bindings})])
        self.table(r + "entities_before", "stable_id BIGINT,funder_id BIGINT,entity_kind VARCHAR",
                   [(s, f, kinds.get(s, "DIRECT")) for s, f in before.items()])
        self.table("continuity_v", "new_observation_key VARCHAR,stable_id BIGINT,old_funder_id BIGINT,new_funder_id BIGINT,"
                   "old_observation_key VARCHAR,evidence_uri VARCHAR,producer_code_sha VARCHAR", [])
        # each observation's number under its own funder, as normalization_v and normalization_work_v are built
        self.table(r + "normalization_lookup", "funder_id BIGINT,award_key VARCHAR,is_direct BOOLEAN,sharp_key VARCHAR,"
                   "sharp_eligible BOOLEAN,is_weak BOOLEAN",
                   sorted({(b["funder"], b["award_key"], b["direct"], None, False, False) for b in bindings}))
        q = dict(render(ROOT / "lib" / "build_awards.py").statements)
        self.stopped = {}
        for name in PLAN:
            spark = q[name]
            if name == "ENTITY_FUNDER_AMBIGUOUS":   # DuckDB's to_json takes one argument; same values, a NULL funder still counts
                assert spark.count(NULL_AS_VALUE) == 2
                spark = spark.replace(NULL_AS_VALUE, "coalesce(CAST(f.canonical_funder_id AS STRING),'null')")
            sql = self.sqlglot.transpile(spark, read="spark", write="duckdb")[0]
            if name.isupper():
                self.stopped[name] = sorted(self.db.execute(sql).fetchall())
            else:
                self.db.execute(f"CREATE OR REPLACE TABLE {r}{name} AS {sql}")

    def table(self, name, cols, rows):
        self.db.execute(f"CREATE TABLE {name} ({cols})")
        if rows:
            self.db.executemany(f"INSERT INTO {name} VALUES ({','.join('?' * len(rows[0]))})", rows)

    def rows(self, q):
        return sorted(self.db.execute(q).fetchall())

    def plan(self):
        return self.rows("SELECT stable_id,funder_id,entity_kind FROM dev.lab.ngr_s_ownership_plan")

    def stops(self):
        return {k: v for k, v in self.stopped.items() if v}


# GtR's project record for EP/X1 moves from EPSRC to UKRI by its native key; a paper names EPSRC and binds by EPSRC's key.
MOVED = [obs("gtr", GRANT, UKRI, True, native="gtr_project:X1"), obs("paper", GRANT, EPSRC, False)]


def test_moved_grant_first_night_takes_its_records_funder():
    """Monday: the grant becomes UKRI's; the EPSRC mention neither makes it ambiguous nor counts as a change of funder."""
    night = Night(MOVED, before={GRANT: EPSRC})
    assert night.plan() == [(GRANT, UKRI, "DIRECT")] and night.stops() == {}
    # the record's change is proven by its native hit; the mention still names the grant's old funder, so it isn't a change
    assert night.rows("SELECT observation_key,is_direct,native_hit FROM dev.lab.ngr_s_ownership_changes") == [("gtr", True, "gtr_project:X1")]


def test_moved_grant_later_nights_stay_quiet():
    """Tuesday on: the grant is UKRI's; the EPSRC mention differs from it but doesn't decide it, so nothing stops."""
    night = Night(MOVED, before={GRANT: UKRI})
    assert night.plan() == [(GRANT, UKRI, "DIRECT")] and night.stops() == {}
    assert night.rows("SELECT observation_key,is_direct FROM dev.lab.ngr_s_ownership_changes") == [("paper", False)]


def test_mention_is_normalized_under_its_own_funder():
    """The mention's number is looked up under EPSRC (as the paper side is), so coverage holds without a UKRI paper entry."""
    night = Night(MOVED, before={GRANT: UKRI})
    assert night.rows("SELECT observation_key,funder_id,lookup_funder_id FROM dev.lab.ngr_s_bound_observations") == [
        ("gtr", UKRI, UKRI), ("paper", UKRI, EPSRC)]


def test_two_direct_funders_still_stop():
    night = Night(MOVED + [obs("gtr2", GRANT, GCRF, True)], before={GRANT: UKRI})
    assert night.stops().get("ENTITY_FUNDER_AMBIGUOUS") == [(GRANT,)]


def test_shell_is_decided_by_all_its_bindings_as_before():
    """A shell (no record of its own): one funder is fine; two funders stop the night, as today."""
    kinds = {SHELL: "SHELL"}
    one = Night([obs("p1", SHELL, EPSRC, False), obs("p2", SHELL, EPSRC, False)], before={SHELL: EPSRC}, kinds=kinds)
    assert one.plan() == [(SHELL, EPSRC, "SHELL")] and one.stops() == {}
    two = Night([obs("p1", SHELL, EPSRC, False), obs("p2", SHELL, UKRI, False)], before={SHELL: EPSRC}, kinds=kinds)
    assert two.stops().get("ENTITY_FUNDER_AMBIGUOUS") == [(SHELL,)]


def test_grant_without_its_record_tonight_cant_move_back_by_a_mention():
    """If the record goes missing one night, the EPSRC mention would move the UKRI grant back: that is a direct change, unproven."""
    night = Night([obs("paper", GRANT, EPSRC, False)], before={GRANT: UKRI})
    assert night.plan() == [(GRANT, EPSRC, "DIRECT")]
    assert [r[0] for r in night.stops().get("DIRECT_CORRECTION_UNPROVEN", [])] == ["paper"]


def test_record_whose_funder_doesnt_resolve_still_stops():
    """A direct record whose funder has no canonical id doesn't decide alone: with a mention under EPSRC it stops, as before."""
    night = Night([obs("gtr", GRANT, 77, True), obs("paper", GRANT, EPSRC, False)], before={GRANT: EPSRC})
    assert night.stops().get("ENTITY_FUNDER_AMBIGUOUS") == [(GRANT,)]


def test_with_the_sub_funder_fold_a_council_shell_folds_into_the_moved_grant():
    """The two rules compose: the moved grant (UKRI's record, plus an EPSRC mention that resolves under UKRI with an EPSRC-normalized
    key) is the one target for an EPSRC shell of the same number, reached through EPSRC's ROR parent; the mention adds no target."""
    from test_subfunder_fold import DB
    db = DB(); db.lineage(EPSRC, UKRI); nk = "epx0123451"                            # EP/X0123451: long enough to cross funders
    db.obs(GRANT, UKRI, nk, True, sk="ukri:" + nk)                # GtR's record, moved to UKRI
    db.obs(GRANT, UKRI, nk, False, sk="epsrc:" + nk)              # the paper's EPSRC mention, resolved under the grant's funder
    db.obs(SHELL, EPSRC, nk, False, sk="epsrc:" + nk)             # another paper's EPSRC grant, a shell of its own
    targets = db.targets()
    assert targets[SHELL] == (GRANT, 1, UKRI)
    assert targets[GRANT][0] == GRANT                             # the grant's own mention proposes only the grant itself
