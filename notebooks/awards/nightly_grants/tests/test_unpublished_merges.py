"""A run that failed after the registry step leaves merges no later check would read (lib/unpublished_merges.py, oxjob #2488). The SQL runs
on DuckDB; 12 Dec 2026 is the example: run 21f39183 left 214 merges, timed out, and two restarts looked at none of them."""
import json
import re
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))
pytest.importorskip("duckdb")
import feed_twin  # noqa: E402
import funder_twin  # noqa: E402
import nightly_runtime  # noqa: E402
import nih_fold  # noqa: E402
import registry_twin  # noqa: E402
import title_lead_twin  # noqa: E402
import uk_lineage  # noqa: E402
import unpublished_merges  # noqa: E402
from test_award_source_rank import DuckC  # noqa: E402
from test_nightly_grants import FakeSpark, config  # noqa: E402
from test_nih_fold import Frame, RecordingC, load  # noqa: E402

COLS = ("id BIGINT,display_name VARCHAR,doi VARCHAR,start_date DATE,end_date DATE,amount DOUBLE,description VARCHAR,funder_scheme VARCHAR,"
        "lead_investigator STRUCT(family_name VARCHAR,affiliation STRUCT(name VARCHAR)),co_lead_investigator VARCHAR,investigators VARCHAR[],provenance VARCHAR,"
        "funder_id BIGINT,release_id VARCHAR")


def served(i, title="t", start=None, amount=None, source="nsf", funder=4320306076, release="ok"):
    return (i, title, None, start, None, amount, None, None, None, None, [], source, funder, release)


ON = {"check_unpublished_merges": True, "kept_fields_fuse": 100}
FRQS_CANONICAL = 4320331165      # what a served FRQS grant carries; its loader writes 4320334618
G = "https://openalex.org/G"
RUNS = [("ok", "2026-12-12 00:01", "SUCCEEDED"), ("bad", "2026-12-13 00:01", "FAILED"), ("tonight", "2026-12-13 01:34", "RUNNING")]
BAD2 = [*RUNS[:2], ("bad2", "2026-12-13 01:00", "FAILED"), RUNS[2]]
FINISHED_SINCE = [*RUNS[:2], ("ok2", "2026-12-13 01:00", "SUCCEEDED"), RUNS[2]]


class C(DuckC):
    def __init__(self, **config):
        super().__init__({**ON, **config}); self.outputs = {"work_awards": "live_work_awards"}
        self.db.execute("CREATE MACRO size(x) AS len(x)")
        self.spark.catalog = types.SimpleNamespace(tableExists=lambda n: bool(self.sql(f"SELECT 1 FROM information_schema.tables WHERE table_name='{n}'").collect()))

    def write(self, q, params=None): self.db.execute(self.t(q).replace("STRING", "VARCHAR").replace(" USING DELTA", ""))

    @staticmethod                                  # count_if over no rows is 0 on Spark and NULL on DuckDB
    def t(q): return re.sub(r"count_if\((.+?)\) (\w+)", r"count(CASE WHEN \1 THEN 1 END) \2", DuckC.t(q)).replace("<=>", " IS NOT DISTINCT FROM ").replace(":rid", "'tonight'").replace(":ts", "'2026-12-13 01:34'")


def night(journal, entities, runs=RUNS, resolve=None, release="ok", reasons=(), **config):
    """journal: (run, id, old status, redirect_to); entities: id -> redirect_to or None (ACTIVE) when tonight starts; resolve: id -> tonight's
    target, or 'GONE'; release: the run that wrote the public grants; reasons: (run, id, one-off list or None, a copy gave way to a grant DOI)."""
    c = C(**config)
    c.table("reg_award_nightly_runs", "run_id VARCHAR,started_at TIMESTAMP,status VARCHAR", runs)
    c.table("state_transitions_v", "run_id VARCHAR,stable_id BIGINT,old_status VARCHAR,status VARCHAR,redirect_to BIGINT",
            [(r, i, old, "REDIRECTED", to) for r, i, old, to in journal])
    c.table("ngr_entities_before", "stable_id BIGINT,status VARCHAR,redirect_to BIGINT", [(i, "REDIRECTED" if to else "ACTIVE", to) for i, to in entities.items()])
    end = {i: (resolve or {}).get(i) or to or i for i, to in entities.items()}
    c.table("ngr_resolve_candidate", "owner_id BIGINT,stable_id BIGINT,status VARCHAR", [(i, i if x == "GONE" else x, "GONE" if x == "GONE" else "ACTIVE") for i, x in end.items()])
    c.table("awards_v", COLS, [served(999, release=release)])
    if reasons is not None:
        c.table("reg_award_nightly_merge_reasons", "run_id VARCHAR,stable_id BIGINT,evidence_class VARCHAR,copy_gave_way BOOLEAN", list(reasons))
    return c


def found(c, col="canonical_id"):
    unpublished_merges.find(c)
    return {r["old_id"]: r[col] for r in c.sql("SELECT * FROM ngr_um_pairs").collect()}


def test_a_restart_finds_the_merges_the_failed_run_left():
    journal = [("bad", 10, "ACTIVE", 1), ("bad", 11, "ACTIVE", 1),        # 11 was made and merged by the failed run: never served (all 214 of 12 Dec)
               ("bad", 12, "ACTIVE", 2),                                  # the journal has it, the registry doesn't: a crash between the two
               ("ok", 13, "ACTIVE", 3), ("bad", 14, "REDIRECTED", 1),     # published on 12 Dec; merged long ago, its target moved along
               ("bad", 15, "ACTIVE", 5), ("k2-undo-1", 16, "ACTIVE", 6),  # 5 merges into 6 tonight; written by no night
               ("bad", 17, "ACTIVE", 7)]                                  # its target is withdrawn tonight, proven gone at the source
    c = night(journal, {1: None, 2: None, 3: None, 5: None, 6: None, 7: None, 10: 1, 11: 1, 12: None, 13: 3, 14: 1, 15: 5, 16: 6, 17: 7},
              resolve={15: 6, 5: 6, 17: "GONE", 7: "GONE"})
    assert found(c) == {10: 1, 11: 1, 15: 6} and c.counts["unpublished_merges"] == 3


@pytest.mark.parametrize("status", ["FAILED", "ABANDONED", "RUNNING"])     # RUNNING: killed before it could write its end
def test_every_run_since_the_last_finished_night_counts(status):
    runs = [RUNS[0], ("bad", "2026-12-13 00:01", status), ("bad2", "2026-12-13 01:00", "FAILED"), RUNS[2]]
    assert found(night([("bad", 10, "ACTIVE", 1), ("bad2", 20, "ACTIVE", 2)], {1: None, 2: None, 10: 1, 20: 2}, runs)) == {10: 1, 20: 2}


def test_the_first_restart_with_this_code_finds_no_reasons_written():
    """The run before it ran the old code: no table. Its merges are checked all the same, and no later run is locked out."""
    assert found(night([("bad", 10, "ACTIVE", 1)], {1: None, 10: 1}, reasons=None)) == {10: 1}


def test_a_merge_only_planned_isnt_the_one_that_counts():
    """bad logged 10 -> 1 and died before the registry step; bad2 saw 10 ACTIVE and merged it by its own reason."""
    c = night([("bad", 10, "ACTIVE", 1), ("bad2", 10, "ACTIVE", 2)], {1: None, 2: None, 10: 2}, BAD2, reasons=[("bad", 10, None, True), ("bad2", 10, "X", False)])
    assert found(c, "copy_gave_way") == {10: False} and found(c, "lists") == {10: ["X"]}


def test_after_a_finished_night_there_is_nothing_to_look_at():
    runs = [*RUNS[:2], ("restart", "2026-12-13 01:00", "SUCCEEDED"), RUNS[2]]
    c = night([("bad", 10, "ACTIVE", 1)], {1: None, 10: 1}, runs)
    assert unpublished_merges.find(c) == 0 and unpublished_merges.field_pairs(c) == ""
    unpublished_merges.link_conservation(c)                               # no link table exists: anything it built would fail here
    assert c.checks == {} and not c.sql("SELECT 1 FROM information_schema.tables WHERE table_name='ngr_um_pairs'").collect()


def test_a_check_run_left_nothing():
    runs = [RUNS[0], ("check", "2026-12-12 20:00", "CHECKED"), RUNS[2]]
    c = night([], {1: None}, runs)
    assert unpublished_merges.find(c) == 0 and not c.sql("SELECT 1 FROM information_schema.tables WHERE table_name='ngr_um_pairs'").collect()


def test_a_normal_night_only_reads_the_run_log():
    """On the real runtime: one read. A table, its lock check and its count would come every night for nothing (the review of 16 Dec)."""
    spark = FakeSpark(); c = nightly_runtime.Nightly(spark, config(check_unpublished_merges=True))
    assert unpublished_merges.find(c) == 0 and [q.split(" WHERE")[0] for q, _ in spark.statements] == ["SELECT 1 FROM (SELECT run_id,started_at FROM dev.lab.ngr_award_nightly_runs"]


def plan_check(name, journal, runs, registry, moved):
    """plan()'s own check, on public ids the registry already moved. journal: (run, id, old status, status, redirect_to); registry: id -> (status, redirect_to)."""
    mod = load("ba_um_in", ROOT / "lib" / "build_awards.py"); rc = RecordingC(extra=("migration_manifest",))
    mod.prepare(rc); mod.allocate(rc); mod.plan(rc)
    c = C()
    c.table("reg_award_nightly_runs", "run_id VARCHAR,started_at TIMESTAMP,status VARCHAR", runs)
    c.table("state_transitions_v", "run_id VARCHAR,stable_id BIGINT,old_status VARCHAR,status VARCHAR,redirect_to BIGINT", journal)
    c.table("ngr_entities_before", "stable_id BIGINT,status VARCHAR,redirect_to BIGINT", [(i, *v) for i, v in registry.items()])
    for t in ("inherited_redirects", "inherited_gone"):
        c.table("ngr_" + t, "stable_id BIGINT", [(i,) for i in moved])
    c.zero(name, dict(rc.statements)[name].replace(rc.r, "ngr_").replace(rc.p + "award_nightly_runs", "reg_award_nightly_runs"))


def test_two_failures_in_a_row_dont_lock_every_later_run_out():
    """bad merged 10 into 1 and failed. bad2 planned 1 into 2, logged 10 -> 2 along with it and died before the registry step: the registry still says
    10 -> 1, and the newest log row says otherwise. bad's row explains it. Before 17 Dec 2026 only the newest counted: every later run stopped here."""
    name, registry = "INHERITED_REDIRECT_EXPLAINED", {10: ("REDIRECTED", 1), 1: ("ACTIVE", None), 2: ("ACTIVE", None)}
    plan_check(name, [("bad", 10, "ACTIVE", "REDIRECTED", 1), ("bad2", 10, "REDIRECTED", "REDIRECTED", 2), ("bad2", 1, "ACTIVE", "REDIRECTED", 2)], BAD2, registry, [10])
    for journal, runs in (([("bad2", 10, "REDIRECTED", "REDIRECTED", 2)], BAD2), ([("bad", 10, "ACTIVE", "REDIRECTED", 1)], FINISHED_SINCE)):
        with pytest.raises(RuntimeError, match=name):                     # nobody logged this one; logged before the last finished night
            plan_check(name, journal, runs, registry, [10])


def test_a_log_row_the_next_run_disproves_explains_nothing():
    """bad logged 10 -> 1 and died before the registry step: bad2 still saw 10 ACTIVE. A registry that says 10 -> 1 today got it from somewhere else."""
    name, registry = "INHERITED_REDIRECT_EXPLAINED", {10: ("REDIRECTED", 1), 1: ("ACTIVE", None), 2: ("ACTIVE", None)}
    with pytest.raises(RuntimeError, match=name):
        plan_check(name, [("bad", 10, "ACTIVE", "REDIRECTED", 1), ("bad2", 10, "ACTIVE", "REDIRECTED", 2)], BAD2, registry, [10])
    with pytest.raises(RuntimeError, match="INHERITED_GONE_EXPLAINED"):
        plan_check("INHERITED_GONE_EXPLAINED", [("bad", 10, "ACTIVE", "GONE", None), ("bad2", 10, "ACTIVE", "REDIRECTED", 2)], BAD2, {10: ("GONE", None)}, [10])
    runs = [*RUNS[:2], ("bad2", "2026-12-13 00:40", "FAILED"), ("bad3", "2026-12-13 01:00", "FAILED"), RUNS[2]]      # bad withdrew it, bad2 took that back, bad3 saw it ACTIVE
    with pytest.raises(RuntimeError, match="INHERITED_GONE_EXPLAINED"):
        plan_check("INHERITED_GONE_EXPLAINED", [("bad", 10, "ACTIVE", "GONE", None), ("bad2", 10, "GONE", "ACTIVE", None), ("bad3", 10, "ACTIVE", "REDIRECTED", 2)], runs, {10: ("GONE", None)}, [10])


def test_nor_does_a_withdrawal_the_next_run_meant_to_take_back():
    name, registry = "INHERITED_GONE_EXPLAINED", {10: ("GONE", None)}
    plan_check(name, [("bad", 10, "ACTIVE", "GONE", None), ("bad2", 10, "GONE", "ACTIVE", None)], BAD2, registry, [10])
    for journal, runs in (([("bad2", 10, "GONE", "ACTIVE", None)], BAD2), ([("bad", 10, "ACTIVE", "GONE", None)], FINISHED_SINCE)):
        with pytest.raises(RuntimeError, match=name):
            plan_check(name, journal, runs, registry, [10])


def restart(before, after, pairs, runs=RUNS, **config):
    """The restart of a run that had merged `pairs`: tonight's own retirements and same-number proposals are empty."""
    c = night([("bad", a, "ACTIVE", b) for a, b in pairs], {**{b: None for _, b in pairs}, **dict(pairs)}, runs, **config)
    c.db.execute("DROP TABLE awards_v")
    c.table("awards_v", COLS, before); c.table("ngr_awards_candidate", COLS, after)
    c.table("ngr_retirement_sources", "old_id BIGINT,canonical_id BIGINT,source VARCHAR", [])
    c.table("ngr_sn_candidates", "loser_id BIGINT,target_id BIGINT,loser_is_copy BOOLEAN", [])
    unpublished_merges.find(c)
    return c


def test_the_restart_stops_on_fields_the_failed_runs_merges_lose():
    before, after = [served(10, start="1999-10-01"), served(1)], [served(1)]
    c = restart(before, after, [(10, 1)], kept_fields_fuse=0)
    with pytest.raises(RuntimeError, match="KEPT_FIELDS_LOST"):
        registry_twin.conserve_fields(c)
    assert c.counts["merge_lost_start_date"] == 1
    c = restart(before, after, [(10, 1)], kept_fields_fuse=0, check_unpublished_merges=False)      # the gap, and the way to let one run through
    registry_twin.conserve_fields(c)
    assert c.counts["merge_lost_start_date"] == 0 and c.checks["KEPT_FIELDS_LOST"]


def test_a_target_that_is_not_served_lost_everything():
    c = restart([served(10), served(1)], [served(2)], [(10, 1)], kept_fields_fuse=0)
    with pytest.raises(RuntimeError, match="KEPT_FIELDS_LOST"):
        registry_twin.conserve_fields(c)
    assert c.counts["merge_lost_title"] == 1


def test_a_run_that_got_as_far_as_the_public_grants_isnt_checked_again():
    """It failed between the public grants and the links, say. What its merged grants lose from here on is a later day's change, under the gates
    of any day; their links are still checked."""
    before, after = [served(1, start="1999-10-01", release="bad")], [served(1)]
    c = restart(before, after, [(10, 1)], kept_fields_fuse=0)
    registry_twin.conserve_fields(c)
    assert c.checks["KEPT_FIELDS_LOST"] and c.counts["unpublished_merges"] == 1
    c = restart(before, after, [(10, 1), (20, 2)], [*RUNS[:2], ("bad2", "2026-12-13 01:00", "FAILED"), RUNS[2]], kept_fields_fuse=0)
    c.db.execute("UPDATE state_transitions_v SET run_id='bad2' WHERE stable_id=20")       # the next run's merge isn't public yet
    assert found(c, "published") == {10: True, 20: False}


def test_amounts_withheld_on_purpose_dont_stop_the_restart():
    """101 FRQ copies gave their amounts up to DOI records that show none: more than the limit of 100, all excused in the run that merged them, by lists
    that are empty on its restart. That run writes the reason down; the served funder id isn't the loader's, so the records alone can't say it."""
    n, frq = 101, dict(funder=FRQS_CANONICAL)
    ids = range(1, n + 1)
    before = [served(i + 1000, amount=5.0, source="frqs", **frq) for i in ids] + [served(i, source="crossref_work", **frq) for i in ids]
    after, pairs = [served(i, source="crossref_work", **frq) for i in ids], [(i + 1000, i) for i in ids]
    c = restart(before, after, pairs, same_number_twins=True, reasons=None); c.counts["unpublished_merges"] = 0            # the run that merges them
    c.db.executemany("INSERT INTO ngr_retirement_sources VALUES (?,?,'DOI_TWIN')", pairs); c.db.executemany("INSERT INTO ngr_sn_candidates VALUES (?,?,true)", pairs)
    registry_twin.conserve_fields(c)
    assert c.counts["merge_no_amount_on_purpose"] == n
    unpublished_merges.record(c)
    c.db.execute("UPDATE reg_award_nightly_merge_reasons SET run_id='bad'")                                                # it was that run, not tonight's
    c.db.execute("DELETE FROM ngr_retirement_sources"); c.db.execute("DELETE FROM ngr_sn_candidates")
    for shown in (None, 5.0, None):                  # its restart; one that finds the amounts back and fails again for another reason; and the next
        c.db.execute("UPDATE ngr_awards_candidate SET amount=?", [shown])
        assert unpublished_merges.find(c) == n
        registry_twin.conserve_fields(c)
        assert c.counts["merge_no_amount_on_purpose"] == (0 if shown else n) and c.counts["merge_lost_amount"] == 0
    c.db.execute("UPDATE reg_award_nightly_merge_reasons SET copy_gave_way=false"); unpublished_merges.find(c)
    with pytest.raises(RuntimeError, match="KEPT_FIELDS_LOST"):
        registry_twin.conserve_fields(c)


def test_only_a_copy_that_gave_way_is_excused():
    before = [served(10, amount=5.0), served(1, source="crossref_work"), served(20, amount=5.0), served(2, amount=6.0), served(30, amount=5.0), served(3), served(50, amount=5.0), served(5),
              served(60, amount=5.0), served(70, title=None, amount=5.0)]
    after = [served(1, source="crossref_work"), served(2), served(3), served(5)]
    c = restart(before, after, [(10, 1), (20, 2), (30, 3), (50, 5), (60, 6), (70, 7)], reasons=[("bad", i, None, True) for i in (20, 30, 60)], kept_fields_fuse=4)
    c.nih = True; c.table("ngr_nih_choice", "stable_id BIGINT", [(5,)])
    registry_twin.conserve_fields(c, nih_fold.no_total(c))
    got = {r["canonical_id"]: (r["lost_amount"], r["no_amount_on_purpose"]) for r in c.sql("SELECT * FROM ngr_kept_fields").collect()}
    assert got == {1: (True, False),      # a USDA award into an amountless DOI record, by the number rule: a loss that night, and a loss now
                   2: (True, False),      # the target showed an amount itself
                   3: (False, True),      # gave way
                   5: (False, True),      # an NIH project without a total
                   6: (False, True),      # gave way; 6 isn't served (its title is the loss)
                   7: (True, False)}      # nothing but an amount, and 7 isn't served: never empty


def test_a_run_writes_the_reasons_before_the_journal_and_the_registry():
    c = C(same_number_twins=True, extra_inputs={"migration_manifest": {}})
    c.table("ngr_retirements_manifest", "old_id BIGINT,canonical_id BIGINT,evidence_class VARCHAR", [(10, 1, "X"), (20, 2, "Y")])
    c.table("ngr_retirement_sources", "old_id BIGINT,canonical_id BIGINT,source VARCHAR", [(10, 1, "MANIFEST"), (20, 2, "MANIFEST"), (20, 2, "DOI_TWIN"), (30, 3, "DOI_TWIN"), (40, 4, "DOI_TWIN"), (50, 5, "RULE")])
    c.table("ngr_sn_candidates", "loser_id BIGINT,target_id BIGINT,loser_is_copy BOOLEAN", [(20, 2, True), (30, 3, True), (40, 4, False), (50, 5, True)])
    unpublished_merges.record(c); unpublished_merges.record(c)            # the table is made once
    rows = [tuple(r.values()) for r in c.sql("SELECT DISTINCT * FROM reg_award_nightly_merge_reasons ORDER BY stable_id").collect()]
    assert rows == [("tonight", 10, "X", False), ("tonight", 20, "Y", True), ("tonight", 30, None, True)]
    spark = FakeSpark(); build = load("ba_um_ap", ROOT / "lib" / "build_awards.py")
    build.apply(nightly_runtime.Nightly(spark, config()))
    order = [next(i for i, (q, _) in enumerate(spark.statements) if x in q) for x in ("INSERT INTO dev.lab.ngr_award_nightly_merge_reasons", "INSERT INTO dev.lab.ngr_award_state_transitions", "MERGE INTO dev.lab.ngr_award_entities")]
    assert order == sorted(order)
    fence = json.loads((ROOT / "config.prod.json").read_text()); assert any((fence["registry_prefix"] + unpublished_merges.REASONS).startswith(x) for x in fence["write_fence"])


def links(made, runs=RUNS, **config):
    """G10 went into G1 in the failed run. Last night papers 1 and 2 linked G10, 3 linked G1. Tonight 2's link is missing; `made`: its producer isn't."""
    c = restart([served(10), served(1)], [served(1)], [(10, 1)], runs, **config)
    url = "STRUCT(id VARCHAR)"
    c.table("live_work_awards", f"work_id BIGINT,award {url}", [(1, {"id": G + "10"}), (2, {"id": G + "10"}), (3, {"id": G + "1"})])
    c.table("ngr_work_awards_candidate", f"work_id BIGINT,award {url}", [(1, {"id": G + "1"}), (3, {"id": G + "1"})])
    c.table("ngr_work_matches", "work_id BIGINT,stable_id BIGINT,source VARCHAR", [(1, 1, "x"), (3, 1, "x")] + ([(2, 1, "x")] if made else []))
    c.table("ngr_work_survivors", "loser_work_id BIGINT,survivor_work_id BIGINT", [])
    c.table("ngr_work_links_moved", "work_id BIGINT,original_work_id BIGINT,stable_id BIGINT", [])
    c.table("ngr_list_suppress_keyed", "served_work_id BIGINT,work_id BIGINT,award_url VARCHAR", [])
    c.table("ngr_list_adds", "work_id BIGINT,served_work_id BIGINT,stable_id BIGINT", [])
    return c


def test_the_restart_stops_on_a_link_the_failed_runs_merges_lose():
    with pytest.raises(RuntimeError, match="UNPUBLISHED_MERGE_MAPPED_LINKS_PRESERVED"):
        unpublished_merges.link_conservation(links(made=True))


def test_a_paper_that_dropped_the_grant_itself_doesnt_stop_the_restart():
    c = links(made=False); unpublished_merges.link_conservation(c)
    assert c.counts["um_explained_removals"] == 1 and c.counts["um_applied_pairs"] == 1 and all(c.checks.values()) and len(c.checks) == 3


LISTS = {"REGISTRY_TWIN": registry_twin.REGISTRY_TWIN_CLASS, "TITLE_LEAD_TWIN": title_lead_twin.TITLE_LEAD_TWIN_CLASS, "FEED_TWIN": feed_twin.FEED_TWIN_CLASS,
         "FUNDER_TWIN": funder_twin.FUNDER_TWIN_CLASS, "UK_LINEAGE": uk_lineage.LINEAGE_TWIN_CLASS}


def own_gate(c, gate, listed=True):
    """The list's own link gate, on a restart: nothing retired tonight."""
    c.config["extra_inputs"] = {"migration_manifest": {}}; cls = LISTS[gate]
    c.table("ngr_retirements_manifest", "old_id BIGINT,canonical_id BIGINT,evidence_class VARCHAR", [])
    c.table("gtr_v", "id VARCHAR,work_id BIGINT", [("p3", 3)]); c.table("ngr_keys_candidate", "key_type VARCHAR,namespace VARCHAR,source_record_id VARCHAR,stable_id BIGINT", [("NATIVE", "gtr", "p3", 1)])
    c.table("migration_manifest_v", "loser_id BIGINT,target_id BIGINT,evidence_class VARCHAR", [(10, 1, cls)] if listed else [])
    if listed and gate == "FEED_TWIN":
        c.config["extra_inputs"]["feed_twins"] = {}
    {"REGISTRY_TWIN": registry_twin, "TITLE_LEAD_TWIN": title_lead_twin, "FEED_TWIN": feed_twin, "FUNDER_TWIN": funder_twin, "UK_LINEAGE": uk_lineage}[gate].link_conservation(c)


@pytest.mark.parametrize("gate", LISTS)
def test_a_one_off_lists_merge_keeps_its_own_link_gate_the_same_night(gate):
    """Paper 2 named G10 last night and names nothing it knows tonight: the list's gate stops, as on its own night. A day later papers
    change on their own, and one of them must not stop every run; another list's merge isn't this gate's."""
    reasons = [("bad", 10, LISTS[gate], False)]
    for listed in (True, False):                                          # False: the list left tonight's inputs between the two runs
        with pytest.raises(RuntimeError, match=gate + "_MAPPED_LINKS_PRESERVED"):
            own_gate(links(made=False, reasons=reasons), gate, listed)
    later = [RUNS[0], ("bad", "2026-12-12 00:02", "FAILED"), RUNS[2]]
    for c in (links(made=False, runs=later, reasons=reasons), links(made=False, reasons=[("bad", 10, "PUBLIC_SHELL_SAME_NUMBER", False)])):
        own_gate(c, gate); unpublished_merges.link_conservation(c)
        assert all(c.checks.values()) and c.counts["um_explained_removals"] == 1


def test_a_link_only_the_register_makes_counts_for_every_rules_merge():
    """GtR lists paper 3 under G1 itself: work_matches doesn't hold it, the links the candidate is built from do."""
    c = links(made=True); c.db.execute("INSERT INTO ngr_work_awards_candidate VALUES (2,{'id':'" + G + "1'})")
    c.db.execute("DELETE FROM ngr_work_awards_candidate WHERE work_id=3"); c.db.execute("DELETE FROM ngr_work_matches WHERE work_id=3"); c.db.execute("INSERT INTO ngr_work_links_moved VALUES (3,3,1)")
    with pytest.raises(RuntimeError, match="UNPUBLISHED_MERGE_TARGET_LINKS_PRESERVED"):
        unpublished_merges.link_conservation(c)
    c.db.execute("DELETE FROM ngr_work_links_moved"); unpublished_merges.link_conservation(c)      # GtR dropped it: explained


def test_the_uk_lists_restart_keeps_its_two_checks_more():
    reasons = [("bad", 10, LISTS["UK_LINEAGE"], False)]
    c = links(made=True, reasons=reasons); c.db.execute("INSERT INTO ngr_work_awards_candidate VALUES (2,{'id':'" + G + "1'}),(99,{'id':'" + G + "1'})")
    with pytest.raises(RuntimeError, match="UK_LINEAGE_TARGET_EXTRAS_UNACCOUNTED"):       # paper 99: no producer made this link
        own_gate(c, "UK_LINEAGE")
    c = links(made=True, reasons=reasons); c.db.execute("INSERT INTO ngr_work_awards_candidate VALUES (2,{'id':'" + G + "1'})")
    c.db.execute("DELETE FROM ngr_work_awards_candidate WHERE work_id=3"); c.db.execute("DELETE FROM ngr_work_matches WHERE work_id=3")
    with pytest.raises(RuntimeError, match="UK_LINEAGE_TARGET_LINKS_PRESERVED"):          # paper 3: GtR itself lists it
        own_gate(c, "UK_LINEAGE")


def test_every_strict_gate_reads_the_failed_runs_merges():
    """A new one-off list copies one of these lines; nih_fold's gate isn't strict, and link_conservation() covers its merges."""
    lines = [(f.stem, line) for f in sorted((ROOT / "lib").glob("*.py")) for line in f.read_text().splitlines() if "{r}retirements_manifest WHERE evidence_class=" in line or "{c.r}retirements_manifest WHERE evidence_class=" in line]
    assert sorted(f for f, line in lines if "unpublished_merges.listed(" in line) == ["funder_twin", "registry_twin", "title_lead_twin", "uk_lineage"]
    assert {f for f, line in lines if "unpublished_merges.listed(" not in line} == {"nih_fold"}


class Zeros:
    """A row whose every column is 0."""
    def __getattr__(self, name):
        if name.startswith("__"): raise AttributeError(name)
        return 0
    def __getitem__(self, name): return 0
    def asDict(self): return {}


class Rendered(RecordingC):
    list_specs = {}

    def sql(self, statement, params=None):
        s = " ".join(statement.split()); self.statements.append(("sql", s))
        if "awards_candidate_before_outputs LIMIT 0" in s:            # work_awards.funded_outputs reads the served columns
            return Frame([], ["id", "funded_outputs", "funded_outputs_count"])
        return Frame([Zeros()] if "work_merge_report" in s or "WITH marks AS" in s or s.startswith(("SELECT count(", "SELECT (SELECT count")) else [])


def build(**config):
    mod, work = load("ba_um", ROOT / "lib" / "build_awards.py"), load("wa_um", ROOT / "lib" / "work_awards.py")
    c = Rendered(extra=("migration_manifest",), config={"kept_fields_fuse": 100, **config})
    mod.prepare(c); mod.allocate(c); mod.plan(c); mod.project(c); work.run(c)
    return c.statements


def test_a_normal_night_is_unchanged_but_for_one_look_at_the_run_log():
    off, on = build(), build(check_unpublished_merges=True)
    probe = [x for x in on if x[1].startswith("SELECT 1 FROM (SELECT run_id,started_at FROM")]
    assert len(probe) == 1 and [x for x in on if x not in probe] == off
    names = [x[0] for x in on]
    assert names.index("awards_candidate") < on.index(probe[0]) < names.index("kept_fields")


def test_it_is_on_in_production():
    assert json.loads((ROOT / "config.prod.json").read_text())["check_unpublished_merges"] is True
    work = (ROOT / "lib" / "work_awards.py").read_text()
    assert work.index("grant_keys.link_conservation(c)") < work.index("unpublished_merges.link_conservation(c)") < work.index("funded_outputs(c)\n\n")
