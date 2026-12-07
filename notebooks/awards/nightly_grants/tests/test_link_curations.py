"""Offline tests for link curations (list_legs.resolve_curations, oxjob #2144): a person's add / remove of one grant-paper link,
applied through the pinned lists' ADD / SUPPRESS step. The wiring tests need nothing but pytest. The behaviour tests run the real
generated Spark SQL (resolve, winner, apply, audit) on tiny DuckDB tables, transpiled by sqlglot; skipped when either is missing.
"""
import json
import pathlib
import sys
import types
from datetime import datetime

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))

import list_legs
import work_awards
from test_list_legs import CLEAN, KAKEN, FakeC, Rows

ON = {"extra_inputs": {"link_curations": "openalex.works.work_field_curations"}}


# ---------- wiring ----------
def test_not_configured_reads_a_typed_empty_relation():
    c = FakeC()
    list_legs.resolve_curations(c, "S", True)
    assert f"FROM ({list_legs.EMPTY['curations']})" in c.artifacts["curations_keyed"]
    assert "link_curations_v" not in c.artifacts["curations_keyed"]
    c = FakeC()
    c.config.update(ON)
    list_legs.resolve_curations(c, "S", True)
    sql = c.artifacts["curations_keyed"]
    assert "FROM (SELECT curation_id,work_id,property,action,value,created FROM link_curations_v)" in sql   # by name: no user_id
    assert "user_id" not in sql and "SELECT * FROM link_curations_v" not in sql
    assert "WHERE property='awards' AND action IN ('add','remove')" in sql


def test_the_name_curations_is_reserved():
    for action, spec in (("add", KAKEN), ("suppress", CLEAN)):
        with pytest.raises(ValueError, match="'curations'"):
            list_legs.specs({"list_legs": {action: [dict(spec, name="curations")]}})


def test_the_input_needs_the_audit_output():
    c = FakeC(outputs={"work_awards": "a.b.c"})
    c.config.update(ON)
    with pytest.raises(RuntimeError, match="LIST_AUDIT_OUTPUT_REQUIRED"):
        list_legs.bind(c)
    c = FakeC()
    c.config.update(ON)
    list_legs.bind(c)


def test_a_curation_never_trips_the_conflict_check_and_dropped_stays_a_bug_detector():
    c = FakeC()
    list_legs.apply(c, "S", True, "U")
    assert c.zeros["LIST_ADD_SUPPRESS_CONFLICT"].endswith("WHERE s.list_name<>'curations'")
    assert c.zeros["LIST_ADD_DROPPED"] == "SELECT * FROM dev.lab.ngr_s_list_audit WHERE status='DROPPED'"


def test_wiring_runtime_work_awards_and_prod_config():
    rt = (ROOT / "lib" / "nightly_runtime.py").read_text()
    assert '"link_curations"' in rt[rt.index("self.require(view in ("):rt.index('"UNKNOWN_EXTRA_INPUT')]
    src = (ROOT / "lib" / "work_awards.py").read_text()
    assert (src.index("survivors=work_survivors(c)") < src.index("list_legs.resolve_curations(c,survivors,move)")
            < src.index("c.artifact('work_links',"))
    cfg = json.loads((ROOT / "config.prod.json").read_text())
    assert cfg["extra_inputs"]["link_curations"] == "openalex.works.work_field_curations"   # End 2 End's work-field mirror (#2652)


# ---------- behaviour: the generated SQL on DuckDB ----------
AWARDS = range(100, 111)                                            # ACTIVE, with a document
REGISTRY = [(200, 101, "ACTIVE"), (300, 300, "GONE"), (400, 400, "ACTIVE")]   # 200 redirects to 101; 300 retired; 400: no document
MERGED = [(30, 3), (31, 13)]                                        # merged_work_ids_map: loser -> live winner; works 1..20 are served
COMPUTED = [(2, 101), (7, 101), (10, 109), (4, 102), (14, 101)]     # links the legs produce
PINNED_ADD, PINNED_SUPPRESS = [(11, 110)], [(10, 109)]
USER = "uid-7f3a-never-in-scratch"                                  # the mirror's user_id on every row: must reach no scratch table
CURATIONS = [   # curation_id, work, award (the mirror's value), action, day created[, property]; ids in each form the mirror may carry
    ("c01", "https://openalex.org/W1", "https://openalex.org/G100", "add", 1),    # no computed link
    ("c02", "W2", "G101", "remove", 1),                                           # a computed link
    ("c03", "5", "104", "remove", 1), ("c04", "W5", "G104", "add", 2),             # remove, then add
    ("c05", "W6", "G105", "add", 1), ("c06", "W6", "G105", "remove", 2),           # add, then remove
    ("c07", "W30", "G106", "add", 1),                                             # a merged-away work
    ("c08", "W7", "G200", "remove", 1),                                           # a redirected award
    ("c09", "W99", "G107", "add", 1),                                             # a deleted work
    ("c10", "W8", "G300", "add", 1),                                              # a retired award
    ("c11", "W9", "G108", "remove", 1),                                           # a pair nothing serves
    ("c12", "W10", "G109", "add", 1),                                             # a pair a pinned SUPPRESS list names
    ("c13", "W11", "G110", "remove", 1),                                          # a pair a pinned ADD list adds
    ("c14", "W12", "G400", "add", 1),                                             # an ACTIVE id without a document
    ("c15", "W4", "G102", "add", 1),                                              # a pair the legs serve anyway
    ("c16", "W13", "G103", "remove", 1), ("c17", "W31", "G103", "add", 5),         # on the survivor vs later, carried by a merge
    ("c18", "W14", "G101", "remove", 1), ("c19", "W14", "G200", "add", 5),         # on the award vs later, carried by a redirect
]
# The statements Night.run copies from work_awards.run, verbatim (work_links without its GtR leg); drift-guarded below. The
# merged-work move (and the parts roll-up) between them is work_awards.move_links itself.
WORK_LINKS = ("SELECT work_id,stable_id,source='{list_legs.NUMBER_LEG}' from_list,source,award_key evidence FROM {r}work_matches WHERE stable_id IS NOT NULL",
              "UNION ALL {list_legs.links_sql(c)}")
WORK_AWARDS_LISTED = """WITH links AS (SELECT DISTINCT work_id,stable_id FROM {r}work_links_moved)
      SELECT l.work_id,named_struct('id',concat('https://openalex.org/G',a.id),'display_name',a.display_name,
        'funder_award_id',a.funder_award_id,'funder_id',a.funder.id,'funder_display_name',a.funder.display_name) award,:rid release_id
      FROM links l JOIN {r}awards_candidate a ON a.id=l.stable_id"""


def test_the_statements_night_copies_still_match_work_awards_run():
    squash = lambda s: "".join(s.split())
    src = squash((ROOT / "lib" / "work_awards.py").read_text())
    for part in (*WORK_LINKS, WORK_AWARDS_LISTED):
        assert squash(part) in src, part
    assert squash("part=move_links(c,survivors,move)") in src


class Night:
    """The runtime's c on DuckDB (artifact, sql, zero, count run the Spark SQL through sqlglot). run() is work_awards.run's link
    steps: resolve_adds, work_survivors, resolve_curations, work_links (the legs = COMPUTED), the merged-work move (move_links),
    the dedupe, apply."""
    r = ""

    def __init__(self, curations=CURATIONS, configured=True, pinned_suppress=PINNED_SUPPRESS):
        self.duckdb = duckdb = pytest.importorskip("duckdb")
        self.sqlglot = pytest.importorskip("sqlglot")
        self.con = con = duckdb.connect()
        self.executed = []                                          # every statement the code under test ran (Spark SQL)
        self.config = dict(ON) if configured else {}
        self.counts, self.checks = {}, {}
        self.list_specs = {s["name"]: s for s in list_legs.specs({"list_legs": {"add": [KAKEN], "suppress": [CLEAN]}})}
        con.execute("CREATE TABLE works_v AS SELECT range id FROM range(1, 21)")
        con.execute("CREATE TABLE merged_work_ids_map_v (id BIGINT, merge_into_id BIGINT)")   # Jason's one map (#2006), as read
        con.executemany("INSERT INTO merged_work_ids_map_v VALUES (?, ?)", MERGED)
        con.execute("CREATE TABLE resolve_candidate (owner_id BIGINT, stable_id BIGINT, status VARCHAR)")
        con.executemany("INSERT INTO resolve_candidate VALUES (?, ?, ?)", [(a, a, "ACTIVE") for a in AWARDS] + REGISTRY)
        con.execute("CREATE TABLE awards_candidate (id BIGINT, display_name VARCHAR, funder_award_id VARCHAR, "
                    "funder STRUCT(id VARCHAR, display_name VARCHAR))")
        con.executemany("INSERT INTO awards_candidate VALUES (?, ?, ?, {'id': 'https://openalex.org/F1', 'display_name': 'F'})",
                        [(a, f"Grant {a}", f"N{a}") for a in AWARDS])
        # the funder registry (oxjob #2652 funder curations): F1 live, F2 merged into F1, F3 live
        con.execute("CREATE TABLE live_funders_v (funder_id BIGINT, merge_into_id BIGINT)")
        con.executemany("INSERT INTO live_funders_v VALUES (?, ?)", [(1, None), (2, 1), (3, None)])
        con.execute("CREATE TABLE work_matches (work_id BIGINT, stable_id BIGINT, priority INT, source VARCHAR, source_funder_id BIGINT, "
                    "award_key VARCHAR)")
        con.executemany("INSERT INTO work_matches VALUES (?, ?, 1, 'crossref_work_funders', NULL, NULL)", COMPUTED)
        # the columns read from the mirror (openalex.works.work_field_curations): curation_id, work_id, property, action, value, created
        con.execute("CREATE TABLE link_curations_v (curation_id VARCHAR, work_id VARCHAR, property VARCHAR, action VARCHAR, value VARCHAR, "
                    "user_id VARCHAR, created TIMESTAMP)")
        con.executemany("INSERT INTO link_curations_v VALUES (?, ?, ?, ?, ?, ?, ?)",
                        [(i, w, (rest or ["awards"])[0], x, a, USER, datetime(2026, 11, d)) for i, w, a, x, d, *rest in curations])
        for view, bucket in (("list_add_award_v", "add_award"), (list_legs.NUMBER_LEG + "_v", "add_number"), ("list_suppress_v", "suppress")):
            con.execute(f"CREATE TABLE {view} AS {self.duck(list_legs.EMPTY[bucket])}")
        con.executemany("INSERT INTO list_add_award_v VALUES ('kaken_direct_v1', 0, 'KAKEN', ?, ?)", PINNED_ADD)
        con.executemany("INSERT INTO list_suppress_v VALUES ('cleanup_v1', 1, 'cleanup_v1', ?, ?, 'not this grant')", pinned_suppress)

    def duck(self, sql):
        return self.sqlglot.transpile(sql.replace(":rid", "'run'"), read="spark", write="duckdb")[0]

    def artifact(self, name, query, params=None):
        self.executed.append(query)
        self.con.execute(f"CREATE OR REPLACE TABLE {name} AS {self.duck(query)}")
        return name

    def sql(self, statement, params=None):
        self.executed.append(statement)
        try:
            cur = self.con.execute(self.duck(statement))
        except self.duckdb.CatalogException as exc:             # Spark's name for it (list_legs.previous catches it)
            raise RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] " + str(exc)) from exc
        cols = [d[0] for d in cur.description]
        return Rows([types.SimpleNamespace(**dict(zip(cols, row))) for row in cur.fetchall()])

    def zero(self, name, query):
        rows = self.sql(f"SELECT * FROM ({query}) check_rows LIMIT 20").collect()
        self.checks[name] = not rows
        if rows:
            raise RuntimeError(name + ": " + repr(rows))

    def count(self, name, relation):
        self.counts[name] = int(self.sql(f"SELECT count(*) n FROM {relation}").collect()[0].n)
        return self.counts[name]

    def require(self, condition, name):
        if not condition:
            raise RuntimeError(name)

    def has_extra(self, name):
        return name in self.config.get("extra_inputs", {})

    def run(self, move=True):
        """Returns (served (work, award) pairs, {source: audit row})."""
        list_legs.resolve_adds(self)
        survivors = work_awards.work_survivors(self)
        list_legs.resolve_curations(self, survivors, move)
        fill = {"{r}": "", "{list_legs.NUMBER_LEG}": list_legs.NUMBER_LEG, "{list_legs.links_sql(c)}": list_legs.links_sql(self)}

        def copied(name, sql):
            for k, v in fill.items():
                sql = sql.replace(k, v)
            self.artifact(name, sql)
        copied("work_links", " ".join(WORK_LINKS))
        work_awards.move_links(self, survivors, move)                  # work_links_moved: the night's own statement
        copied("work_awards_listed", WORK_AWARDS_LISTED)
        list_legs.apply(self, survivors, move, "work_awards_listed")
        pairs = [(w, int(a.rsplit("G", 1)[1])) for w, a in self.con.execute("SELECT work_id, award.id FROM work_awards_candidate").fetchall()]
        assert len(pairs) == len(set(pairs)) and all(w is not None for w, _ in pairs)    # each pair served once, never on a NULL work
        served = set(pairs)
        rows = self.sql("SELECT * FROM list_audit").collect()
        # one audit row per curation row and per list row; a person's funder remove has one per grant it takes off (oxjob #2652)
        assert len(rows) == len({(r.source, r.award_stable_id if r.reason == 'funder_removed' else None) for r in rows})
        return served, {r.source: r for r in rows}


@pytest.fixture(scope="module")
def night():
    n = Night()
    served, audit = n.run()
    return n, served, audit


def statuses(audit, *sources):
    return [audit[s].status for s in sources]


def test_an_add_is_served_with_or_without_a_computed_link(night):
    _, served, audit = night
    assert statuses(audit, "c01", "c15") == ["ADDED", "ALREADY_LINKED"] and {(1, 100), (4, 102)} <= served
    a = audit["c01"]
    assert (a.action, a.list_name, a.list_version, a.work_id, a.award_stable_id) == ("ADD", "curations", None, 1, 100)


def test_a_remove_takes_out_a_computed_link_and_its_audit_row_keeps_the_award(night):
    _, served, audit = night
    a = audit["c02"]
    assert (a.action, a.status, a.served_work_id, a.award_stable_id) == ("SUPPRESS", "REMOVED", 2, 101) and (2, 101) not in served
    assert a.award == {"id": "https://openalex.org/G101", "display_name": "Grant 101", "funder_award_id": "N101",
                       "funder_id": "https://openalex.org/F1", "funder_display_name": "F"}   # what CreateWorksEnriched reads for .funders


def test_the_latest_row_on_a_pair_decides(night):
    _, served, audit = night
    assert statuses(audit, "c03", "c04") == ["SUPERSEDED", "ADDED"] and (5, 104) in served
    assert statuses(audit, "c05", "c06") == ["SUPERSEDED", "NOT_SERVED"] and (6, 105) not in served


def test_merged_works_and_redirected_awards_are_followed(night):
    _, served, audit = night
    a = audit["c07"]
    assert (a.status, a.work_id, a.served_work_id) == ("ADDED", 30, 3) and (3, 106) in served and (30, 106) not in served
    a = audit["c08"]
    assert (a.status, a.award_stable_id) == ("REMOVED", 101) and (7, 101) not in served


def test_a_row_on_the_pair_itself_outranks_a_later_one_carried_over_by_a_merge_or_redirect(night):   # as #2008
    _, served, audit = night
    assert statuses(audit, "c16", "c17") == ["NOT_SERVED", "SUPERSEDED"] and (13, 103) not in served
    assert statuses(audit, "c18", "c19") == ["REMOVED", "SUPERSEDED"] and (14, 101) not in served


def test_rows_that_cannot_apply_are_reported_never_fatal(night):
    _, served, audit = night
    assert statuses(audit, "c09", "c10", "c11", "c14") == ["NO_WORK", "UNRESOLVED", "NOT_SERVED", "NO_DOCUMENT"]
    assert not {(99, 107), (8, 300), (9, 108), (12, 400)} & served


def test_between_a_person_and_a_pinned_list_the_remove_wins(night):
    _, served, audit = night
    without = Night(configured=False).run()[1]
    assert audit["c12"].status == "OUTRANKED" and (10, 109) not in served
    assert audit["cleanup_v1"].status == without["cleanup_v1"].status == "REMOVED"          # the pinned list as without the curation
    assert audit["cleanup_v1"].award == without["cleanup_v1"].award
    assert statuses(audit, "c13", "KAKEN") == ["REMOVED", "OUTRANKED"] and (11, 110) not in served


def test_the_arithmetic_holds_and_curated_pairs_are_declared_changes(night):
    n, served, audit = night
    assert len(audit) == len(CURATIONS) + 2 and all(n.checks.values())
    assert n.counts["work_awards_after_suppress"] == n.counts["work_awards_before_suppress"] - n.counts["list_suppressed_pairs"] == len(served)
    assert (n.counts["list_suppressed_pairs"], n.counts["list_added_pairs"]) == (5, 3)       # 4 curated removes + the pinned one; 3 curated adds
    assert (n.counts["link_curations_rows"], n.counts["list_curations_added"], n.counts["list_curations_removed"]) == (len(CURATIONS), 3, 4)
    assert served == {(1, 100), (3, 106), (4, 102), (5, 104)}


def test_a_winning_remove_without_a_curation_id_still_outranks_a_pinned_add():
    served, audit = Night([(None, "W11", "G110", "remove", 1)]).run()             # was: KAKEN read DROPPED and LIST_ADD_DROPPED stopped
    assert statuses(audit, None, "KAKEN") == ["REMOVED", "OUTRANKED"] and (11, 110) not in served


def test_an_unreadable_work_id_reads_no_work_for_either_action_and_blocks_nothing():
    n = Night([("u1", "w2", "G101", "remove", 1), ("u2", "https://openalex.org/works/W2", "G101", "remove", 2),
               ("u3", None, "G101", "add", 3), ("u4", "", "G101", "add", 1)])     # all on (NULL, 101) after the cast, ANSI off
    served, audit = n.run()
    assert statuses(audit, "u1", "u2", "u3", "u4") == ["NO_WORK"] * 4             # never NOT_SERVED (a remove) and never SUPERSEDED
    assert (2, 101) in served and n.counts["list_suppressed_pairs"] == 1           # only the pinned list's pair is removed


def test_two_rows_on_one_pair_made_at_the_same_time_the_higher_curation_id_decides():
    served, audit = Night([("d1", "W2", "G101", "remove", 3), ("d2", "W2", "G101", "add", 3),
                           ("e2", "W7", "G101", "remove", 3), ("e1", "W7", "G101", "add", 3)]).run()   # (2, 101), (7, 101) computed
    assert statuses(audit, "d1", "d2") == ["SUPERSEDED", "ALREADY_LINKED"] and (2, 101) in served
    assert statuses(audit, "e1", "e2") == ["SUPERSEDED", "REMOVED"] and (7, 101) not in served


def funder_rows(n):
    return n.con.execute("SELECT curation_id, served_work_id, funder_stable_id, action, not_applied FROM funder_curations_keyed "
                         "ORDER BY curation_id").fetchall()


def test_a_person_removes_a_funder_and_with_it_the_funders_grants_on_that_paper():
    """oxjob #2652: a funder remove takes the funder off the paper and that funder's grants with it. Every grant here is F1's."""
    n = Night([("f1", "W2", "F1", "remove", 1, "funders"),                       # (2, 101) computed: taken off
               ("f2", "W4", "https://openalex.org/F2", "remove", 1, "funders")])  # F2 was merged into F1: (4, 102) taken off
    served, audit = n.run()
    assert (2, 101) not in served and (4, 102) not in served and (7, 101) in served
    rows = n.con.execute("SELECT source, served_work_id, award_stable_id, status, reason, detail FROM list_audit "
                         "WHERE reason = 'funder_removed' ORDER BY 1").fetchall()
    # detail 'funder': the funder curation's rows, so a receipt never reads one as a grant curation's
    assert rows == [("f1", 2, 101, "REMOVED", "funder_removed", "funder"), ("f2", 4, 102, "REMOVED", "funder_removed", "funder")]
    assert funder_rows(n) == [("f1", 2, 1, "REMOVE", None), ("f2", 4, 1, "REMOVE", None)]
    assert n.counts["list_suppressed_pairs"] == 3                   # the two pairs and the pinned cleanup list's (10, 109)


def test_between_a_grant_row_and_a_funder_row_on_one_pair_the_newer_decides():
    n = Night([("f1", "W7", "F1", "remove", 1, "funders"), ("g1", "W7", "G101", "add", 2),     # the newer grant add keeps (7, 101)
               ("g2", "W5", "G104", "add", 1), ("f2", "W5", "F1", "remove", 2, "funders")])   # the newer funder remove takes it
    served, audit = n.run()
    assert (7, 101) in served and audit["g1"].status == "ALREADY_LINKED"
    assert (5, 104) not in served and audit["g2"].status == "OUTRANKED"


def test_a_newer_grant_remove_does_not_bring_back_a_removed_funder():
    n = Night([("f1", "W2", "F1", "remove", 1, "funders"), ("g1", "W2", "G101", "remove", 2)])
    served, audit = n.run()
    reasons = n.con.execute("SELECT reason FROM list_suppress_keyed WHERE served_work_id = 2 AND award_id = 101").fetchall()
    assert (2, 101) not in served and ("funder_removed",) in reasons     # funding_links reads it 'removed', so F1 leaves W2


def test_a_funder_add_or_a_row_that_cant_apply_changes_no_grant():
    n = Night([("f1", "W3", "F3", "add", 1, "funders"),                        # applied: funding_links.py writes it, not work_awards
               ("f2", "W1", "F4320306076", "add", 1, "funders"),               # a funder the registry doesn't hold
               ("f3", "W2", "G101", "remove", 1, "funders"),                   # a grant id as a funders value: not a funder
               ("f4", "W99", "F1", "add", 1, "funders"),                       # a work that isn't served
               ("f5", "W2", "F1", "add", 1, "funders"), ("f6", "W2", "F1", "remove", 2, "funders")])   # the later remove decides
    served, audit = n.run()
    assert funder_rows(n) == [("f1", 3, 3, "ADD", None), ("f2", 1, 4320306076, "ADD", "UNRESOLVED"), ("f3", 2, None, "REMOVE", "UNRESOLVED"),
                              ("f4", 99, 1, "ADD", "NO_WORK"), ("f5", 2, 1, "ADD", "SUPERSEDED"), ("f6", 2, 1, "REMOVE", None)]
    assert not {"f1", "f2", "f3", "f4", "f5"} & set(audit)       # their own rows: funding_links.audit_funder_curations
    assert (2, 101) not in served and n.counts["funder_curations_rows"] == 6


def test_the_mirror_user_id_reaches_no_scratch_table(night):
    n, _, _ = night
    reads = [s for s in n.executed if "link_curations_v" in s]                    # the input is read by name, never with SELECT *
    named = "SELECT curation_id,work_id,property,action,value,created FROM link_curations_v"
    assert reads and all(s.count("link_curations_v") == s.count(named) for s in reads)
    tables = [t for (t,) in n.con.execute("SELECT table_name FROM information_schema.tables").fetchall() if t != "link_curations_v"]
    assert "curations_keyed" in tables and "list_audit" in tables
    for table in tables:
        assert "user_id" not in [r[0] for r in n.con.execute(f"DESCRIBE {table}").fetchall()], table
        assert USER not in str(n.con.execute(f"SELECT * FROM {table}").fetchall()), table


def test_no_work_comes_before_outranked():
    served, audit = Night([("n1", "W99", "G107", "add", 1)], pinned_suppress=[(99, 107)]).run()   # work 99 is not served
    assert statuses(audit, "n1", "cleanup_v1") == ["NO_WORK", "NOT_SERVED"] and (99, 107) not in served


def test_without_the_input_nothing_is_read_and_the_lists_work_as_before():
    n = Night(configured=False)
    served, audit = n.run()
    assert n.counts["link_curations_rows"] == 0 and set(audit) == {"KAKEN", "cleanup_v1"}
    assert statuses(audit, "KAKEN", "cleanup_v1") == ["ADDED", "REMOVED"]
    assert served == {(2, 101), (4, 102), (7, 101), (11, 110), (14, 101)}


def test_a_row_outside_the_contract_is_not_read_and_an_unreadable_work_is_never_linked():
    n = Night([("x1", "W2", "G101", "Add", 1), ("x2", "W2", "G101", None, 1),            # (2, 101) is a computed link
               ("y1", "Wxyz", "G100", "add", 1), ("y2", None, "G103", "add", 1)])
    served, audit = n.run()                                                          # run() also asserts no NULL work_id is served
    assert n.counts["link_curations_rows"] == 2 and not {"x1", "x2"} & set(audit) and (2, 101) in served
    assert statuses(audit, "y1", "y2") == ["NO_WORK", "NO_WORK"] and not {(None, 100), (None, 103)} & served


def test_a_curation_on_a_pair_a_pinned_list_also_names_is_counted_once():
    n = Night([("z1", "W10", "G109", "remove", 1), ("z2", "W11", "G110", "add", 1)])  # pinned SUPPRESS (10, 109), pinned ADD (11, 110)
    served, audit = n.run()                                                          # apply() checked the arithmetic and the conflict
    assert statuses(audit, "z1", "cleanup_v1", "z2", "KAKEN") == ["REMOVED", "REMOVED", "ADDED", "ADDED"]
    assert (10, 109) not in served and (11, 110) in served and all(n.checks.values())
    assert (n.counts["list_suppressed_pairs"], n.counts["list_added_pairs"]) == (1, 1)


def test_the_survivor_is_the_maps_and_a_served_work_keeps_its_links():
    """oxjob #2652, 2 Dec: the survivor comes from merged_work_ids_map, the map End 2 End and the API's redirects use. A link
    moves only to a served survivor, and never off a work that is served itself (a loser that is live again)."""
    n = Night([("m1", "W5", "G100", "add", 1), ("m2", "W32", "G100", "add", 1), ("m3", "W33", "G100", "add", 1)])
    n.con.execute("INSERT INTO merged_work_ids_map_v VALUES (5, 6), (32, 40), (33, 2)")   # 5 is served; 40 is not; 2 is
    served, audit = n.run()
    assert (5, 100) in served and (6, 100) not in served and audit["m1"].served_work_id == 5
    assert (audit["m2"].status, audit["m2"].served_work_id) == ("NO_WORK", 32) and not {(32, 100), (40, 100)} & served
    assert audit["m3"].served_work_id == 2 and (2, 100) in served and (2, 101) in served      # the computed link stays too


def test_a_loser_with_two_winners_in_the_map_stops_the_night():
    n = Night([("c07", "W30", "G106", "add", 1)])
    n.con.execute("INSERT INTO merged_work_ids_map_v VALUES (30, 4)")
    with pytest.raises(RuntimeError, match="WORK_MERGE_MAP_ONE_WINNER"):
        n.run()


def test_a_row_on_a_merged_away_work_stays_there_when_moves_are_off():
    served, audit = Night([("c07", "W30", "G106", "add", 1)]).run(move=False)
    assert (audit["c07"].status, audit["c07"].served_work_id) == ("NO_WORK", 30) and (30, 106) not in served


def test_a_deleted_curation_stops_applying_the_next_night():
    n = Night()
    served, _ = n.run()
    assert (1, 100) in served and (2, 101) not in served         # c01 adds a pair nothing computes; c02 removes a computed link
    n.con.execute("DELETE FROM link_curations_v WHERE curation_id IN ('c01','c02')")   # undone, or the account deleted, in users-api
    served, audit = n.run()                                       # nothing is kept between nights: the computed state returns
    assert (1, 100) not in served and (2, 101) in served and not {"c01", "c02"} & set(audit)


def test_the_input_is_end_to_ends_work_field_mirror_as_it_is():
    """oxjob #2652: users-api's grant curations are a works list field, so End 2 End's Sync_Work_Field_Curations copies them into
    openalex.works.work_field_curations with every other work field: work_id a bare BIGINT, an updated_datetime column, rows of
    other properties. Only the awards add / remove rows are read; the rest change nothing."""
    n = Night([("tmp", "W1", "G100", "add", 1)])                                    # the harness's own table, replaced
    n.con.execute("DROP TABLE link_curations_v")
    n.con.execute("CREATE TABLE link_curations_v (curation_id VARCHAR, work_id BIGINT, property VARCHAR, action VARCHAR, "
                  "value VARCHAR, user_id VARCHAR, created TIMESTAMP, updated_datetime TIMESTAMP)")
    day = datetime(2026, 11, 30)
    n.con.executemany("INSERT INTO link_curations_v VALUES (?, ?, ?, ?, ?, ?, ?, ?)", [
        ("m1", 1, "awards", "add", "https://openalex.org/G100", USER, day, day),           # no computed link
        ("m2", 2, "awards", "remove", "https://openalex.org/G101", USER, day, day),        # a computed link
        ("m3", 2, "referenced_works", "add", "https://openalex.org/W5", USER, day, day),   # another list field
        ("m4", 2, "referenced_works", "remove", "https://openalex.org/W101", USER, day, day),
        ("m5", 4, "title", "replace", "A title", USER, day, day),
        ("m6", 4, "abstract", "remove", "null", USER, day, day)])
    served, audit = n.run()
    assert n.counts["link_curations_rows"] == 2 and not {"m3", "m4", "m5", "m6"} & set(audit)
    assert statuses(audit, "m1", "m2") == ["ADDED", "REMOVED"]
    assert (1, 100) in served and (2, 101) not in served and (4, 102) in served



def test_a_funder_remove_also_takes_grants_whose_funder_was_merged_into_it():
    """Nightly's award funders come from the reviewed basis and can trail live funder merges, so the grant's funder is projected
    one merge hop, as funding_links.py does. Here G102's funder is F2, merged into F1; a person removes F1 from paper 4."""
    n = Night([("f1", "W4", "F1", "remove", 1, "funders")])
    n.con.execute("UPDATE awards_candidate SET funder = {'id': 'https://openalex.org/F2', 'display_name': 'F'} WHERE id = 102")
    served, audit = n.run()
    rows = n.con.execute("SELECT status, reason, detail FROM list_audit WHERE source = 'f1' ORDER BY 1").fetchall()
    assert (4, 102) not in served and rows == [("REMOVED", "funder_removed", "funder")]


# ---------- parts on (award_relations.roll_up, oxjob #2326): the same real steps, with grant 105 a part of 109 ----------
PART, CENTRE = 105, 109        # 109 also has the computed link (10, 109) and the pinned SUPPRESS row (10, 109)


class PartsNight(Night):
    """Night with config parts on and relations_roll_up 105 -> 109, as award_relations.resolve leaves it: resolve_curations,
    move_links and apply run the statements the night runs with parts on."""
    def __init__(self, curations=CURATIONS, pinned_suppress=PINNED_SUPPRESS):
        super().__init__(curations, pinned_suppress=pinned_suppress or PINNED_SUPPRESS)
        if not pinned_suppress:                                        # no pinned SUPPRESS row at all
            self.con.execute("DELETE FROM list_suppress_v")
        self.config = dict(self.config, parts={"roll_up_sources": ["nih_exporter_components"]})
        self.relations_resolved = True
        self.con.execute(f"CREATE TABLE relations_roll_up AS SELECT {PART}::BIGINT child_id, {CENTRE}::BIGINT parent_id")


def test_parts_the_night_runs_the_roll_up_and_serves_no_link_on_a_part():
    n = PartsNight()
    served, audit = n.run()
    assert any("relations_roll_up" in s for s in n.executed) and all(n.checks.values())
    assert not {a for _, a in served} & {PART}
    assert statuses(audit, "c05", "c06", "c12", "cleanup_v1") == ["SUPERSEDED", "NOT_SERVED", "OUTRANKED", "REMOVED"]


@pytest.mark.parametrize("add_on,pinned_on", [(PART, CENTRE), (CENTRE, PART)], ids=["add on the part", "add on the centre"])
def test_parts_a_persons_add_against_a_pinned_suppress_across_part_and_centre_is_outranked(add_on, pinned_on):
    """Review F1 (a): both rows are on the served link (10, 109). Between a person and a pinned list the remove wins, as on one
    award: the add reads OUTRANKED, and the night does not stop on LIST_ADD_SUPPRESS_CONFLICT."""
    n = PartsNight([("p1", "W10", f"G{add_on}", "add", 1)], pinned_suppress=[(10, pinned_on)])
    served, audit = n.run()
    assert statuses(audit, "p1", "cleanup_v1") == ["OUTRANKED", "REMOVED"] and (10, CENTRE) not in served
    assert n.checks["LIST_ADD_SUPPRESS_CONFLICT"]
    assert n.con.execute("SELECT not_applied FROM curations_keyed WHERE curation_id = 'p1'").fetchall() == [("OUTRANKED",)]


def test_parts_the_latest_row_decides_across_part_and_centre():
    """Review F1 (b): rows on a part and on its centre are one pair, decided by the latest (no pinned list here)."""
    n = PartsNight([("p3", "W15", f"G{CENTRE}", "remove", 1), ("p4", "W15", f"G{PART}", "add", 5),     # the newer add wins
                    ("p5", "W10", f"G{PART}", "add", 1), ("p6", "W10", f"G{CENTRE}", "remove", 5)],    # the newer remove wins
                   pinned_suppress=[])
    served, audit = n.run()
    assert statuses(audit, "p3", "p4") == ["SUPERSEDED", "ADDED"] and (15, CENTRE) in served
    assert statuses(audit, "p5", "p6") == ["SUPERSEDED", "REMOVED"] and (10, CENTRE) not in served
    assert (audit["p4"].list_award, audit["p4"].award_stable_id) == (str(PART), CENTRE)     # named the part, served on the centre


def test_parts_a_suppress_rows_audit_names_the_award_the_list_or_person_named():
    """Review F4: the link a remove on a part takes off is the centre's (award_stable_id); list_award is the award named, as for
    an ADD row."""
    n = PartsNight([("p7", "W10", f"G{PART}", "remove", 1)], pinned_suppress=[(10, PART)])
    served, audit = n.run()
    assert (10, CENTRE) not in served
    for source in ("p7", "cleanup_v1"):
        a = audit[source]
        assert (a.action, a.status, a.list_award, a.award_stable_id) == ("SUPPRESS", "REMOVED", str(PART), CENTRE), source
        assert a.award["id"] == f"https://openalex.org/G{CENTRE}"
    assert n.counts["list_suppressed_pairs"] == 1


def test_parts_a_newer_grant_add_on_a_part_keeps_the_link_a_funder_remove_would_take():
    """A person's funder remove takes the funder's grants off the paper unless a newer grant add keeps one: an add on a part
    keeps the centre's link, where it is served; an older add on the part does not."""
    n = PartsNight([("f1", "W10", "F1", "remove", 1, "funders"), ("g1", "W10", f"G{PART}", "add", 2),
                    ("f2", "W2", "F1", "remove", 2, "funders")], pinned_suppress=[])
    n.con.execute(f"INSERT INTO relations_roll_up VALUES (100, 101)")                        # 100 a part of 101: (2, 101) computed
    n.con.execute("INSERT INTO link_curations_v VALUES ('g2', 'W2', 'awards', 'add', 'G100', 'u', '2026-11-01')")
    served, audit = n.run()
    assert (10, CENTRE) in served and audit["g1"].status == "ALREADY_LINKED"
    assert (2, 101) not in served and audit["g2"].status == "OUTRANKED"
