"""Contract v3's link rules (oxjob #3259), run in DuckDB on the same SQL the notebooks run: what links each kind of
pair gets, which are served, and what the trial side counts."""
import json
import sys
from pathlib import Path

import duckdb
import pytest

LINKS = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(LINKS / "lib"))
import trial_work_links as twl  # noqa: E402

SERVED = json.loads((LINKS / "config.json").read_text())["served"]
Q = twl.QUESTION_VERSION
R6, M1, M2, M3 = "R6_trial_report_type", "M1_names_one_trial", "M2_names_several_trials", "M3_listed_result"
R1, R2, M5 = "R1_pubtype_protocol", "R2_title_protocol", "M5_protocol_title_trial_type"
CITES = "citation/work"

# (what, rule, rule_type, names the number, registry BACKGROUND, the model's answer, p(results), links served)
CASES = [
    ("trial-typed paper, the model agrees", R6, "results", True, False, "results", .9, {"results/work", CITES}),
    ("trial-typed paper the model has not read", R6, "results", True, False, None, None, {CITES}),
    ("trial-typed paper, trial facts missing", R6, "results", True, False, "unrelated", .1, {"results/work", CITES}),
    ("trial-typed paper of baseline data only", R6, "results", True, False, "baseline_only", .1, {CITES}),
    ("trial-typed design paper", R6, "results", True, False, "protocol", .1, {CITES}),
    ("names one trial, reports it", M1, "model", True, False, "results", .5, {"results/work", CITES}),
    ("names one trial, baseline data only", M1, "model", True, False, "baseline_only", .3, {CITES}),
    ("names one trial, its design paper", M1, "model", True, False, "protocol", .1, {CITES}),
    ("names several, reports this one", M2, "model", True, False, "results", .6, {"results/work", CITES}),
    ("registry-listed only, reports it", M3, "model", False, False, "results", .5, {"results/work"}),
    ("registry-listed only, under the cut", M3, "model", False, False, "results", .49, set()),
    ("registry-listed only, baseline data only", M3, "model", False, False, "baseline_only", .1, set()),
    ("registry-listed only, its protocol", M3, "model", False, False, "protocol", .1, set()),
    ("MEDLINE protocol", R1, "protocol", True, False, None, None, {CITES}),
    ("protocol by title", R2, "model", True, False, "protocol", .1, {CITES}),
    ("protocol title with a trial type", M5, "model", True, False, "protocol", .1, {CITES}),
    ("protocol the registry also cites", R1, "protocol", True, True, None, None, {CITES, "citation/trial"}),
    ("cited by the registry, names no number", "B1_listed_background", "citation_only", False, True, None, None,
     {"citation/trial"}),
    ("named before the trial was registered", "G1_named_before_registration", "dropped", False, False, None, None, set()),
]


@pytest.fixture(scope="module")
def con():
    c = duckdb.connect()
    c.execute("CREATE MACRO collect_set(x) AS array_agg(DISTINCT x) FILTER (x IS NOT NULL)")
    c.execute("CREATE MACRO collect_list(x) AS array_agg(x)")
    c.execute("CREATE MACRO size(x) AS coalesce(len(x), 0)::INT")
    c.execute("CREATE TABLE typed (registry VARCHAR, registration_number VARCHAR, work_id BIGINT, rule_id VARCHAR, "
              "rule_type VARCHAR, ways VARCHAR[], named BOOLEAN, named_fulltext BOOLEAN, listed_background BOOLEAN)")
    c.execute("CREATE TABLE verdicts (registry VARCHAR, registration_number VARCHAR, work_id BIGINT, relation VARCHAR, "
              "probabilities MAP(VARCHAR, DOUBLE), question_version VARCHAR, decided_at TIMESTAMP)")
    for i, (_, rule, kind, named, background, relation, p, _) in enumerate(CASES):
        c.execute("INSERT INTO typed VALUES ('nct', 'NCT1', ?, ?, ?, ['x'], ?, FALSE, ?)", [i, rule, kind, named, background])
        if relation:
            c.execute(f"INSERT INTO verdicts VALUES ('nct', 'NCT1', ?, ?, MAP {{'results': {p}}}, ?, '2026-12-11')",
                      [i, relation, Q])
        # an older question's answer, given later, never counts
        c.execute("INSERT INTO verdicts VALUES ('nct', 'NCT1', ?, 'results', MAP {'results': 1.0}, 'older', '2026-12-12')", [i])
    c.execute(f"CREATE TABLE links AS {twl.links_sql('typed', 'verdicts', SERVED)}")
    return c


@pytest.mark.parametrize("i", range(len(CASES)), ids=[c[0] for c in CASES])
def test_links_served(con, i):
    got = con.execute("SELECT link_type || '/' || held_by FROM links WHERE served AND work_id = ?", [i]).fetchall()
    assert sorted(r[0] for r in got) == sorted(CASES[i][-1])


def test_only_contract_v3_types_are_served(con):
    assert twl.LINK_TYPES == ("results", "citation")
    assert {p.split("|")[0] for p in SERVED} == set(twl.LINK_TYPES)
    assert {r[0] for r in con.execute("SELECT DISTINCT link_type FROM links WHERE served").fetchall()} == set(twl.LINK_TYPES)


def test_every_served_pathway_exists_and_reads_the_current_question():
    rules = {r for r, _, _ in twl.RULES}
    for path in SERVED:
        kind, held_by, decided_by = path.split("|")
        if kind == "citation":
            assert (held_by, decided_by) in {("work", "names_number"), ("trial", "listed_background")}
        else:
            assert Q in decided_by and any(r in decided_by for r in rules), path


def test_a_dropped_protocol_link_never_loses_the_paper(con):
    """Every pair whose protocol link was served before v3 (R1, R2, M5) keeps a citation."""
    lost = con.execute("""SELECT work_id FROM typed WHERE rule_id IN ('R1_pubtype_protocol', 'R2_title_protocol',
        'M5_protocol_title_trial_type') EXCEPT SELECT work_id FROM links WHERE served AND link_type = 'citation'
        AND held_by = 'work'""").fetchall()
    assert lost == []
    for rule, _, condition in twl.RULES:
        if rule in (R1, R2, M5):
            assert condition.startswith("named AND "), f"{rule} would reach papers that name no number"


def test_the_trial_side_counts_results_and_citations(con):
    con.execute("CREATE TABLE lookup AS SELECT 'nct' AS registry, 'NCT1' AS number, 7::BIGINT AS trial_id")
    con.execute("CREATE TABLE years AS SELECT work_id, 2020 + (work_id % 2)::INT AS year FROM typed")
    # the served lists only: Spark's array_sort(collect_list(struct(..))) ordering is checked in the dev build
    sql = twl.trial_counts_sql("links", "lookup", "years")
    assert "protocol" not in sql
    lists = sql[sql.index("WITH"):sql.index(",\nyr AS")].replace("array_sort", "list_sort") + " SELECT * FROM lists"
    trial, results, referenced, cited_by = con.execute(lists).fetchone()
    want = {k: [i for i, c in enumerate(CASES) if k in c[-1]] for k in ("results/work", "citation/trial", CITES)}
    assert (trial, results, referenced) == (7, want["results/work"], want["citation/trial"])
    assert cited_by == len(set(want["results/work"]) | set(want[CITES]))
