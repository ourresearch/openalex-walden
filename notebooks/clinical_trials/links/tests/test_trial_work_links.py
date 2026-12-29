"""Contract v3's link rules (oxjob #3259), run in DuckDB on the same SQL the notebooks run: what links each kind of
pair gets, which are served, and what the trial side counts."""
import json
import re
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
M6, R7 = "M6_printed_in_fulltext", "R7_cites_registry_copy"
CITES = "citation/work"
FT = "in the full text only"

# (what, rule, rule_type, names the number (FT: only in its full text or through a cited registry copy), registry BACKGROUND, the model's answer, p(results), links served)
CASES = [
    ("trial-typed paper, reports it", R6, "model", True, False, "results", .5, {"results/work", CITES}),
    ("trial-typed paper, not read yet", R6, "model", True, False, None, None, set()),
    ("trial-typed paper, under the minimum", R6, "model", True, False, "results", .49, {CITES}),
    ("trial-typed paper, another trial's", R6, "model", True, False, "unrelated", .1, {CITES}),
    ("trial-typed paper of baseline data only", R6, "model", True, False, "baseline_only", .1, {CITES}),
    ("trial-typed design paper", R6, "model", True, False, "protocol", .1, {CITES}),
    ("names one trial, reports it", M1, "model", True, False, "results", .5, {"results/work", CITES}),
    ("names one trial, under the minimum", M1, "model", True, False, "results", .49, {CITES}),
    ("names one trial, baseline data only", M1, "model", True, False, "baseline_only", .3, {CITES}),
    ("names one trial, its design paper", M1, "model", True, False, "protocol", .1, {CITES}),
    ("names several, reports this one", M2, "model", True, False, "results", .6, {"results/work", CITES}),
    ("names several, under the cut", M2, "model", True, False, "results", .49, {CITES}),
    ("names one trial, not read yet", M1, "model", True, False, None, None, set()),
    ("prints the number in its full text, reports it", M6, "model", FT, False, "results", .8, {"results/work", CITES}),
    ("prints the number in its full text, under the cut", M6, "model", FT, False, "results", .79, {CITES}),
    ("prints the number in its full text, another trial's paper", M6, "model", FT, False, "other_reference", .1, {CITES}),
    ("prints the number in its full text, not read yet", M6, "model", FT, False, None, None, set()),
    ("not read yet, the registry cites it", M6, "model", FT, True, None, None, {"citation/trial"}),
    ("cites a registry copy of the trial", R7, "citation_only", FT, False, None, None, {CITES}),
    ("a review that prints the number in its full text", "R3_not_primary_type", "citation_only", FT, False, None, None, {CITES}),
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


def duck(sql):
    """Spark's exists(array, lambda) and RLIKE in DuckDB's words; the rest of the rules' SQL runs as it is."""
    sql = re.sub(r"exists\((\w+), x -> (x IN \([^)]*\))\)", r"(len(list_filter(\1, lambda x: \2)) > 0)", sql)
    return re.sub(r"(\w+) RLIKE ('(?:[^']|'')*')", r"regexp_matches(\1, \2)", sql)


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
        c.execute("INSERT INTO typed VALUES ('nct', 'NCT1', ?, ?, ?, ['x'], ?, ?, ?)",
                  [i, rule, kind, named is True, named == FT, background])
        if relation:
            c.execute(f"INSERT INTO verdicts VALUES ('nct', 'NCT1', ?, ?, MAP {{'results': {p}}}, ?, '2026-12-11')",
                      [i, relation, Q])
            # an earlier answer to the same question doesn't count
            c.execute("INSERT INTO verdicts VALUES ('nct', 'NCT1', ?, 'cannot_tell', MAP {'results': 0.0}, ?, '2026-12-10')",
                      [i, Q])
        # another question's answer, given later, never counts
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


def test_every_served_pathway_is_one_the_links_emit(con):
    got = con.execute("SELECT DISTINCT concat(link_type, '|', held_by, '|', decided_by) FROM links WHERE served").fetchall()
    assert {r[0] for r in got} == set(SERVED)


def test_a_protocol_paper_keeps_an_unserved_row(con):
    got = con.execute("SELECT work_id, served FROM links WHERE link_type = 'protocol' ORDER BY 1").fetchall()
    assert got == [(i, False) for i, c in enumerate(CASES) if c[1] in (R1, R2, M5) or c[5] == "protocol" and c[2] == "model"]


# (what, work, trial numbers it names, title, MEDLINE types, published, the model's answer)
PROTOCOLS = [
    ("MEDLINE protocol", 1, ["NCT1"], "A trial of X", ["Clinical Trial Protocol"], "2021-01-01", "protocol"),
    ("protocol title", 2, ["NCT2"], "X in Y: study protocol", ["Journal Article"], "2021-01-01", "protocol"),
    ("protocol title before the start", 3, ["NCT1"], "Rationale and design of the X trial", ["Journal Article"], "2020-06-01", "protocol"),
    ("protocol title with a trial type", 4, ["NCT2"], "Design and methods of X", ["Randomized Controlled Trial"], "2021-01-01", "protocol"),
    ("protocol naming two trials", 5, ["NCT1", "NCT2"], "Study protocol for X and Y", ["Clinical Trial Protocol"], "2021-01-01", "protocol"),
]


def test_dropping_the_protocol_type_loses_no_trial_of_any_paper(con):
    """From the pairs themselves: each (trial, paper) whose protocol link was served before v3 keeps a citation to the
    same trial. The old pathways are config.json's of 11 Dec 2026."""
    old = SERVED + [f"protocol|work|rule:{R1}", f"protocol|work|model:{Q}:{R2}", f"protocol|work|model:{Q}:{M5}"]
    con.execute("CREATE TABLE features (registry VARCHAR, registration_number VARCHAR, work_id BIGINT, ways VARCHAR[], named_any "
                "BOOLEAN, named BOOLEAN, named_fulltext BOOLEAN, listed_any BOOLEAN, listed_result BOOLEAN, listed_protocol BOOLEAN, "
                "listed_background BOOLEAN, n_named INT, work_type VARCHAR, study_designs VARCHAR[], pub_types VARCHAR[], title VARCHAR, "
                "publication_date DATE, start_date DATE)")
    con.execute("CREATE TABLE answers AS SELECT * FROM verdicts LIMIT 0")
    for _, work, numbers, title, types, published, answer in PROTOCOLS:
        for n in numbers:
            con.execute("INSERT INTO features VALUES ('nct', ?, ?, ['mention_abstract'], TRUE, TRUE, FALSE, FALSE, FALSE, FALSE, "
                        "FALSE, ?, 'article', [], ?, ?, ?, '2020-12-01')", [n, work, len(numbers), types, title, published])
            con.execute("INSERT INTO answers VALUES ('nct', ?, ?, ?, MAP {'results': 0.1}, ?, '2026-12-11')", [n, work, answer, Q])
    con.execute(f"CREATE TABLE ruled AS {duck(twl.rule_sql('features'))}")
    key = "registry, registration_number, work_id"
    before = con.execute(f"SELECT {key} FROM ({twl.links_sql('ruled', 'answers', old)}) WHERE served AND link_type = 'protocol'").fetchall()
    after = con.execute(f"SELECT {key} FROM ({twl.links_sql('ruled', 'answers', SERVED)}) WHERE served AND link_type = 'citation' "
                        "AND held_by = 'work'").fetchall()
    assert {r[2] for r in before} == {1, 2, 3, 4}   # the paper naming two trials was never served as a protocol
    assert set(before) <= set(after) and len(after) == 6


def test_the_trial_side_counts_results_and_citations(con):
    con.execute("CREATE TABLE lookup AS SELECT 'nct' AS registry, 'NCT1' AS number, 7::BIGINT AS trial_id")
    con.execute("CREATE TABLE years AS SELECT work_id, 2020 + (work_id % 2)::INT AS year FROM typed")
    sql = twl.trial_counts_sql("links", "lookup", "years")
    assert "protocol" not in sql
    # DuckDB has no struct(x AS y), so the last step (counts_by_year as a list of structs) runs in the dev build only
    ctes = sql[sql.index("WITH"):sql.index(",\ncby AS")]
    trial, results, referenced, cited_by = con.execute(ctes + " SELECT * FROM lists").fetchone()
    want = {k: {i for i, c in enumerate(CASES) if k in c[-1]} for k in ("results/work", "citation/trial", CITES)}
    assert (trial, set(results), set(referenced)) == (7, want["results/work"], want["citation/trial"])
    assert cited_by == len(want["results/work"] | want[CITES])
    years = con.execute(ctes + " SELECT year, cited_by_count, results_works_count FROM yr ORDER BY year").fetchall()
    assert years == [(2020 + y, len({i for i in want["results/work"] | want[CITES] if i % 2 == y}),
                      len({i for i in want["results/work"] if i % 2 == y})) for y in (0, 1)]


# (what, ways, registry-listed as a result, title, MEDLINE types, published, rule)
FULLTEXT = [
    ("a paper", ["mention_fulltext"], False, "X in Y", [], "2021-01-01", M6),
    ("a trial report that also cites a copy", ["cites_registry_copy", "mention_fulltext"], False, "X in Y", ["Randomized Controlled Trial"],
     "2021-01-01", M6),
    ("a protocol by title", ["mention_fulltext"], False, "X in Y: study protocol", [], "2021-01-01", M6),
    ("the registry cites it too", ["mention_fulltext", "ref_background"], False, "X in Y", [], "2021-01-01", M6),
    ("only its references cite a copy", ["cites_registry_copy"], False, "X in Y", [], "2021-01-01", R7),
    ("the registry lists it as a result", ["mention_fulltext", "ref_result"], True, "X in Y", [], "2021-01-01", M3),
    ("a review", ["mention_fulltext"], False, "X in Y", ["Review"], "2021-01-01", "R3_not_primary_type"),
    ("out before the trial started", ["mention_fulltext"], False, "X in Y", [], "2020-06-01", M6),
]


def test_every_paper_that_prints_a_number_is_settled_by_a_rule_or_read(con):
    con.execute("CREATE TABLE ft AS SELECT * FROM (VALUES " + ", ".join(
        f"({i}, {ways}, TRUE, FALSE, TRUE, {listed or 'ref_background' in ways}, {listed}, FALSE, {'ref_background' in ways}, 0, 'article', "
        f"[]::VARCHAR[], {types}::VARCHAR[], '{title}', DATE '{published}', DATE '2020-12-01')"
        for i, (_, ways, listed, title, types, published, _) in enumerate(FULLTEXT)) + ") t(work_id, ways, named_any, named, named_fulltext, "
        "listed_any, listed_result, listed_protocol, listed_background, n_named, work_type, study_designs, pub_types, title, publication_date, start_date)")
    got = con.execute(f"SELECT work_id, rule_id FROM ({duck(twl.rule_sql('ft'))}) ORDER BY 1").fetchall()
    assert got == [(i, c[-1]) for i, c in enumerate(FULLTEXT)]


def test_the_card_carries_the_text_around_the_number():
    card = {"trial": {"registration_number": "NCT1"}, "work": {"title": "X"}, "rule_id": M6, "n_named": None, "n_printed": 3,
            "excerpts": ["... registered as NCT1 ..."]}
    st = twl.state(card)
    assert st["where_the_paper_prints_this_trials_number"] == card["excerpts"]
    assert st["trial_numbers_the_paper_prints_in_its_full_text"] == 3 and "registry_numbers_the_work_names" not in st
    st = twl.state({**card, "rule_id": M1, "n_named": 1, "n_printed": None, "excerpts": None})
    assert st["registry_numbers_the_work_names"] == 1 and not [k for k in st if "print" in k]


def test_a_work_lists_each_trial_once(con):
    """Trial 7 has two numbers, trial 8 one; NCT9 and NCT10 resolve to no trial."""
    con.execute("CREATE TABLE lk AS SELECT * FROM (VALUES ('nct', 'NCT7', 7), ('isrctn', 'ISRCTN7', 7), ('nct', 'NCT8', 8)) t(registry, number, trial_id)")
    con.execute("CREATE TABLE l2 AS SELECT * FROM (VALUES "
                "(1, 'nct', 'NCT7', 'citation', 'work', TRUE), (1, 'nct', 'NCT7', 'results', 'work', TRUE), "    # both links: one entry
                "(1, 'isrctn', 'ISRCTN7', 'citation', 'work', TRUE), (1, 'nct', 'NCT8', 'citation', 'work', TRUE), "
                "(1, 'nct', 'NCT9', 'citation', 'work', TRUE), (1, 'nct', 'NCT9', 'results', 'work', TRUE), "
                "(1, 'nct', 'NCT10', 'citation', 'work', TRUE), (1, 'nct', 'NCT8', 'results', 'work', FALSE), "  # not served: stays false
                "(2, 'nct', 'NCT8', 'results', 'work', TRUE), "                                                  # only the registry lists it
                "(3, 'nct', 'NCT8', 'citation', 'trial', TRUE), (4, 'nct', 'NCT8', 'citation', 'work', FALSE)) "
                "t(work_id, registry, registration_number, link_type, held_by, served)")
    sql = twl.work_field_sql("l2", "lk")
    # DuckDB has no struct(x AS y), so the ordered list of structs is built in the dev run only
    ctes = sql[sql.index("WITH"):sql.index(",\nw AS")].replace("array(registration_number)", "[registration_number]")
    got = con.execute(ctes + " SELECT work_id, trial_id, numbers, reports_results FROM e ORDER BY 1, 2 NULLS LAST, 3").fetchall()
    assert got == [(1, 7, ["ISRCTN7", "NCT7"], True), (1, 8, ["NCT8"], False), (1, None, ["NCT10"], False), (1, None, ["NCT9"], True),
                   (2, 8, ["NCT8"], True)]


def test_the_text_around_the_number(con):
    """Work 1 prints NCT7 four times (three are read, in order); work 2 only in the text of work 3, since merged into it."""
    far = "x" * 1500
    con.execute("CREATE TABLE full_texts AS SELECT * FROM (VALUES (1, ?), (3, ?)) t(work_id, fulltext)",
                ["NCT7 first" + far + "NCT7 second" + far + "NCT7 third" + far + "NCT7 fourth", "merged NCT7 here"])
    con.execute("CREATE TABLE cand AS SELECT work_id, 'fulltext' AS found_in, 'NCT7' AS token, unnest(list_filter(range(len(fulltext)), "
                "lambda i: substr(fulltext, (i + 1)::BIGINT, 4) = 'NCT7'))::INT AS char_offset FROM full_texts")
    con.execute("CREATE TABLE src AS SELECT DISTINCT 'nct' AS registry, 'NCT7' AS registration_number, work_id, 'fulltext' AS found_in, 'NCT7' AS raw FROM cand")
    sql = twl.excerpts_sql("(SELECT 'nct' AS registry, 'NCT7' AS registration_number, unnest([1, 2]) AS work_id)",
                           "(SELECT 3 AS loser_work_id, 2 AS survivor_work_id)", "src", "cand", "full_texts")
    sql = sql.replace("x -> x.t", "lambda x: x.t").replace("transform(", "list_transform(").replace("array_sort(", "list_sort(")
    sql = re.sub(r"struct\(k.nth AS nth,\s+(substring\(.*\)) AS t\)", r"{'nth': k.nth, 't': \1}", sql)
    got = dict(con.execute(f"SELECT work_id, excerpts FROM ({sql})").fetchall())
    assert got[2] == ["merged NCT7 here"]
    assert [re.search("NCT7 (first|second|third)", t).group(1) for t in got[1]] == ["first", "second", "third"]
    assert [len(t) for t in got[1]] == [1004, 2004, 2004] and got[1][1].index("NCT7") == 1000
