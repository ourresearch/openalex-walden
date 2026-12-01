"""Tests for the funder name matcher (utils/funder_matcher; oxjob #2373, round 6). Pure parts directly; the run loop against a
fake SQL environment that stores what the run writes, so restart, budget and hold behaviour are checked without Spark."""
import json
import os
import pathlib
import re
import sys

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")))
from utils.funder_matcher import decide as D  # noqa: E402
from utils.funder_matcher import keys as K  # noqa: E402
from utils.funder_matcher import nightly as N  # noqa: E402
from utils.funder_matcher.dense import Dense  # noqa: E402
from utils.funder_matcher.index import Index  # noqa: E402

# funders: 1 NSFC (CN), 2 its Young Scientists Fund (child of 1), 3 Taiwan NSTC (TW), 4 Zambia NSTC (ZM), 5 DFG (DE),
# 6 Natural Sciences and Engineering Research Council of Canada (CA), 7 Ministry of Education (CN), 8 Ministry of Education (MY)
FUNDERS = [dict(funder_id=1, display_name="National Natural Science Foundation of China", other_names=["NSFC"], country_code="CN",
                ror_key="01h0zpd94", ror_name="National Natural Science Foundation of China", works_count=4000000),
           dict(funder_id=2, display_name="Young Scientists Fund", other_names=[], country_code="CN", ror_key=None, ror_name=None, works_count=9000),
           dict(funder_id=3, display_name="National Science and Technology Council", other_names=["NSTC"], country_code="TW", ror_key=None, ror_name=None, works_count=50000),
           dict(funder_id=4, display_name="National Science and Technology Council", other_names=["NSTC"], country_code="ZM", ror_key=None, ror_name=None, works_count=40),
           dict(funder_id=5, display_name="Deutsche Forschungsgemeinschaft", other_names=["DFG", "German Research Foundation"], country_code="DE", ror_key=None, ror_name=None, works_count=900000),
           dict(funder_id=6, display_name="Natural Sciences and Engineering Research Council of Canada", other_names=["NSERC"], country_code="CA", ror_key=None, ror_name=None, works_count=200000),
           dict(funder_id=7, display_name="Ministry of Education", other_names=[], country_code="CN", ror_key=None, ror_name=None, works_count=300000),
           dict(funder_id=8, display_name="Ministry of Education", other_names=[], country_code="MY", ror_key=None, ror_name=None, works_count=20000)]
RAW = [(1, "national natural science foundation of china"), (1, "nsfc"), (2, "young scientists fund"),
       (2, "national natural science foundation of china young scientists fund"), (3, "national science and technology council"),
       (3, "nstc"), (4, "national science and technology council"), (4, "nstc"), (5, "deutsche forschungsgemeinschaft"), (5, "dfg"),
       (5, "german research foundation"), (6, "natural sciences and engineering research council of canada"), (6, "nserc"),
       (7, "ministry of education"), (8, "ministry of education")]
NAMES = [(K.name_key(r), r, f) for f, r in RAW]
LINEAGE = [(2, 1, 1)]


@pytest.fixture(scope="module")
def ix():
    return Index(NAMES, FUNDERS, LINEAGE)


def test_keys():
    assert K.order_key("science foundation national") == "foundation national science"
    assert [K.is_acronym(x) for x in ("NSF", "DFG", "NSERC", "Nature", "ab", "N.S.F.")] == [True, True, True, False, False, True]


def test_exact_cascade(ix):
    assert ix.exact("Deutsche Forschungsgemeinschaft", [])[:3] == ([5], "match", "high")
    assert ix.exact("Forschungsgemeinschaft Deutsche", [])[2] == "order"          # word order: not 'high', so it goes to the LLM
    assert ix.exact("NSTC", ["TW"])[:3] == ([3], "match", "country")
    assert ix.exact("NSTC", [])[1] == "unsure"
    assert ix.exact("Unknown Body", [])[1] == "none"


def test_context_key(ix):
    assert D.context_key(ix, "Deutsche Forschungsgemeinschaft", ["DE", "US"]) == ("*", [])
    assert D.context_key(ix, "Ministry of Education", ["CN", "US"]) == ("CN", ["CN", "MY"])
    assert D.context_key(ix, "Ministry of Education", ["US"]) == ("", ["CN", "MY"])
    assert D.context_key(ix, "NSTC", ["ZM", "TW"]) == ("TW,ZM", ["TW", "ZM"])


def test_route_and_switches(ix):
    S = D.Settings()
    holds = {K.name_key("German Research Foundation"): "predecessor_programme_scope"}
    assert D.route(ix, "German Research Foundation", [], holds, S) == ("hold", [], "held_reviewed")
    assert D.route(ix, "German Research Foundation", [], holds, D.Settings(reviewed_holds=False)) == ("answer", [5], "exact")
    assert D.route(ix, "NSTC", ["TW"], {}, S)[0] == "llm"                                     # a shared acronym: call 3, the LLM
    assert D.route(ix, "NSTC", ["TW"], {}, D.Settings(shared_by_country=False)) == ("hold", [], "held_shared_name")
    assert D.route(ix, "National Science and Technology Council", ["TW"], {}, S)[0] == "llm"       # call 3 default: country decides
    assert D.route(ix, "National Science and Technology Council", ["TW"], {}, D.Settings(shared_by_country=False)) == ("hold", [], "held_shared_name")
    assert D.route(ix, "NSFC Youth Science Fund", ["CN"], {}, S)[0] == "llm"


def test_generic_holds_follow_kyles_switches(ix):
    S = D.Settings()
    g = {K.name_key("Deutsche Forschungsgemeinschaft"): D.GENERIC, K.name_key("DFG"): D.GENERIC}
    # one record holds the generic name, but the exact rule never answers it: the LLM decides with the authors' countries
    assert D.route(ix, "Deutsche Forschungsgemeinschaft", ["DE"], g, S)[0] == "llm"
    assert D.context_key(ix, "Deutsche Forschungsgemeinschaft", ["US", "DE"], g, S) == ("DE,US", ["ALL"])
    assert D.route(ix, "DFG", ["DE"], g, S) == ("hold", [], "held_reviewed")                      # an acronym: call 2 holds it
    assert D.route(ix, "DFG", ["DE"], g, D.Settings(acronym_and_country=True))[0] == "llm"
    assert D.route(ix, "Deutsche Forschungsgemeinschaft", ["DE"], g, D.Settings(shared_by_country=False)) == ("hold", [], "held_reviewed")
    assert D.context_key(ix, "Deutsche Forschungsgemeinschaft", ["DE"], g, D.Settings(shared_by_country=False)) == ("*", [])
    assert D.route(ix, "Deutsche Forschungsgemeinschaft", ["DE"], g, D.Settings(reviewed_holds=False)) == ("answer", [5], "exact")


def test_candidates_children_and_cap(ix):
    c = D.candidates(ix, "NSFC Young Scientists Fund program", ["CN"], [1], [6, 5], D.Settings())
    assert c[0] == 1 and 2 in c and len(c) == len(set(c))                     # v0.5's answer first, then the named child
    assert len(D.candidates(ix, "Ministry of Education", ["CN"], [7, 8], [1, 2, 3, 4, 5, 6], D.Settings(max_cards=3))) == 3


def test_prompt_parent_switch(ix):
    p = D.prompt(ix, "NSFC Young Scientists Fund", ["CN"], [1, 2], D.Settings())
    assert "pick the body that runs it" in p and "1. F1 | National Natural Science Foundation of China" in p
    assert "2. F2 | Young Scientists Fund |" in p and "parent: National Natural Science Foundation of China" in p
    assert "do not pick the body that runs it" in D.prompt(ix, "x", [], [1], D.Settings(parent_counts=False))


def test_parse():
    assert D.parse('{"status": "match", "ids": ["F5"], "why": "DFG"}', [5, 6]) == ("match", [5], "DFG")
    assert D.parse('{"status": "match", "ids": ["F9"], "why": "x"}', [5]) == ("unparsed", [], "")     # not a candidate: asked again
    assert D.parse('{"status": "matched", "ids": ["F5"]}', [5]) == ("unparsed", [], "")              # not one of the five
    assert D.parse('{"status": "match", "ids": ["F 5"]}', [5])[:2] == ("match", [5])
    assert D.parse('{"status": "none", "ids": []}', [5])[:2] == ("none", [])
    assert D.parse('{"status": "several", "ids": ["F5", "F6", "F5"], "why": "two"}', [5, 6])[1] == [5, 6]
    assert D.parse('{"status": "not_a_funder", "ids": ["F5"], "why": "a lab"}', [5])[:2] == ("not_a_funder", [])
    assert D.parse('{"status": "match", "ids": ["F1"], "why": "x", }', [1])[:2] == ("match", [1])      # trailing comma
    assert D.parse('{"status": "match", "ids": ["F1"]}\nCorrection: {"status": "match", "ids": ["F2"]}', [1, 2])[1] == [2]
    assert D.parse('{"status": "match", "ids": ["F5"], "why": "Formas, SE authors", "}"}', [5])[:2] == ("match", [5])  # stray ", "}"
    assert D.parse('{"status": "match", "ids": ["F5"], "why": "NSERC, Canadian authors", "}', [5])[:2] == ("match", [5])
    assert D.parse("I think it is DFG", [5]) == ("unparsed", [], "")
    assert D.estimate_usd(["x" * 3600]) == pytest.approx(1000 * 0.10 / 1e6 + 132 / 3.2 * 0.50 / 1e6)


def test_candidates_rank_owners_in_the_authors_countries_first(ix):
    c = D.candidates(ix, "Ministry of Education", ["MY"], [], [], D.Settings(max_cards=1))
    assert c == [8]                                              # the Malaysian ministry, though China's has more works


def test_an_llm_pick_the_rules_do_not_back_is_held(ix):
    assert D.supported(ix, "NSFC Youth Science Fund", ["CN"], [], [2]) is False        # nothing in the rules for it
    assert D.supported(ix, "Ministry of Education", ["CN"], [], [7]) is True            # an owner of the name
    env = FakeEnv(QUEUE, fake_llm)
    N.run(env, N.Tables(), D.Settings(), queue_table="dev.queue", target_table="dev.t2", log=lambda *_: None)
    got = {(r["name_key"], r["context_key"]): r for r in env.tables["dev.t2"]}
    r = got[(K.name_key("NSFC Youth Science Fund"), "*")]        # the rules' NSFC (1) backs the LLM's pick of its child (2)
    assert (r["decider"], r["funder_ids"]) == ("llm", [2])
    q2 = [("u1", "Totally Unrelated Body", ["US"], [])]
    env = FakeEnv(q2, lambda p: dict(reply='{"status": "match", "ids": ["F5"], "why": "a guess"}', err=None))
    N.run(env, N.Tables(), D.Settings(), queue_table="dev.queue", target_table="dev.t3", log=lambda *_: None)
    r = env.tables["dev.t3"][0]
    assert (r["decider"], r["funder_ids"], r["llm_ids"]) == ("held_unsupported", [], [5])   # no rule backs F5: kept, not served
    env = FakeEnv(q2, lambda p: dict(reply='{"status": "match", "ids": ["F5"], "why": "a guess"}', err=None))
    N.run(env, N.Tables(), D.Settings(llm_needs_support=False), queue_table="dev.queue", target_table="dev.t4", log=lambda *_: None)
    assert env.tables["dev.t4"][0]["funder_ids"] == [5]


def test_name_table_answers_first_and_keys_by_its_countries(ix):
    table = {"csir": {"IN": 6, "ZA": 7}, "feder": {"*": 5}}
    assert D.table_answer(table, "CSIR", ["IN", "US"]) == ([6], "country") and D.table_answer(table, "CSIR", ["US"]) == ([], "no_country")
    assert D.route(ix, "FEDER", ["ES"], {K.name_key("FEDER"): D.GENERIC}, D.Settings(), table) == ("answer", [5], "name_table")
    assert D.route(ix, "CSIR", ["ZA"], {}, D.Settings(), table) == ("answer", [7], "name_table")
    assert D.context_key(ix, "CSIR", ["IN", "US"], {}, D.Settings(), table) == ("IN", ["IN", "ZA"])
    assert D.context_key(ix, "FEDER", ["ES"], {}, D.Settings(), table) == ("*", [])
    assert D.table_answer(table, "Some Body", ["IN"]) is None


def test_a_body_and_its_own_unit_is_the_unit(ix):
    assert D.collapse(ix, [1, 2]) == [2] and D.collapse(ix, [2, 1]) == [2] and D.collapse(ix, [5, 6]) == [5, 6]


def test_a_pick_related_to_a_rule_answer_is_backed(ix):
    assert D.supported(ix, "NSFC Youth Science Fund", ["CN"], [1], [2]) is True        # the child of the rules' answer
    assert D.supported(ix, "Some Fund", ["CN"], [5], [2]) is False


def test_a_several_answer_serves_only_its_backed_funders():
    q3 = [("u2", "Ministry of Education and Deutsche Forschungsgemeinschaft", ["DE"], [5])]
    env = FakeEnv(q3, lambda p: dict(reply='{"status": "several", "ids": ["F3", "F5"], "why": "two"}', err=None))
    N.run(env, N.Tables(), D.Settings(), queue_table="dev.queue", target_table="dev.t5", log=lambda *_: None)
    r = env.tables["dev.t5"][0]
    assert (r["funder_ids"], r["llm_ids"], r["status"]) == ([5], [3, 5], "match")      # Taiwan's NSTC (3) isn't backed: not served


def test_a_name_table_funder_must_be_in_the_catalogue(ix):
    assert D.route(ix, "Gone Body", ["US"], {}, D.Settings(), {"gone body": {"*": 999}})[0] == "llm"


def test_call_4_is_not_built():
    with pytest.raises(NotImplementedError):
        D.Settings(ror_crossref_hints=True)


def test_dense_topk():
    d = Dense(["dfg", "nserc", "nsfc"], [[1, 0, 0], [0, 1, 0], [0.9, 0.1, 0]], {"dfg": {5}, "nserc": {6}, "nsfc": {1}})
    assert d.topk([1, 0, 0], 2) == [5, 1]
    assert d.topk(None) == []


class FakeEnv:
    """Answers the matcher's SQL by what each statement reads; stores MERGEd answers so a second run sees them."""

    def __init__(self, queue, llm, budget_fail=()):
        self.views, self.tables, self.queue, self.llm, self.sqls = {}, {}, queue, llm, []

    def temp_view(self, name, rows, schema):
        self.views[name] = [dict(zip([c.split()[0] for c in re.split(r",\s*(?![^<]*>)", schema)], r)) for r in rows]

    def exists(self, t):
        return t in self.tables

    def frame(self, q):
        import pandas as pd
        return pd.DataFrame(self.sql(q))

    def execute(self, q):
        self.sqls.append(q)
        m = re.match(r"\s*CREATE TABLE IF NOT EXISTS (\S+)", q)
        if m:
            self.tables.setdefault(m.group(1), [])
        m = re.match(r"\s*MERGE INTO (\S+) t USING (?:\(SELECT \*, current_timestamp\(\) AS run_at FROM )?(\w+)", q)
        if m and m.group(2) in self.views:
            tab = self.tables.setdefault(m.group(1), [])
            keyf = ("qid",) if m.group(1).endswith("_qkeys") else ("name_key", "context_key", "owner_countries")
            key = lambda r: tuple(tuple(r[k]) if isinstance(r[k], list) else r[k] for k in keyf)
            new = {key(r): r for r in self.views[m.group(2)]}
            if "WHEN MATCHED THEN UPDATE" in q:
                tab[:] = [new.pop(key(r), None) or r if key(r) in new else r for r in tab]
            have = {key(r) for r in tab}
            tab += [r for k, r in new.items() if k not in have]

    def sql(self, q):
        self.sqls.append(q)
        if "SELECT name_key, raw_key, funder_id FROM" in q:
            return [dict(name_key=a, raw_key=b, funder_id=c) for a, b, c in NAMES]
        if "WITH rr AS" in q:
            return FUNDERS
        if "SELECT funder_id, ancestor_id, depth" in q:
            return [dict(funder_id=a, ancestor_id=b, depth=c) for a, b, c in LINEAGE]
        if "SELECT raw_key, country, funder_id FROM" in q:
            return [dict(raw_key="some unrelated name", country="*", funder_id=5)]
        if "SELECT name_key, reason FROM" in q:
            return [dict(name_key=K.name_key("German Research Foundation"), reason="predecessor_programme_scope")]
        if "SELECT count(*) n FROM (SELECT DISTINCT raw_key" in q:
            return [dict(n=0)]
        if "SELECT c.t, c.e FROM" in q:
            return [dict(t=r, e=[1.0 if f == 5 else 0.0, 1.0 if f == 6 else 0.0, 1.0 if f not in (5, 6) else 0.0]) for f, r in RAW]
        if "SELECT qid, name, countries, rule_ids" in q:
            return [dict(qid=a, name=b, countries=c, rule_ids=d, nk=K.name_key(b)) for a, b, c, d in self.queue]
        if "FROM fm_embed_q" in q:
            return [dict(k=r["k"], e=[1.0, 0.0, 0.0] if "forsch" in r["t"].lower() else [0.0, 0.0, 1.0]) for r in self.views["fm_embed_q"]]
        if "JOIN fm_att_keys" in q:
            ks = {r["name_key"] for r in self.views["fm_att_keys"]}
            return [r for r in self.tables.get(re.search(r"FROM (\S+) a JOIN fm_att_keys", q).group(1), []) if r["name_key"] in ks]
        if "JOIN fm_q_keys" in q:
            ks = {r["name_key"] for r in self.views["fm_q_keys"]}
            return [r for r in self.tables.get(re.search(r"FROM (\S+) a JOIN fm_q_keys", q).group(1), []) if r["name_key"] in ks]
        if "FROM fm_prompts" in q:
            return [dict(k=r["k"], **self.llm(r["prompt"])) for r in self.views["fm_prompts"]]
        raise AssertionError("unexpected SQL: " + q[:200])


def fake_llm(prompt):
    name = re.search(r'Name: "([^"]+)"', prompt).group(1)
    if "Youth" in name:
        return dict(reply='{"status": "match", "ids": ["F2"], "why": "the youth fund"}', err=None)
    if "Forschung" in name:
        return dict(reply='{"status": "match", "ids": ["F5"], "why": "DFG"}', err=None)
    if name == "NSTC":
        return dict(reply='{"status": "match", "ids": ["F3"], "why": "TW authors"}', err=None)
    if "Ministry" in name:
        return dict(reply='{"status": "match", "ids": ["F7"], "why": "Chinese authors"}', err=None)
    if "garbled" in name:
        return dict(reply="no idea", err=None)
    return dict(reply=None, err="429 rate limited")


QUEUE = [("q1", "Deutsche Forschungsgemeinschaft", ["DE"], []),             # exact
         ("q2", "German Research Foundation", ["DE"], [5]),                  # reviewed hold
         ("q3", "NSFC Youth Science Fund", ["CN"], [1]),                     # LLM -> child
         ("q4", "Forschungsgemeinschaft Deutsche", ["DE"], []),              # word order -> LLM
         ("q5", "NSTC", ["TW"], []),                                         # shared acronym -> LLM with the country (call 3)
         ("q6", "garbled text here", ["US"], []),                            # unparsed reply -> no row, retried
         ("q7", "Some Rate Limited Body", ["US"], []),                       # error -> no row, retried
         ("q8", "Ministry of Education", ["CN"], [7]),                       # shared name, country context
         ("q9", "Deutsche Forschungsgemeinschaft", ["DE", "FR"], [])]        # same key as q1, '*' context: one answer


def test_run_end_to_end_and_restart():
    env = FakeEnv(QUEUE, fake_llm)
    T = N.Tables(answers="dev.answers")
    S0 = D.Settings(llm_needs_support=False)
    tot = N.run(env, T, S0, queue_table="dev.queue", target_table="dev.target", log=lambda *_: None)
    got = {(r["name_key"], r["context_key"]): r for r in env.tables["dev.target"]}
    assert got[(K.name_key("Deutsche Forschungsgemeinschaft"), "*")]["decider"] == "exact"
    assert got[(K.name_key("German Research Foundation"), "*")]["decider"] == "held_reviewed"
    assert got[(K.name_key("NSFC Youth Science Fund"), "*")]["funder_ids"] == [2]
    assert got[(K.name_key("Forschungsgemeinschaft Deutsche"), "*")]["funder_ids"] == [5]
    assert got[(K.name_key("NSTC"), "TW")]["funder_ids"] == [3]
    assert (K.name_key("garbled text here"), "*") not in got and (K.name_key("Some Rate Limited Body"), "*") not in got
    assert got[(K.name_key("Ministry of Education"), "CN")]["owner_countries"] == ["CN", "MY"]
    assert got[(K.name_key("Ministry of Education"), "CN")]["funder_ids"] == [7]
    assert tot["llm_unparsed"] == 1 and tot["llm_error"] == 1 and len(got) == 6
    qk = {r["qid"]: (r["name_key"], r["context_key"]) for r in env.tables["dev.target_qkeys"]}
    assert qk["q1"] == qk["q9"] and len(qk) == 9
    # a second run asks only what got no row the first time
    asked = []
    env.llm = lambda p: (asked.append(re.search(r'Name: "([^"]+)"', p).group(1)), fake_llm(p))[1]
    N.run(env, T, S0, queue_table="dev.queue", target_table="dev.target", log=lambda *_: None)
    assert sorted(asked) == ["Some Rate Limited Body", "garbled text here"] and len(env.tables["dev.target"]) == 6
    # the third failed ask stores the name as no answer, so it stops coming back
    asked.clear()
    N.run(env, T, S0, queue_table="dev.queue", target_table="dev.target", log=lambda *_: None)
    got = {(r["name_key"], r["context_key"]): r for r in env.tables["dev.target"]}
    assert got[(K.name_key("garbled text here"), "*")]["decider"] == "llm_failed" and got[(K.name_key("garbled text here"), "*")]["funder_ids"] == []
    asked.clear()
    N.run(env, T, S0, queue_table="dev.queue", target_table="dev.target", log=lambda *_: None)
    assert asked == []


def test_run_budget_stops_llm():
    env = FakeEnv(QUEUE, fake_llm)
    tot = N.run(env, N.Tables(), D.Settings(), queue_table="dev.queue", target_table="dev.target", max_usd=0.0, log=lambda *_: None)
    assert tot["cut_by_budget"] == 6 and not any("FROM fm_prompts" in q for q in env.sqls)
    assert {r["decider"] for r in env.tables["dev.target"]} == {"exact", "held_reviewed"}


def test_queue_table_needs_its_own_target():
    with pytest.raises(AssertionError):
        N.run(FakeEnv(QUEUE, fake_llm), N.Tables(answers="a"), D.Settings(), queue_table="q", target_table="a", log=lambda *_: None)


def _duck(sql):
    """The final step's Spark SQL in DuckDB's words (the functions it uses map one to one)."""
    for a, b in (("* EXCEPT (", "* EXCLUDE ("), ("collect_set(country_code)", "list(DISTINCT country_code)"), ("array_sort(", "list_sort("),
                 ("array_contains(", "list_contains("), ("array_join(", "array_to_string("), ("array_intersect(", "list_intersect("),
                 ("try_element_at(", "list_extract("), ("array()", "CAST([] AS VARCHAR[])")):
        sql = sql.replace(a, b)
    return sql


def test_final_answer_precedence():
    duckdb = pytest.importorskip("duckdb")
    from utils.funder_matcher.final import final_sql
    c = duckdb.connect()
    c.execute("CREATE TABLE rules (mention_id VARCHAR, source VARCHAR, funder_id BIGINT, resolution_path VARCHAR, hold_reason VARCHAR, "
              "ror_funder_id BIGINT, confirmed_by VARCHAR)")
    c.execute("CREATE TABLE mentions (mention_id VARCHAR, work_id BIGINT, funder_name VARCHAR, name_key VARCHAR)")
    c.execute("CREATE TABLE wc (work_id BIGINT, country_code VARCHAR)")
    c.execute("CREATE TABLE answers (name_key VARCHAR, context_key VARCHAR, owner_countries VARCHAR[], funder_ids BIGINT[], status VARCHAR, decider VARCHAR, run_at TIMESTAMP DEFAULT TIMESTAMP '2026-11-24 00:00:00')")
    c.execute("CREATE TABLE cat (funder_id BIGINT)")
    c.executemany("INSERT INTO cat VALUES (?)", [(f,) for f in (1, 5, 7, 8, 9, 11, 12, 21, 31, 50, 60, 70, 77, 80, 90, 91, 92)])
    R = [("m1", "datacite", 9, "ROR", None, 9, None),               # the deposit's ROR stays, whatever the name's answer
         ("m2", "crossref", 1, "exact", None, None, None),          # the matcher agrees
         ("m3", "crossref", None, None, "duplicate_name_identity", None, None),   # held by the rules, the matcher answers
         ("m4", "crossref", 4, "named inside", None, None, None),   # the matcher says not a funder: no answer
         ("m5", "crossref", 5, "variant", None, None, None),        # not asked yet, a strong rule: its answer stands
         ("m6", "crossref", None, None, None, None, None),          # shared name, Chinese authors
         ("m7", "crossref", None, None, None, None, None),          # the same name, Malaysian authors
         ("m8", "crossref", None, None, None, None, None),          # the same name, authors in neither country: none stored for ''
         ("m9", "crossref", 2, "exact", None, None, None),          # a reviewed generic hold keyed by every author country
         ("m10", "crossref", 3, "exact", None, None, None),         # held by the matcher
         ("m11", "crossref", 31, "exact", None, None, None),        # the LLM was unsure: the rules' strong answer stands
         ("m12", "crossref", 40, "named inside", None, None, None), # not asked yet, a weak rule: waits for the matcher
         ("m13", "datacite", 50, "exact", "ror_and_name_disagree", 51, None),   # the ROR-and-name hold stands (decision 6)
         ("m14", "crossref", 60, "exact", None, None, "grant DOI"), # confirmed by the funder's own grant DOI: stands
         ("m15", "crossref", 70, "exact", None, None, None),        # the matcher's asks failed: the rules' answer
         ("m16", "crossref", 80, "exact", None, None, None),        # the matcher's funder was merged away since: the rules' answer
         ("m17", "crossref", 90, "name table", None, None, None),   # the reviewed name table outranks a stored answer
         ("m18", "crossref", None, None, "predecessor_programme_scope", None, None),   # a reviewed hold outranks too
         ("m19", "pubmed", 12, "agency code", None, None, None)]   # a MEDLINE agency code decides alone, whatever the LLM said
    c.executemany("INSERT INTO rules VALUES (?, ?, ?, ?, ?, ?, ?)", R)
    names = {"m1": "some foundation", "m2": "dfg", "m3": "nih", "m4": "a lab", "m5": "new name", "m6": "ministry of education",
             "m7": "ministry of education", "m8": "ministry of education", "m9": "department of health", "m10": "copenhagen university",
             "m11": "canada foundation for innovation", "m12": "weak name", "m13": "ror body", "m14": "doi body", "m15": "failed name",
             "m16": "merged name", "m17": "table name", "m18": "old programme", "m19": "clc nih hhs"}
    c.executemany("INSERT INTO mentions VALUES (?, ?, ?, ?)", [(m, int(m[1:]), n, n) for m, n in names.items()])
    c.executemany("INSERT INTO wc VALUES (?, ?)", [(3, "US"), (6, "CN"), (6, "US"), (7, "MY"), (8, "US"), (9, "IE"), (9, "GB")])
    c.executemany("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES (?, ?, ?, ?, ?, ?)", [
        ("some foundation", "*", [], [8], "match", "llm"), ("dfg", "*", [], [1], "match", "exact"), ("nih", "*", [], [11, 12], "several", "llm"),
        ("a lab", "*", [], [], "not_a_funder", "llm"), ("ministry of education", "CN", ["CN", "MY"], [7], "match", "llm"),
        ("ministry of education", "MY", ["CN", "MY"], [8], "match", "llm"), ("ministry of education", "", ["CN", "MY"], [], "unsure", "llm"),
        ("department of health", "GB,IE", ["ALL"], [21], "match", "llm"), ("copenhagen university", "*", [], [], "held", "held_reviewed"),
        ("canada foundation for innovation", "*", [], [], "unsure", "llm"), ("ror body", "*", [], [50], "match", "exact"),
        ("doi body", "*", [], [], "held", "held_reviewed"), ("failed name", "*", [], [], "unparsed", "llm_failed"),
        ("merged name", "*", [], [999], "match", "llm"), ("table name", "*", [], [91], "match", "llm"), ("old programme", "*", [], [92], "match", "llm"),
        ("clc nih hhs", "*", [], [91], "match", "llm")])
    # the catalogue added a Saudi owner since: a newer row for Chinese authors decided against [CN, MY, SA] wins for m6
    c.execute("INSERT INTO answers VALUES ('ministry of education', 'CN', ['CN', 'MY', 'SA'], [77], 'match', 'llm', TIMESTAMP '2026-11-25 00:00:00')")
    c.execute(_duck(final_sql("rules", "mentions", "wc", "answers", "out", "cat")))
    got = {r[0]: r[1:] for r in c.execute("SELECT mention_id, funder_id, resolution_path, hold_reason, rules_funder_id FROM out").fetchall()}
    assert got["m1"][:2] == (9, "ROR")
    assert got["m2"][:2] == (1, "matcher exact")
    assert got["m3"][:3] == (11, "matcher llm", None)
    assert got["m4"][:3] == (None, "matcher llm", None) and got["m4"][3] == 4
    assert got["m5"][:2] == (5, "variant")
    assert got["m6"][0] == 77 and got["m7"][0] == 8 and got["m8"][0] is None
    assert got["m9"][0] == 21
    assert got["m10"][:3] == (None, "matcher held_reviewed", "held_reviewed")
    assert got["m11"][:3] == (31, "rules (matcher unsure): exact", None)
    assert got["m12"][:3] == (None, "rules (not asked yet): named inside", "awaiting_matcher")
    assert got["m13"][:3] == (50, "exact", "ror_and_name_disagree")
    assert got["m14"][:3] == (60, "exact", None)
    assert got["m15"][:3] == (70, "rules (matcher llm_failed): exact", None)
    assert got["m16"][:3] == (80, "rules (matcher funder not served): exact", None)
    assert got["m17"][:3] == (90, "name table", None)
    assert got["m18"][:3] == (None, None, "predecessor_programme_scope")
    assert got["m19"][:3] == (12, "agency code", None)
    assert c.execute("SELECT count(*), count(DISTINCT mention_id) FROM out").fetchone() == (19, 19)


def test_the_bundle_includes_only_job_files_that_exist():
    root = pathlib.Path(__file__).resolve().parents[3]
    inc = re.findall(r"^\s+-\s+(jobs/\S+\.ya?ml)\s*$", (root / "databricks.yml").read_text(), re.M)
    assert inc and [p for p in inc if not (root / p).exists()] == []
