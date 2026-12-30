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
           # Zambia's council carries ~47,000 works on 30 Nov's catalogue (most of them Taiwanese papers): comparable to Taiwan's
           dict(funder_id=4, display_name="National Science and Technology Council", other_names=["NSTC"], country_code="ZM", ror_key=None, ror_name=None, works_count=47000),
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


def test_queue_ties_take_turns(ix, monkeypatch):
    """Equal-count names are ordered by the night's turn, not the alphabet: the tail isn't always last, and a restart the
    same day asks in the same order (4 Dec: n-z names waited while each night's new a-e names went first)."""
    rows = [{"nk": f"unknown body {c}", "name": f"Unknown Body {c}", "cc": [], "n": 1, "ids": {}} for c in "abcdefghijklmnopqrstuvwxyz"]
    rows.append({"nk": "zz most mentioned", "name": "ZZ Most Mentioned", "cc": [], "n": 5, "ids": {}})
    order = lambda day: (monkeypatch.setattr(N, "night", lambda: day), [i["name_key"] for i in N._group(ix, rows)])[1]
    a, again, b = order("2026-12-04"), order("2026-12-04"), order("2026-12-05")
    assert a[0] == b[0] == "zz most mentioned"                      # more mentions still go first
    assert a == again                                               # one order for the whole day
    assert a != b and a[1:] != sorted(a[1:])                        # a new order each night, not alphabetical
    assert {a[1], b[1]} != {"unknown body a"}


def test_queue_tag_only_names_go_last(ix, monkeypatch):
    """A name found only as a PDF tag (pdf-leg's finder) waits behind every other name, however many tags it has; a name with
    one other mention keeps its place; within each half the order is as before (most mentions, then the night's turn)."""
    monkeypatch.setattr(N, "night", lambda: "2026-12-08")
    rows = [{"nk": "tag body", "name": "Tag Body", "cc": [], "n": 50, "ids": {}, "tag_only": True},
            {"nk": "other tag body", "name": "Other Tag Body", "cc": [], "n": 2, "ids": {}, "tag_only": True},
            {"nk": "mixed body", "name": "Mixed Body", "cc": [], "n": 3, "ids": {}, "tag_only": True},
            {"nk": "mixed body", "name": "MIXED BODY", "cc": [], "n": 1, "ids": {}, "tag_only": False},
            {"nk": "crossref body", "name": "Crossref Body", "cc": [], "n": 1, "ids": {}}]
    got = [(i["name_key"], i["tag_only"]) for i in N._group(ix, rows)]
    assert got == [("mixed body", False), ("crossref body", False), ("tag body", True), ("other tag body", True)]


def test_queue_tag_only_names_oldest_first(ix, monkeypatch):
    """Tag-only names are asked oldest found first, then most mentions: the tagger drops a tag claim 3 days after it is found,
    so under a backlog the name about to expire goes before a newer one with more tags (9-12 Dec: random order left 25K names
    found 9 Dec unanswered on their third night). A name with any other mention keeps its place ahead of them all."""
    monkeypatch.setattr(N, "night", lambda: "2026-12-14")
    rows = [{"nk": "new tag body", "name": "New Tag Body", "cc": [], "n": 50, "ids": {}, "tag_only": True, "found": "2026-12-13"},
            {"nk": "old tag body", "name": "Old Tag Body", "cc": [], "n": 1, "ids": {}, "tag_only": True, "found": "2026-12-11"},
            {"nk": "old tag body", "name": "OLD TAG BODY", "cc": ["DE"], "n": 1, "ids": {}, "tag_only": True, "found": "2026-12-12"},
            {"nk": "same day body", "name": "Same Day Body", "cc": [], "n": 9, "ids": {}, "tag_only": True, "found": "2026-12-13"},
            {"nk": "crossref body", "name": "Crossref Body", "cc": [], "n": 1, "ids": {}, "found": ""}]
    got = [(i["name_key"], i["found"]) for i in N._group(ix, rows)]
    assert got == [("crossref body", ""), ("old tag body", "2026-12-11"), ("new tag body", "2026-12-13"), ("same day body", "2026-12-13")]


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
        if q.startswith("DESCRIBE "):          # a test list may carry a list string as a fifth field
            return [dict(col_name=c) for c in ("qid", "name", "countries", "rule_ids") + (("list_string",) if any(len(x) > 4 for x in self.queue) else ())]
        if "SELECT qid, name, countries, rule_ids" in q:
            return [dict(qid=x[0], name=x[1], countries=x[2], rule_ids=x[3], list_string=x[4] if len(x) > 4 else None, nk=K.name_key(x[1]))
                    for x in self.queue]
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


# The shared-name rule (shared_prior): owners shaped like 30 Nov's catalogue (works as funders_api counts them)
SH = [dict(funder_id=11, display_name="National Institutes of Health", other_names=["NIH"], country_code="US", works_count=2345186),
      dict(funder_id=12, display_name="Norges Idrettshøgskole", other_names=["NIH", "Norwegian School of Sport Sciences"], country_code="NO", works_count=930),
      dict(funder_id=13, display_name="Department of Science and Technology, Ministry of Science and Technology, India", other_names=["DST"], country_code="IN", works_count=241894),
      dict(funder_id=14, display_name="Department of Science and Technology, Republic of South Africa", other_names=["DST"], country_code="ZA", works_count=2197),
      dict(funder_id=15, display_name="H. Lundbeck A/S", other_names=["Lundbeck"], country_code="DK", works_count=26893),
      dict(funder_id=16, display_name="Lundbeck USA", other_names=["Lundbeck LLC", "Lundbeck"], country_code="US", works_count=48),
      dict(funder_id=17, display_name="Science Foundation Ireland", other_names=["SFI"], country_code="IE", works_count=58069),
      dict(funder_id=18, display_name="Santa Fe Institute", other_names=["SFI"], country_code="US", works_count=2485),
      dict(funder_id=19, display_name="Ministry of Science and Technology", other_names=[], country_code="CN", works_count=900000),
      dict(funder_id=20, display_name="Ministry of Science and Technology", other_names=[], country_code="VN", works_count=9000)]
SH_LINEAGE = [(16, 15, 1)]     # Lundbeck USA under H. Lundbeck A/S


@pytest.fixture(scope="module")
def shx():
    fs = [dict(d, ror_key=None, ror_name=None) for d in SH]
    raw = [(d["funder_id"], n.lower()) for d in SH for n in [d["display_name"]] + d["other_names"]]
    return Index([(K.name_key(r), r, f) for f, r in raw], fs, SH_LINEAGE)


def test_a_shared_name_goes_to_the_body_that_funds_far_more_not_to_a_namesake_in_the_authors_country(shx):
    S = D.Settings(shared_prior=True)
    assert D.route(shx, "NIH", ["NO", "US"], {}, S) == ("answer", [11], "shared_dominant")
    # "NIH grant R01..." on a paper with only Norwegian authors: the number is the mention's, not the name's (the stored answer
    # is per name and country context), and the US NIH funds 2,500 times the works of the Norwegian School of Sport Sciences
    assert D.route(shx, "NIH", ["NO"], {}, S) == ("answer", [11], "shared_dominant")
    assert D.route(shx, "NIH", ["NO", "CN"], {}, S) == D.route(shx, "NIH", ["NO"], {}, S)         # one answer per context key
    assert D.context_key(shx, "NIH", ["NO", "CN"]) == ("NO", ["NO", "US"])


def test_the_authors_country_still_picks_a_real_national_body_the_big_one_does_not_outweigh(shx):
    S = D.Settings(shared_prior=True)
    assert D.route(shx, "DST", ["ZA"], {}, S) == ("answer", [14], "shared_country")     # South Africa's DST, 110x smaller
    assert D.route(shx, "DST", ["IN"], {}, S) == ("answer", [13], "shared_dominant")
    assert D.route(shx, "DST", ["IN", "ZA"], {}, S) == ("answer", [13], "shared_dominant")
    assert D.route(shx, "Ministry of Science and Technology", ["VN"], {}, S) == ("answer", [20], "shared_country")


def test_comparable_owners_and_authors_in_no_owners_country_go_to_the_llm(ix, shx):
    S = D.Settings(shared_prior=True)
    assert D.route(ix, "NSTC", ["TW"], {}, S) == ("llm", None, None)               # Taiwan's 50,000 against Zambia's 47,000
    assert D.route(ix, "National Science and Technology Council", ["TW"], {}, S)[0] == "llm"
    assert D.route(ix, "Ministry of Education", ["MY"], {}, S)[0] == "llm"          # China's 300,000 against Malaysia's 20,000
    # Norway's SFI centres are no catalogued body: the authors are in no owner's country, so no prior decides
    assert D.route(shx, "SFI", ["NO"], {}, S) == ("llm", None, None)
    assert D.route(shx, "DST", ["US"], {}, S) == ("llm", None, None)
    p = D.prompt(ix, "NSTC", ["TW"], [3, 4], S)
    assert "funds far more work" in p and "works: 47,000" in p and "Use the authors' countries to choose" not in p


def test_a_brand_and_its_local_affiliate_is_the_parent(shx):
    S = D.Settings(shared_prior=True)
    assert D.route(shx, "Lundbeck", ["US"], {}, S) == ("answer", [15], "shared_parent")
    assert D.route(shx, "Lundbeck", [], {}, S) == ("answer", [15], "shared_parent")


def test_shared_prior_is_off_by_default_and_off_is_call_3_as_it_was(ix, shx):
    import subprocess
    S = D.Settings()
    assert S.shared_prior is False
    # every shared name goes to the LLM, as on the base (1f9f5c92), with the base's prompt line and matcher_version
    assert [D.route(shx, n, c, {}, S) for n, c in (("NIH", ["NO"]), ("NIH", ["NO", "US"]), ("DST", ["ZA"]), ("Lundbeck", ["US"]),
                                                   ("SFI", ["NO"]))] == [("llm", None, None)] * 5
    assert D.route(ix, "NSTC", ["TW"], {}, S) == ("llm", None, None)
    assert "- Use the authors' countries to choose between bodies with the same name in different countries. If you still cannot tell, answer \"unsure\"." in D.prompt(ix, "NSTC", ["TW"], [3, 4], S)
    assert N.version(S) == "v1/databricks-claude-haiku-5-5/64f3fe11/defaults"           # the stamp on today's stored answers
    base = subprocess.run(["git", "show", "1f9f5c92:utils/funder_matcher/decide.py"], capture_output=True, text=True,
                          cwd=os.path.dirname(os.path.abspath(__file__)))
    if base.returncode == 0:                    # the prompt is byte for byte the base's
        b = {}
        exec(compile(base.stdout.replace("from . import keys as K", "K = None"), "base_decide", "exec"), b)
        assert b["prompt"](ix, "NSTC", ["TW"], [3, 4], b["Settings"]()) == D.prompt(ix, "NSTC", ["TW"], [3, 4], S)
    on = D.Settings(shared_prior=True)
    assert N.version(on).endswith("/shared_prior=True") and N.version(on) != N.version(S)
    # Kyle's call 3 off still holds every shared name, whatever the prior says
    assert D.route(shx, "NIH", ["NO"], {}, D.Settings(shared_by_country=False, shared_prior=True)) == ("hold", [], "held_shared_name")


def test_a_paper_text_name_with_a_list_string_is_backed_by_the_strings_owners(ix):
    S = D.Settings()
    # "Taiwanese NSTC" has no owner of its own; the keep-list string found inside it, "NSTC", has two
    assert D.owners(ix, "Taiwanese NSTC", ["TW"]) == [] and D.owners(ix, "Taiwanese NSTC", ["TW"], "NSTC") == [3, 4]
    assert D.candidates(ix, "Taiwanese NSTC", ["TW"], [], [5, 6], S, "NSTC")[:2] == [3, 4]      # ahead of the embedding neighbours
    assert 3 not in D.candidates(ix, "Taiwanese NSTC", ["TW"], [], [5, 6], D.Settings(list_string=False), "NSTC")
    assert D.supported(ix, "Taiwanese NSTC", ["TW"], [], [3], "NSTC") and not D.supported(ix, "Taiwanese NSTC", ["TW"], [], [3])
    taiwan = lambda p: dict(reply='{"status": "match", "ids": ["F3"], "why": "Taiwanese"}', err=None)
    for q, S, want in (([("t1", "Taiwanese NSTC", ["TW"], [], "NSTC")], D.Settings(), ("llm", [3])),     # backed by "NSTC"
                       ([("t1", "Taiwanese NSTC", ["TW"], [])], D.Settings(), ("held_unsupported", [])),   # no context row: as before
                       ([("t1", "Taiwanese NSTC", ["TW"], [], "NSTC")], D.Settings(list_string=False), ("held_unsupported", []))):
        env = FakeEnv(q, taiwan)
        N.run(env, N.Tables(), S, queue_table="dev.queue", target_table="dev.t6", log=lambda *_: None)
        r = env.tables["dev.t6"][0]
        assert (r["decider"], r["funder_ids"]) == want and r["context_key"] == "*"      # one answer per name, as today


def test_a_number_in_exactly_one_owners_own_records_decides_the_mention():
    duckdb = pytest.importorskip("duckdb")
    from utils.funder_matcher.final import final_sql
    c = duckdb.connect()
    c.execute("ATTACH ':memory:' AS openalex")
    c.execute("CREATE SCHEMA openalex.awards")
    # stand-ins for the Nightly's number functions: NIH (11) keys a number by its two letters and six digits
    c.execute("CREATE MACRO openalex.awards.award_norm_key(f, a, side) AS CASE WHEN f = 11 THEN lower(regexp_extract(a, '([A-Za-z]{2}[0-9]{6})', 1)) "
              "ELSE lower(regexp_replace(a, '[^A-Za-z0-9]', '', 'g')) END")
    c.execute("CREATE MACRO openalex.awards.award_id_is_weak(f, a) AS f = 12 AND regexp_matches(a, '^[0-9]{5}$')")
    c.execute("CREATE TABLE rules (mention_id VARCHAR, source VARCHAR, funder_id BIGINT, resolution_path VARCHAR, hold_reason VARCHAR, "
              "ror_funder_id BIGINT, confirmed_by VARCHAR)")
    c.execute("CREATE TABLE mentions (mention_id VARCHAR, work_id BIGINT, funder_name VARCHAR, name_key VARCHAR)")
    c.execute("CREATE TABLE wc (work_id BIGINT, country_code VARCHAR)")
    c.execute("CREATE TABLE answers (name_key VARCHAR, context_key VARCHAR, owner_countries VARCHAR[], funder_ids BIGINT[], status VARCHAR, decider VARCHAR, run_at TIMESTAMP DEFAULT TIMESTAMP '2026-11-24 00:00:00')")
    c.execute("CREATE TABLE cat (funder_id BIGINT, family_id VARCHAR, country_code VARCHAR)")
    c.execute("CREATE TABLE numbers (mention_id VARCHAR, award_id VARCHAR)")
    c.execute("CREATE TABLE names (name_key VARCHAR, raw_key VARCHAR, funder_id BIGINT)")
    c.execute("CREATE TABLE registry (funder_id BIGINT, award_key VARCHAR)")
    c.execute("CREATE TABLE lineage (funder_id BIGINT, ancestor_id BIGINT, depth INT)")
    # lineage: 13 an institute under 11 (NIH); 14 the parent of 12, 15 12's sibling; 16 under 11 and 17 under 12; 18 under both
    c.executemany("INSERT INTO lineage VALUES (?, ?, ?)", [(13, 11, 1), (12, 14, 1), (15, 14, 1), (16, 11, 1), (17, 12, 1),
                                                           (18, 11, 1), (18, 12, 1)])
    # catalogue families: 20 ERC and 21 its Horizon Europe programme record (joined through the Commission), no countries; 30
    # and 31 two records on one ROR, both GB; 60 NSFC (CN) and 61 the US DOE in one polluted family; 70 (FR) and 71 (no
    # country) one family; every other funder its own family (40 and 41 two councils in two countries)
    fam = {20: "G20", 21: "G20", 30: "G30", 31: "G30", 60: "G60", 61: "G60", 70: "G70", 71: "G70"}
    cc = {30: "GB", 31: "GB", 60: "CN", 61: "US", 70: "FR"}
    c.executemany("INSERT INTO cat VALUES (?, ?, ?)", [(f, fam.get(f, f"G{f}"), cc.get(f))
                                                       for f in (5, 11, 12, 99, 20, 21, 30, 31, 40, 41, 50, 51, 60, 61, 70, 71)])
    c.executemany("INSERT INTO names VALUES (?, ?, ?)", [("nih", "nih", 11), ("nih", "nih", 12), ("dfg", "dfg", 5), ("erc", "erc", 20),
                                                         ("erc", "erc", 21), ("tsb", "tsb", 30), ("tsb", "tsb", 31), ("nstc", "nstc", 40), ("nstc", "nstc", 41),
                                                         ("fct", "fct", 50), ("fct", "fct", 51), ("nsfc", "nsfc", 60), ("nsfc", "nsfc", 61),
                                                         ("abc", "abc", 70), ("abc", "abc", 71)])
    c.executemany("INSERT INTO registry VALUES (?, ?)", [(11, "ca123456"), (12, "77777"), (12, "zz55555"), (99, "zz55555"), (5, "dfg12345"),
                                                          (21, "818715"), (31, "tsb12345"), (41, "1122334"), (50, "sfrhbd870192012"), (61, "de12345"),
                                                          (71, "ab12345"), (13, "r35gm147004"), (14, "pp12345"), (15, "ss12345"), (16, "tt12345"),
                                                          (17, "tt12345"), (18, "uu12345")])
    R = [("n1", "pdf", None, None, None, None, None),          # "NIH R01 CA123456", Norwegian authors: the number is the US NIH's
         ("n2", "pdf", None, None, None, None, None),          # a weak number decides nothing
         ("n3", "pdf", None, None, None, None, None),          # a number a funder outside the name's owners also lists: nothing
         ("n4", "pdf", None, None, None, None, None),          # numbers of two owners: nothing
         ("n5", "pdf", None, None, None, None, None),          # a name one funder owns: the number path does not apply
         ("n6", "crossref", 11, "name table", None, None, None),   # the reviewed name table still decides first
         ("n7", "pdf", None, None, None, None, None),          # ERC's number is its programme record's: one family, ERC stands
         ("n8", "pdf", None, None, None, None, None),          # a record on the same ROR (one family): the name's answer stands
         ("n9", "pdf", None, None, None, None, None),          # no answer for the name: the number's owner
         ("n10", "pdf", 50, "exact", "global_name_ambiguity", None, None),   # matcher unsure, the rules' FCT held: no answer
                                                                              # to guard, the number (FCT's own) decides
         ("n16", "pdf", None, None, None, None, None),         # one family, two countries: the number (the DOE's) decides
         ("n17", "pdf", None, None, None, None, None),         # one family, one country unknown: the name's answer stands
         ("n11", "pdf", None, None, None, None, None),         # "NIH R35GM147004": NIGMS's number, NIH's descendant: NIH
         ("n12", "pdf", None, None, None, None, None),         # a number of 12's parent: nothing
         ("n13", "pdf", None, None, None, None, None),         # a number of 12's sibling: nothing
         ("n14", "pdf", None, None, None, None, None),         # held by a descendant of each owner: nothing
         ("n15", "pdf", None, None, None, None, None)]         # held by one descendant of both owners: nothing
    c.executemany("INSERT INTO rules VALUES (?, ?, ?, ?, ?, ?, ?)", R)
    nk = {"n5": "dfg", "n7": "erc", "n8": "tsb", "n9": "nstc", "n10": "fct", "n16": "nsfc", "n17": "abc"}
    c.executemany("INSERT INTO mentions VALUES (?, ?, ?, ?)", [(m, 1, nk.get(m, "nih").upper(), nk.get(m, "nih")) for m, *_ in R])
    c.executemany("INSERT INTO wc VALUES (?, ?)", [(1, "NO")])
    c.executemany("INSERT INTO numbers VALUES (?, ?)", [("n1", "R01 CA123456"), ("n2", "77777"), ("n3", "ZZ 55555"), ("n4", "R01 CA123456"),
                                                         ("n4", "ZZ-55555x"), ("n5", "DFG 12345"), ("n6", "ZZ 55555"), ("n7", "818715"),
                                                         ("n8", "TSB 12345"), ("n9", "1122334"), ("n10", "SFRH/BD/87019/2012"),
                                                         ("n16", "DE12345"), ("n17", "AB12345"), ("n11", "R35GM147004"), ("n12", "PP12345"),
                                                         ("n13", "SS12345"), ("n14", "TT12345"), ("n15", "UU12345")])
    c.execute("INSERT INTO registry VALUES (12, 'zz55555x')")
    c.executemany("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES (?, ?, ?, ?, ?, ?)", [
        ("nih", "NO", ["NO", "US"], [12], "match", "llm"), ("dfg", "*", [], [5], "match", "exact"), ("erc", "*", [], [20], "match", "llm"),
        ("tsb", "*", [], [30], "match", "llm"), ("fct", "*", [], [], "unsure", "llm"),
        ("nsfc", "*", [], [60], "match", "llm"), ("abc", "*", [], [70], "match", "llm")])
    dk = lambda q: _duck(q).replace("'[^A-Za-z0-9]', '')", "'[^A-Za-z0-9]', '', 'g')")

    def run(on):
        c.execute(dk(final_sql("rules", "mentions", "wc", "answers", "out", "cat", "numbers", "names", "registry", number_owner=on,
                               lineage="lineage")))
        return {r[0]: r[1:] for r in c.execute("SELECT mention_id, funder_id, resolution_path, hold_reason FROM out").fetchall()}
    got = run(True)
    assert got["n1"] == (11, "number owner", None)
    assert got["n2"] == (12, "matcher llm", None) and got["n3"] == (12, "matcher llm", None) and got["n4"] == (12, "matcher llm", None)
    assert got["n5"] == (5, "matcher exact", None) and got["n6"] == (11, "name table", None)
    assert got["n7"] == (20, "matcher llm", None)                             # one family, no countries: the name's answer
    assert got["n8"] == (30, "matcher llm", None)                             # one family, one country: the name's answer
    assert got["n16"] == (61, "number owner", None)                           # one family, two countries: the number
    assert got["n17"] == (70, "matcher llm", None)                            # one family, a country unknown: the name's answer
    assert got["n9"] == (41, "number owner", None)                            # no name-level answer: the number's owner
    assert got["n10"] == (50, "number owner", None)                           # a held answer is no answer: the number decides
    assert got["n11"] == (11, "number owner", None)                           # a descendant's number: the owner the name prints
    assert all(got[m] == (12, "matcher llm", None) for m in ("n12", "n13", "n14", "n15"))   # parent, sibling, two owners: nothing
    off = run(False)
    assert off["n1"] == (12, "matcher llm", None)                             # number_owner off: the name's stored answer
    assert off["n10"] == (50, "rules (matcher unsure): exact", "global_name_ambiguity")   # off: held, as before
    assert c.execute("SELECT count(*), count(DISTINCT mention_id) FROM out").fetchone() == (17, 17)


def test_a_number_under_a_paper_text_name_counts_for_its_list_strings_owners():
    duckdb = pytest.importorskip("duckdb")
    from utils.funder_matcher.final import final_sql
    c = duckdb.connect()
    c.execute("ATTACH ':memory:' AS openalex")
    c.execute("CREATE SCHEMA openalex.awards")
    c.execute("CREATE SCHEMA openalex.funders")
    c.execute("CREATE MACRO openalex.awards.award_norm_key(f, a, side) AS lower(regexp_extract(a, '([A-Za-z]{2}[0-9]{6})', 1))")
    c.execute("CREATE MACRO openalex.awards.award_id_is_weak(f, a) AS false")
    c.execute("CREATE MACRO openalex.funders.funder_name_key(x) AS lower(x)")
    c.execute("CREATE TABLE rules (mention_id VARCHAR, source VARCHAR, funder_id BIGINT, resolution_path VARCHAR, hold_reason VARCHAR, "
              "ror_funder_id BIGINT, confirmed_by VARCHAR)")
    c.execute("CREATE TABLE mentions (mention_id VARCHAR, source VARCHAR, work_id BIGINT, funder_name VARCHAR, name_key VARCHAR)")
    c.execute("CREATE TABLE ctx (mention_id VARCHAR, sentence VARCHAR, list_string VARCHAR)")
    c.execute("CREATE TABLE wc (work_id BIGINT, country_code VARCHAR)")
    c.execute("CREATE TABLE answers (name_key VARCHAR, context_key VARCHAR, owner_countries VARCHAR[], funder_ids BIGINT[], status VARCHAR, decider VARCHAR, run_at TIMESTAMP)")
    c.execute("CREATE TABLE cat (funder_id BIGINT, family_id VARCHAR, country_code VARCHAR)")
    c.execute("CREATE TABLE numbers (mention_id VARCHAR, award_id VARCHAR)")
    c.execute("CREATE TABLE names (name_key VARCHAR, raw_key VARCHAR, funder_id BIGINT)")
    c.execute("CREATE TABLE registry (funder_id BIGINT, award_key VARCHAR)")
    c.executemany("INSERT INTO cat VALUES (?, ?, ?)", [(11, "G11", "US"), (12, "G12", "NO")])
    c.executemany("INSERT INTO names VALUES (?, ?, ?)", [("nih", "nih", 11), ("nih", "nih", 12)])   # "us nih": no owner
    c.execute("INSERT INTO registry VALUES (11, 'ca123456')")
    M = [("p1", "fulltext", 1, "US NIH", "us nih"),    # paper text carrying "NIH": NIH's number decides it
         ("p2", "crossref", 1, "US NIH", "us nih"),    # a deposit (a stray context row): the list string is paper text's only
         ("p3", "fulltext", 1, "NIH", "nih")]          # the list string is the name itself: looked up once, as before
    c.executemany("INSERT INTO rules VALUES (?, ?, NULL, NULL, NULL, NULL, NULL)", [(m, s) for m, s, *_ in M])
    c.executemany("INSERT INTO mentions VALUES (?, ?, ?, ?, ?)", M)
    c.executemany("INSERT INTO ctx VALUES (?, ?, ?)", [(m, "funded by US NIH R01 CA123456", "NIH") for m, *_ in M])
    c.executemany("INSERT INTO numbers VALUES (?, ?)", [(m, "R01 CA123456") for m, *_ in M])
    dk = lambda q: _duck(q).replace("'[^A-Za-z0-9]', '')", "'[^A-Za-z0-9]', '', 'g')")

    def run(**kw):
        c.execute(dk(final_sql("rules", "mentions", "wc", "answers", "out", "cat", "numbers", "names", "registry", **kw)))
        return {r[0]: r[1:] for r in c.execute("SELECT mention_id, funder_id, resolution_path FROM out").fetchall()}
    on = run(context="ctx", name_key_fn="openalex.funders.funder_name_key")
    assert on["p1"] == (11, "number owner") and on["p3"] == (11, "number owner")
    assert on["p2"][0] is None
    off = run()                                         # list_string off (no context): "US NIH" has no owners, nothing
    assert off["p1"][0] is None and off["p3"] == (11, "number owner")
    assert c.execute("SELECT count(*), count(DISTINCT mention_id) FROM out").fetchone() == (3, 3)


def test_the_bundle_includes_only_job_files_that_exist():
    root = pathlib.Path(__file__).resolve().parents[3]
    inc = re.findall(r"^\s+-\s+(jobs/\S+\.ya?ml)\s*$", (root / "databricks.yml").read_text(), re.M)
    assert inc and [p for p in inc if not (root / p).exists()] == []


# ---- the sentence picker (sentence.py, nightly.run_sentences, final.py step 1c) -----------------------------------------------
from utils.funder_matcher import sentence as SP  # noqa: E402


def test_the_sentence_key_is_deterministic_order_free_short_and_bounded(shx):
    za = SP.signature(shx, "DST", "funded by DST/NRF, South Africa")
    assert za == "s:ZA||" and SP.signature(shx, "DST", "SOUTH AFRICA's   DST/NRF  funded this") == za      # case, order, spaces
    assert SP.signature(shx, "NIH", "the National Institutes of Health (NIH) grant R01 CA123456") == "s:|11|"
    assert SP.signature(shx, "NIH", "the Norwegian School of Sport Sciences (NIH)") == "s:NO|12|"
    assert SP.signature(shx, "NIH", "NIH, Norway, and the US National Institutes of Health") == SP.signature(
        shx, "NIH", "the US National Institutes of Health and NIH, Norway")
    assert all(len(SP.signature(shx, n, t)) < 40 for n, t in (("DST", "DST South Africa"), ("NIH", "Norwegian School of Sport Sciences")))
    # nothing that tells the owners apart -> no key: the mention reads its name-level answer
    assert SP.signature(shx, "DST", "supported by DST") is None
    assert SP.signature(shx, "DST", "DST India and DST South Africa") is None             # every owner's country: tells nothing
    assert SP.signature(shx, "DST", "") is None
    assert SP.signature(shx, "H. Lundbeck A/S", "H. Lundbeck A/S, Denmark") is None        # one owner: never a sentence key
    assert SP.is_sentence_key("s:ZA|") and not SP.is_sentence_key("ZA") and not SP.is_sentence_key("*")


class SentenceEnv(FakeEnv):
    """FakeEnv plus the picker's statements: paper-text mentions with a context row (mention_id, work_id, name, sentence)."""

    def __init__(self, mentions, llm):
        super().__init__([], llm)
        self.mentions = mentions
        self.tables.update({"openalex.funders.funder_mention_context": []})

    def execute(self, q):
        self.sqls.append(q)
        m = re.match(r"\s*CREATE OR REPLACE TABLE (\S+) \(", q)                     # the build table, empty
        if m:
            self.tables[m.group(1)] = []
            return
        m = re.match(r"\s*CREATE OR REPLACE TABLE (\S+_input) AS", q)               # the candidates, one bucket
        if m:
            keep = {r["nm"] for r in self.views["fm_sig_names"]}
            self.tables[m.group(1)] = [dict(mention_id=x[0], work_id=x[1], name_key=K.name_key(x[2]), nm=x[2], ls="", sentence=x[3],
                                            cc=list(x[4]) if len(x) > 4 else [], part=0) for x in self.mentions if x[2] in keep]
            return
        m = re.match(r"\s*INSERT INTO (\S+) SELECT \*, current_timestamp\(\) AS built_at FROM (\w+)", q)
        if m:
            self.tables[m.group(1)] += [dict(r) for r in self.views[m.group(2)]]
            return
        m = re.match(r"\s*CREATE OR REPLACE TABLE (\S+) AS SELECT \* FROM (\S+)$", q)   # the swap
        if m:
            self.tables[m.group(1)] = list(self.tables[m.group(2)])
            return
        self.sqls.pop()
        super().execute(q)

    def sql(self, q):
        if q.startswith("DESCRIBE openalex.funders.funder_mention_context"):
            return [dict(col_name=c) for c in ("mention_id", "source", "sentence", "list_string")]
        if "SELECT DISTINCT trim(f.funder_name) nm" in q:
            return [dict(nm=n, ls="") for n in sorted({x[2] for x in self.mentions})]
        m = re.search(r"SELECT part, count\(\*\) n FROM (\S+) GROUP BY part", q)
        if m:
            rows = self.tables[m.group(1)]
            return [dict(part=0, n=len(rows))] if rows else []
        m = re.search(r"SELECT mention_id, work_id, name_key, nm, ls, sentence, cc FROM (\S+) WHERE part IN", q)
        if m:
            return [dict(r) for r in self.tables[m.group(1)]]
        if "min(mention_id) rep FROM" in q:
            sig = self.tables["openalex.funders.funder_mention_signature"]
            done = {(r["name_key"], r["context_key"]) for r in self.tables.get(re.search(r"LEFT ANTI JOIN (\S+) a", q).group(1), [])} if "ANTI" in q else set()
            g = {}
            for r in sig:
                k = (r["name_key"], r["context_key"], tuple(r["owner_countries"]))
                g.setdefault(k, []).append(r["mention_id"])
            return [dict(name_key=k[0], context_key=k[1], owner_countries=list(k[2]), n=len(v), rep=min(v))
                    for k, v in sorted(g.items()) if (k[0], k[1]) not in done]
        if "JOIN fm_sq_rep q" in q:
            reps = {r["mention_id"] for r in self.views["fm_sq_rep"]}
            return [dict(mention_id=x[0], name=x[2], list_string=None, sentence=x[3], title="A paper", cc=list(x[4]) if len(x) > 4 else ["US"])
                    for x in self.mentions if x[0] in reps]
        return super().sql(q)


def _shx_env(shx, mentions, llm):
    env = SentenceEnv(mentions, llm)
    orig = env.sql

    def sql(q):                       # the catalogue of the shared-name fixture, not the module's
        if "SELECT name_key, raw_key, funder_id FROM" in q:
            return [dict(name_key=a, raw_key=b, funder_id=c) for a, b, c in shx_names()]
        if "WITH rr AS" in q:
            return [dict(d, ror_key=None, ror_name=None) for d in SH]
        if "SELECT funder_id, ancestor_id, depth" in q:
            return [dict(funder_id=a, ancestor_id=b, depth=c) for a, b, c in SH_LINEAGE]
        return orig(q)
    env.sql = sql
    return env


def shx_names():
    return [(K.name_key(r), r, f) for f, r in ((d["funder_id"], n.lower()) for d in SH for n in [d["display_name"]] + d["other_names"])]


def _by_country(prompt):
    """The picker as a stub: South Africa in the funding text -> South Africa's DST, India -> India's; 'Sport Sciences' -> F12."""
    text = re.search(r"<<<(.*)>>>", prompt, re.S).group(1)
    pick = "F14" if "South Africa" in text else "F13" if "India" in text else "F12" if "Sport" in text else None
    if "garbled" in text:
        return dict(reply="no idea", err=None)
    return dict(reply=json.dumps({"status": "match" if pick else "unsure", "ids": [pick] if pick else [], "why": "the text"}), err=None)


def test_two_sentences_naming_different_countries_get_different_keys_and_answers(shx):
    M = [("m1", 1, "DST", "funded by DST/NRF, South Africa"), ("m2", 2, "DST", "the Department of Science and Technology (DST), India"),
         ("m3", 3, "DST", "DST/NRF South Africa again"),        # same key as m1: one ask for both
         ("m4", 4, "DST", "supported by DST")]                  # no signature: no key, the name-level answer
    env = _shx_env(shx, M, _by_country)
    tot, _, _ = N.run_sentences(env, N.Tables(), D.Settings(), shx, "dev.answers", "dev.answers_attempts", "nightly", 100, (30, 1e12), 1000, 8,
                                25.0, 0.0, 0.0, log=lambda *_: None)
    sig = {r["mention_id"]: r["context_key"] for r in env.tables["openalex.funders.funder_mention_signature"]}
    assert sig == {"m1": "s:ZA||", "m2": "s:IN||", "m3": "s:ZA||"}
    got = {r["context_key"]: r for r in env.tables["dev.answers"]}
    assert set(got) == {"s:ZA||", "s:IN||"} and got["s:ZA||"]["funder_ids"] == [14] and got["s:IN||"]["funder_ids"] == [13]
    assert got["s:ZA||"]["mentions"] == 2 and got["s:ZA||"]["decider"] == "sentence" and got["s:ZA||"]["owner_countries"] == ["IN", "ZA"]
    assert got["s:ZA||"]["matcher_version"] == f"s1/{D.LLM_ENDPOINT}/{SP.PICK_VERSION}/defaults" and SP.PICK_VERSION == "3eac7a32"
    assert sum("FROM fm_prompts" in q for q in env.sqls) == 1 and tot["sentence:match"] == 2


def test_the_picker_restarts_safely_and_stops_after_failed_asks(shx):
    M = [("m1", 1, "DST", "DST/NRF, South Africa"), ("m5", 5, "NIH", "garbled Norwegian School of Sport Sciences text (NIH)")]
    env = _shx_env(shx, M, _by_country)
    args = (N.Tables(), D.Settings(), shx, "dev.answers", "dev.answers_attempts", "nightly", 100, (30, 1e12), 1000, 8, 25.0, 0.0, 0.0)
    N.run_sentences(env, *args, log=lambda *_: None)
    assert [r["context_key"] for r in env.tables["dev.answers"]] == ["s:ZA||"]          # the unread reply gets no row
    asked = []
    env.llm = lambda p: (asked.append(re.search(r'Name as printed: "([^"]+)"', p).group(1)), _by_country(p))[1]
    N.run_sentences(env, *args, log=lambda *_: None)
    assert asked == ["NIH"] and len(env.tables["dev.answers"]) == 1                    # only the key with no row is asked again
    asked.clear()
    N.run_sentences(env, *args, log=lambda *_: None)                                    # third failed ask: stored as no answer
    nih = [r for r in env.tables["dev.answers"] if r["name_key"] == K.name_key("NIH")]
    assert asked == ["NIH"] and nih[0]["decider"] == "llm_failed" and nih[0]["context_key"] == "s:NO|12|"
    asked.clear()
    N.run_sentences(env, *args, log=lambda *_: None)
    assert asked == [] and len(env.tables["dev.answers"]) == 2


def test_a_sentence_answer_never_counts_as_a_name_level_answer(shx):
    env = _shx_env(shx, [], _by_country)
    env.tables["dev.answers"] = [dict(name_key="dst", context_key="s:ZA|", owner_countries=["IN", "ZA"])]
    item = dict(name_key="dst", context_key="ZA", owner_countries=["IN", "ZA"])
    star = dict(name_key="dst", context_key="*", owner_countries=[])
    assert N._drop_done(env, "dev.answers", [item, star]) == [item, star]               # both still asked at name level
    env.tables["dev.answers"].append(dict(name_key="dst", context_key="ZA", owner_countries=["IN", "ZA"]))
    assert N._drop_done(env, "dev.answers", [item]) == []


def _final_db(duckdb):
    c = duckdb.connect()
    c.execute("ATTACH ':memory:' AS openalex")
    c.execute("CREATE SCHEMA openalex.awards")
    c.execute("CREATE MACRO openalex.awards.award_norm_key(f, a, side) AS CASE WHEN f = 11 THEN lower(regexp_extract(a, '([A-Za-z]{2}[0-9]{6})', 1)) "
              "ELSE lower(regexp_replace(a, '[^A-Za-z0-9]', '', 'g')) END")
    c.execute("CREATE MACRO openalex.awards.award_id_is_weak(f, a) AS false")
    c.execute("CREATE TABLE rules (mention_id VARCHAR, source VARCHAR, funder_id BIGINT, resolution_path VARCHAR, hold_reason VARCHAR, "
              "ror_funder_id BIGINT, confirmed_by VARCHAR)")
    c.execute("CREATE TABLE mentions (mention_id VARCHAR, source VARCHAR, work_id BIGINT, funder_name VARCHAR, name_key VARCHAR)")
    c.execute("CREATE TABLE wc (work_id BIGINT, country_code VARCHAR)")
    c.execute("CREATE TABLE answers (name_key VARCHAR, context_key VARCHAR, owner_countries VARCHAR[], funder_ids BIGINT[], status VARCHAR, decider VARCHAR, run_at TIMESTAMP DEFAULT TIMESTAMP '2026-11-24 00:00:00')")
    c.execute("CREATE TABLE cat (funder_id BIGINT, ror_key VARCHAR, family_id VARCHAR, country_code VARCHAR)")
    c.execute("CREATE TABLE numbers (mention_id VARCHAR, award_id VARCHAR)")
    c.execute("CREATE TABLE names (name_key VARCHAR, raw_key VARCHAR, funder_id BIGINT)")
    c.execute("CREATE TABLE registry (funder_id BIGINT, award_key VARCHAR)")
    c.execute("CREATE TABLE sig (mention_id VARCHAR, source VARCHAR, context_key VARCHAR)")
    c.executemany("INSERT INTO cat VALUES (?, NULL, ?, NULL)", [(f, f"fam{f}") for f in (11, 12, 13, 14)])
    c.executemany("INSERT INTO names VALUES (?, ?, ?)", [("dst", "dst", 13), ("dst", "dst", 14), ("nih", "nih", 11), ("nih", "nih", 12)])
    c.executemany("INSERT INTO registry VALUES (?, ?)", [(11, "ca123456")])
    return c


def test_a_bounded_key_answer_serves_only_its_own_mentions_and_deposits_still_read_the_name_level_answer():
    duckdb = pytest.importorskip("duckdb")
    from utils.funder_matcher.final import final_sql
    c = _final_db(duckdb)
    M = [("f1", "fulltext", 1, "DST", "dst"),   # sentence key s:ZA|, answered: South Africa's DST
         ("f2", "fulltext", 1, "DST", "dst"),   # paper text with no sentence key: the name-level answer, as before
         ("d1", "crossref", 1, "DST", "dst"),   # a deposit of the same name: the name-level answer, whatever the s: row says
         ("d2", "datacite", 2, "DST", "dst"),
         ("f3", "fulltext", 1, "DST", "dst"),   # sentence key s:IN|, not answered yet: waits (no answer, matcher_status null)
         ("f4", "fulltext", 1, "DST", "dst"),   # sentence key s:XX|, the picker was unsure: the name-level answer
         ("f5", "fulltext", 3, "NIH", "nih"),   # sentence key and an answer, but a number in one owner's records: number owner
         ("x1", "crossref", 1, "DST", "dst")]   # a deposit mention whose id a stray signature row carries: still name-level
    c.executemany("INSERT INTO rules VALUES (?, ?, NULL, NULL, NULL, NULL, NULL)", [(m, s) for m, s, *_ in M])
    c.executemany("INSERT INTO mentions VALUES (?, ?, ?, ?, ?)", M)
    c.executemany("INSERT INTO wc VALUES (?, ?)", [(1, "ZA"), (2, "ZA"), (3, "NO")])
    c.executemany("INSERT INTO sig VALUES (?, ?, ?)", [("f1", "fulltext", "s:ZA|"), ("f3", "fulltext", "s:IN|"), ("f4", "fulltext", "s:XX|"),
                                                      ("f5", "fulltext", "s:NO|12"), ("x1", "crossref", "s:ZA|")])
    c.executemany("INSERT INTO numbers VALUES (?, ?)", [("f5", "R01 CA123456")])
    # the name-level row for authors in South Africa says India's DST (Kyle's call 3 gone wrong); the bounded rows are newer
    c.execute("INSERT INTO answers VALUES ('dst', 'ZA', ['IN', 'ZA'], [13], 'match', 'llm', TIMESTAMP '2026-11-24 00:00:00')")
    c.execute("INSERT INTO answers VALUES ('dst', 's:ZA|', ['IN', 'ZA'], [14], 'match', 'sentence', TIMESTAMP '2026-11-30 00:00:00')")
    c.execute("INSERT INTO answers VALUES ('dst', 's:XX|', ['IN', 'ZA'], [], 'unsure', 'sentence', TIMESTAMP '2026-11-30 00:00:00')")
    c.execute("INSERT INTO answers VALUES ('nih', 'NO', ['NO', 'US'], [12], 'match', 'llm', TIMESTAMP '2026-11-24 00:00:00')")
    c.execute("INSERT INTO answers VALUES ('nih', 's:NO|12', ['NO', 'US'], [12], 'match', 'sentence', TIMESTAMP '2026-11-30 00:00:00')")
    dk = lambda q: _duck(q).replace("'[^A-Za-z0-9]', '')", "'[^A-Za-z0-9]', '', 'g')")

    def run(**kw):
        c.execute(dk(final_sql("rules", "mentions", "wc", "answers", "out", "cat", "numbers", "names", "registry", **kw)))
        return {r[0]: r[1:] for r in c.execute("SELECT mention_id, funder_id, resolution_path, hold_reason, matcher_status FROM out").fetchall()}
    on = run(signature="sig", sentence_picker=True)
    assert on["f1"] == (14, "matcher sentence", None, "match")
    for m in ("f2", "d1", "d2", "f4", "x1"):
        assert on[m] == (13, "matcher llm", None, "match"), m
    assert on["f3"] == (None, "rules (awaiting the sentence answer)", "awaiting_matcher", None)
    assert on["f5"][:2] == (11, "number owner")
    off = run(signature="sig", sentence_picker=False)
    assert {m: v for m, v in off.items() if m != "f5"} == {m: (13, "matcher llm", None, "match") for m in on if m != "f5"}
    # switched off, the statement is the one before the step existed, byte for byte
    assert final_sql("rules", "mentions", "wc", "answers", "out", "cat", "numbers", "names", "registry", signature="sig",
                     sentence_picker=False) == final_sql("rules", "mentions", "wc", "answers", "out", "cat", "numbers", "names", "registry")
    # every mention without a sentence key reads exactly what it reads with the picker off (gate 3, in small)
    assert all(on[m] == off[m] for m in ("f2", "d1", "d2", "f4", "x1"))
    assert c.execute("SELECT count(*), count(DISTINCT mention_id) FROM out").fetchone() == (8, 8)


def test_us_in_capitals_is_the_country_and_the_pronoun_is_not():
    # "US NIH" (pdf-leg's night one) named its country only as "US"
    for t in ("US NIH grant R01 EY019470", "the USA", "U.S. National Institutes of Health", "U.S.A.", "the United States"):
        assert SP.countries_in(t) == ["US"], t
    for t in ("this work helped us", "a gift of US$ 50,000", "Us and them", "focus", "USDA"):
        assert SP.countries_in(t) == [], t


def test_a_mention_with_a_grant_number_keeps_its_sentence_key(shx):
    # pdf-leg's night one: "Portuguese national funds ... Fundação para a Ciência e Tecnologia ... PTDC/MAR-EST/5880/2014"
    # lost its key to the number step, which then declined it in final; neither decided. The key build no longer looks at
    # numbers: final's step 1b goes first, and where it declines, the key answers.
    M = [("m1", 1, "DST", "funded by DST/NRF, South Africa, grant 12345678")]
    env = _shx_env(shx, M, _by_country)
    env.tables.update({t: [] for t in ("openalex.funders.funder_mention_numbers", "openalex.funders.funder_resolver_names",
                                       "openalex.funders.funder_registry_keys")})
    N.build_signatures(env, N.Tables(), shx, D.Settings(), log=lambda *_: None)
    assert {r["mention_id"]: r["context_key"] for r in env.tables["openalex.funders.funder_mention_signature"]} == {"m1": "s:ZA||"}
    assert not any("funder_mention_numbers" in q or "funder_registry_keys" in q for q in env.sqls)


def test_a_re_parse_wave_stops_the_picker_before_it_keys_anything(shx, monkeypatch):
    M = [("m1", 1, "DST", "funded by DST/NRF, South Africa"), ("m2", 2, "DST", "the DST, India")]
    env = _shx_env(shx, M, _by_country)
    N.build_signatures(env, N.Tables(), shx, D.Settings(), log=lambda *_: None)
    before = list(env.tables["openalex.funders.funder_mention_signature"])
    assert len(before) == 2
    monkeypatch.setattr(N, "SIG_MAX_ROWS", 1)
    with pytest.raises(RuntimeError, match="re-parse wave"):
        N.build_signatures(env, N.Tables(), shx, D.Settings(), log=lambda *_: None)
    assert env.tables["openalex.funders.funder_mention_signature"] == before          # last night's keys stay


def test_the_authors_countries_split_a_sentence_key_but_never_make_one(shx):
    za = "funded by DST/NRF, South Africa"
    assert SP.signature(shx, "DST", za, authors=["ZA", "US"]) == "s:ZA||ZA"          # only the owners' countries count
    assert SP.signature(shx, "DST", za, authors=["IN"]) == "s:ZA||IN"
    assert SP.signature(shx, "DST", "supported by DST", authors=["ZA"]) is None         # the authors alone: no key
    M = [("m1", 1, "DST", za, ["ZA"]), ("m2", 2, "DST", za, ["IN"]), ("m3", 3, "DST", za, ["ZA", "FR"])]
    asked = []
    env = _shx_env(shx, M, lambda p: (asked.append(p), _by_country(p))[1])
    N.run_sentences(env, N.Tables(), D.Settings(), shx, "dev.answers", "dev.answers_attempts", "nightly", 100, (30, 1e12), 1000, 8,
                    25.0, 0.0, 0.0, log=lambda *_: None)
    sig = {r["mention_id"]: r["context_key"] for r in env.tables["openalex.funders.funder_mention_signature"]}
    assert sig == {"m1": "s:ZA||ZA", "m2": "s:ZA||IN", "m3": "s:ZA||ZA"}               # m1 and m3: one key, one ask
    assert len(asked) == 2 and sorted(r["context_key"] for r in env.tables["dev.answers"]) == ["s:ZA||IN", "s:ZA||ZA"]


def test_spelled_out_names_compare_without_connector_words_and_not_inside_the_printed_name():
    fs = [dict(funder_id=1, display_name="Ministério da Educação", other_names=["MEC"], country_code="BR", works_count=9000),
          dict(funder_id=2, display_name="Ministério da Educação e Ciência", other_names=["MEC"], country_code="PT", works_count=3000),
          dict(funder_id=3, display_name="Ministerio de Educación y Ciencia", other_names=["MEC"], country_code="ES", works_count=8000),
          dict(funder_id=4, display_name="U.S. Department of Health and Human Services", other_names=["Department of Health and Human Services"],
               country_code="US", works_count=900000),
          dict(funder_id=5, display_name="Iowa Department of Health and Human Services", other_names=["Health & Human Services",
               "Department of Health and Human Services"], country_code="US", works_count=900),
          dict(funder_id=6, display_name="Department of Health and Human Services, Victoria", other_names=["Department of Health and Human Services"],
               country_code="AU", works_count=2000),
          dict(funder_id=7, display_name="AstraZeneca", other_names=[], country_code="GB", works_count=50000),
          dict(funder_id=8, display_name="AstraZeneca Mölndal", other_names=["AstraZeneca (Sweden)", "AstraZeneca"], country_code="SE", works_count=500)]
    raw = [(d["funder_id"], n.lower()) for d in fs for n in [d["display_name"]] + d["other_names"]]
    x = Index([(K.name_key(r), r, f) for f, r in raw], [dict(d, ror_key=None, ror_name=None) for d in fs], [])
    # Portugal's record is spelled with one more "da": a key of its own, not Brazil's
    assert SP.signature(x, "MEC", "MEC -Ministério da Educação e da Ciência") == "s:|2|"
    assert SP.signature(x, "MEC", "MEC -Ministério da Educação e Cultura") == "s:|1|"
    assert SP.signature(x, "MEC", "ME -Ministério da Educação MEC -Ministério da Educação e da Ciência") == "s:|1,2|"
    # an alias that is part of the printed name says nothing; the US department spelled out does
    assert SP.signature(x, "Department of Health and Human Services", "the views of the Department of Health and Human Services") is None
    assert SP.signature(x, "Department of Health and Human Services", "U.S.Department of Health and Human Services") == "s:|4|"
    # "AstraZeneca, Swedish Rheumatism Association" spells out no "AstraZeneca (Sweden)" (only the country word counts)
    assert SP.signature(x, "AstraZeneca", "AstraZeneca, Swedish Rheumatism Association, Karolinska Institutet") == "s:SE||"


def _lundbeck_item():
    n = "H. Lundbeck A/S"
    return [dict(name_key=K.name_key(n), context_key="*", owner_countries=[], name=n, mode_name=n, countries=[], rule_ids=[], mentions=1)]


def _merges(env):
    """The answers table's MERGEs in order: which kind of key each wrote."""
    out = []
    orig = env.execute

    def execute(q):
        if q.lstrip().startswith("MERGE INTO dev.answers t USING (SELECT *"):
            out.append(sorted({"s" if SP.is_sentence_key(r["context_key"]) else "name" for r in env.views["fm_chunk"]}))
        orig(q)
    env.execute = execute
    return out


def test_keys_waiting_are_asked_first_and_the_names_get_the_time_left(shx, monkeypatch):
    monkeypatch.setattr(N, "queue_nightly", lambda *a, **k: _lundbeck_item())
    env = _shx_env(shx, [("m1", 1, "DST", "funded by DST/NRF, South Africa")], _by_country)
    order = _merges(env)
    tot = N.run(env, N.Tables(answers="dev.answers"), D.Settings(sentence_picker=True), max_minutes=45, refresh_cache=False, log=lambda *_: None)
    assert order == [["s"], ["name"]]                   # the sentence key first, then the name-level answer
    assert tot["sentence:match"] == 1 and tot["exact"] == 1 and tot["cut_by_time"] == 0
    got = {r["context_key"]: r["funder_ids"] for r in env.tables["dev.answers"]}
    assert got == {"s:ZA||": [14], "*": [15]}


def test_no_keys_waiting_the_names_run_as_before_the_picker(shx, monkeypatch):
    monkeypatch.setattr(N, "queue_nightly", lambda *a, **k: _lundbeck_item())
    runs = {}
    for on in (True, False):
        env = _shx_env(shx, [], _by_country)            # no paper text with a sentence: no key
        tot = N.run(env, N.Tables(answers="dev.answers"), D.Settings(sentence_picker=on), max_minutes=45, refresh_cache=False,
                    log=lambda *_: None)
        runs[on] = ([{k: v for k, v in r.items() if k not in ("run_at", "matcher_version")} for r in env.tables["dev.answers"]], tot)
        assert not any("FROM fm_prompts" in q for q in env.sqls)
        # the stamp names a switch only when it is off its default (Settings.tag)
        assert {r["matcher_version"] for r in env.tables["dev.answers"]} == {N.version(D.Settings(sentence_picker=on))}
    assert runs[True][0] == runs[False][0] and runs[True][1]["exact"] == runs[False][1]["exact"] == 1
    assert runs[True][1]["cut_by_time"] == runs[False][1]["cut_by_time"] == 0


def test_the_sentence_picker_ships_off():
    """cos, 30 Nov: paper text keeps Tag PDF Awards' list until a fresh blind passes, so the picker is off by default everywhere."""
    import inspect
    from utils.funder_matcher import final as F
    assert D.Settings().sentence_picker is False
    assert inspect.signature(F.final_sql).parameters["sentence_picker"].default is False
    assert inspect.signature(N.write_final).parameters["sentence_picker"].default is False
    nb = (pathlib.Path(__file__).resolve().parents[3] / "notebooks/funders/FunderMatcherNightly.py").read_text()
    assert 'dbutils.widgets.text("sentence_picker", "false",' in nb
