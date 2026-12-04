"""Funder Claim Verdicts (utils/funder_matcher/claims.py, final.py step 1d), in DuckDB: who is in scope, the first night's
pending state as the tagger sees it, which verdicts decide, the off switch, and the job's queue (oldest first, one ask per
inputs, restart, three failures, the start date)."""
import json
import os
import re
import sys

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")))
from utils.funder_matcher import claims as CV  # noqa: E402
from utils.funder_matcher import keys as K  # noqa: E402
from utils.funder_matcher import nightly as N  # noqa: E402
from utils.funder_matcher.final import claim_scope_sql, final_sql  # noqa: E402
from utils.funder_matcher.index import Index  # noqa: E402

duckdb = pytest.importorskip("duckdb")
SINCE = "2026-12-03"
FUNDERS = [dict(funder_id=11, display_name="National Institutes of Health", other_names=["NIH"], country_code="US", works_count=2345186),
           dict(funder_id=12, display_name="Norges Idrettshøgskole", other_names=["NIH"], country_code="NO", works_count=930),
           dict(funder_id=13, display_name="Department of Science and Technology, India", other_names=["DST"], country_code="IN", works_count=241894),
           dict(funder_id=14, display_name="Department of Science and Technology, South Africa", other_names=["DST"], country_code="ZA", works_count=2197),
           dict(funder_id=15, display_name="Wellcome Trust", other_names=["Wellcome"], country_code="GB", works_count=90000)]
NAMES = [("nih", "nih", 11), ("nih", "nih", 12), ("dst", "dst", 13), ("dst", "dst", 14), ("wellcome", "wellcome", 15)]


def duck(sql):
    """The Spark SQL in DuckDB's words."""
    for a, b in (("* EXCEPT (", "* EXCLUDE ("), ("collect_set(", "list(DISTINCT "), ("array_sort(", "list_sort("),
                 ("array_contains(", "list_contains("), ("array_join(", "array_to_string("), ("array_intersect(", "list_intersect("),
                 ("try_element_at(", "list_extract("), ("array()", "CAST([] AS VARCHAR[])"), ("ARRAY<BIGINT>", "BIGINT[]"),
                 ("'[^A-Za-z0-9]', '')", "'[^A-Za-z0-9]', '', 'g')")):
        sql = sql.replace(a, b)
    return sql


def db():
    c = duckdb.connect()
    c.execute("ATTACH ':memory:' AS openalex")
    for s in ("awards", "funders"):
        c.execute(f"CREATE SCHEMA openalex.{s}")
    c.execute("CREATE MACRO openalex.awards.award_norm_key(f, a, side) AS lower(regexp_replace(a, '[^A-Za-z0-9]', '', 'g'))")
    c.execute("CREATE MACRO openalex.awards.award_id_is_weak(f, a) AS false")
    c.execute("CREATE MACRO openalex.funders.funder_name_key(x) AS lower(x)")
    c.execute("CREATE MACRO sha2(x, n) AS sha256(x)")
    c.execute("CREATE TABLE rules (mention_id VARCHAR, source VARCHAR, funder_id BIGINT, resolution_path VARCHAR, hold_reason VARCHAR, "
              "ror_funder_id BIGINT, confirmed_by VARCHAR)")
    c.execute("CREATE TABLE mentions (mention_id VARCHAR, source VARCHAR, work_id BIGINT, funder_name VARCHAR, name_key VARCHAR)")
    c.execute("CREATE TABLE ctx (mention_id VARCHAR, source VARCHAR, sentence VARCHAR, list_string VARCHAR)")
    c.execute("CREATE TABLE claims (mention_id VARCHAR, found_at TIMESTAMP)")
    c.execute("CREATE TABLE wc (work_id BIGINT, country_code VARCHAR)")
    c.execute("CREATE TABLE answers (name_key VARCHAR, context_key VARCHAR, owner_countries VARCHAR[], funder_ids BIGINT[], status VARCHAR, "
              "decider VARCHAR, run_at TIMESTAMP DEFAULT TIMESTAMP '2026-11-24 00:00:00')")
    c.execute("CREATE TABLE cat (funder_id BIGINT, family_id VARCHAR, country_code VARCHAR)")
    c.execute("CREATE TABLE numbers (mention_id VARCHAR, award_id VARCHAR)")
    c.execute("CREATE TABLE names (name_key VARCHAR, raw_key VARCHAR, funder_id BIGINT)")
    c.execute("CREATE TABLE registry (funder_id BIGINT, award_key VARCHAR)")
    c.execute("CREATE TABLE works (id BIGINT, title VARCHAR)")
    c.execute("CREATE TABLE keep (name VARCHAR, id VARCHAR)")
    c.execute(duck(CV.VERDICTS_DDL.format(t="verdicts")))
    c.executemany("INSERT INTO cat VALUES (?, ?, ?)", [(d["funder_id"], f"G{d['funder_id']}", d["country_code"]) for d in FUNDERS])
    c.executemany("INSERT INTO names VALUES (?, ?, ?)", NAMES)
    c.execute("INSERT INTO registry VALUES (11, 'ca123456')")
    return c


def add(c, mid, name, sentence, source="fulltext", work=1, found="2026-12-05", ls=None, rules=(None, None, None)):
    c.execute("INSERT INTO mentions VALUES (?, ?, ?, ?, ?)", (mid, source, work, name, K.name_key(name) or name.lower()))
    c.execute("INSERT INTO rules VALUES (?, ?, ?, ?, ?, NULL, NULL)", (mid, source, *rules))
    if source == "fulltext":
        c.execute("INSERT INTO ctx VALUES (?, 'fulltext', ?, ?)", (mid, sentence, ls or name))
        c.execute("INSERT INTO claims VALUES (?, ?)", (mid, found))


def shas(c):
    q = f"WITH {claim_scope_sql('rules', 'mentions', 'ctx', 'names', 'openalex.funders.funder_name_key', 'wc', 'cat', 'claims', SINCE, 'answers', 'keep')} " \
        f"z AS (SELECT 1) SELECT mention_id, inputs_sha, work_id, name_key, arm, owners FROM cs"
    return {r[0]: r[1:] for r in c.execute(duck(q)).fetchall()}


def verdict(c, mid, sha, v, ids=(), at="2026-12-06 00:00:00"):
    c.execute("INSERT INTO verdicts VALUES (?, 1, 'fulltext', 'nih', ?, ?, ?, 'why', 'judge', 'c1', ?)", (mid, sha, v, list(ids), at))


def final(c, on=True, **kw):
    cv = dict(claim_verdicts=True, verdicts="verdicts", claims="claims", since=SINCE, keep_list="keep") if on else {}
    c.execute(duck(final_sql("rules", "mentions", "wc", "answers", "out", "cat", "numbers", "names", "registry", context="ctx",
                             name_key_fn="openalex.funders.funder_name_key", **cv, **kw)))
    return {r[0]: r[1:] for r in c.execute("SELECT mention_id, funder_id, resolution_path, hold_reason, matcher_status FROM out").fetchall()}


def tagger(row):
    """pdf-leg's reader rule: link a funder with no hold; wait while matcher_status is null; else the claim is dropped."""
    fid, path, hold, status = row
    return "link" if fid is not None and hold is None else "wait" if status is None else "drop"


def test_a_shared_name_claims_first_night_waits_for_its_verdict_and_the_tagger_keeps_it_queued():
    c = db()
    add(c, "f1", "NIH", "Supported by NIH grant 12.")
    add(c, "f2", "NIH", "Funded by the NIH (Norway).", work=2)
    c.execute("INSERT INTO wc VALUES (1, 'NO')")
    # the name-level answer is served for Norwegian authors: without step 1d the tagger would keep it for good on night one
    c.execute("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES ('nih', 'NO', ['NO', 'US'], [12], 'match', 'llm')")
    c.execute("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES ('nih', '', ['NO', 'US'], [11], 'match', 'llm')")
    got = final(c)
    for m in ("f1", "f2"):
        assert got[m] == (None, "rules (awaiting the claim verdict)", "awaiting_matcher", None), m
        assert tagger(got[m]) == "wait"
    off = final(c, on=False)
    assert off["f1"] == (12, "matcher llm", None, "match") and tagger(off["f1"]) == "link"


def test_which_verdicts_decide_and_which_give_way_to_the_name_level_answer():
    c = db()
    for i in range(1, 9):
        add(c, f"f{i}", "NIH", f"Sentence {i} with NIH.", work=i)
    c.execute("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES ('nih', '', ['NO', 'US'], [11], 'match', 'llm')")
    h = shas(c)
    verdict(c, "f1", h["f1"][0], "match", [12])
    verdict(c, "f2", h["f2"][0], "none")
    verdict(c, "f3", h["f3"][0], "unsure")
    for k in range(3):
        verdict(c, "f4", h["f4"][0], "failed", at=f"2026-12-0{4 + k} 00:00:00")
    for k in range(2):
        verdict(c, "f5", h["f5"][0], "failed", at=f"2026-12-0{4 + k} 00:00:00")
    verdict(c, "f6", "an-old-sentence's-sha", "match", [12])       # the sentence changed since: that verdict is not read
    verdict(c, "f7", h["f7"][0], "match", [99])                       # a funder no longer served
    verdict(c, "f8", h["f8"][0], "match", [11], at="2026-12-05 00:00:00")
    verdict(c, "f8", h["f8"][0], "not_a_funder", at="2026-12-06 00:00:00")   # the newest verdict wins
    got = final(c)
    pend = (None, "rules (awaiting the claim verdict)", "awaiting_matcher", None)
    assert got["f1"] == (12, "claim verdict", None, "match")
    assert got["f2"] == (None, "claim verdict", None, "none") and tagger(got["f2"]) == "drop"
    assert got["f3"] == (11, "matcher llm", None, "match")             # unsure: the name-level answer
    assert got["f4"] == (11, "matcher llm", None, "match")             # three failed asks: released
    assert got["f5"] == pend and got["f6"] == pend                     # two failed asks; a changed sentence
    assert got["f7"] == (11, "matcher llm", None, "match")
    assert got["f8"] == (None, "claim verdict", None, "not_a_funder")


def test_out_of_scope_mentions_never_read_a_verdict():
    c = db()
    add(c, "d1", "NIH", None, source="crossref")                                       # a deposit
    add(c, "w1", "Wellcome", "Funded by Wellcome.")                                     # a name one funder owns
    add(c, "o1", "NIH", "Funded by NIH.", found="2026-11-20")                           # found before the start date
    add(c, "r1", "NIH", "Funded by NIH.", rules=(11, "name table", None))               # the rules decide
    add(c, "n1", "NIH", "Funded by NIH, grant CA-123456.")                              # the number owner decides
    c.execute("INSERT INTO numbers VALUES ('n1', 'CA-123456')")
    c.execute("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES ('nih', '', ['NO', 'US'], [12], 'match', 'llm')")
    c.execute("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES ('wellcome', '*', [], [15], 'match', 'exact')")
    assert set(shas(c)) == {"n1"}                     # in the shared scope only n1; final's number owner then decides it
    for m in ("d1", "w1", "o1", "r1"):
        verdict(c, m, "x", "match", [11])               # stray rows: never read
    on, off = final(c), final(c, on=False)
    assert {m: v for m, v in on.items() if m != "n1"} == {m: v for m, v in off.items() if m != "n1"}
    assert on["n1"] == (11, "number owner", None, None) and tagger(on["n1"]) == "link" and on["r1"][:2] == (11, "name table")


def test_switched_off_the_statement_is_the_one_before_the_step():
    a = ("rules", "mentions", "wc", "answers", "out", "cat", "numbers", "names", "registry")
    kw = dict(context="ctx", name_key_fn="fn", lineage="lin")
    assert final_sql(*a, claim_verdicts=False, verdicts="v", claims="c", since=SINCE, **kw) == final_sql(*a, **kw)
    with pytest.raises(ValueError):
        final_sql(*a, claim_verdicts=True, verdicts="v", claims="c", since=SINCE, signature="s", sentence_picker=True, **kw)
    with pytest.raises(ValueError):
        final_sql(*a, claim_verdicts=True, verdicts="v", claims="c", since="2026-12-03'; DROP", **kw)


# ---- the job ---------------------------------------------------------------------------------------------------------------
class DuckEnv:
    def __init__(self, c):
        self.c = c

    def sql(self, q):
        cur = self.c.execute(duck(q))
        cols = ["col_name" if d[0] == "column_name" else d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]

    def execute(self, q):
        m = re.match(r"\s*CREATE TABLE IF NOT EXISTS (\S+)", q)
        if m and self.exists(m.group(1)):
            return
        self.c.execute(duck(q))

    def temp_view(self, name, rows, schema):
        cols = duck(re.sub(r"\bSTRING\b", "VARCHAR", schema))
        self.c.execute(f"CREATE OR REPLACE TABLE {name} ({cols})")
        if rows:
            self.c.executemany(f"INSERT INTO {name} VALUES ({', '.join('?' * len(rows[0]))})", [list(r) for r in rows])

    def exists(self, t):
        try:
            self.c.execute(f"SELECT 1 FROM {t} LIMIT 0")
            return True
        except Exception:
            return False


T = N.Tables(rules="rules", mentions="mentions", context="ctx", claims="claims", author_countries="wc", answers="answers",
             catalogue="cat", names="names", registry="registry", numbers="numbers", verdicts="verdicts", final="final", works="works",
             name_key_fn="openalex.funders.funder_name_key", lineage="lineage", keep_list="keep",
             signature="sig")


def test_before_the_jobs_first_run_the_table_is_absent_and_write_final_writes_in_scope_claims_pending():
    c = db()
    c.execute("DROP TABLE verdicts")
    c.execute("CREATE TABLE lineage (funder_id BIGINT, ancestor_id BIGINT, depth INT)")
    env = DuckEnv(c)
    add(c, "f1", "NIH", "Funded by NIH (Norway).")
    add(c, "o1", "NIH", "Funded by NIH.", work=2, found="2026-11-20")      # before the start date
    add(c, "d1", "NIH", None, source="crossref", work=3)
    add(c, "w1", "Wellcome", "Funded by Wellcome.", work=4)
    c.execute("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES ('nih', '', ['NO', 'US'], [11], 'match', 'llm')")
    c.execute("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES ('wellcome', '*', [], [15], 'match', 'exact')")
    rows = lambda: {r[0]: r[1:] for r in c.execute("SELECT mention_id, funder_id, resolution_path, hold_reason, matcher_status FROM final").fetchall()}
    N.write_final(env, T, claim_verdicts=False, log=lambda *_: None)
    off = rows()
    N.write_final(env, T, claim_verdicts=True, since=SINCE, log=lambda *_: None)
    on = rows()
    assert not env.exists("verdicts")                                      # Funder Names never creates it
    assert on["f1"] == (None, "rules (awaiting the claim verdict)", "awaiting_matcher", None)
    assert {m: v for m, v in on.items() if m != "f1"} == {m: v for m, v in off.items() if m != "f1"}


@pytest.fixture
def job(monkeypatch):
    ix = Index([(K.name_key(r), r, f) for f, r in ((d["funder_id"], n.lower()) for d in FUNDERS for n in [d["display_name"]] + d["other_names"])],
               [dict(d, ror_key=None, ror_name=None) for d in FUNDERS], [])
    monkeypatch.setattr(N, "load_index", lambda env, T, S: ix)
    asked = []

    def ask(env, prompts, parallel):
        out = {}
        for k, p in prompts:
            text = re.search(r"<<<(.*)>>>", p, re.S).group(1)
            asked.append(text)
            if "garbled" in text:
                out[k] = ("no idea", None)
            else:
                pick = "F12" if "Norway" in text else "F11"
                out[k] = (json.dumps({"status": "match", "ids": [pick], "why": "the text"}), None)
        return out
    monkeypatch.setattr(CV, "ask", ask)
    return asked


def run(env, **kw):
    return CV.run_verdicts(env, T, log=lambda *_: None, since=SINCE, **kw)          # pdf-leg's harness: fn(env, T, log=log, **options)


def test_before_the_tagger_has_staged_any_claim_the_job_stops_cleanly_and_makes_no_table(job):
    c = db()
    env = DuckEnv(c)
    c.execute("DROP TABLE claims")                                    # prod on the deploy day: Tag PDF Awards has not written it yet
    c.execute("DROP TABLE IF EXISTS verdicts")                        # and the job has never run
    said = []
    t = CV.run_verdicts(env, T, log=said.append, since=SINCE)
    assert t["in_scope_unanswered"] == 0 and t["asked"] == 0 and "claims" in t["skipped"]
    assert not env.exists(T.verdicts) and not env.exists(T.verdicts + "_queue")
    assert job == [] and any("nothing judged" in m for m in said)


def test_the_job_asks_the_oldest_claims_first_and_each_identical_input_once(job):
    c = db()
    env = DuckEnv(c)
    add(c, "a", "NIH", "Funded by NIH (Norway).", work=1, found="2026-12-07")
    add(c, "b", "NIH", "Funded by NIH, Bethesda.", work=2, found="2026-12-04")
    add(c, "c1", "NIH", "This work was supported by NIH.", work=3, found="2026-12-05")
    add(c, "c2", "NIH", "This work was supported by NIH.", work=4, found="2026-12-06")   # same inputs as c1 (no authors known)
    add(c, "old", "NIH", "Funded by NIH.", work=5, found="2026-11-01")                     # before the start date: never asked
    add(c, "dep", "NIH", None, source="crossref", work=6)
    t = run(env, llm_batch=1, max_claims=1)
    assert t["by_arm"] == {"shared": dict(claims=4, inputs=3, works=4, multi_work_inputs=1)}
    assert set(t["phase_s"]) == {"prep_s", "ask_s", "write_s"}       # where a batch's time goes
    assert t["asked"] == 1 and job == ["Funded by NIH, Bethesda."] and t["left_claims"] == 3 and "max_claims" in t["stopped_by"]
    t = run(env, llm_batch=1, max_claims=10)
    assert job[1:] == ["This work was supported by NIH.", "Funded by NIH (Norway)."]       # oldest first; c1 and c2 asked once
    got = {r[0]: (r[1], r[2]) for r in c.execute("SELECT mention_id, verdict, funder_ids FROM verdicts").fetchall()}
    assert got == {"b": ("match", [11]), "c1": ("match", [11]), "c2": ("match", [11]), "a": ("match", [12])}
    # a new claim with the same inputs takes the stored verdict, no ask; nothing left asks nothing
    add(c, "c3", "NIH", "This work was supported by NIH.", work=7, found="2026-12-08")
    t = run(env)
    assert t["asked"] == 0 and t["reused"] == 1 and len(job) == 3


def test_the_authors_countries_among_the_owners_split_identical_sentences(job):
    c = db()
    env = DuckEnv(c)
    add(c, "x1", "NIH", "This work was supported by NIH.", work=1)
    add(c, "x2", "NIH", "This work was supported by NIH.", work=2)
    c.executemany("INSERT INTO wc VALUES (?, ?)", [(1, "NO"), (2, "US"), (2, "LK")])
    h = shas(c)
    assert h["x1"][0] != h["x2"][0]
    c.execute("INSERT INTO wc VALUES (1, 'LK')")       # a non-owner's country does not change the inputs
    assert shas(c)["x1"][0] == h["x1"][0]
    run(env)
    assert len(job) == 2


def test_a_killed_run_resumes_without_re_asking_and_three_failures_release_the_claim(job, monkeypatch):
    c = db()
    env = DuckEnv(c)
    add(c, "k1", "NIH", "Funded by NIH, Bethesda.", work=1, found="2026-12-04")
    add(c, "k2", "NIH", "garbled NIH text", work=2, found="2026-12-05")
    real = CV.ask
    calls = []

    def dies_second(env_, prompts, parallel):
        calls.append(1)
        if len(calls) == 2:
            raise RuntimeError("killed")
        return real(env_, prompts, parallel)
    monkeypatch.setattr(CV, "ask", dies_second)
    with pytest.raises(RuntimeError):
        run(env, llm_batch=1)
    monkeypatch.setattr(CV, "ask", real)
    run(env, llm_batch=1)
    assert job == ["Funded by NIH, Bethesda.", "garbled NIH text"]       # k1 not asked again
    run(env), run(env), run(env)
    assert job.count("garbled NIH text") == 3                            # three failed asks, then never again
    assert c.execute("SELECT count(*) FROM verdicts WHERE mention_id = 'k2' AND verdict = 'failed'").fetchone()[0] == 3
    c.execute("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES ('nih', '', ['NO', 'US'], [11], 'match', 'llm')")
    assert final(c)["k2"] == (11, "matcher llm", None, "match")


def test_the_job_skips_what_the_last_final_answers_gave_the_number_owner(job):
    c = db()
    env = DuckEnv(c)
    add(c, "n1", "NIH", "Funded by NIH, grant CA-123456.")
    c.execute("CREATE TABLE final (mention_id VARCHAR, resolution_path VARCHAR)")
    c.execute("INSERT INTO final VALUES ('n1', 'number owner')")
    t = run(env)
    assert t["in_scope_unanswered"] == 0 and job == []


def test_the_job_calls_the_model_below_its_repartition():
    # a REPARTITION hint on the SELECT that calls ai_query repartitions its output: the calls ran in one partition (run 5:
    # about 4 a second). The repartition is a subquery under ai_query.
    q = CV.ask_sql(64)
    outer, inner = q.split("FROM (SELECT /*+ REPARTITION(64) */ k, prompt FROM cv_prompts) p")
    assert "ai_query(" in outer and "ai_query(" not in inner and "REPARTITION" not in outer



# ---- arms (b) and (c): on paper text the keep list's pair moves or leaves only on the claim's own evidence --------------------
def keep(c, name, fid):
    c.execute("INSERT INTO keep VALUES (?, ?)", (name, f"https://openalex.org/F{fid}"))


def test_arm_b_a_unique_name_answered_away_from_the_keep_lists_funder_is_judged_on_its_sentence():
    c = db()
    # "University of Oslo": the keep list says 21 (the university); the name level answered 22 (the hospital)
    c.executemany("INSERT INTO cat VALUES (?, ?, 'NO')", [(21, "G21"), (22, "G22")])
    c.execute("INSERT INTO names VALUES ('university of oslo', 'university of oslo', 22)")
    keep(c, "University of Oslo", 21)
    for i, m in enumerate(("o1", "o2", "o3")):
        add(c, m, "University of Oslo", f"Funded by the University of Oslo ({i}).", work=10 + i)
    add(c, "o4", "University of Oslo", "Funded by the University of Oslo (4).", work=20, ls="UiO")        # no keep-list row
    c.execute("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES ('university of oslo', '*', [], [22], 'match', 'exact')")
    h = shas(c)
    assert {m: h[m][3] for m in h} == {"o1": "moved", "o2": "moved", "o3": "moved"}
    assert h["o1"][4] == ["21", "22"]                       # the keep-list id, the name-level answer, the printed name's owners
    verdict(c, "o1", h["o1"][0], "match", [21])
    verdict(c, "o2", h["o2"][0], "none")
    got = final(c)
    assert got["o1"] == (21, "claim verdict", None, "match")
    assert got["o2"] == (None, "claim verdict", None, "none")
    assert got["o3"] == (None, "rules (awaiting the claim verdict)", "awaiting_matcher", None)
    assert got["o4"] == (22, "matcher exact", None, "match")          # no keep-list id: not in scope


def test_a_unique_name_answered_with_the_keep_lists_funder_is_not_in_scope_and_reads_no_verdict():
    c = db()
    keep(c, "Wellcome", 15)
    add(c, "w1", "Wellcome", "Funded by Wellcome.")
    c.execute("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES ('wellcome', '*', [], [15], 'match', 'exact')")
    assert shas(c) == {}
    verdict(c, "w1", "x", "none")
    assert final(c)["w1"] == (15, "matcher exact", None, "match")


def test_arm_c_a_name_level_none_where_the_keep_list_has_a_funder_is_judged_on_its_sentence():
    c = db()
    # "ISF ... grant 541/17": the keep list says the Israel Science Foundation (31); the name level answered none
    c.execute("INSERT INTO cat VALUES (31, 'G31', 'IL')")
    keep(c, "ISF", 31)
    add(c, "i1", "ISF", "Supported by the ISF (grant 541/17).")
    add(c, "i2", "ISF", "Supported by the ISF (grant 99/18).", work=2)
    add(c, "i3", "ESF", "Supported by the ESF.", work=3)                                    # a none with no keep-list row
    c.execute("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES ('isf', '*', [], [], 'none', 'llm')")
    c.execute("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES ('esf', '*', [], [], 'not_a_funder', 'llm')")
    h = shas(c)
    assert {m: h[m][3] for m in h} == {"i1": "dropped", "i2": "dropped"} and h["i1"][4] == ["31"]
    verdict(c, "i1", h["i1"][0], "match", [31])
    got = final(c)
    assert got["i1"] == (31, "claim verdict", None, "match")
    assert got["i2"] == (None, "rules (awaiting the claim verdict)", "awaiting_matcher", None)
    assert got["i3"] == (None, "matcher llm", None, "not_a_funder")


def test_the_shared_arm_keeps_its_inputs_when_the_keep_list_is_added():
    c = db()
    add(c, "f1", "NIH", "Supported by NIH grant 12.")
    before = shas(c)["f1"]
    keep(c, "NIH", 11)
    c.execute("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES ('nih', '', ['NO', 'US'], [12], 'match', 'llm')")
    after = shas(c)["f1"]
    assert after[0] == before[0] and after[3] == "shared"          # run 5's verdicts stay valid


def test_a_run_stopped_by_its_time_cap_leaves_the_rest_for_the_next_run_oldest_first(job, monkeypatch):
    c = db()
    env = DuckEnv(c)
    for i, day in enumerate(("04", "05", "06", "07")):
        add(c, f"t{i}", "NIH", f"Funded by NIH, sentence {i}.", work=i, found=f"2026-12-{day}")
    clock = [0.0]
    monkeypatch.setattr(CV.time, "time", lambda: clock[0])
    real = CV.ask

    def slow(env_, prompts, parallel):            # each ask takes a minute
        clock[0] += 60
        return real(env_, prompts, parallel)
    monkeypatch.setattr(CV, "ask", slow)
    t = run(env, llm_batch=1, max_minutes=1.5)
    assert t["asked"] == 2 and t["left_inputs"] == 2 and t["stopped_by"].startswith("max_minutes")
    # the run's last word: what it left, said only after the two verdicts it judged are in the table
    said = CV.unreached(t)
    assert "2 in-scope claims (2 inputs) were not reached" in said and "max_minutes" in said
    assert c.execute("SELECT count(*) FROM verdicts").fetchone()[0] == 2
    assert job == ["Funded by NIH, sentence 0.", "Funded by NIH, sentence 1."]
    add(c, "t9", "NIH", "Funded by NIH, sentence 9.", work=9, found="2026-12-08")      # a newer claim arrives
    t = run(env, llm_batch=1, max_minutes=1.5)
    assert job[2:] == ["Funded by NIH, sentence 2.", "Funded by NIH, sentence 3."] and t["left_inputs"] == 1


def test_a_run_that_reached_every_claim_ends_clean_and_the_notebook_raises_only_after_the_verdicts_are_written(job):
    c = db()
    env = DuckEnv(c)
    add(c, "a", "NIH", "Funded by NIH, Bethesda.", work=1, found="2026-12-04")
    t = run(env)
    assert t["left_claims"] == 0 and CV.unreached(t) is None
    src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "FunderClaimVerdicts.py")).read()
    assert src.index("CV.run_verdicts(") < src.index("CV.unreached(tot)") < src.index("raise RuntimeError(left") < src.index("dbutils.notebook.exit(str(tot))")


def test_the_jobs_budget_is_240_minutes_and_it_times_out_at_300():
    import inspect
    assert inspect.signature(CV.run_verdicts).parameters["max_minutes"].default == 240.0
    root = os.path.join(os.path.dirname(__file__), "..", "..", "..")
    y = open(os.path.join(root, "jobs", "funder_claim_verdicts.yaml")).read()
    assert 'max_minutes: "240"' in y and y.count("timeout_seconds: 18000") == 2 and "max_concurrent_runs: 1" in y
def test_the_deployed_default_is_on_and_forward_only_from_the_deploy_date():
    import inspect
    assert CV.SINCE == "2026-12-01"
    assert inspect.signature(N.write_final).parameters["claim_verdicts"].default is True
    nb = open(os.path.join(os.path.dirname(__file__), "..", "FunderMatcherNightly.py")).read()
    assert 'dbutils.widgets.text("claim_verdicts", "true"' in nb
