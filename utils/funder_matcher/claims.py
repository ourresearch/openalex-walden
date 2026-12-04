"""Funder Claim Verdicts (oxjob #2373): each paper-text claim on a shared name, judged on its own sentence.

Its own job, after Funder Names (notebooks/funders/FunderClaimVerdicts.py). In scope (final.claim_scope_sql, the one definition
final.py's step 1d reads too): a paper-text mention with a sentence, first found on or after the start date, that the rules do
not decide, whose printed name or keep-list string two or more funders own, and that the last final answers did not give to
the number owner. Each one is asked once per inputs (inputs_sha: prompt version, name key, raw sentence, the authors' countries
among the owners' countries, the owners), oldest claim first; identical inputs are asked once and the verdict is written to
every mention that has them (in this run, or later from a stored verdict). The prompt is the sentence picker's
(sentence.PICK_HEAD, unchanged) with the owners' cards. Verdicts are appended to one table (Tables.verdicts), never to
funder_name_answers. A failed or unread reply is a 'failed' row; after three, the claim is released to the name-level answer.
Restart-safe: verdicts are written a batch at a time and the queue is recomputed from them, so a killed run resumes without
re-asking. The next Funder Names run's write_final reads them (final.py step 1d): until then the claim waits (hold
'awaiting_matcher'), so a work with an in-scope claim is linked one Funder Names run later than one without.
"""
import time

from . import decide as D
from . import nightly as N
from . import sentence as SP
from .final import CLAIM_VERSION, claim_scope_sql

# the start date: claims first found on or after it are judged (forward only; older claims keep the name-level answer). Both
# notebooks read it by default, so Funder Names' step 1d and this job cannot disagree. The deploy date.
SINCE = "2026-12-01"
VERDICTS_DDL = """CREATE TABLE IF NOT EXISTS {t} (mention_id STRING NOT NULL, work_id BIGINT, source STRING, name_key STRING,
  inputs_sha STRING NOT NULL, verdict STRING NOT NULL, funder_ids ARRAY<BIGINT>, why STRING, judge STRING, judge_version STRING,
  decided_at TIMESTAMP)"""
# what final.py reads before the job's first run has created the table: no verdicts, so every in-scope claim waits
NO_VERDICTS = ("(SELECT CAST(NULL AS STRING) mention_id, CAST(NULL AS STRING) inputs_sha, CAST(NULL AS STRING) verdict, "
               "CAST(NULL AS ARRAY<BIGINT>) funder_ids, CAST(NULL AS TIMESTAMP) decided_at FROM (SELECT 1 one) z WHERE false)")
MAX_FAILS = 3
JUDGE = D.LLM_ENDPOINT


def ask_sql(parallel):
    """One ai_query pass over cv_prompts. The repartition is a subquery BELOW ai_query: a REPARTITION hint on the SELECT that
    calls ai_query repartitions its output, so the calls would run in the prompts' one local partition (about 4 a second)."""
    return f"""SELECT k, r.result reply, r.errorMessage err FROM (
  SELECT p.k, ai_query('{D.LLM_ENDPOINT}', p.prompt, modelParameters => named_struct('max_tokens', 2000), failOnError => false) r
  FROM (SELECT /*+ REPARTITION({int(parallel)}) */ k, prompt FROM cv_prompts) p)"""


def ask(env, prompts, parallel):
    """[(key, prompt)] -> {key: (reply, error)}: one ai_query pass, `parallel` tasks (tests replace it)."""
    env.temp_view("cv_prompts", prompts, "k STRING, prompt STRING")
    return {r["k"]: (r["reply"], r["err"]) for r in env.sql(ask_sql(parallel))}


def queue_sql(T, since, with_final=True, keep=None):
    """In-scope claims with no verdict at their current inputs and fewer than three failed asks, with what their prompt shows
    besides the sentence (the paper's title and all its authors' countries), read once per run, not per batch."""
    nf = (f"\n  AND NOT EXISTS (SELECT 1 FROM {T.final} fa WHERE fa.mention_id = cs.mention_id AND fa.resolution_path = 'number owner')"
          if with_final else "")
    return f"""WITH {claim_scope_sql(T.rules, T.mentions, T.context, T.names, T.name_key_fn, T.author_countries, T.catalogue, T.claims, since,
                                 T.answers, keep)}
done AS (SELECT mention_id, inputs_sha, count_if(verdict <> 'failed') ok, count_if(verdict = 'failed') fails FROM {T.verdicts} GROUP BY 1, 2)
SELECT cs.mention_id, cs.work_id, cs.name_key, cs.arm, cs.owners, cs.cc, cs.found_at, cs.inputs_sha, t.title
FROM cs LEFT JOIN done d ON d.mention_id = cs.mention_id AND d.inputs_sha = cs.inputs_sha
LEFT JOIN (SELECT id, title FROM {T.works} WHERE id IN (SELECT work_id FROM cs)) t ON t.id = cs.work_id
WHERE coalesce(d.ok, 0) = 0 AND coalesce(d.fails, 0) < {MAX_FAILS}{nf}"""


def _verdict(status, reply, err):
    if err or status == "unparsed":
        return "failed"
    return "unsure" if status == "several" else status


def unreached(tot):
    """The line a run ends on when it left in-scope claims unasked (a cap stopped it), else None. The notebook raises it AFTER
    run_verdicts has returned, so every verdict judged is already written and the next run asks the rest oldest first; the
    failed run is how anyone hears that a night did not finish (nothing chains from this job, and Funder Names reads the
    verdicts table, never this run's state)."""
    n = int(tot.get("left_claims") or 0)
    if not n:
        return None
    return (f"claim verdicts: {n:,} in-scope claims ({int(tot.get('left_inputs') or 0):,} inputs) were not reached, stopped by "
            f"{tot.get('stopped_by')}; the {int(tot.get('asked') or 0):,} inputs asked are written, and the next run asks these first")


def run_verdicts(env, T, S=None, since=None, max_minutes=240.0, max_usd=10.0, max_claims=200000, llm_batch=1000, llm_parallel=64,
                 log=print):
    """One night's verdicts: fn(env, T, log=log, **options). since: claims first found on or after it (default SINCE, the deploy
    date). Writes T.verdicts (appended) and T.verdicts + '_queue' (replaced each run). -> totals (asked inputs, mentions
    written by verdict, reused, left and why)."""
    since = since or SINCE
    if not since:
        raise ValueError("claim verdicts: no start date (claims.SINCE or since=)")
    S = S or D.Settings()
    t0 = time.time()
    q = T.verdicts + "_queue"
    # before the tagger has staged its first paper-text claims there is nothing to judge: a clean stop, and no table made yet
    absent = [t for t in (T.mentions, T.context, T.claims) if not env.exists(t)]
    if absent:
        log(f"  claim verdicts: no paper-text claims staged yet ({', '.join(absent)} absent); nothing judged, no table created")
        return {"in_scope_unanswered": 0, "asked": 0, "left": 0, "skipped": "inputs absent: " + ", ".join(absent)}
    env.execute(VERDICTS_DDL.format(t=T.verdicts))
    env.execute(f"CREATE OR REPLACE TABLE {q} AS {queue_sql(T, since, env.exists(T.final), T.keep_list if env.exists(T.keep_list) else None)}")
    tot = {"in_scope_unanswered": env.sql(f"SELECT count(*) n FROM {q}")[0]["n"]}
    # the size by arm (shared / moved / dropped): claims, distinct inputs, works, inputs that span more than one work
    tot["by_arm"] = {r["arm"]: dict(claims=int(r["claims"]), inputs=int(r["inputs"]), works=int(r["works"]), multi_work_inputs=int(r["mw"]))
                     for r in env.sql(f"""SELECT arm, sum(n) claims, count(*) inputs, sum(w) works, count_if(w > 1) mw
FROM (SELECT arm, inputs_sha, count(*) n, count(DISTINCT work_id) w FROM {q} GROUP BY arm, inputs_sha) GROUP BY arm""")}
    log(f"claim verdicts: in scope with no verdict at their inputs, by arm: {tot['by_arm']}")
    # identical inputs already judged (another mention, an earlier night): the stored verdict, not a new ask
    env.execute(f"""INSERT INTO {T.verdicts}
SELECT q.mention_id, q.work_id, 'fulltext', q.name_key, q.inputs_sha, v.verdict, v.funder_ids, v.why, v.judge, v.judge_version, now()
FROM {q} q JOIN (SELECT * FROM {T.verdicts} WHERE verdict <> 'failed'
                 QUALIFY row_number() OVER (PARTITION BY inputs_sha ORDER BY decided_at DESC) = 1) v ON v.inputs_sha = q.inputs_sha""")
    groups = env.sql(f"""SELECT q.inputs_sha, min(q.found_at) first_found, count(*) n FROM {q} q
WHERE NOT EXISTS (SELECT 1 FROM {T.verdicts} v WHERE v.inputs_sha = q.inputs_sha AND v.verdict <> 'failed')
GROUP BY q.inputs_sha ORDER BY first_found, q.inputs_sha""")
    tot["reused"] = tot["in_scope_unanswered"] - sum(int(g["n"]) for g in groups)
    ix = N.load_index(env, T, S)
    spent, asked, written, why, i = 0.0, 0, {}, None, 0
    ph = {"prep_s": 0.0, "ask_s": 0.0, "write_s": 0.0}          # per phase, summed: the batch's reads and prompts, ai_query, the append
    while i < len(groups):
        B = groups[i:i + llm_batch]
        if sum(written.values()) + sum(int(g["n"]) for g in B) > max_claims:
            why = f"max_claims ({max_claims:,})"
            break
        if time.time() - t0 > max_minutes * 60:
            why = f"max_minutes ({max_minutes:g})"
            break
        tb = time.time()
        env.temp_view("cv_batch", [(g["inputs_sha"],) for g in B], "inputs_sha STRING")
        reps = env.sql(f"""WITH r AS (SELECT * FROM {q} WHERE inputs_sha IN (SELECT inputs_sha FROM cv_batch)
                    QUALIFY row_number() OVER (PARTITION BY inputs_sha ORDER BY found_at, mention_id) = 1)
SELECT r.inputs_sha, r.owners, f.funder_name, x.sentence, r.title, r.cc FROM r JOIN {T.mentions} f ON f.mention_id = r.mention_id
JOIN {T.context} x ON x.mention_id = r.mention_id""")
        asks, cands = [], {}
        for r in reps:
            cc = sorted(r["cc"] or [])
            cands[r["inputs_sha"]] = SP.pick_cands(ix, [int(f) for f in r["owners"]], cc)
            asks.append((r["inputs_sha"], SP.pick_prompt(ix, r["funder_name"], cc, r["title"], r["sentence"], cands[r["inputs_sha"]])))
        est = D.estimate_usd([p for _, p in asks])
        if spent + est > max_usd:
            why = f"spend (${spent:.2f} of ${max_usd:g})"
            break
        ta = time.time()
        got = ask(env, asks, llm_parallel)
        tw = time.time()
        rows = []
        for k, _ in asks:
            reply, err = got.get(k, (None, "no reply"))
            st, ids, wy = D.parse(reply, cands[k])
            v = _verdict(st, reply, err)
            rows.append((k, v, [int(f) for f in ids] if v == "match" else [], (wy or err or "")[:500]))
        spent += D.estimate_usd([p for _, p in asks], sum(len((got.get(k) or (None,))[0] or "") for k, _ in asks))
        env.temp_view("cv_new", rows, "inputs_sha STRING, verdict STRING, funder_ids ARRAY<BIGINT>, why STRING")
        env.execute(f"""INSERT INTO {T.verdicts}
SELECT q.mention_id, q.work_id, 'fulltext', q.name_key, q.inputs_sha, n.verdict, n.funder_ids, n.why, '{JUDGE}', '{CLAIM_VERSION}', now()
FROM {q} q JOIN cv_new n ON n.inputs_sha = q.inputs_sha""")
        n_by = {g["inputs_sha"]: int(g["n"]) for g in B}
        for k, v, _, _ in rows:
            written[v] = written.get(v, 0) + n_by.get(k, 0)
        asked += len(asks)
        i += len(B)
        te = time.time()
        ph["prep_s"] += ta - tb
        ph["ask_s"] += tw - ta
        ph["write_s"] += te - tw
        log(f"  claim verdicts: {asked:,} of {len(groups):,} inputs asked, ${spent:.2f}, {(te - t0) / 60:.1f} min; this batch: prep {ta - tb:.0f}s, "
            f"ai_query {tw - ta:.0f}s, write {te - tw:.0f}s; {written}")
    left = groups[i:]
    tot.update(phase_s={k: round(v) for k, v in ph.items()})
    tot.update(asked=asked, written=written, usd_estimate=round(spent, 2), minutes=round((time.time() - t0) / 60, 1),
               left_inputs=len(left), left_claims=sum(int(g["n"]) for g in left), stopped_by=why)
    log(f"claim verdicts: {tot['in_scope_unanswered']:,} in-scope claims unanswered at start, {tot['reused']:,} took a stored verdict, "
        f"{asked:,} inputs asked; NOT ASKED: {tot['left_claims']:,} claims ({tot['left_inputs']:,} inputs)"
        + (f", stopped by {why}; the next run asks the oldest first" if why else ""))
    return tot
