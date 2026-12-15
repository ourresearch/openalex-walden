# Databricks notebook source
# MAGIC %md
# MAGIC # Funder name matcher, nightly (oxjob #2373, prototype; PLAN-V1.md, BAKEOFF.md's M6)
# MAGIC
# MAGIC Answers every new printed funder name once and appends the answer to `openalex.funders.funder_name_answers`: one row per
# MAGIC (name key, context key), insert-only, restart-safe per chunk. Built like `institutions/AffiliationMatcherNightly.py`
# MAGIC (oxjob #1386): a queue of names with no answer, chunks, a deadline and a spend cap. Code: `utils/funder_matcher/`.
# MAGIC
# MAGIC Per name: a reviewed hold stays a no-answer; a name whose key has one owner is answered by rule (`exact`); names several
# MAGIC funders in different countries share are held or decided by the authors' countries (Kyle's switches); the rest go to an
# MAGIC LLM picker (Haiku 5.5 via `ai_query`) with up to 15 candidate cards: rules-lite owners, v0.5's own answers, embedding
# MAGIC neighbours (qwen3-embedding-0.6B), word overlap, and the lineage children of those. Paper text with a sentence
# MAGIC (`funder_mention_context`) whose name several funders own goes to a sentence picker instead, cached per (name, what the
# MAGIC sentence says about the owners: their countries, their full names) as context_key `'s:...'` (switch `sentence_picker`).
# MAGIC
# MAGIC Runs after `FunderResolver` (it reads that notebook's tables, `funder_resolver_rules` among them) and writes each mention's
# MAGIC final answer to `funder_mention_resolution` (`utils/funder_matcher/final.py`): a deposit ROR or the funder's own grant-DOI
# MAGIC prefix first, then the matcher's stored answer, then the rules' answer for names not answered yet. That step runs even when
# MAGIC the matcher's run fails. `FunderResolverNumbers` and the readers follow. No Crossref funder ID is read.

# COMMAND ----------

import os
import sys

REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if not os.path.exists(os.path.join(REPO_ROOT, "utils", "funder_matcher", "nightly.py")):
    for cand in ("/Workspace/Repos", "/Workspace/Shared"):
        for dirpath, dirnames, filenames in os.walk(cand):
            if "nightly.py" in filenames and dirpath.endswith(os.path.join("utils", "funder_matcher")):
                REPO_ROOT = os.path.dirname(os.path.dirname(dirpath))
                break
sys.path.insert(0, REPO_ROOT)
from utils.funder_matcher import decide as D  # noqa: E402
from utils.funder_matcher import nightly as fm  # noqa: E402

dbutils.widgets.text("answers_table", "openalex.funders.funder_name_answers", "where answers go")
dbutils.widgets.text("max_names", "60000", "queue cap per run (most mentions first; the rest wait for the next night)")
dbutils.widgets.text("max_minutes", "40", "stop starting chunks after this many minutes")
dbutils.widgets.text("chunk_names", "2000", "names per chunk (one MERGE each)")
dbutils.widgets.text("llm_batch", "1000", "names per ai_query pass")
dbutils.widgets.text("llm_parallel", "64", "parallel ai_query calls")
dbutils.widgets.text("llm_deadline_min", "30", "stop starting LLM passes after this many minutes of LLM time")
dbutils.widgets.text("max_usd", "25", "stop starting LLM passes past this estimated spend this run (at list price: the bill is about 3.5x)")
dbutils.widgets.text("dry_run", "false", "true = write to <answers_table>_dryrun (overwritten) instead")
dbutils.widgets.text("queue_table", "", "answer the names in this table (qid, name, countries, rule_ids) instead of the nightly queue; needs target_table")
dbutils.widgets.text("target_table", "", "with queue_table: where answers go (never the answers table); names already there are skipped")
dbutils.widgets.text("fail_on_matcher_error", "false", "true = fail the task after writing the final answers when the matcher's run failed")
# Kyle's open calls (defaults: ~/cos-20261102/updates/BOT-KYLE-PLAN-1123.md, 23 Nov 2026), one switch each
dbutils.widgets.text("parent_counts", "true", "call 1: a parent answer for a named programme counts (false: the programme's own record or nothing)")
dbutils.widgets.text("acronym_and_country", "false", "call 2: a shared acronym may be decided by the authors' country (false: held)")
dbutils.widgets.text("shared_by_country", "true", "call 3: a name funders in different countries share may be decided by the authors' country (false: held)")
dbutils.widgets.text("ror_crossref_hints", "false", "call 4: ROR's stored Crossref IDs as hints. Not built (Kyle's default is no); true raises")
dbutils.widgets.text("reviewed_holds", "true", "names in name_match_holds.csv stay no-answers (PLAN-V1)")
dbutils.widgets.text("shared_prior", "false", "a name owned in 2+ countries: the owner funding far more works wins; the authors' country only decides between comparable owners (false: call 3 as before)")
dbutils.widgets.text("list_string", "true", "paper text: the keep-list string found inside a printed name (funder_mention_context) adds its owners as candidates and backers")
dbutils.widgets.text("sentence_picker", "false", "paper text: a mention whose name 2+ funders own and whose sentence names an owner's country or full name is answered from its sentence, cached per (name, signature) as context_key 's:...'")
dbutils.widgets.text("sentence_reserve_min", "10", "with the sentence picker on: the most LLM minutes its asks take; they run first, the name-level asks get the rest of max_minutes")
dbutils.widgets.text("claim_verdicts", "true", "final answers: paper-text claims on a shared name read their claim verdict (Funder Claim Verdicts, after this job); none yet = pending")
dbutils.widgets.text("claim_verdicts_since", "", "with claim_verdicts: claims first found on or after this date (default claims.SINCE); older claims keep the name-level answer")
dbutils.widgets.text("number_owner", "true", "final answers: a grant number under a name 2+ funders own, in exactly one owner's own records, decides that mention")
dbutils.widgets.text("abroad_single_owner", "true", "a name one funder owns decides alone only at home (an author from its country); abroad the LLM decides with the authors' countries")
dbutils.widgets.text("llm_needs_support", "true", "an LLM pick is served only when the rules back it (an owner of the name, or v0.5's answer); else held_unsupported, pick kept")

flag = lambda k: dbutils.widgets.get(k).strip().lower() == "true"
S = D.Settings(parent_counts=flag("parent_counts"), acronym_and_country=flag("acronym_and_country"),
               shared_by_country=flag("shared_by_country"), ror_crossref_hints=flag("ror_crossref_hints"),
               reviewed_holds=flag("reviewed_holds"), llm_needs_support=flag("llm_needs_support"), shared_prior=flag("shared_prior"),
               list_string=flag("list_string"), sentence_picker=flag("sentence_picker"),
               abroad_single_owner=flag("abroad_single_owner"))
T = fm.Tables(answers=dbutils.widgets.get("answers_table").strip())

# COMMAND ----------

env = fm.SparkEnv(spark)
QUEUE_TABLE = dbutils.widgets.get("queue_table").strip()
totals, failure = {}, None
try:
    totals = fm.run(env, T, S, max_names=int(dbutils.widgets.get("max_names")),
                    max_minutes=float(dbutils.widgets.get("max_minutes")), chunk=int(dbutils.widgets.get("chunk_names")),
                    llm_batch=int(dbutils.widgets.get("llm_batch")), llm_parallel=int(dbutils.widgets.get("llm_parallel")),
                    max_usd=float(dbutils.widgets.get("max_usd")), llm_deadline_min=float(dbutils.widgets.get("llm_deadline_min")),
                    dry_run=flag("dry_run"), queue_table=QUEUE_TABLE, target_table=dbutils.widgets.get("target_table").strip(),
                    tier="nightly", sentence_reserve_min=float(dbutils.widgets.get("sentence_reserve_min")))
except Exception as e:   # loud, not fatal: the readers still get tonight's answers (the rules' for names not answered yet)
    failure = e
    print(f"!!! FUNDER MATCHER RUN FAILED ({type(e).__name__}: {e}); writing the final answers from what is stored")

# COMMAND ----------

# Each mention's final answer, for FunderResolverNumbers and the readers (not for a test list).
if not QUEUE_TABLE:
    from utils.funder_matcher import claims as CV
    print(fm.write_final(env, T, dry_run=flag("dry_run"), number_owner=flag("number_owner"), sentence_picker=flag("sentence_picker"),
                         list_string=flag("list_string"), claim_verdicts=flag("claim_verdicts"),
                         since=dbutils.widgets.get("claim_verdicts_since").strip() or CV.SINCE,
                         abroad_single_owner=flag("abroad_single_owner")))
# the job's last task (FunderMatcherCheck) fails the job when the matcher failed, after the readers have run on the rules'
# answers: loud, not a lost night
try:
    dbutils.jobs.taskValues.set(key="matcher_failed", value=failure is not None)
    dbutils.jobs.taskValues.set(key="matcher_error", value=f"{type(failure).__name__}: {failure}"[:500] if failure else "")
except Exception as e:   # outside a job run there are no task values
    print("task values not set:", e)
if failure is not None and not QUEUE_TABLE and flag("fail_on_matcher_error"):
    raise failure
dbutils.notebook.exit(str(dict(totals)))
