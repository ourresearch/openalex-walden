# Databricks notebook source
# MAGIC %md
# MAGIC # Keywords nightly 1/4: build the tagger queue (oxjob #1322)
# MAGIC
# MAGIC Every work in `openalex_works` that has never been tagged: no row in the tagged-ids record (`<state_prefix>tagged`,
# MAGIC seeded from the full-corpus retag + the 2026-09-30 catch-up) and no row in the served table (`target`). Then (oxjob #2085)
# MAGIC works whose text changed since they were tagged: the tagged record's `text_key` (key of the text it was tagged on) differs
# MAGIC from today's, at most `max_retag` and within `max_works` (`retag = true`; AppendKeywords updates, inserts or deletes their
# MAGIC served row), abstract removed or gained first (oxjob #2704), then the longest-tagged first (oldest `tagged_at`; newest-first
# MAGIC left older works waiting behind every surge). The key (oxjob #2515, the topics queue's `text_key.py`) hashes the tagger's
# MAGIC input normalised (letters, marks and digits, lower case, no markup, no "\n"-style escapes, no leading "Abstract" heading),
# MAGIC so a cleanup that only tidies the text queues nothing; a record
# MAGIC still holding #2085's raw key (or #2515's, oxjob #2704) counts as current while its text still matches it. Their new keywords re-stamp the work at the next
# MAGIC End 2 End. A NULL `text_key` is never re-queued; venue is not in the key. A work tagged with no keywords is re-tagged
# MAGIC only when its text changes. xpac included, as in the corpus run. Fields are the corpus run's: title, abstract cut to
# MAGIC 6,000 characters, venue = primary location's source name. Shards `pmod(hash(id), n)` with n = ceil(works / shard_works);
# MAGIC over `max_works` the newest works go first and the rest wait for the next run.
# MAGIC
# MAGIC Stops before any GPU spend if the tagged record is missing or not seeded (`min_tagged_rows`: an empty record would
# MAGIC re-queue the ~53M works that were tagged and came out empty), or if a rule table / the kid0 UDF is missing.
# MAGIC If today's End 2 End has not yet published (its Publish_Works task, after Guardrails; oxjob #2052), waits for it
# MAGIC (up to `wait_e2e_hours`), so the queue and the normalisation read tonight's accepted `openalex_works`.
# MAGIC
# MAGIC In-run (oxjob #2937): the End 2 End runs this job after Works_Base with `works_table` = `openalex_works_base` and
# MAGIC `max_retag` = 0, so the night's new works carry keywords from their first day. That run reads tonight's base and never
# MAGIC waits (it is part of the run it would wait for); the 18:00 UTC run then finds only re-tags and stragglers.

# COMMAND ----------

import datetime as dt
import math
import os
import sys
import time

sys.path.insert(0, os.path.join(os.getcwd(), "..", "..", "topics", "nightly"))
import text_key as K  # noqa: E402  (oxjob #2515: the one key definition, shared with the topics queue)

for name, default in [("state_prefix", "openalex.works.work_keywords_v2_"), ("target", "openalex.works.work_keywords_v2"),
                      ("rules_prefix", "openalex.common.keywords_v2_"), ("synmap", "openalex.common.keywords_v2_synmap"),
                      ("kid0_udf", "openalex.common.keywords_v2_kid0"), ("max_works", "2000000"), ("shard_works", "25000"),
                      ("min_tagged_rows", "400000000"), ("force_ids_table", ""), ("force_retag", "false"), ("max_retag", "1000000"),
                      ("wait_e2e_hours", "6"), ("e2e_job_id", "616701029470182"),
                      ("works_table", "openalex.works.openalex_works"), ("dry_run", "false")]:
    dbutils.widgets.text(name, default)
P = dbutils.widgets.get("state_prefix").strip()
TARGET = dbutils.widgets.get("target").strip()
RULES = dbutils.widgets.get("rules_prefix").strip()
SYNMAP = dbutils.widgets.get("synmap").strip()
KID0 = dbutils.widgets.get("kid0_udf").strip()
MAX_WORKS = int(dbutils.widgets.get("max_works"))
SHARD_WORKS = int(dbutils.widgets.get("shard_works"))
MIN_TAGGED = int(dbutils.widgets.get("min_tagged_rows"))
FORCE = dbutils.widgets.get("force_ids_table").strip()
FORCE_RETAG = dbutils.widgets.get("force_retag").strip().lower() == "true"
MAX_RETAG = int(dbutils.widgets.get("max_retag"))
WAIT_H = float(dbutils.widgets.get("wait_e2e_hours"))
E2E_JOB = int(dbutils.widgets.get("e2e_job_id"))
WORKS = dbutils.widgets.get("works_table").strip() or "openalex.works.openalex_works"
IN_RUN = WORKS != "openalex.works.openalex_works"   # oxjob #2937: the End 2 End's own task, reading tonight's base
DRY = dbutils.widgets.get("dry_run").strip().lower() == "true"
QUEUE, TAGGED, CAND = f"{P}queue", f"{P}tagged", f"{P}queue_cand"
ABSTRACT_CUT = 6000   # the tagger's input; text_key (text_key.py) hashes it, normalised
if FORCE_RETAG and not FORCE:
    raise RuntimeError("force_retag re-tags every served work it is given: pass force_ids_table too")


def log(msg):
    print(f"{dt.datetime.utcnow():%Y-%m-%d %H:%M:%S} UTC  {msg}", flush=True)

# COMMAND ----------

# Wait while today's End 2 End has not yet published openalex_works: its Publish_Works task runs after Guardrails accepts
# (oxjob #2052). A run from before #2052 has no Publish_Works; there CreateWorksEnriched published, so Guardrails' end counts.
from databricks.sdk import WorkspaceClient  # noqa: E402

w = WorkspaceClient()
deadline = time.time() + WAIT_H * 3600
if IN_RUN:
    log(f"in-run: reading {WORKS}, built by the End 2 End run that started this job; no wait")
while not DRY and not IN_RUN:   # a dry run only counts: it reads a consistent Delta snapshot and need not wait
    active = [r for r in w.jobs.list_runs(job_id=E2E_JOB, active_only=True)]
    pending, waits_on_us = [], []
    for r in active:
        run = w.jobs.get_run(r.run_id)
        g = ([t for t in (run.tasks or []) if t.task_key == "Publish_Works"]
             or [t for t in (run.tasks or []) if t.task_key == "Guardrails"])
        if not g or g[0].end_time in (None, 0):
            pending.append(r.run_id)
        # oxjob #2937: its task Keywords runs this job (one run at a time) and has not finished: it tags that run's new works
        # itself, and waiting here would queue it behind this run until it times out. Not finished = no result state yet
        # (a task whose upstream failed has one).
        if any(t.task_key == "Keywords" and not (t.state and t.state.result_state) for t in (run.tasks or [])):
            waits_on_us.append(r.run_id)
    if waits_on_us:
        # Yield: an empty queue, so tag / normalize / append end at once (append records an empty run) and the End 2 End's
        # run starts. Re-tags wait for the next 18:00 UTC run.
        spark.sql(f"CREATE OR REPLACE TABLE {QUEUE} AS SELECT * FROM {QUEUE} WHERE false")
        dbutils.notebook.exit(f"yielded: End 2 End run(s) {waits_on_us} will run this job for their new works (task Keywords)")
    if not pending:
        log("no End 2 End run before its publish; go")
        break
    if time.time() > deadline:
        log(f"End 2 End run(s) {pending} still before their publish after {WAIT_H} h; going anyway (inputs are a consistent Delta snapshot)")
        break
    log(f"End 2 End run(s) {pending} still before their publish; waiting 5 min")
    time.sleep(300)

# COMMAND ----------

# Guards before any spend: the tagged record exists and is seeded; every normalisation input exists.
if not spark.catalog.tableExists(TAGGED):
    raise RuntimeError(f"{TAGGED} does not exist: seed it first (every work the corpus retag / catch-up tagged), or the whole corpus re-queues")
n_tagged = spark.table(TAGGED).count()
if n_tagged < MIN_TAGGED:
    raise RuntimeError(f"{TAGGED} holds {n_tagged:,} rows < min_tagged_rows {MIN_TAGGED:,}: not seeded? Refusing to queue.")
for t in [f"{RULES}{x}" for x in ("fold", "purge", "country_kids", "boiler", "templated")] + [SYNMAP, TARGET, "openalex.common.keywords_v2",
          "openalex.works.works_study_design", "openalex.sources.sources_api", WORKS]:
    spark.sql(f"SELECT 1 FROM {t} LIMIT 1").collect()
assert spark.sql(f"SELECT {KID0}('Machine Learning') AS k").collect()[0].k, f"{KID0} returned nothing"
log(f"tagged record {TAGGED}: {n_tagged:,} works; rule tables and {KID0} present")
if "text_key" not in {c.name for c in spark.table(TAGGED).schema}:   # oxjob #2085; NULL keys are never re-queued
    spark.sql(f"ALTER TABLE {TAGGED} ADD COLUMNS (text_key BIGINT COMMENT 'key of the normalised title + abstract the work was tagged on (oxjob #2085, #2515: text_key.py)')")

# COMMAND ----------

# new = never tagged; retag = tagged before (oxjob #2085) and its text changed since (the tagged record's key), or forced.
# FORCE (test / backfill) narrows to these works (column id), keeping the pre-#2085 rule that any work not served may be queued.
# A record keyed before #2515 holds the raw key (K.raw_key_sql), one keyed before #2704 #2515's (K.prev_key_sql, which
# differs from today's only on text with an escape, so it is computed only there): current while the key it holds matches.
prev_ok = f"CASE WHEN {K.has_escape_sql('title', 'abstract', ABSTRACT_CUT)} THEN tagged_key = {K.prev_key_sql('title', 'abstract', ABSTRACT_CUT)} ELSE false END"
changed = "true" if FORCE_RETAG else f"tagged_key IS NOT NULL AND tagged_key <> raw_key AND tagged_key <> text_key AND NOT ({prev_ok})"
cand = f"""SELECT * FROM (
    SELECT w.id, w.title, substr(w.abstract, 1, {ABSTRACT_CUT}) AS abstract, w.primary_location.source.display_name AS journal,
           COALESCE(w.is_xpac, false) AS is_xpac, w.created_date, (t.work_id IS NOT NULL OR k.work_id IS NOT NULL) AS retag,
           t.text_key AS tagged_key, t.tagged_at, k.work_id IS NOT NULL AS served,
           {K.text_key_sql("w.title", "w.abstract", ABSTRACT_CUT)} AS text_key,
           {K.raw_key_sql("w.title", "w.abstract", ABSTRACT_CUT)} AS raw_key
    FROM {WORKS} w
    LEFT JOIN (SELECT work_id, text_key, tagged_at FROM {TAGGED}) t ON t.work_id = w.id
    LEFT JOIN (SELECT work_id FROM {TARGET}) k ON k.work_id = w.id
    -- oxjob #2065: a Crossref component has a made-up title ("Figure 2 of <its article's title>"): its keywords would be its
    -- article's again, and the 7.5M of the backfill night would fill the queue for four nights
    WHERE NOT coalesce(w.primary_location.provenance = 'crossref' AND w.primary_location.raw_type = 'component', false)""" + (f"""
      AND w.id IN (SELECT id FROM {FORCE})""" if FORCE else "") + ("""
      AND t.work_id IS NULL AND k.work_id IS NULL  -- max_retag 0 (in-run): new works only, no text key over the whole table"""
      if MAX_RETAG == 0 and not FORCE else "") + f"""
) WHERE NOT {'served' if FORCE else 'retag'} OR ({changed})"""
# oxjob #2704: re-tags whose abstract is now empty (removed, or a title edit on a work that never had one) or that were
# tagged on the title alone and now have an abstract (gained; title unchanged) go first: a removed abstract was usually
# wrong, so those keywords are the most wrong. A heuristic: the record does not say whether it was tagged with an
# abstract. Computed on the queued rows only.
no_abstract = f"{K.abstract_norm_sql('abstract', ABSTRACT_CUT)} = ''"
title_only = (f"tagged_key IN ({K.text_key_sql('title', 'CAST(NULL AS STRING)', ABSTRACT_CUT)}, "
              f"{K.raw_key_sql('title', 'CAST(NULL AS STRING)', ABSTRACT_CUT)}, {K.prev_key_sql('title', 'CAST(NULL AS STRING)', ABSTRACT_CUT)})")
cand = f"""SELECT *, CASE WHEN retag AND ({no_abstract} OR {title_only}) THEN 0 ELSE 1 END AS prio
FROM ({cand})"""
if DRY:
    cnt = spark.sql(f"SELECT count_if(NOT retag) AS new, count_if(retag) AS changed, count_if(retag AND prio = 0) AS prio0 FROM ({cand})").collect()[0]
    dbutils.notebook.exit(f"dry run: {cnt.new:,} untagged, {cnt.changed:,} to tag again ({cnt.prio0:,} first: abstract now empty or gained)")
# One pass over the works table: the newest max_works of each kind, with each kind's full count for the log.
# New works newest first; re-tags abstract removed or gained first, then longest-tagged first (oxjob #2515: newest-first
# starved older works behind every surge). Ties (the corpus run tagged ~400M works at one timestamp) break on a hash that
# changes daily, so no work is always last.
order = ("ORDER BY CASE WHEN retag THEN prio END, CASE WHEN retag THEN tagged_at END NULLS LAST, "
         "CASE WHEN retag THEN xxhash64(id, current_date()) END, created_date DESC, id DESC")
spark.sql(f"""CREATE OR REPLACE TABLE {CAND} COMMENT 'Keywords nightly (oxjob #2085): queue candidates of the last run' AS
SELECT *, count(*) OVER (PARTITION BY retag) AS n_kind FROM ({cand})
QUALIFY row_number() OVER (PARTITION BY retag {order}) <= {MAX_WORKS}""")
cnt = spark.sql(f"SELECT COALESCE(max(n_kind) FILTER (WHERE NOT retag), 0) AS new, COALESCE(max(n_kind) FILTER (WHERE retag), 0) AS changed FROM {CAND}").collect()[0]
take_new = min(cnt.new, MAX_WORKS)
take_re = min(cnt.changed, MAX_RETAG, MAX_WORKS - take_new)
take = take_new + take_re
n_shards = max(1, math.ceil(take / SHARD_WORKS))
build_id = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
log(f"untagged works: {cnt.new:,}; tagged works to tag again (text changed{', forced' if FORCE_RETAG else ''}): {cnt.changed:,}"
    + (f" (from {FORCE})" if FORCE else "") + f"; queueing {take_new:,} new + {take_re:,} re-tags in {n_shards} shards; build {build_id}")
if cnt.new > MAX_WORKS:
    log(f"over max_works: the newest {MAX_WORKS:,} go now, {cnt.new - MAX_WORKS:,} wait for the next run")
if cnt.changed > take_re:
    log(f"re-tags capped (max_retag {MAX_RETAG:,}, max_works {MAX_WORKS:,}): {cnt.changed - take_re:,} wait for the next run")

spark.sql(f"""
CREATE OR REPLACE TABLE {QUEUE} CLUSTER BY (shard)
COMMENT 'Keywords nightly queue (oxjob #1322): works never tagged, then (#2085) tagged works whose text changed (retag); rebuilt every run by BuildKeywordQueue; read by the Modal workers'
AS SELECT pmod(hash(c.id), {n_shards}) AS shard, c.id, c.title, c.abstract, c.journal, c.is_xpac, c.created_date, '{build_id}' AS build_id,
          c.text_key, c.retag
FROM {CAND} c
QUALIFY row_number() OVER (PARTITION BY c.retag {order}) <= CASE WHEN c.retag THEN {take_re} ELSE {take_new} END
""")
q = spark.sql(f"""SELECT count(*) AS n, count(DISTINCT id) AS ids, count_if(retag) AS re, count(DISTINCT shard) AS shards, count_if(is_xpac) AS xpac,
  min(created_date) AS oldest FROM {QUEUE}""").collect()[0]
if q.n != take or q.ids != take or q.re != take_re:
    raise RuntimeError(f"queue holds {q.n:,} rows / {q.ids:,} ids / {q.re:,} re-tags, expected {take:,} / {take_re:,}")
log(f"queue {QUEUE}: {q.n:,} works ({q.re:,} re-tags), {q.shards} shards, {q.xpac:,} xpac, oldest created {q.oldest}")
dbutils.jobs.taskValues.set(key="build_id", value=build_id)
dbutils.jobs.taskValues.set(key="queued", value=int(q.n))
