# Databricks notebook source
# MAGIC %md
# MAGIC # Topics nightly 1/3: build the scorer queue (oxjob #1531)
# MAGIC
# MAGIC Runs inside End 2 End (job `Topics`, after `Works_Base`, before `Author_Matching`), so tonight's new works get topics the same
# MAGIC night. Queue = every work in `openalex_works_base` with a title or an abstract and no row in the served table `target`
# MAGIC (`work_topics_v2`, which keeps a row for not-classifiable works too), newest first (highest id), at most `max_works`; the rest
# MAGIC waits for the next night. Then (oxjob #2085) works whose text changed since they were scored: the row's `text_key` (key of the
# MAGIC text it was scored on) differs from today's, at most `max_rescore` and within `max_works` (`rescore = true`; MergeTopicsV2
# MAGIC updates their rows), abstract removed or gained first (oxjob #2704), then the longest-scored first (oldest `updated_datetime`;
# MAGIC newest-id-first left older works waiting behind every surge). The key (oxjob #2515, `text_key.py`) hashes the scorer's input
# MAGIC normalised (letters, marks and digits, lower case, no markup, no "\n"-style escapes, no leading "Abstract" heading), so a
# MAGIC cleanup that only tidies the text queues nothing; a row still
# MAGIC holding #2085's raw key (or #2515's, oxjob #2704) counts as current while its text still matches it. A work whose text changed tonight is re-stamped tonight anyway, so its
# MAGIC new topics add no re-stamp. Venue is not in the key (1.3-1.5M venue-only changes a night, mostly source re-matching). Rows with
# MAGIC a NULL `text_key` are never re-queued. Fields are the corpus pass's: title, abstract cut to 4,000 characters, venue = primary
# MAGIC location's source name. Shards `pmod(hash(work_id), n)` with n = ceil(works / shard_works).
# MAGIC
# MAGIC A retry of the whole job (End 2 End retries `Topics` twice) reuses the last queue when its build never finished
# MAGIC (no row in `<state_prefix>runs`) and is younger than `reuse_hours`, so it resumes the same Modal call instead of scoring twice.
# MAGIC `force_ids_table` (tests / backfills): queue exactly the works in that table (column `id`) that are not yet served; with
# MAGIC `force_rescore = true`, served ones too (re-scored whatever their key; the #2085 catch-up).

# COMMAND ----------

import datetime as dt
import math
import os
import sys
import time

sys.path.insert(0, os.getcwd())
import text_key as K  # noqa: E402  (oxjob #2515: the one key definition, shared with the keywords queue)

for name, default in [("state_prefix", "openalex.works.work_topics_v2_"), ("target", "openalex.works.work_topics_v2"),
                      ("works_table", "openalex.works.openalex_works_base"), ("max_works", "3000000"), ("shard_works", "25000"),
                      ("force_ids_table", ""), ("force_rescore", "false"), ("max_rescore", "1000000"), ("reuse_hours", "20"),
                      ("dry_run", "false")]:
    dbutils.widgets.text(name, default)
P = dbutils.widgets.get("state_prefix").strip()
TARGET = dbutils.widgets.get("target").strip()
WORKS = dbutils.widgets.get("works_table").strip()
MAX_WORKS = int(dbutils.widgets.get("max_works"))
SHARD_WORKS = int(dbutils.widgets.get("shard_works"))
FORCE = dbutils.widgets.get("force_ids_table").strip()
FORCE_RESCORE = dbutils.widgets.get("force_rescore").strip().lower() == "true"
MAX_RESCORE = int(dbutils.widgets.get("max_rescore"))
REUSE_H = float(dbutils.widgets.get("reuse_hours"))
DRY = dbutils.widgets.get("dry_run").strip().lower() == "true"
QUEUE, RUNS, CAND = f"{P}queue", f"{P}runs", f"{P}queue_cand"
ABSTRACT_CUT = 4000   # the scorer's input; text_key (text_key.py) hashes it, normalised
if FORCE_RESCORE and not FORCE:
    raise RuntimeError("force_rescore re-scores every served work it is given: pass force_ids_table too")
for t in (P + "x", TARGET, WORKS) + ((FORCE,) if FORCE else ()):
    assert t.startswith("openalex.") and t.replace(".", "").replace("_", "").isalnum(), f"bad table name {t!r}"


def log(msg):
    print(f"{dt.datetime.utcnow():%Y-%m-%d %H:%M:%S} UTC  {msg}", flush=True)

# COMMAND ----------

# The served table must exist (the anti-join is what keeps already-scored works out); never created here.
if not spark.catalog.tableExists(TARGET):
    raise RuntimeError(f"{TARGET} does not exist: create it first (oxjob #1531 PLAN § 2b); refusing to queue the whole corpus")
spark.sql(f"SELECT 1 FROM {TARGET} LIMIT 1").collect()
if "text_key" not in {c.name for c in spark.table(TARGET).schema}:   # oxjob #2085; NULL keys are never re-queued
    spark.sql(f"ALTER TABLE {TARGET} ADD COLUMNS (text_key BIGINT COMMENT 'key of the normalised title + abstract the row was scored on (oxjob #2085, #2515: text_key.py)')")

# Resume an unfinished build (task or job retry) instead of re-queueing under a new build id.
if spark.catalog.tableExists(QUEUE) and not DRY:
    prev = spark.sql(f"SELECT max(build_id) AS b, count(*) AS n, max(queued_at) AS at FROM {QUEUE}").collect()[0]
    finished = spark.catalog.tableExists(RUNS) and spark.sql(f"SELECT count(*) AS n FROM {RUNS} WHERE build_id = '{prev.b}'").collect()[0].n > 0
    age_h = (dt.datetime.utcnow() - prev.at).total_seconds() / 3600 if prev.at else 1e9
    # new works of an unfinished build are not yet served (re-scored ones are; a queue from before #2085 has none: drop that
    # fallback after 2026-11-10)
    only_new = "WHERE NOT q.rescore" if "rescore" in {c.name for c in spark.table(QUEUE).schema} else ""
    if prev.n and not finished and age_h < REUSE_H and spark.sql(f"SELECT count(*) AS n FROM {QUEUE} q JOIN {TARGET} t ON t.work_id = q.work_id {only_new}").collect()[0].n == 0:
        log(f"reusing unfinished build {prev.b} ({prev.n:,} works, queued {age_h:.1f} h ago)")
        dbutils.jobs.taskValues.set(key="build_id", value=prev.b)
        dbutils.jobs.taskValues.set(key="queued", value=int(prev.n))
        dbutils.notebook.exit(f"reused build {prev.b}")

# COMMAND ----------

scorable = "(length(trim(w.title)) > 0 OR length(w.abstract) > 0)"   # = the corpus export filter
# oxjob #2065: a Crossref component (a figure, table or file of an article) has a made-up title, "Figure 2 of <its article's
# title>": its topics would be its article's again, and the 7.5M of the backfill night would fill the queue for three nights
scorable += " AND NOT coalesce(w.primary_location.provenance = 'crossref' AND w.primary_location.raw_type = 'component', false)"
# new = no row yet; rescore = a row scored on other text (oxjob #2085), or forced (every served work in FORCE). A row keyed
# before #2515 holds the raw key (K.raw_key_sql), one keyed before #2704 #2515's (K.prev_key_sql, which differs from
# today's only on text with an escape, so it is computed only there): it is current while the key it holds matches.
prev_ok = f"CASE WHEN {K.has_escape_sql('title', 'abstract', ABSTRACT_CUT)} THEN served_key = {K.prev_key_sql('title', 'abstract', ABSTRACT_CUT)} ELSE false END"
changed = "true" if FORCE_RESCORE else f"served_key IS NOT NULL AND served_key <> raw_key AND served_key <> text_key AND NOT ({prev_ok})"
cand = f"""SELECT * FROM (
  SELECT w.id AS work_id, w.title, substr(w.abstract, 1, {ABSTRACT_CUT}) AS abstract, w.primary_location.source.display_name AS venue,
         v.work_id IS NOT NULL AS rescore, v.text_key AS served_key, v.updated_datetime AS scored_at,
         {K.text_key_sql("w.title", "w.abstract", ABSTRACT_CUT)} AS text_key,
         {K.raw_key_sql("w.title", "w.abstract", ABSTRACT_CUT)} AS raw_key
  FROM {WORKS} w LEFT JOIN (SELECT work_id, text_key, updated_datetime FROM {TARGET}) v ON v.work_id = w.id
  WHERE {scorable}""" + (f" AND w.id IN (SELECT id FROM {FORCE})" if FORCE else "") + f"""
) WHERE NOT rescore OR ({changed})"""
# oxjob #2704: re-scores whose abstract is now empty (removed, or a title edit on a work that never had one) or that were
# scored on the title alone and now have an abstract (gained; title unchanged) go first: a removed abstract was usually
# wrong (another record's text, page chrome), so those topics are the most wrong. A heuristic: the row does not record
# whether it was scored with an abstract. Computed on the queued rows only.
no_abstract = f"{K.abstract_norm_sql('abstract', ABSTRACT_CUT)} = ''"
title_only = (f"served_key IN ({K.text_key_sql('title', 'CAST(NULL AS STRING)', ABSTRACT_CUT)}, "
              f"{K.raw_key_sql('title', 'CAST(NULL AS STRING)', ABSTRACT_CUT)}, {K.prev_key_sql('title', 'CAST(NULL AS STRING)', ABSTRACT_CUT)})")
cand = f"""SELECT *, CASE WHEN rescore AND ({no_abstract} OR {title_only}) THEN 0 ELSE 1 END AS prio
FROM ({cand})"""
# New works newest first; re-scores abstract removed or gained first, then longest-scored first (oxjob #2515:
# newest-first starved older works behind every surge). Ties (a whole scoring run shares one timestamp) break on a hash
# that changes daily, so no work is always last.
ORDER = ("ORDER BY CASE WHEN rescore THEN prio END, CASE WHEN rescore THEN scored_at END NULLS LAST, "
         "CASE WHEN rescore THEN xxhash64(work_id, current_date()) END, work_id DESC")
if DRY:
    cnt = spark.sql(f"SELECT count_if(NOT rescore) AS new, count_if(rescore) AS changed, count_if(rescore AND prio = 0) AS prio0 FROM ({cand})").collect()[0]
    dbutils.notebook.exit(f"dry run: {cnt.new:,} unscored, {cnt.changed:,} to re-score ({cnt.prio0:,} first: abstract now empty or gained)")
# One pass over the base (critical path): the newest max_works of each kind, with each kind's full count for the log.
spark.sql(f"""CREATE OR REPLACE TABLE {CAND} COMMENT 'Topics nightly (oxjob #2085): queue candidates of the last run' AS
SELECT *, count(*) OVER (PARTITION BY rescore) AS n_kind FROM ({cand})
QUALIFY row_number() OVER (PARTITION BY rescore {ORDER}) <= {MAX_WORKS}""")
cnt = spark.sql(f"SELECT COALESCE(max(n_kind) FILTER (WHERE NOT rescore), 0) AS new, COALESCE(max(n_kind) FILTER (WHERE rescore), 0) AS changed FROM {CAND}").collect()[0]
take_new = min(cnt.new, MAX_WORKS)
take_re = min(cnt.changed, MAX_RESCORE, MAX_WORKS - take_new)
take = take_new + take_re
n_shards = max(1, math.ceil(take / SHARD_WORKS))
build_id = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
log(f"unscored works: {cnt.new:,}; served works whose text changed since scoring{' (forced)' if FORCE_RESCORE else ''}: {cnt.changed:,}"
    + (f" (from {FORCE})" if FORCE else "") + f"; queueing {take_new:,} new + {take_re:,} re-scores in {n_shards} shards; build {build_id}")
if cnt.new > MAX_WORKS:
    log(f"over max_works: the newest {MAX_WORKS:,} go now, {cnt.new - MAX_WORKS:,} wait for the next run")
if cnt.changed > take_re:
    log(f"re-scores capped (max_rescore {MAX_RESCORE:,}, max_works {MAX_WORKS:,}): {cnt.changed - take_re:,} wait for the next run")

spark.sql(f"""
CREATE OR REPLACE TABLE {QUEUE} CLUSTER BY (shard)
COMMENT 'Topics nightly queue (oxjob #1531): scorable works with no row in {TARGET}, then (#2085) works whose text changed since scoring (rescore); rebuilt every run by BuildTopicQueue; exported once by the Modal app openalex-topics-nightly'
AS SELECT CAST(pmod(hash(c.work_id), {n_shards}) AS INT) AS shard, c.work_id, c.title, c.abstract, c.venue,
          '{build_id}' AS build_id, current_timestamp() AS queued_at, c.text_key, c.rescore
FROM {CAND} c
QUALIFY row_number() OVER (PARTITION BY rescore {ORDER}) <= CASE WHEN c.rescore THEN {take_re} ELSE {take_new} END
""")
q = spark.sql(f"""SELECT count(*) AS n, count(DISTINCT work_id) AS ids, count_if(rescore) AS re, count(DISTINCT shard) AS shards,
  min(work_id) AS lo, max(work_id) AS hi FROM {QUEUE}""").collect()[0]
if q.n != take or q.ids != take or q.re != take_re:
    raise RuntimeError(f"queue holds {q.n:,} rows / {q.ids:,} ids / {q.re:,} re-scores, expected {take:,} / {take_re:,}")
log(f"queue {QUEUE}: {q.n:,} works ({q.re:,} re-scores), {q.shards} shards, ids W{q.lo} .. W{q.hi}")
dbutils.jobs.taskValues.set(key="build_id", value=build_id)
dbutils.jobs.taskValues.set(key="queued", value=int(q.n))
