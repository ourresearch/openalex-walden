# Databricks notebook source
# MAGIC %md
# MAGIC # Trial-work links, step 2 of 2: links and served fields (oxjob #3259)
# MAGIC
# MAGIC Reads step 1's `trial_work_link_typed` and the verdicts, and rebuilds in full (deterministic; ~1.5M pairs):
# MAGIC `trial_work_links` (one row per link: registry, registration_number, work_id, link_type, held_by; internal;
# MAGIC link types results and citation; `protocol` rows are kept unserved: contract v3 has no such link type),
# MAGIC `work_clinical_trials` (the works field of SCHEMA § 9: one entry per trial, with reports_results true or false;
# MAGIC exactly one row per work that has or had a link; an emptied list is written as []), and `trial_link_counts` (the trial side, keyed by trial_id, for the gold build).
# MAGIC Which types are served: `config.json` (a type ships only above its bar). `R` ids come from `trial_lookup` here
# MAGIC and nowhere upstream.

# COMMAND ----------

import json, os, sys
sys.path.insert(0, os.path.join(os.getcwd(), "lib"))
import trial_work_links as twl  # noqa: E402

dbutils.widgets.text("trial_lookup", "openalex.clinical_trials.trial_lookup")
dbutils.widgets.text("verdicts", "openalex.clinical_trials.trial_work_link_verdicts")
dbutils.widgets.text("out_schema", "openalex.clinical_trials")
# a night that would empty more than this share of the works that had links stops before publishing
dbutils.widgets.text("max_shrink", "0.2")
# so does a night where the current question has not read more than this share of the pairs that need it: an unread pair
# serves no results, so switching the question before its sweep is complete would empty links quietly
dbutils.widgets.text("max_unread", "0.02")
I = {k: dbutils.widgets.get(k) for k in ("trial_lookup", "verdicts", "out_schema")}
MAX_SHRINK = float(dbutils.widgets.get("max_shrink"))
MAX_UNREAD = float(dbutils.widgets.get("max_unread"))
O = I["out_schema"] + "."
# served pathways: 'link_type|held_by|decided_by', each listed only after its held-out bar passed (EXPLORE.md, #3259)
SERVED = json.load(open(os.path.join(os.getcwd(), "config.json")))["served"]
bad = [p for p in SERVED if p.split("|")[0] not in twl.LINK_TYPES or len(p.split("|")) != 3]
assert not bad, f"config.json: malformed pathways {bad}"
print("served pathways:", SERVED or "none")
dups = spark.sql(f"SELECT count(*) - count(DISTINCT registry, number) FROM {I['trial_lookup']}").first()[0]
assert dups == 0, f"trial_lookup has {dups} duplicate (registry, number) rows: a number must resolve to one trial or none"

# COMMAND ----------

# The typed pairs must come from this version's rules: an older table would pass its unchecked pairs off as settled.
known = {r for r, _, _ in twl.RULES}
old = {r["rule_id"] for r in spark.sql(f"SELECT DISTINCT rule_id FROM {O}trial_work_link_typed").collect()} - known
assert not old, f"trial_work_link_typed holds rules this version doesn't have ({sorted(old)}): run TypeTrialWorkLinks first"
# Coverage: every pair the model types or checks, by rule, with no verdict for the current question.
cov = spark.sql(f"""SELECT t.rule_id, count(*) AS pairs, count_if(v.work_id IS NULL) AS unread
FROM {O}trial_work_link_typed t
LEFT JOIN (SELECT DISTINCT registry, registration_number, work_id FROM {I['verdicts']} WHERE question_version = '{twl.QUESTION_VERSION}') v
  ON v.registry = t.registry AND v.registration_number = t.registration_number AND v.work_id = t.work_id
WHERE t.rule_type = 'model' OR t.rule_id IN {twl._list(twl.CHECKED_RULES)} GROUP BY 1 ORDER BY 1""").collect()
need, unread = sum(r["pairs"] for r in cov), sum(r["unread"] for r in cov)
print(f"{twl.QUESTION_VERSION} has read {need - unread:,} of {need:,} pairs; unread by rule:", {r["rule_id"]: r["unread"] for r in cov})
assert not need or unread / need <= MAX_UNREAD, (
    f"{unread:,} of {need:,} pairs have no {twl.QUESTION_VERSION} verdict (> {MAX_UNREAD:.0%}): stopping before publishing; "
    "run TypeTrialWorkLinks until its queue is empty")

# COMMAND ----------

# Stage all three outputs, check them, then publish together.
spark.sql(f"CREATE OR REPLACE TABLE {O}trial_work_links_next AS {twl.links_sql(O + 'trial_work_link_typed', I['verdicts'], SERVED)}")
display(spark.sql(f"""SELECT link_type, held_by, decided_by, served, count(*) links, count(DISTINCT work_id) works
FROM {O}trial_work_links_next GROUP BY ALL ORDER BY 1, 2, 3"""))
k = spark.sql(f"""SELECT count(*) - count(DISTINCT registry, registration_number, work_id, link_type, held_by)
FROM {O}trial_work_links_next""").first()[0]
assert k == 0, f"trial_work_links: {k} duplicate link keys"

prev = O + "work_clinical_trials"
has_prev = spark.catalog.tableExists(prev)
spark.sql(f"""CREATE OR REPLACE TABLE {O}work_clinical_trials_next AS
{twl.work_field_sql(O + 'trial_work_links_next', I['trial_lookup'], previous=prev if has_prev else None)}""")
n, n_ids = spark.sql(f"SELECT count(*), count(DISTINCT work_id) FROM {O}work_clinical_trials_next").first()
assert n == n_ids, f"work_clinical_trials: {n} rows for {n_ids} works"
bad = spark.sql(f"""SELECT count(*) FROM {O}work_clinical_trials_next WHERE exists(clinical_trials, x -> x.reports_results IS NULL)
  OR size(filter(clinical_trials, x -> x.id IS NOT NULL)) <> size(array_distinct(filter(clinical_trials, x -> x.id IS NOT NULL).id))""").first()[0]
assert bad == 0, f"work_clinical_trials: {bad} works list a trial twice, or without saying whether they report its results"
if has_prev:
    had, lost, changed = spark.sql(f"""SELECT count_if(size(p.clinical_trials) > 0),
      count_if(size(p.clinical_trials) > 0 AND size(n.clinical_trials) = 0),
      count_if(p.work_id IS NULL OR to_json(n.clinical_trials) <> to_json(p.clinical_trials)
        OR n.cited_by_clinical_trial_count <> p.cited_by_clinical_trial_count)
      FROM {O}work_clinical_trials_next n LEFT JOIN {prev} p ON p.work_id = n.work_id""").first()
    print(f"works whose field changes tonight: {changed:,}; emptied: {lost:,} of {had:,} that had entries")
    assert not had or lost / had <= MAX_SHRINK, (
        f"{lost:,} of {had:,} works would lose every link (> {MAX_SHRINK:.0%}): stopping before publishing; "
        "rerun with a higher max_shrink only for an intended change")

spark.sql(f"""CREATE OR REPLACE TABLE {O}trial_link_counts_next AS {twl.trial_counts_sql(O + 'trial_work_links_next', I['trial_lookup'],
  "(SELECT work_id, year(publication_date) AS year FROM " + O + "trial_work_link_work_facts)")}""")
n, n_ids = spark.sql(f"SELECT count(*), count(DISTINCT trial_id) FROM {O}trial_link_counts_next").first()
assert n == n_ids, f"trial_link_counts: {n} rows for {n_ids} trials"

# COMMAND ----------

for t in ("trial_work_links", "work_clinical_trials", "trial_link_counts"):
    spark.sql(f"CREATE OR REPLACE TABLE {O}{t} AS SELECT * FROM {O}{t}_next")
    spark.sql(f"DROP TABLE {O}{t}_next")
print(f"published: {n:,} trials with served links")
