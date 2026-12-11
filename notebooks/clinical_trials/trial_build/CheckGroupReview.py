# Databricks notebook source
# MAGIC %md
# MAGIC # Clinical trials grouping: the review table stays small (oxjob #3257, work/GROUPING.md)
# MAGIC Runs at the end of Nightly Clinical Trials, whatever the other tasks did (`run_if: ALL_DONE`). The ids stage settles
# MAGIC groupings by itself every night: a pair the model check confirms is merged, and one it refutes is split. What it
# MAGIC can't settle stays as it is and is written to `trial_group_review`. This check prints those rows by kind, and
# MAGIC fails, so the job's failure alert fires, only when the last successful ids run left more than `max_open`. Nothing
# MAGIC waits on it: the build has already published.

# COMMAND ----------

dbutils.widgets.text("table_prefix", "", "dev_ for the dev tables")
dbutils.widgets.text("max_open", "200", "rows one ids run may leave before this fails")
S = "openalex.clinical_trials." + dbutils.widgets.get("table_prefix").strip()
MAX_OPEN = int(dbutils.widgets.get("max_open"))

last = spark.sql(f"""SELECT run_id FROM {S}trial_build_runs WHERE status = 'SUCCEEDED' AND stages LIKE '%ids%'
                     ORDER BY started_at DESC LIMIT 1""").collect()
if not last:
    dbutils.notebook.exit("no successful ids run yet")
run_id = last[0].run_id
kinds = {r.kind: r.n for r in spark.sql(f"""SELECT kind, count(*) n FROM {S}trial_group_review
                                            WHERE run_id = '{run_id}' GROUP BY kind""").collect()}
total = sum(kinds.values())
print(f"ids run {run_id}: {total} rows left for review {kinds}")

REMEDY = (
    "What the kinds mean and what to do (oxjob #3257, work/GROUPING.md):\n"
    "- pending_split: a grouped pair that #3265's pair writer no longer groups, with no verdict of 'different, high'. "
    "If registry_pairs holds the pair as 'hold' without a verdict, the model check hasn't reached it yet: raise "
    "BuildRegistryPairs' max_judge for one night. If the pair is missing from registry_pairs, its cross-reference "
    "went away and nothing judges it: extend the pair writer to judge pairs that share a trial in trial_keys.\n"
    "- merge_refused / join_refused: a merge or join that would put three registrations in one trial or bring a "
    "held pair together. These clear once the trial's pending split is settled.\n"
    "- partner_on_other_trial / partner_conflict: a partner number that can't be shown. These clear when a merge "
    "or split settles the partner's trial.\n"
    f"List them: SELECT * FROM {S}trial_group_review WHERE run_id = '{run_id}'. Doing nothing is safe: every trial "
    "stays as it was, and no ID changes.")
if total > MAX_OPEN:
    raise RuntimeError(f"TRIALS_GROUP_REVIEW_GROWING: ids run {run_id} left {total} rows (limit {MAX_OPEN}): {kinds}.\n" + REMEDY)
dbutils.notebook.exit(f"{total} rows, under {MAX_OPEN}")
