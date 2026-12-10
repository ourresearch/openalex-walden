# Databricks notebook source
# MAGIC %md
# MAGIC # Clinical trials freshness fuse (oxjob #3261)
# MAGIC The last task of Nightly Clinical Trials, run whatever the other tasks did (`run_if: ALL_DONE`). It fails, so the
# MAGIC job's failure alert fires, when tonight made no release, and says what that means and what to do. Nothing downstream
# MAGIC waits on it: the End 2 End and the snapshot keep reading the last release.

# COMMAND ----------

dbutils.widgets.text("databricks_run_id", "")
dbutils.widgets.text("max_age_hours", "30")
run_id = dbutils.widgets.get("databricks_run_id")
max_age = int(dbutils.widgets.get("max_age_hours"))
RELEASE = "openalex.clinical_trials.trial_release"

latest = (spark.sql(f"""SELECT max(created_at) t, (unix_timestamp(current_timestamp()) - unix_timestamp(max(created_at))) / 3600 age_h,
                               max(CASE WHEN release_id = '{run_id}' THEN 1 ELSE 0 END) = 1 this_run
                        FROM {RELEASE}""").collect()[0] if spark.catalog.tableExists(RELEASE) else None)
released_now = latest is not None and bool(latest.this_run)
age = latest.age_h if latest is not None and latest.t is not None else None
print("this run", run_id, "released:", released_now, "| latest release", latest.t if latest else None, f"({age} h)")

REMEDY = ("Remedy: open this run in Databricks and read the first failed task's error (each check names its code). "
          "Fix the cause, then 'Repair run' re-runs only the failed tasks; a repair that ends before 02:30 UTC is in "
          "tonight's End 2 End, a later one in tomorrow's. Doing nothing is safe for a night or two: the works join and "
          "the snapshot read the last release, so trials data is a day older, never wrong or missing. "
          "Owner: oxjob #3261 (index and release), #3257 (ingest and gold), #3258-#3260 (mentions, links, matching).")
if age is None or age > max_age:
    raise RuntimeError(f"TRIALS_RELEASE_STALE: the last clinical-trials release is "
                       f"{'none yet' if age is None else f'{age:.0f} h old'} (limit {max_age} h). " + REMEDY)
if not released_now:
    raise RuntimeError(f"TRIALS_NO_RELEASE_TONIGHT: run {run_id} made no release; the last one is {age:.0f} h old. " + REMEDY)
print("released in this run: fresh")
