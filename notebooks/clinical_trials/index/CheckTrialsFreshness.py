# Databricks notebook source
# MAGIC %md
# MAGIC # Clinical trials freshness fuse (oxjob #3261)
# MAGIC The last task of Nightly Clinical Trials, run whatever the other tasks did (`run_if: ALL_DONE`). It fails, so the
# MAGIC job's failure alert fires, when tonight made no release, and says what that means and what to do. Nothing downstream
# MAGIC waits on it: the End 2 End and the snapshot keep reading the last release.

# COMMAND ----------

dbutils.widgets.text("job_start", "")
dbutils.widgets.text("max_age_hours", "30")
job_start = dbutils.widgets.get("job_start")
max_age = int(dbutils.widgets.get("max_age_hours"))
RELEASE = "openalex.clinical_trials.trial_release"

latest = spark.sql(f"""SELECT max(created_at) t, (unix_timestamp(current_timestamp()) - unix_timestamp(max(created_at))) / 3600 age_h
                       FROM {RELEASE}""").collect()[0] if spark.catalog.tableExists(RELEASE) else None
since = spark.sql(f"SELECT CAST('{job_start}' AS TIMESTAMP) s").collect()[0].s if job_start else None
fresh = latest is not None and latest.t is not None and (since is None or latest.t >= since)
print("latest release", latest.t if latest else None, "| this run started", since)

REMEDY = ("Remedy: open this run in Databricks and read the first failed task's error (each check names its code). "
          "Fix the cause, then 'Repair run' re-runs only the failed tasks; a repair that ends before 02:30 UTC is in "
          "tonight's End 2 End, a later one in tomorrow's. Doing nothing is safe for a night or two: the works join and "
          "the snapshot read the last release, so trials data is a day older, never wrong or missing. "
          "Owner: oxjob #3261 (index and release), #3257 (ingest and gold), #3258-#3260 (mentions, links, matching).")
if not fresh:
    age = f"{latest.age_h:.0f} h old" if latest is not None and latest.t is not None else "none yet"
    stale = latest is None or latest.t is None or latest.age_h > max_age * 2
    raise RuntimeError(("TRIALS_RELEASE_STALE" if stale else "TRIALS_NO_RELEASE_TONIGHT")
                       + f": the last clinical-trials release is {age}. " + REMEDY)
print("released tonight: fresh")
