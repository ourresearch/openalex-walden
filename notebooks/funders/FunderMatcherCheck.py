# Databricks notebook source
# MAGIC %md
# MAGIC # Funder name matcher: did tonight's run fail? (oxjob #2373, prototype)
# MAGIC
# MAGIC The last task of Crossref Work Funders. `FunderMatcherNightly` writes the final answers even when its own run fails (the
# MAGIC readers then use the rules' answers for names not answered yet), and records whether it failed. This task fails the job
# MAGIC in that case, so a broken endpoint or permission is seen the next morning instead of hiding behind green runs.

# COMMAND ----------

failed = dbutils.jobs.taskValues.get(taskKey="funder_matcher", key="matcher_failed", default=False, debugValue=False)
error = dbutils.jobs.taskValues.get(taskKey="funder_matcher", key="matcher_error", default="", debugValue="")
if failed:
    raise RuntimeError(f"FUNDER MATCHER RUN FAILED tonight: {error}. The readers ran on the rules' answers for unanswered names.")
print("funder matcher ran cleanly")
