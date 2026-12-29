# Databricks notebook source
# MAGIC %md
# MAGIC # Start the Authors job (oxjob #2871)
# MAGIC
# MAGIC The Authors job reads `openalex_works` beside `openalex_works_base` and `work_authors`, which this job rebuilds hours
# MAGIC before it publishes, and its last step deletes profiles no work has any more. So it may only run on a published night.
# MAGIC On 31 Oct 2026 its own 12:00 UTC schedule met a late night mid-rebuild: profiles with an ORCID fell from 11.0M to 8.5M
# MAGIC for ~22 h. Until 14 Dec a script on desk paused that schedule every night and started the job once the night published;
# MAGIC now this task starts it and the job has no schedule. A night that never publishes starts no Authors run.
# MAGIC
# MAGIC It starts the run and does not wait for it, so a slow or failed Authors run never holds up or fails this job.
# MAGIC `token` names the publication (the Publish_Works task run), so each one starts exactly one Authors run: a retry or a repair
# MAGIC of this task finds the run already started, and a repair that publishes again starts a new one, queued behind any still
# MAGIC going. Exits with the Authors run's id, which desk's close_night.py reads to check that run.

# COMMAND ----------

from databricks.sdk import WorkspaceClient

for k in ("job_id", "token"):
    dbutils.widgets.text(k, "")
job_id, token = int(dbutils.widgets.get("job_id")), dbutils.widgets.get("token").strip()
# an empty token could start a second run on a retry; an unfilled one would find the first night's run every night after
assert token and "{" not in token, f"bad token {token!r}"
run = WorkspaceClient().jobs.run_now(job_id=job_id, idempotency_token=token)
print(f"job {job_id}: run {run.run_id} (token {token})")
dbutils.notebook.exit(str(run.run_id))
