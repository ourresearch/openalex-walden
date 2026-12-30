# Databricks notebook source
# oxjob #3346: the ORCID Sync job writes openalex.works.work_authors by day, and the End 2 End (MatchAuthors, CarryMergedAuthors,
# UpdateWorkAuthors), the Authors job and ORCID Records write or rebuild what the sync reads and writes. Two writers at once can fail
# the nightly's MERGE on a concurrent change, and a plan made before another writer ran is stale (its checks read the seats as they
# were). So this task runs twice. Before planning it waits up to max_wait_min while one of those jobs has a run going. Right before
# the write (stale_since_ms = this job's start) it also refuses when any of them started a run since this job began, and does not
# wait. Either way it sets the task value go=false when it refuses: the day's plan is dropped and the next run picks everything up.
# shortcut: a check, not a lock: a run started in the seconds the write takes is not seen. The End 2 End's first work_authors writer
# starts hours into a full run; a hand-started single task is the residual risk.
import datetime as dt
import time

from databricks.sdk import WorkspaceClient

dbutils.widgets.text("max_wait_min", "240")
dbutils.widgets.text("stale_since_ms", "")
MAX_WAIT_S = int(dbutils.widgets.get("max_wait_min")) * 60
SINCE_MS = int(dbutils.widgets.get("stale_since_ms") or 0)
JOBS = {616701029470182: "Walden End 2 End", 63282467302934: "Authors", 220414947883896: "ORCID Records"}
w = WorkspaceClient()


def retry(f):
    for attempt in range(5):
        try:
            return f()
        except Exception as e:  # a transient API error must not read as "idle"
            print(f"list_runs failed ({e}); retrying", flush=True)
            time.sleep(30 * (attempt + 1))
    raise RuntimeError("could not read the jobs' runs")


def busy():
    out = [f"{name} run {r.run_id} going" for jid, name in JOBS.items()
           for r in retry(lambda: list(w.jobs.list_runs(job_id=jid, active_only=True, limit=5)))]
    if SINCE_MS:
        out += [f"{name} run {r.run_id} started since this job began" for jid, name in JOBS.items()
                for r in retry(lambda: list(w.jobs.list_runs(job_id=jid, start_time_from=SINCE_MS, limit=5)))]
    return out


start = time.time()
while True:
    b = busy()
    print(f"{dt.datetime.utcnow():%Y-%m-%d %H:%M:%S} UTC  busy: {b or 'none'}", flush=True)
    if not b or SINCE_MS or time.time() - start > MAX_WAIT_S:
        break
    time.sleep(120)
dbutils.jobs.taskValues.set(key="go", value="false" if b else "true")
print("go" if not b else "skipped: " + "; ".join(b))
