# Databricks notebook source
# MAGIC %md
# MAGIC ### Reparse campaign stager (oxjob #984; population table since oxjob #2883)
# MAGIC
# MAGIC Stateless tick, scheduled every 20 min. Replaces the laptop-hosted campaign
# MAGIC runner so batch chaining does not depend on a workstation staying awake.
# MAGIC Each tick does exactly one of:
# MAGIC 1. a reparse-mode **Parse PDFs** run is active → nothing;
# MAGIC 2. inside the quiet window (00:00-03:00 UTC: the daily Parse PDFs run feeds the
# MAGIC    End 2 End then and gets GROBID to itself) → nothing;
# MAGIC 3. the queue still holds rows (a run died mid-batch) → trim the ids that
# MAGIC    already have an outcome, relaunch the drain;
# MAGIC 4. queue empty → stage the next batch of the population onto the ledger
# MAGIC    (`reparse_campaign_789`, which the daily awards job skips; batches continue
# MAGIC    from the last one) and the queue, launch the drain. When the population is
# MAGIC    exhausted it exits — pause the job in `jobs/reparse_campaign_stager.yaml`.
# MAGIC
# MAGIC To run another campaign: write its `source_pdf_id`s to a table, point
# MAGIC POPULATION at it, set FIRST_BATCH above every batch on the ledger, unpause.
# MAGIC
# MAGIC Guard: ≥3 failed reparse runs in the last 6h → this tick fails (email) and
# MAGIC launches nothing, so a broken driver does not burn ECS time all night.

# COMMAND ----------

from datetime import datetime, timedelta, timezone
from databricks.sdk import WorkspaceClient

PARSE_PDFS_JOB_ID = 99046008643006
LEDGER = "openalex.pdf.reparse_campaign_789"
QUEUE = "openalex.pdf.grobid_reparse_queue"
# oxjob #2883: PDFs whose stored GROBID 0.9.1 TEI turned title-only tables into body text
# (fixed in the sidecar 4 Dec 2026, openalex-grobid 5e8c427).
POPULATION = "openalex.pdf.reparse_campaign_2883_population"
PATCHED_SINCE = "2026-12-04T06:00:00Z"  # a good parse after this already has the fix
BATCH_SIZE = 500_000            # drains of 700K+ died of driver OOM (oxjobs #789, #2192)
FIRST_BATCH = 2_883_001         # 2883000 = the #2883 pilot; earlier campaigns used 1-90
MAX_WORKERS = 400
QUIET_UTC_HOURS = range(0, 3)   # the daily run (00:30 UTC) must finish before the 03:00 UTC End 2 End

w = WorkspaceClient()

def scalar(sql):
    return spark.sql(sql).collect()[0][0]

# COMMAND ----------

# Population ids not yet staged in this campaign, minus junk files and PDFs that
# already got a good parse from the fixed parser.
REMAINDER_SELECT = f"""
WITH post AS (
    SELECT DISTINCT source_pdf_id
    FROM openalex.pdf.grobid_processing_results
    WHERE created_date >= '{PATCHED_SINCE}' AND status LIKE 'success%'
),
remainder AS (
    SELECT p.source_pdf_id
    FROM {POPULATION} p
    LEFT ANTI JOIN (SELECT source_pdf_id FROM {LEDGER} WHERE batch >= {FIRST_BATCH}) c USING (source_pdf_id)
    LEFT ANTI JOIN post USING (source_pdf_id)
    LEFT ANTI JOIN openalex.pdf.invalid_pdfs i USING (source_pdf_id)
)
"""

# COMMAND ----------

def reparse_runs(active_only=False, since=None):
    out = []
    for run in w.jobs.list_runs(job_id=PARSE_PDFS_JOB_ID, active_only=active_only,
                                start_time_from=int(since.timestamp() * 1000) if since else None):
        full = w.jobs.get_run(run.run_id)
        op = full.overriding_parameters
        params = (op.notebook_params or {}) if op else {}
        if params.get("reparse_queue_only", "").lower() == "true":
            out.append(full)
    return out

def launch_drain(reason):
    run = w.jobs.run_now(job_id=PARSE_PDFS_JOB_ID, notebook_params={
        "reparse_queue_only": "true", "batch_size": str(BATCH_SIZE + 100_000), "max_workers": str(MAX_WORKERS)})
    print(f"launched Parse PDFs run {run.run_id} ({reason})")

# COMMAND ----------

active = reparse_runs(active_only=True)
if active:
    print(f"reparse run {active[0].run_id} active — nothing to do")
    dbutils.notebook.exit("active")

if datetime.now(timezone.utc).hour in QUIET_UTC_HOURS:
    print("quiet window: the daily Parse PDFs run has GROBID to itself — nothing to do")
    dbutils.notebook.exit("quiet")

recent_failed = [r for r in reparse_runs(since=datetime.now(timezone.utc) - timedelta(hours=6))
                 if r.state.result_state and r.state.result_state.value not in ("SUCCESS",)]
if len(recent_failed) >= 3:
    raise RuntimeError(f"{len(recent_failed)} failed reparse runs in the last 6h — not launching; inspect "
                       + ", ".join(str(r.run_id) for r in recent_failed))

# COMMAND ----------

queue_n = scalar(f"SELECT COUNT(*) FROM {QUEUE}")
if queue_n > 0:
    # A run died mid-batch: ids that already got an outcome row after this campaign
    # queued them are done — drop them so the relaunch only redoes the remainder.
    # (Only this campaign's ledger rows: an earlier campaign's queued_at would count
    # its own old parse as an outcome.)
    spark.sql(f"""
    DELETE FROM {QUEUE} q
    WHERE EXISTS (
        SELECT 1 FROM {LEDGER} c
        JOIN openalex.pdf.grobid_processing_results g ON g.source_pdf_id = c.source_pdf_id
        WHERE c.source_pdf_id = q.source_pdf_id AND c.batch >= {FIRST_BATCH} AND g.created_date >= c.queued_at
    )
    """)
    left = scalar(f"SELECT COUNT(*) FROM {QUEUE}")
    print(f"queue had {queue_n:,} undrained rows, {left:,} after trimming finished ids")
    if left > 0:
        launch_drain("resume undrained queue")
        dbutils.notebook.exit("resumed")
    # everything in the queue was already done — fall through and stage the next batch

# COMMAND ----------

last = scalar(f"SELECT COALESCE(MAX(batch), {FIRST_BATCH - 1}) FROM {LEDGER}")
batch = max(int(last) + 1, FIRST_BATCH)
spark.sql(f"""
INSERT INTO {LEDGER} (source_pdf_id, batch, queued_at)
{REMAINDER_SELECT}
SELECT source_pdf_id, {batch} AS batch, current_timestamp() AS queued_at
FROM remainder LIMIT {BATCH_SIZE}
""")
staged = scalar(f"SELECT COUNT(*) FROM {LEDGER} WHERE batch = {batch}")
if staged == 0:
    print("remainder exhausted — campaign complete; pause this job")
    dbutils.notebook.exit("complete")

spark.sql(f"""
INSERT INTO {QUEUE} (source_pdf_id)
SELECT c.source_pdf_id FROM {LEDGER} c
LEFT ANTI JOIN {QUEUE} q USING (source_pdf_id)
WHERE c.batch = {batch}
""")
print(f"staged batch {batch}: {staged:,} ids")
launch_drain(f"batch {batch}")
