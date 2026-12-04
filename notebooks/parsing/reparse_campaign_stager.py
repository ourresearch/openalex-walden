# Databricks notebook source
# MAGIC %md
# MAGIC ### Reparse campaign stager (oxjob #984; population table since oxjob #2883)
# MAGIC
# MAGIC Stateless tick, scheduled every 20 min. Replaces the laptop-hosted campaign
# MAGIC runner so batch chaining does not depend on a workstation staying awake.
# MAGIC Each tick does exactly one of:
# MAGIC 1. any **Parse PDFs** run is active (a drain, or the daily run) → nothing;
# MAGIC 2. inside the quiet window (20:30-04:10 UTC: a drain launched before it ends
# MAGIC    by the daily run's start at 00:30, which then has GROBID to itself until the
# MAGIC    03:00 UTC End 2 End; GROBID's ECS schedule drops to 1 task at 04:00) → nothing;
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
TAIL_FOLD = 90_000              # a remainder up to BATCH_SIZE + this goes whole into the last batch (under the drain's
                                # BATCH_SIZE + 100K cap), so a small tail lands with it, not a day later after the quiet
                                # window (oxjob #2883: 581K left for the last 5 Dec UTC launch, 4 Dec)
FIRST_BATCH = 2_883_001         # 2883000 = the #2883 pilot; earlier campaigns used 1-90
MAX_WORKERS = 600               # = 60 GROBID tasks x 10 engines. At 400, wave 1 ran ~2,600 parses/min with GROBID CPU
                                # at ~37% (each request ~9 s, so the client sets the pace); #1646's drains ran 600
                                # (oxjob #2883, 4 Dec)

def in_quiet_window(now):
    # A 500K drain takes 3-4 h (oxjob #2883 wave 1: ~18 min of candidate resolution, then 2,000-3,000 parses a
    # minute), so the last launch is 20:30 UTC; the daily run (00:30 UTC) feeds the 03:00 UTC End 2 End, and GROBID's
    # ECS schedule forces 1 task at 04:00-04:05 UTC.
    return (now.hour, now.minute) >= (20, 30) or (now.hour, now.minute) < (4, 10)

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
    SELECT DISTINCT p.source_pdf_id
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

# Destructive-change guard (oxjob #2883): a campaign parse that drops a PDF's authors, affiliations, funders or abstract
# to nothing gets its old parse row re-appended, so the PDF keeps its old metadata and gives up the re-parse. (In the
# pilot every such case was a #2367 thesis TEI, now left out of the population; the guard is the net for the rest.)
# Once a day, 00:00-02:30 UTC, before the 03:00 UTC End 2 End: it checks parses from earlier UTC days only, because
# pdf_works ties rows of one url written the same UTC day, so a re-append holds only on a later day than the parse.
# It runs even while a drain is active (blind appends don't conflict), and a failure is logged, not raised: the
# campaign goes on and the job's daily check reads this table.
GUARD = "openalex.pdf.reparse_campaign_2883_guard"
OLD_HEADER = "openalex.pdf.reparse_campaign_2883_old_header"
CAMPAIGN_START = "2026-12-04T05:00:00Z"

def run_guard(now):
    today = now.strftime("%Y-%m-%dT00:00:00Z")
    lower = max(CAMPAIGN_START, (now - timedelta(days=2)).strftime("%Y-%m-%dT00:00:00Z"))
    spark.sql(f"CREATE TABLE IF NOT EXISTS {GUARD} (source_pdf_id STRING, new_s3_key STRING, reason STRING, guarded_at TIMESTAMP)")
    if scalar(f"SELECT COUNT(*) FROM {GUARD} WHERE guarded_at >= '{today}'"):
        print("guard: already ran today")
        return
    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW guard_new AS
    WITH new AS (
        SELECT g.source_pdf_id, g.s3_key, g.xml_content AS x
        FROM openalex.pdf.grobid_processing_results g
        JOIN {POPULATION} p ON g.source_pdf_id = p.source_pdf_id AND g.s3_key != p.old_s3_key
        LEFT ANTI JOIN {GUARD} d ON d.source_pdf_id = g.source_pdf_id
        WHERE g.created_date >= '{lower}' AND g.created_date < '{today}' AND g.status = 'success'
        QUALIFY row_number() OVER (PARTITION BY g.source_pdf_id ORDER BY g.created_date DESC) = 1
    ),
    counts AS (
        SELECT source_pdf_id, s3_key,
          regexp_count(substring_index(substring_index(x, '</analytic>', 1), '<sourceDesc', -1), '<author[ >]') AS authors,
          regexp_count(substring_index(substring_index(x, '</analytic>', 1), '<sourceDesc', -1), '<affiliation[ >]') AS affs,
          regexp_count(x, '<funder[ >]') AS funders,
          length(trim(regexp_replace(regexp_extract(x, '(?s)<abstract[^>]*>(.*?)</abstract>', 1), '<[^>]+>', ''))) > 0 AS abstract
        FROM new
    )
    SELECT c.source_pdf_id, c.s3_key AS new_s3_key,
           concat_ws(',', CASE WHEN o.old_authors > 0 AND c.authors = 0 THEN 'authors' END,
                          CASE WHEN o.old_affs > 0 AND c.affs = 0 THEN 'affiliations' END,
                          CASE WHEN o.old_funders > 0 AND c.funders = 0 THEN 'funders' END,
                          CASE WHEN o.old_abstract AND NOT c.abstract THEN 'abstract' END) AS reason
    FROM counts c JOIN {OLD_HEADER} o USING (source_pdf_id)
    """)
    spark.sql("CREATE OR REPLACE TABLE openalex.transient.reparse_campaign_2883_guard_run AS SELECT * FROM guard_new")
    run = "openalex.transient.reparse_campaign_2883_guard_run"
    n_checked = scalar(f"SELECT COUNT(*) FROM {run}")
    n_hits = scalar(f"SELECT COUNT(*) FROM {run} WHERE reason != ''")
    if n_hits:
        spark.sql(f"""
        INSERT INTO openalex.pdf.grobid_processing_results
        SELECT g.id, g.status, g.source_pdf_id, g.url, g.native_id, g.native_id_namespace, g.s3_key, g.s3_path,
               g.xml_content, g.error_message, current_timestamp()
        FROM openalex.pdf.grobid_processing_results g
        JOIN {POPULATION} p ON g.source_pdf_id = p.source_pdf_id AND g.s3_key = p.old_s3_key
        JOIN (SELECT source_pdf_id FROM {run} WHERE reason != '') h ON h.source_pdf_id = g.source_pdf_id
        WHERE g.status IN ('success', 'success - cached response')
          AND g.created_date >= '2026-08-01' AND g.created_date < '{PATCHED_SINCE}'
        QUALIFY row_number() OVER (PARTITION BY g.source_pdf_id ORDER BY g.created_date DESC) = 1
        """)
    # Every checked PDF is logged (reason '' = kept), so a later run skips it.
    spark.sql(f"INSERT INTO {GUARD} SELECT source_pdf_id, new_s3_key, reason, current_timestamp() FROM {run}")
    print(f"guard: checked {n_checked:,} campaign parses from {lower} to {today}; {n_hits:,} dropped "
          "authors/affiliations/funders/abstract and got their old row re-appended")

now = datetime.now(timezone.utc)
if now.hour < 2 or (now.hour == 2 and now.minute < 30):
    try:
        run_guard(now)
    except Exception as e:  # logged, not raised: see above
        print(f"guard FAILED (campaign continues): {e!r}")

# COMMAND ----------

active = list(w.jobs.list_runs(job_id=PARSE_PDFS_JOB_ID, active_only=True))
if active:
    print(f"Parse PDFs run {active[0].run_id} active — nothing to do")
    dbutils.notebook.exit("active")

# COMMAND ----------

if in_quiet_window(datetime.now(timezone.utc)):
    print("quiet window: the daily Parse PDFs run gets GROBID to itself — nothing to do")
    dbutils.notebook.exit("quiet")

recent_failed = [r for r in reparse_runs(since=datetime.now(timezone.utc) - timedelta(hours=6))
                 if r.state.result_state and r.state.result_state.value not in ("SUCCESS",)]
if len(recent_failed) >= 3:
    raise RuntimeError(f"{len(recent_failed)} failed reparse runs in the last 6h — not launching; inspect "
                       + ", ".join(str(r.run_id) for r in recent_failed))

# COMMAND ----------

queue_n = scalar(f"SELECT COUNT(*) FROM {QUEUE}")
if queue_n > 0:
    # A run died mid-batch, or left ids the drain keeps for a retry. Drop ids that already got a final outcome row (a
    # good parse or a permanent failure) after this campaign queued them, and ids that failed twice since (a retry
    # is bounded: their old parse keeps serving). Only this campaign's ledger rows: an earlier campaign's queued_at
    # would count its own old parse as an outcome.
    spark.sql(f"""
    DELETE FROM {QUEUE}
    WHERE source_pdf_id IN (
        SELECT c.source_pdf_id
        FROM {LEDGER} c
        JOIN {QUEUE} q ON q.source_pdf_id = c.source_pdf_id
        JOIN openalex.pdf.grobid_processing_results g ON g.source_pdf_id = c.source_pdf_id
        WHERE c.batch >= {FIRST_BATCH} AND g.created_date >= c.queued_at AND g.created_date >= '{CAMPAIGN_START}'
        GROUP BY c.source_pdf_id
        HAVING count_if(g.status LIKE 'success%'
                        OR coalesce(g.error_message, '') RLIKE '^HTTP error:? ?(400|404|413|422)') > 0
            OR count_if(g.status NOT LIKE 'success%') >= 2
    )
    """)
    left = scalar(f"SELECT COUNT(*) FROM {QUEUE}")
    print(f"queue had {queue_n:,} undrained rows, {left:,} after trimming finished ids")
    if left >= 1_000:
        launch_drain("resume undrained queue")
        dbutils.notebook.exit("resumed")
    # A few left (retries): they ride with the next batch (the queue insert below keeps them), never a drain of their own.

# COMMAND ----------

last = scalar(f"SELECT COALESCE(MAX(batch), {FIRST_BATCH - 1}) FROM {LEDGER}")
batch = max(int(last) + 1, FIRST_BATCH)
left_n = scalar(f"{REMAINDER_SELECT} SELECT COUNT(*) FROM remainder")
take = left_n if left_n <= BATCH_SIZE + TAIL_FOLD else BATCH_SIZE
print(f"remainder {left_n:,}; staging {take:,}")
spark.sql(f"""
INSERT INTO {LEDGER} (source_pdf_id, batch, queued_at)
{REMAINDER_SELECT}
SELECT source_pdf_id, {batch} AS batch, current_timestamp() AS queued_at
FROM remainder LIMIT {take}
""")
staged = scalar(f"SELECT COUNT(*) FROM {LEDGER} WHERE batch = {batch}")
if staged == 0:
    if scalar(f"SELECT COUNT(*) FROM {QUEUE}"):
        launch_drain("population done: last retries")  # bounded: an id is trimmed after two failures
        dbutils.notebook.exit("retries")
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
