# Databricks notebook source
# MAGIC %md
# MAGIC # Release clinical trials (oxjob #3261)
# MAGIC The last task of Nightly Clinical Trials. Only when every input of tonight's run passed (gold built from the pinned
# MAGIC contract, the index synced from that gold, the works links rebuilt), it copies the released tables
# MAGIC (`clinical_trials_api_release`, `work_clinical_trials_release`, by DEEP CLONE at the versions it checked) and appends
# MAGIC one row to `trial_release`. The works join (End 2 End, Launch B) and the snapshot export read only the `_release`
# MAGIC tables, so a failed night leaves yesterday's release in place: nothing downstream reads a half-built night, and the
# MAGIC End 2 End is never blocked. Revert a bad release: `RESTORE TABLE <t>_release TO VERSION AS OF <previous>` for each
# MAGIC table and delete its `trial_release` row.

# COMMAND ----------

import json, os, sys

dbutils.widgets.text("databricks_run_id", "")
dbutils.widgets.text("job_start", "")          # {{job.start_time.iso_datetime}}: tonight's inputs must be newer
dbutils.widgets.text("overrides_json", "")
HERE = os.getcwd()
sys.path.insert(0, HERE)
import trials_mapping as tm

cfg = json.load(open(os.path.join(HERE, "config.prod.json")))
cfg.update(json.loads(dbutils.widgets.get("overrides_json") or "{}"))
S = "openalex.clinical_trials."
RELEASE, LINKS = S + "trial_release", S + "work_clinical_trials"
run_id = dbutils.widgets.get("databricks_run_id") or "manual"
job_start = dbutils.widgets.get("job_start") or None
fields, repo_sha = tm.load_fields()


def one(q):
    rows = spark.sql(q).collect()
    return rows[0] if rows else None


def require(ok, code):
    if not ok:
        raise RuntimeError(code)

# COMMAND ----------

since = f"CAST('{job_start}' AS TIMESTAMP)" if job_start else "current_timestamp() - INTERVAL 20 HOURS"
gold = one(f"""SELECT run_id, api_table_version, contract_sha256, finished_at FROM {cfg['build_runs_table']}
               WHERE status = 'SUCCEEDED' AND started_at >= {since} ORDER BY finished_at DESC LIMIT 1""")
require(gold is not None, "NO_GOLD_BUILD_TONIGHT: Nightly Clinical Trials' build_gold did not succeed in this run; yesterday's release stands")
require(gold.contract_sha256 == repo_sha, f"CONTRACT_MISMATCH: gold {gold.contract_sha256[:12]} repo {repo_sha[:12]}")
sync = one(f"""SELECT run_id, index_name, counts FROM {cfg['runs_table']}
               WHERE status = 'SUCCEEDED' AND started_at >= {since} ORDER BY started_at DESC LIMIT 1""")
require(sync is not None, "NO_SYNC_TONIGHT: the index sync did not succeed in this run; yesterday's release stands")
from delta.tables import DeltaTable
links_hist = DeltaTable.forName(spark, LINKS).history(1).select("version", "timestamp").collect()[0]
since_ts = one(f"SELECT {since} t").t
require(links_hist.timestamp >= since_ts, f"LINKS_NOT_REBUILT_TONIGHT: work_clinical_trials last written {links_hist.timestamp}")
dups = one(f"SELECT count(*) n FROM (SELECT work_id FROM {LINKS} VERSION AS OF {links_hist.version} GROUP BY work_id HAVING count(*) > 1)").n
require(dups == 0, f"LINKS_WORK_ID_NOT_UNIQUE: {dups}")
print("gold", gold.run_id, "v", gold.api_table_version, "| sync", sync.run_id, sync.index_name, "| links v", links_hist.version)

# COMMAND ----------

# copy what was checked, at the versions checked, then record the release (the row is written last)
spark.sql(f"CREATE OR REPLACE TABLE {cfg['api_table']}_release DEEP CLONE {cfg['api_table']} VERSION AS OF {int(gold.api_table_version)}")
spark.sql(f"CREATE OR REPLACE TABLE {LINKS}_release DEEP CLONE {LINKS} VERSION AS OF {int(links_hist.version)}")
commit = None
try:
    from databricks.sdk import WorkspaceClient
    r = WorkspaceClient().jobs.get_run(int(run_id))
    commit = r.git_source.git_snapshot.used_commit if r.git_source and r.git_source.git_snapshot else None
except Exception as e:                                    # a manual run has no job run id
    print("no git commit:", type(e).__name__)
spark.sql(f"""CREATE TABLE IF NOT EXISTS {RELEASE} (release_id STRING, created_at TIMESTAMP, contract_sha256 STRING,
    gold_run_id STRING, api_table_version BIGINT, links_table_version BIGINT, index_name STRING, sync_run_id STRING,
    walden_commit STRING, counts STRING)""")
spark.createDataFrame([(run_id, repo_sha, gold.run_id, int(gold.api_table_version), int(links_hist.version), sync.index_name,
                        sync.run_id, commit, sync.counts)],
                      "release_id STRING, contract_sha256 STRING, gold_run_id STRING, api_table_version BIGINT, links_table_version BIGINT, "
                      "index_name STRING, sync_run_id STRING, walden_commit STRING, counts STRING") \
    .selectExpr("release_id", "current_timestamp() created_at", "contract_sha256", "gold_run_id", "api_table_version",
                "links_table_version", "index_name", "sync_run_id", "walden_commit", "counts") \
    .write.mode("append").saveAsTable(RELEASE)
print("released", run_id)
