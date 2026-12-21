# Databricks notebook source
# MAGIC %md
# MAGIC # Release clinical trials (oxjob #3261)
# MAGIC The last task of Nightly Clinical Trials. Only when every input of THIS run passed (gold built tonight from the
# MAGIC repo's contract; the index synced in this run, from that same gold version, behind the read alias; the works links
# MAGIC written tonight by a real write, not empty, not shrunk by half), it copies the released tables
# MAGIC (`clinical_trials_api_release`, then `work_clinical_trials_release`, by DEEP CLONE at the versions it checked; if the
# MAGIC second copy fails the first is restored) and appends one row to `trial_release` naming every version. The works
# MAGIC join (End 2 End, Launch B) and the snapshot export read only the `_release` tables, so a failed night leaves
# MAGIC yesterday's release in place and the End 2 End is never blocked. The job ends by ~02:00 UTC, before the End 2 End
# MAGIC (03:00) reads; the two copies are seconds apart. Revert a bad release: `RESTORE TABLE <t>_release TO VERSION AS OF
# MAGIC <its previous version>` for both tables (the row names them) and delete the row.

# COMMAND ----------

import json, os, sys

dbutils.widgets.text("databricks_run_id", "")
dbutils.widgets.text("job_start", "")          # {{job.start_time.iso_datetime}}: tonight's inputs are newer, or by this run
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

require(run_id != "manual" or job_start, "A manual release needs job_start (the start of the run whose sync it releases)")
since = f"CAST('{job_start}' AS TIMESTAMP)" if job_start else "current_timestamp() - INTERVAL 20 HOURS"
since_ts = one(f"SELECT {since} t").t
from delta.tables import DeltaTable


def history(t):
    """Its commits, with the job run Databricks recorded for each. In a repair of this run, job_start is the repair's
    start, but what the run built before it still carries this run's id, so a repair can release it."""
    return DeltaTable.forName(spark, t).history(100) \
        .selectExpr("version", "timestamp", "operation", "job.jobRunId AS job_run_id").collect()


gold = one(f"""SELECT * FROM {cfg['build_runs_table']}
               WHERE status = 'SUCCEEDED' AND api_table_version IS NOT NULL ORDER BY finished_at DESC LIMIT 1""")
gold = gold.asDict() if gold is not None else None
require(gold is not None and (gold["started_at"] >= since_ts or any(
            h.version == gold["api_table_version"] and h.job_run_id == run_id for h in history(cfg["api_table"]))),
        "NO_GOLD_BUILD_TONIGHT: build_gold did not succeed in this run; yesterday's release stands")
require(gold["contract_sha256"] == repo_sha, f"CONTRACT_MISMATCH: gold {gold['contract_sha256'][:12]} repo {repo_sha[:12]}")
sync = one(f"""SELECT * FROM {cfg['runs_table']} WHERE run_id = '{run_id}' AND status = 'SUCCEEDED' AND mode = 'elasticsearch'
               ORDER BY started_at DESC LIMIT 1""")
require(sync is not None, f"NO_SYNC_IN_THIS_RUN: no successful search sync recorded for run {run_id}; yesterday's release stands")
require(sync.read_alias == cfg["read_alias"], f"SYNC_NOT_THE_SERVING_INDEX: synced through {sync.read_alias}")
require(sync.api_table_version == gold["api_table_version"] and sync.contract_sha256 == repo_sha,
        f"SYNC_NOT_THIS_GOLD: sync read api v{sync.api_table_version}, tonight's gold is v{gold['api_table_version']}")

# the links: the works' side written with the trials' side gold read (tm.links_gold_read), by a real write tonight.
# gold's links_table_version is a version of trial_link_counts, never of work_clinical_trials: the two tables' numbers
# were equal until Databricks vacuumed one of them on 20 Dec 2026 and that night's release was refused.
counts_version = gold.get("links_table_version")
links = tm.links_gold_read(history(LINKS), history(S + "trial_link_counts") if counts_version is not None else (), counts_version)
require(links is not None, f"LINKS_VERSION_NOT_FOUND: no write of {LINKS} goes with trial_link_counts v{counts_version}")
require(links.timestamp >= since_ts or links.job_run_id == run_id,
        f"LINKS_NOT_REBUILT_TONIGHT: work_clinical_trials' last write {links.timestamp}")
n_links = one(f"SELECT count(*) n FROM {LINKS} VERSION AS OF {links.version}").n
dups = one(f"SELECT count(*) n FROM (SELECT work_id FROM {LINKS} VERSION AS OF {links.version} GROUP BY work_id HAVING count(*) > 1)").n
require(dups == 0, f"LINKS_NOT_UNIQUE: {dups} duplicate work_ids")
# the works field has the contract's shape (a work lists each trial once and says whether it reports its results), every entry filled
links_at = f"{LINKS} VERSION AS OF {links.version}"
want = tm.works_side_types(fields)
have = {f.name: f.dataType.simpleString() for f in spark.sql(f"SELECT * FROM {links_at}").schema if f.name != "work_id"}
require(have == want, f"LINKS_NOT_THE_CONTRACTS_SHAPE: {have}, contract {want}")
entries = one(tm.work_links_check_sql(fields, links_at)).asDict()
require(not entries["works_with_a_bad_entry"] and not entries["works_listing_a_trial_twice"], f"LINKS_BAD_ENTRIES: {entries}")
prev = one(f"SELECT counts FROM {RELEASE} ORDER BY created_at DESC LIMIT 1") if spark.catalog.tableExists(RELEASE) else None
prev_links = json.loads(prev.counts).get("links_rows") if prev is not None and prev.counts else None
# Links build empty until #3259 serves a pathway (links/config.json "served"); empty is fine then, and the drop fuse
# below refuses a table that empties after it had links.
require(prev_links is None or n_links >= 0.5 * prev_links, f"LINKS_DROP_FUSE: {n_links} rows, last release {prev_links}")
prev_yes = json.loads(prev.counts).get("link_entries_reporting_results") if prev is not None and prev.counts else None
require(not prev_yes or entries["entries_reporting_results"] >= 0.5 * prev_yes,        # a "no" on every entry has the right shape
        f"RESULTS_DROP_FUSE: {entries['entries_reporting_results']} entries report results, last release {prev_yes}")
# The works the End 2 End re-stamps for trials are those whose links change; a bug that links millions of works would
# re-stamp them all. Once the works carry clinical_trials (Launch B's first End 2 End; before it nothing reads the
# links, and Launch B's own step counts the re-stamps against #3259's count that day), the number of works with a link
# or a citing trial may grow at most link_works_growth_fuse x a night. From zero (a pathway switched on after Launch B)
# it may reach link_works_first_max, a config value set for that night (with a pre-clear when it is near 7.5M). A
# refusal keeps yesterday's release; raise a limit only for a change you planned.
link_works = one(f"""SELECT count(*) n FROM {LINKS} VERSION AS OF {links.version}
                     WHERE SIZE(clinical_trials) > 0 OR cited_by_clinical_trial_count > 0""").n
prev_link_works = json.loads(prev.counts).get("link_works") if prev is not None and prev.counts else None
works_read_links = "clinical_trials" in spark.table("openalex.works.openalex_works").columns
if works_read_links:
    cap = cfg["link_works_growth_fuse"] * prev_link_works if prev_link_works else cfg.get("link_works_first_max", 0)
    require(link_works <= cap, f"LINK_WORKS_FUSE: {link_works} works with trial links, allowed {int(cap)} "
                               f"(last release {prev_link_works})")
print("gold", gold["run_id"], "v", gold["api_table_version"], "| sync", sync.run_id, sync.index_name,
      "| links v", links.version, n_links, "rows")

# COMMAND ----------

# copy what was checked, at the versions checked, then record the release (the row is written last)
def version_of(t):
    return int(spark.sql(f"DESCRIBE HISTORY {t} LIMIT 1").collect()[0].version) if spark.catalog.tableExists(t) else None

API_REL, LINKS_REL = cfg["api_table"] + "_release", LINKS + "_release"
api_before = version_of(API_REL)
spark.sql(f"CREATE OR REPLACE TABLE {API_REL} DEEP CLONE {cfg['api_table']} VERSION AS OF {int(gold['api_table_version'])}")
try:
    spark.sql(f"CREATE OR REPLACE TABLE {LINKS_REL} DEEP CLONE {LINKS} VERSION AS OF {int(links.version)}")
except Exception:
    if api_before is not None:                            # keep the pair together: put the trials copy back
        spark.sql(f"RESTORE TABLE {API_REL} TO VERSION AS OF {api_before}")
    raise
commit = None
try:
    from databricks.sdk import WorkspaceClient
    r = WorkspaceClient().jobs.get_run(int(run_id))
    commit = r.git_source.git_snapshot.used_commit if r.git_source and r.git_source.git_snapshot else None
except Exception as e:                                    # a manual run has no job run id
    print("no git commit:", type(e).__name__)
counts = {**json.loads(sync.counts or "{}"), "links_rows": n_links, "link_works": link_works,
          "link_entries": entries["entries"], "link_entries_reporting_results": entries["entries_reporting_results"]}
spark.sql(f"""CREATE TABLE IF NOT EXISTS {RELEASE} (release_id STRING, created_at TIMESTAMP, contract_sha256 STRING,
    gold_run_id STRING, api_table_version BIGINT, links_table_version BIGINT, api_release_version BIGINT,
    links_release_version BIGINT, index_name STRING, sync_run_id STRING, walden_commit STRING, counts STRING)""")
spark.createDataFrame([(run_id, repo_sha, str(gold["run_id"]), int(gold["api_table_version"]), int(links.version),
                        version_of(API_REL), version_of(LINKS_REL), sync.index_name, sync.run_id, commit, json.dumps(counts))],
                      "release_id STRING, contract_sha256 STRING, gold_run_id STRING, api_table_version BIGINT, "
                      "links_table_version BIGINT, api_release_version BIGINT, links_release_version BIGINT, index_name STRING, "
                      "sync_run_id STRING, walden_commit STRING, counts STRING") \
    .selectExpr("release_id", "current_timestamp() created_at", "contract_sha256", "gold_run_id", "api_table_version",
                "links_table_version", "api_release_version", "links_release_version", "index_name", "sync_run_id",
                "walden_commit", "counts") \
    .write.mode("append").saveAsTable(RELEASE)
print("released", run_id)
