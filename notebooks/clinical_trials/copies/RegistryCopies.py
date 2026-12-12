# Databricks notebook source
# MAGIC %md
# MAGIC # Registry copies: works that were only copies of a trial's registry record (oxjob #3317)
# MAGIC Two tasks of Nightly Clinical Trials. Rules, tables and SQL: `registry_copies.py` beside this notebook.
# MAGIC
# MAGIC | mode | what it does |
# MAGIC |---|---|
# MAGIC | `classify` | adds the copy DOIs Crossref sent to `registry_copy_crosswalk` (gold reads it for `secondary_ids`) |
# MAGIC | `observe` | plans tonight's retirements and prints them, retires nothing, refreshes the answers of what is already retired |
# MAGIC | `retire` | retires every copy whose trial is released (at most `fuse_max`, else none), then refreshes the answers |
# MAGIC | `revert` | brings one `batch_id` back on the next End 2 End; every other batch stays retired |
# MAGIC
# MAGIC The retired copies leave works in the next End 2 End (03:00 UTC): CreateSuperLocations drops their Crossref records.
# MAGIC A planned batch is `retire` run by hand between this job's release and 03:00 UTC, with `batch_id` and `fuse_max`.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json, os, sys

dbutils.widgets.dropdown("mode", "observe", ["classify", "observe", "retire", "revert"])
dbutils.widgets.text("batch_id", "")                  # retire and revert: required
dbutils.widgets.text("fuse_max", "2000")              # the most copies one run may classify or retire
dbutils.widgets.text("max_unresolved", "200")         # retired copies whose number the release no longer holds
dbutils.widgets.text("tables_json", "")               # dev: other table names (registry_copies.TABLES)
dbutils.widgets.text("index", "clinical-trials-registry-copies")
sys.path.insert(0, os.getcwd())
import registry_copies as rc

mode = dbutils.widgets.get("mode")
fuse = int(dbutils.widgets.get("fuse_max"))
batch_id = dbutils.widgets.get("batch_id").strip()
tables = json.loads(dbutils.widgets.get("tables_json") or "{}")
index = dbutils.widgets.get("index").strip()
rc.check_dev(tables, index)
c = rc.Copies(spark, tables)
c.ddl() if tables else c.check_tables()

# COMMAND ----------

if mode == "classify":
    c.classify(fuse)
    print(json.dumps(c.counts))
    dbutils.notebook.exit(json.dumps(c.counts))

# COMMAND ----------

if mode in ("retire", "revert") and not tables:
    from datetime import datetime, timezone
    from databricks.sdk import WorkspaceClient
    now = datetime.now(timezone.utc)
    running = list(WorkspaceClient().jobs.list_runs(job_id=616701029470182, active_only=True))
    assert not running and not (now.hour == 2 and now.minute >= 30), (
        "END_2_END_RUNNING, or it starts within 30 minutes (03:00 UTC): it rewrites the IDs this reads and purges the pins of "
        "ledgered works. Run this after it finishes")

if mode == "revert":
    c.revert(batch_id)
    print(json.dumps(c.counts))
    dbutils.notebook.exit(json.dumps(c.counts))     # the answers stay until the works are back; a later night drops them

c.read_release()
c.keep_joined()
if mode == "retire":
    c.prepare(batch_id, fuse)
else:
    print("would retire", c.plan())
display(spark.sql(f"""SELECT disposition, registry, count(*) AS copies, min(registration_number) AS example
  FROM {c.o}plan GROUP BY ALL ORDER BY 1, 2"""))
c.resolve(planned=mode == "retire")
c.still_live()

# COMMAND ----------

from elasticsearch import Elasticsearch, helpers

client = Elasticsearch(hosts=[dbutils.secrets.get(scope="elastic", key="elastic_url")], request_timeout=120, max_retries=3,
                       retry_on_timeout=True)
# a retired copy has at most three answers: its DOI, its work and an ID merged into it
c.counts.update(rc.publish(client, helpers, c.answers(), index, max_delete=2000 + 3 * c.reverted()))
if mode == "retire":
    c.commit()     # last: the works leave only once their answers are live
print(json.dumps(c.counts))

# COMMAND ----------

n, limit = c.counts["unresolved"], int(dbutils.widgets.get("max_unresolved"))
assert n <= limit, (f"COPIES_UNRESOLVED: {n} retired copies name a registration the trials release no longer holds (limit {limit}). "
                    "They answer with their last known trial if it is still released, else with a plain 404, and stay out of works. "
                    "Remedy: find why the numbers left trial_lookup "
                    f"(SELECT * FROM {c.o}resolution WHERE unresolved), usually a registry fetch that shrank; the next "
                    "good release clears it. Owner: oxjob #3317, then the clinical trials upkeep job.")
assert c.counts["still_live"] <= 50, (f"COPIES_STILL_LIVE: {c.counts['still_live']} works retired over 30 h ago are still served and "
                                      "hold no other record: CreateSuperLocations no longer drops the active rows of "
                                      f"{c.o}tombstones (check that join first), or no End 2 End has finished. Owner: as above.")
n = c.held_long()
assert n <= 100, (f"COPIES_HELD: {n} copies have waited over 14 days for their trial, in neither works nor trials (limit 100). Remedy: "
                  f"find why their numbers never reach trial_lookup (SELECT * FROM {c.o}tombstones WHERE disposition = 'hold'), "
                  "usually a registry fetch that stopped. Owner: as above.")
