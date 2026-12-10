# Databricks notebook source
# MAGIC %md
# MAGIC # Sync test on the golden trials (oxjob #3261)
# MAGIC Runs `sync_clinical_trials` end to end against test tables built from the 51 golden trials and a throwaway test
# MAGIC index, through every path: first load, no change, a one-record change (sends one doc), an authorized delete, an
# MAGIC unauthorized delete (refused), a canary in a document (refused), a wrong contract (refused), a drifted mapping
# MAGIC (refused). Writes only `openalex.oxjobs.ct3261_*` tables and the `*-synctest` indices, all dropped at the end.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json, os, sys
HERE = os.getcwd()
sys.path.insert(0, os.path.dirname(HERE))
import trials_mapping as tm
import sync_clinical_trials as sct
from elasticsearch import Elasticsearch

T = "openalex.oxjobs.ct3261_"
INDEX, ALIAS, REDIRECTS = "clinical-trials-synctest", "ct3261-synctest", "merge-clinical-trials-synctest"
GOLDEN = "/Volumes/openalex/oxjobs/data/clinical-trials-nightly-index-snapshot/golden51.ndjson"
host = dbutils.secrets.get(scope="elastic", key="elastic_url")
es = Elasticsearch(hosts=[host], request_timeout=180)
fields, SHA = tm.load_fields()
CFG = {"mode": "elasticsearch", "api_table": T + "api", "aliases_table": T + "aliases", "entities_table": T + "entities",
       "runs_table": T + "sync_runs", "work_prefix": T + "sync_", "read_alias": ALIAS, "redirect_index": REDIRECTS,
       "secret_scope": "elastic", "secret_key": "elastic_url", "first_watermark": "2026-12-05 00:00:00",
       "delete_fuse": 0.05, "canary": "OPENALEX-CANARY-3257", "canary_nct": "NCT04381936"}
assert INDEX.endswith("-synctest") and REDIRECTS.endswith("-synctest")

# COMMAND ----------

# test tables: gold-shaped api table (contract columns in order), entities, aliases
cols = [f for f in tm.top_level_fields(fields)]
raw = spark.read.json(GOLDEN)
sel = ["CAST(id AS BIGINT) id"] + [f"`{c}`" for c in cols if c not in ("id", "updated_date", "created_date")] + \
      ["CAST(updated_date AS TIMESTAMP) updated_date", "CAST(created_date AS DATE) created_date", "'h' content_hash"]
raw.selectExpr(*sel).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T + "api")
spark.sql(f"CREATE OR REPLACE TABLE {T}entities AS SELECT id stable_id, 'ACTIVE' status, CAST(NULL AS BIGINT) redirect_to FROM {T}api "
          f"UNION ALL SELECT 999, 'REDIRECTED', 3")
spark.sql(f"CREATE OR REPLACE TABLE {T}aliases AS SELECT CAST(999 AS BIGINT) old_id, CAST(3 AS BIGINT) canonical_id")
spark.sql(f"DROP TABLE IF EXISTS {T}sync_runs")
for i in (INDEX, REDIRECTS):
    if es.indices.exists(index=i):
        es.indices.delete(index=i)
body = tm.build_mapping(fields, SHA)
body["settings"]["number_of_replicas"] = 0
es.indices.create(index=INDEX, settings=body["settings"], mappings=body["mappings"])
es.indices.update_aliases(actions=[{"add": {"index": INDEX, "alias": ALIAS}}])
es.indices.create(index=REDIRECTS, mappings={"properties": {"id": {"type": "keyword"}, "merge_into_id": {"type": "keyword"}}})
print(spark.table(T + "api").count(), "gold rows")

# COMMAND ----------

results = []

def step(name, expect_error=None, mode="elasticsearch", sha=SHA, **over):
    cfg = {**CFG, "mode": mode, **over}
    try:
        _, counts = sct.run(spark, dbutils, cfg, name, sha)
        err = None
    except sct.SyncError as e:
        counts, err = {}, str(e)
    ok = (err is None) if expect_error is None else (err is not None and err.startswith(expect_error))
    results.append((name, ok, err, counts))
    print(("PASS " if ok else "FAIL ") + name, err or json.dumps(counts))
    return counts

def doc(rid):
    return es.get(index=INDEX, id=f"https://openalex.org/R{rid}")["_source"]

c = step("1 first load")
assert c["upserts"] == 51 and c["stale"] == 0 and c["redirects"] == 1 and c["index_docs"] == 51
c = step("2 no change")
assert c["upserts"] == 0, c
spark.sql(f"UPDATE {T}api SET display_name = concat(display_name, ' (changed)'), updated_date = current_timestamp() WHERE id = 5")
c = step("3 one record changed")
assert c["upserts"] == 1 and doc(5)["display_name"].endswith("(changed)"), c
spark.sql(f"DELETE FROM {T}api WHERE id = 7")
spark.sql(f"UPDATE {T}entities SET status = 'GONE' WHERE stable_id = 7")
c = step("4 authorized delete")
assert c["stale"] == 1 and c["index_docs"] == 50 and not es.exists(index=INDEX, id="https://openalex.org/R7"), c
spark.sql(f"CREATE OR REPLACE TABLE {T}api_8 AS SELECT * FROM {T}api WHERE id = 8")
spark.sql(f"DELETE FROM {T}api WHERE id = 8")
step("5 unauthorized delete refused", expect_error="PUBLIC_REVERSE_GATE", mode="observe")
spark.sql(f"INSERT INTO {T}api SELECT * FROM {T}api_8")
spark.sql(f"UPDATE {T}api SET display_name = concat(display_name, ' OPENALEX-CANARY-3257'), updated_date = current_timestamp() WHERE id = 9")
step("6 canary in a document refused", expect_error="CANARY_IN_DOCUMENTS", mode="observe")
spark.sql(f"UPDATE {T}api SET display_name = replace(display_name, ' OPENALEX-CANARY-3257', '') WHERE id = 9")
step("7 wrong contract refused", expect_error="CONTRACT_MISMATCH", mode="observe", sha="0" * 64)
c = step("8 back to normal")
assert c["upserts"] == 1 and c["index_docs"] == 50, c   # R7 stays deleted
es.indices.put_mapping(index=INDEX, properties={"surprise": {"type": "text"}})
step("9 drifted mapping refused", expect_error="INDEX_MAPPING_NOT_CONTRACT", mode="observe")
display(spark.sql(f"SELECT run_id, status, mode, counts, left(error, 120) error FROM {T}sync_runs ORDER BY started_at"))

# COMMAND ----------

# clean up, then fail the run if any step failed
for i in (INDEX, REDIRECTS):
    es.indices.delete(index=i)
for t in ("api", "api_8", "entities", "aliases", "sync_runs"):
    spark.sql(f"DROP TABLE IF EXISTS {T}{t}")
for t in spark.sql("SHOW TABLES IN openalex.oxjobs LIKE 'ct3261_sync_*'").collect():
    spark.sql(f"DROP TABLE IF EXISTS openalex.oxjobs.{t.tableName}")
failed = [r for r in results if not r[1]]
assert not failed, f"FAILED: {failed}"
print(f"ALL {len(results)} STEPS PASS")
