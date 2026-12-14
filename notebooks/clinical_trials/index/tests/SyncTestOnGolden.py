# Databricks notebook source
# MAGIC %md
# MAGIC # Sync test on the golden trials (oxjob #3261)
# MAGIC Runs `sync_clinical_trials` end to end against test tables built from the 51 golden trials and a throwaway test
# MAGIC index, through every path: first load; no change; a one-record change whose title says "Canary Islands" (sends one
# MAGIC doc, not a canary); a payload change that forgot to move updated_date (still sends); an authorized delete; an
# MAGIC unauthorized delete, the canary in an unchanged doc, a wrong contract, a redirect to no trial, an extra nested
# MAGIC column in gold, a status, treatment type or contributor role the contract doesn't list, a drifted mapping, an email address (each refused before any write); and the numbers a registry
# MAGIC retired for a trial (`nct:NCT...`) written as redirects, deleted when they go, refused when many go. Writes only `openalex.oxjobs.ct3261_*` tables
# MAGIC and the `*-synctest` indices, all dropped at the end.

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
GOLDEN = "/Volumes/openalex/oxjobs/data/clinical-trials-nightly-index-snapshot/golden51_v3.ndjson"   # work/make_golden_ndjson.py (oxjob #3261)
host = dbutils.secrets.get(scope="elastic", key="elastic_url")
es = Elasticsearch(hosts=[host], request_timeout=180)
fields, SHA = tm.load_fields()
CFG = {"mode": "elasticsearch", "api_table": T + "api", "aliases_table": T + "aliases", "entities_table": T + "entities",
       "lookup_table": T + "lookup",
       "runs_table": T + "sync_runs", "ledger_table": T + "ledger", "work_prefix": T + "sync_", "read_alias": ALIAS,
       "redirect_index": REDIRECTS, "write_redirects": True, "gold_run_id": "test",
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
# as #3257's trial_lookup: one number ClinicalTrials.gov retired for trial 3, one that two trials claim (no trial), and one
# a trial only cites (the API answers it with candidates, so never a redirect)
spark.sql(f"""CREATE OR REPLACE TABLE {T}lookup AS SELECT * FROM VALUES
    ('nct', 'NCT00000001', CAST(3 AS BIGINT), 'alias'), ('nct', 'NCT00000002', CAST(NULL AS BIGINT), 'alias'),
    ('eudract', '2010-000000-00', CAST(4 AS BIGINT), 'cited') AS t(registry, number, trial_id, kind)""")
spark.sql(f"DROP TABLE IF EXISTS {T}sync_runs")
spark.sql(f"DROP TABLE IF EXISTS {T}ledger")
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
assert c["upserts"] == 51 and c["stale"] == 0 and c["redirects"] == 2 and c["index_docs"] == 51, c
red = {h["_id"]: h["_source"] for h in es.search(index=REDIRECTS, size=10, query={"match_all": {}})["hits"]["hits"]}
assert red == {i: {"id": i, "merge_into_id": "https://openalex.org/R3"} for i in ("https://openalex.org/R999", "nct:NCT00000001")}, red
c = step("2 no change")
assert c["upserts"] == 0, c
spark.sql(f"UPDATE {T}api SET display_name = concat(display_name, ' (changed, Canary Islands)'), updated_date = current_timestamp() WHERE id = 5")
c = step("3 one record changed, a legitimate 'canary' word")
assert c["upserts"] == 1 and doc(5)["display_name"].endswith("Canary Islands)"), c
spark.sql(f"UPDATE {T}api SET acronym = 'TESTACRONYM' WHERE id = 6")
c = step("4 payload changed without updated_date: still sent")
assert c["upserts"] == 1 and doc(6)["acronym"] == "TESTACRONYM", c
spark.sql(f"DELETE FROM {T}api WHERE id = 7")
spark.sql(f"UPDATE {T}entities SET status = 'GONE' WHERE stable_id = 7")
c = step("5 authorized delete")
assert c["stale"] == 1 and c["index_docs"] == 50 and not es.exists(index=INDEX, id="https://openalex.org/R7"), c
spark.sql(f"CREATE OR REPLACE TABLE {T}api_8 AS SELECT * FROM {T}api WHERE id = 8")
spark.sql(f"DELETE FROM {T}api WHERE id = 8")
step("6 unauthorized delete refused", expect_error="PUBLIC_REVERSE_GATE", mode="observe")
spark.sql(f"INSERT INTO {T}api SELECT * FROM {T}api_8")
spark.sql(f"UPDATE {T}api SET display_name = concat(display_name, ' openalex-canary-3257') WHERE id = 9")
step("7 canary in an unchanged doc refused", expect_error="CANARY_IN_DOCUMENTS", mode="observe")
spark.sql(f"UPDATE {T}api SET display_name = replace(display_name, ' openalex-canary-3257', '') WHERE id = 9")
step("8 wrong contract refused", expect_error="CONTRACT_MISMATCH", mode="observe", sha="0" * 64)
spark.sql(f"INSERT INTO {T}aliases VALUES (998, 99999)")
spark.sql(f"INSERT INTO {T}entities VALUES (998, 'REDIRECTED', 99999)")
step("9 redirect to no trial refused", expect_error="REDIRECT_TARGET_NOT_ACTIVE", mode="observe")
spark.sql(f"DELETE FROM {T}aliases WHERE old_id = 998")
spark.sql(f"DELETE FROM {T}entities WHERE stable_id = 998")
spark.sql(f"CREATE OR REPLACE TABLE {T}api_bad AS SELECT * FROM {T}api")
spark.sql(f"ALTER TABLE {T}api_bad ADD COLUMNS (sponsors.element.description STRING)")
step("10 sponsor prose column in gold refused", expect_error="GOLD_SCHEMA_OUTSIDE_CONTRACT", mode="observe", api_table=T + "api_bad")
for name, col, old, new in (("10b a status", "status", "trial-statuses/completed", "trial-statuses/ongoing"),
                            ("10c a treatment type", "interventions", "intervention-types/drug", "intervention-types/vaccine"),
                            ("10d a contributor role", "investigators", "contributor-roles/study-chair", "contributor-roles/monitor")):
    shape = spark.table(T + "api").schema[col].dataType.simpleString()
    spark.sql(f"CREATE OR REPLACE TABLE {T}api_bad AS SELECT * EXCEPT ({col}), "
              f"from_json(replace(to_json({col}), '{old}', '{new}'), '{shape}') {col} FROM {T}api")
    step(f"{name} the contract doesn't list refused", expect_error="VALUE_NOT_IN_CONTRACT", mode="observe", api_table=T + "api_bad")
c = step("11 back to normal")
assert c["upserts"] == 0 and c["index_docs"] == 50, c   # R7 stays deleted; R9 is back to what was sent
spark.sql(f"UPDATE {T}api SET acronym = 'ask j.doe@example.org' WHERE id = 10")
step("12 email address in a document refused", expect_error="EMAIL_IN_DOCUMENTS", mode="observe")
spark.sql(f"UPDATE {T}api SET acronym = 'José@clinica.es' WHERE id = 10")
step("12b an address in another script refused", expect_error="EMAIL_IN_DOCUMENTS", mode="observe")
spark.sql(f"UPDATE {T}api SET acronym = 'Team@Home\\n@x.org' WHERE id = 10")     # no address: a line break, then @x.org
c = step("13 an at sign that is no address is sent")
assert c["upserts"] == 1 and doc(10)["acronym"] == "Team@Home\n@x.org", (c, doc(10)["acronym"])
spark.sql(f"INSERT INTO {T}lookup VALUES ('nct', 'NCT00000003', 99999, 'alias')")
step("14 retired number of no trial refused", expect_error="REDIRECT_TARGET_NOT_ACTIVE", mode="observe")
spark.sql(f"UPDATE {T}lookup SET trial_id = 5 WHERE number = 'NCT00000003'")
spark.sql(f"DELETE FROM {T}lookup WHERE number = 'NCT00000001'")
c = step("15 a retired number added, another gone")
left = sorted(h["_id"] for h in es.search(index=REDIRECTS, size=10, query={"match_all": {}})["hits"]["hits"])
assert c["redirects_unmerged"] == 1 and c["registry_aliases_dropped"] == 1 and left == ["https://openalex.org/R999", "nct:NCT00000003"], (c, left)
spark.sql(f"INSERT INTO {T}lookup SELECT 'nct', concat('NCT1', lpad(id, 7, '0')), 5, 'alias' FROM range(60)")
c = step("16 sixty retired numbers added")
assert c["redirects"] == 62, c
spark.sql(f"DELETE FROM {T}lookup WHERE number LIKE 'NCT1%'")
step("17 sixty retired numbers gone in a night refused", expect_error="REGISTRY_ALIAS_FUSE", mode="observe")
spark.sql(f"INSERT INTO {T}lookup SELECT 'nct', concat('NCT1', lpad(id, 7, '0')), 5, 'alias' FROM range(60)")
spark.sql(f"DELETE FROM {T}lookup WHERE number = 'NCT00000003'")
spark.sql(f"INSERT INTO {T}lookup VALUES ('nct', 'not a number', 5, 'alias')")
step("17b a malformed registry number refused", expect_error="REDIRECT_ID_SHAPE", mode="observe")
spark.sql(f"DELETE FROM {T}lookup WHERE number = 'not a number'")
spark.sql(f"INSERT INTO {T}lookup VALUES ('nct', 'NCT00000004', 3, 'alias')")
spark.sql(f"DELETE FROM {T}api WHERE id = 3")
spark.sql(f"UPDATE {T}entities SET status = 'GONE' WHERE stable_id = 3")
c = step("17c a trial its registry removed takes its redirects along")
left = {h["_id"] for h in es.search(index=REDIRECTS, size=100, query={"match_all": {}})["hits"]["hits"]}
assert c["stale"] == 1 and c["redirects"] == 60 and not left & {"https://openalex.org/R999", "nct:NCT00000004"}, (c, sorted(left)[:3])
es.indices.put_mapping(index=INDEX, properties={"surprise": {"type": "text"}})
step("18 drifted mapping refused", expect_error="INDEX_MAPPING_NOT_CONTRACT", mode="observe")
display(spark.sql(f"SELECT run_id, status, mode, counts, left(error, 120) error FROM {T}sync_runs ORDER BY started_at"))

# COMMAND ----------

# clean up, then fail the run if any step failed
for i in (INDEX, REDIRECTS):
    es.indices.delete(index=i)
for t in ("api", "api_8", "api_bad", "entities", "aliases", "lookup", "sync_runs", "ledger"):
    spark.sql(f"DROP TABLE IF EXISTS {T}{t}")
for t in spark.sql("SHOW TABLES IN openalex.oxjobs LIKE 'ct3261_sync_*'").collect():
    spark.sql(f"DROP TABLE IF EXISTS openalex.oxjobs.{t.tableName}")
failed = [r for r in results if not r[1]]
assert not failed, f"FAILED: {failed}"
print(f"ALL {len(results)} STEPS PASS")
