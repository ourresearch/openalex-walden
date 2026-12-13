# Databricks notebook source
# MAGIC %md
# MAGIC # Build a clinical-trials index (oxjob #3261)
# MAGIC Creates `clinical-trials-v<N>` with the mapping generated from the contract
# MAGIC (`notebooks/clinical_trials/index/trials_mapping.py`) BEFORE any document, with no replicas while it loads; loads
# MAGIC it from gold with the nightly sync itself (an empty index gets every document, verified), through a build alias,
# MAGIC its own work tables and no redirect writes (only the nightly writes `merge-clinical-trials`, so a build never
# MAGIC changes what the public sees); checks count, mapping and canary; turns replicas on and waits for green; then moves
# MAGIC the read alias `clinical-trials` to it in one atomic call. The old index is left in place (revert: move the alias
# MAGIC back); delete it by hand once the new one has served a night. The API reads the alias, so no deploy is needed.
# MAGIC Widgets: `version` (N), `swap_alias` (true/false), `overrides_json` (merged into the sync config).

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json, os, sys

dbutils.widgets.text("version", "1")
dbutils.widgets.text("swap_alias", "false")
dbutils.widgets.text("overrides_json", "")
PKG = os.path.join(os.path.dirname(os.getcwd()), "clinical_trials", "index")
sys.path.insert(0, PKG)
import trials_mapping as tm
import sync_clinical_trials as sct
from elasticsearch import Elasticsearch

cfg = json.load(open(os.path.join(PKG, "config.prod.json")))
cfg.update(json.loads(dbutils.widgets.get("overrides_json") or "{}"))
version = int(dbutils.widgets.get("version"))
INDEX, READ_ALIAS, BUILD_ALIAS = f"clinical-trials-v{version}", cfg["read_alias"], f"clinical-trials-build-v{version}"
es = Elasticsearch(hosts=[dbutils.secrets.get(scope=cfg["secret_scope"], key=cfg["secret_key"])], request_timeout=180, max_retries=3)

build = spark.sql(f"""SELECT * FROM {cfg['build_runs_table']} WHERE status = 'SUCCEEDED' ORDER BY finished_at DESC LIMIT 1""").collect()
assert build, "NO_SUCCEEDED_GOLD_BUILD"
b = build[0].asDict()
fields, sha = tm.load_fields()
assert b["contract_sha256"] == sha, f"CONTRACT_MISMATCH: repo {sha[:12]} gold {b['contract_sha256'][:12]}"
cfg.update({"gold_run_id": str(b["run_id"]), "write_redirects": False, "work_prefix": f"openalex.clinical_trials.build_v{version}_",
            **sct.pinned_versions(b)})
assert not es.indices.exists(index=INDEX), f"{INDEX} exists: pick the next version, or delete it by hand if it is a failed build"
print("gold run", b["run_id"], "api version", b["api_table_version"], "contract", sha[:12], "->", INDEX)

# COMMAND ----------

# the mapping first, from the contract; the redirect index once
body = tm.build_mapping(fields, sha)
es.indices.create(index=INDEX, settings={**body["settings"], "number_of_replicas": 0}, mappings=body["mappings"])
if not es.indices.exists(index=cfg["redirect_index"]):
    es.indices.create(index=cfg["redirect_index"], settings={"number_of_shards": 1, "number_of_replicas": 1},
                      mappings={"dynamic": "strict", "properties": {"id": {"type": "keyword"}, "merge_into_id": {"type": "keyword"}}})
es.indices.update_aliases(actions=[{"add": {"index": INDEX, "alias": BUILD_ALIAS}}])

# COMMAND ----------

# load with the nightly sync, pointed at the new index through its build alias
index, counts = sct.run(spark, dbutils, {**cfg, "read_alias": BUILD_ALIAS}, f"build-v{version}", sha)
gold_rows = spark.sql(f"SELECT count(*) n FROM {cfg['api_table']} VERSION AS OF {int(b['api_table_version'])}").collect()[0].n
assert index == INDEX and counts["index_docs"] == gold_rows, f"COUNT_MISMATCH: index {counts['index_docs']} gold {gold_rows}"
try:                                                      # a diagnostic only: never fails the build
    largest = es.search(index=INDEX, size=1, sort=[{"sites_count": {"order": "desc", "unmapped_type": "long"}}],
                        source=["registration_number", "sites_count"])["hits"]["hits"]
    print(json.dumps(counts), "largest by sites:", largest[0]["_source"] if largest else None)
except Exception as e:
    print(json.dumps(counts), "largest-doc diagnostic skipped:", type(e).__name__)

# COMMAND ----------

# replicas on, then the read alias moves here in one call (the API reads the alias)
es.indices.put_settings(index=INDEX, settings={"number_of_replicas": body["settings"]["number_of_replicas"]})
# the replica copy takes minutes: the client must wait as long as the call asks for, not its own 180 s
health = es.options(request_timeout=960, max_retries=0).cluster.health(index=INDEX, wait_for_status="green", timeout="15m")
assert health["status"] == "green" and not health.get("timed_out"), f"NOT_GREEN: {health['status']}"
es.indices.update_aliases(actions=[{"remove": {"index": INDEX, "alias": BUILD_ALIAS}}])
if dbutils.widgets.get("swap_alias").lower() == "true":
    current = list(es.indices.get_alias(name=READ_ALIAS).keys()) if es.indices.exists_alias(name=READ_ALIAS) else []
    es.indices.update_aliases(actions=[{"remove": {"index": i, "alias": READ_ALIAS}} for i in current]
                                      + [{"add": {"index": INDEX, "alias": READ_ALIAS}}])
    print(f"{READ_ALIAS}: {current} -> {INDEX} (revert: move it back to {current})")
else:
    print(f"built {INDEX}; {READ_ALIAS} unchanged (swap_alias=false)")
