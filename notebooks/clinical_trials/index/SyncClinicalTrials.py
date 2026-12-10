# Databricks notebook source
# MAGIC %md
# MAGIC # Sync clinical trials to Elasticsearch (oxjob #3261)
# MAGIC Publishes gold (`clinical_trials_api`) to the index the read alias `clinical-trials` points at: new and changed
# MAGIC documents, redirects to `merge-clinical-trials`, then deletes that gold authorizes (GONE or REDIRECTED), under a 5%
# MAGIC fuse, each write verified. Refuses to write unless the index mapping is the one generated from the contract gold was
# MAGIC built from. Config: `config.prod.json` beside this notebook; `overrides_json` merges on top
# MAGIC (`{"mode": "observe"}` checks everything and writes nothing to search). Code: `sync_clinical_trials.py`.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json, os, sys

dbutils.widgets.text("overrides_json", "")
dbutils.widgets.text("databricks_run_id", "")
HERE = os.getcwd()
sys.path.insert(0, HERE)
cfg = json.load(open(os.path.join(HERE, "config.prod.json")))
cfg.update(json.loads(dbutils.widgets.get("overrides_json") or "{}"))
assert cfg["mode"] in ("observe", "elasticsearch"), "SYNC_MODE"

import sync_clinical_trials as sct

build = spark.sql(f"""SELECT run_id, api_table_version, contract_sha256 FROM {cfg['build_runs_table']}
                      WHERE status = 'SUCCEEDED' ORDER BY finished_at DESC LIMIT 1""").collect()
assert build, "NO_SUCCEEDED_GOLD_BUILD"
contract_sha = cfg.get("contract_sha256_override") or build[0].contract_sha256
if build[0].api_table_version is not None and not cfg.get("api_table_unpinned"):
    cfg["api_table"] = f"{cfg['api_table']} VERSION AS OF {int(build[0].api_table_version)}"   # gold as that build wrote it
print("gold run", build[0].run_id, "version", build[0].api_table_version, "contract", contract_sha[:12], "mode", cfg["mode"])

# COMMAND ----------

index, counts = sct.run(spark, dbutils, cfg, dbutils.widgets.get("databricks_run_id") or "manual", contract_sha)
print(index, json.dumps(counts))
