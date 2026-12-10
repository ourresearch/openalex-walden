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

build = spark.sql(f"""SELECT * FROM {cfg['build_runs_table']} WHERE status = 'SUCCEEDED' ORDER BY finished_at DESC LIMIT 1""").collect()
assert build, "NO_SUCCEEDED_GOLD_BUILD"
b = build[0].asDict()
contract_sha = cfg.get("contract_sha256_override") or b["contract_sha256"]
cfg["gold_run_id"] = str(b["run_id"])
# gold's inputs at the versions its build wrote them (entities and aliases too, once the build records them; until then
# the sync pins the version current at its start)
for key in ("api", "entities", "aliases"):
    if cfg.get(f"{key}_version") is None and b.get(f"{key}_table_version") is not None:
        cfg[f"{key}_version"] = int(b[f"{key}_table_version"])
print("gold run", b["run_id"], "versions", {k: cfg.get(f"{k}_version") for k in ("api", "entities", "aliases")},
      "contract", contract_sha[:12], "mode", cfg["mode"])

# COMMAND ----------

index, counts = sct.run(spark, dbutils, cfg, dbutils.widgets.get("databricks_run_id") or "manual", contract_sha)
print(index, json.dumps(counts))
