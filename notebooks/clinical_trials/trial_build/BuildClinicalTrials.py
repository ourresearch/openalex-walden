# Databricks notebook source
# MAGIC %md
# MAGIC # Build clinical trials: bronze -> silver -> ids -> gold (oxjob #3257)
# MAGIC
# MAGIC The "Nightly Clinical Trials" job (#3261) runs this after `ingest/FetchCtgov` and `ingest/LoadRaw`.
# MAGIC Stages (widget `stages`): `silver` parses every served, cleared registration into `registrations`; `ids` mints
# MAGIC and retires R IDs (`trial_entities`, `trial_keys`, `trial_id_aliases`, `trial_lookup`); `gold` writes
# MAGIC `clinical_trials` and `clinical_trials_api`, typed by the vendored contract. Each run leaves a row in
# MAGIC `trial_build_runs` (the index sync reads the newest SUCCEEDED one: api_table_version, contract_sha256).

# COMMAND ----------

import json
import os
import sys

dbutils.widgets.text("schema", "openalex.clinical_trials", "target schema")
dbutils.widgets.text("table_prefix", "", "'' in prod; dev_ for a test")
dbutils.widgets.text("stages", "silver,ids,gold", "comma-separated: silver,ids,gold")
dbutils.widgets.text("bootstrap_registry", "", "ids: the registry whose first mint this run is (refused once a run that attached it has succeeded)")
dbutils.widgets.text("bootstrap_max", "0", "ids: that registry's new-trial fuse for its first mint")
dbutils.widgets.text("steps_done", "day-one,build", "gold: the fills steps that have run over every record")
dbutils.widgets.text("serve_also", "", "dev only: registries served in this run beyond sources.csv (refused in prod)")
dbutils.widgets.text("registry_copy_table", "openalex.clinical_trials.registry_copy_crosswalk",
                     "gold: works copying a ClinicalTrials.gov record (#3317); their DOIs go to the trial's secondary_ids")
S = dbutils.widgets.get("schema").strip() + "." + dbutils.widgets.get("table_prefix").strip()
STAGES = [x.strip() for x in dbutils.widgets.get("stages").split(",") if x.strip()]

HERE = os.getcwd()
LIB = os.path.join(HERE, "lib")
sys.path.insert(0, LIB)
sys.path.insert(0, os.path.join(HERE, "..", "ingest", "lib"))
import datetime
import ctgov_parse
import gold
import load_rules
import silver
import trial_ids

for stage in STAGES:
    if stage not in ("silver", "ids", "gold"):
        raise ValueError(f"unknown stage {stage!r}")
sources = load_rules.read_sources(os.path.join(HERE, "..", "ingest", "sources.csv"))
SERVE_ALSO = {x.strip() for x in dbutils.widgets.get("serve_also").split(",") if x.strip()}
if SERVE_ALSO and not dbutils.widgets.get("table_prefix").strip():  # prod serves only what sources.csv says
    raise ValueError("serve_also is for dev runs (table_prefix set) only: a test of a registry before its launch night")
sources = [dict(x, served=True) if x["registry"] in SERVE_ALSO else x for x in sources]
RUN_ID = "ct-build-" + datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
CONTRACT = os.path.join(HERE, "contract")
_, _, CONTRACT_SHA = gold.contract(CONTRACT)
spark.sql(f"""CREATE TABLE IF NOT EXISTS {S}trial_build_runs (run_id STRING, started_at TIMESTAMP, finished_at TIMESTAMP,
  status STRING, stages STRING, api_table_version BIGINT, contract_sha256 STRING, parser_version STRING, details STRING)""")
# the versions gold read, so the index sync pins the same entities, aliases and links (#3261)
have = {f.name for f in spark.table(f"{S}trial_build_runs").schema.fields}
for col in ("entities_table_version", "aliases_table_version", "links_table_version"):
    if col not in have:
        spark.sql(f"ALTER TABLE {S}trial_build_runs ADD COLUMNS ({col} BIGINT)")
spark.sql(f"""INSERT INTO {S}trial_build_runs (run_id, started_at, status, stages, contract_sha256, parser_version)
  VALUES ('{RUN_ID}', current_timestamp(), 'RUNNING', '{",".join(STAGES)}', '{CONTRACT_SHA}', '{ctgov_parse.PARSER_VERSION}')""")
out = {"run_id": RUN_ID}


def finish(status, details):
    g = details.get("gold", {})
    sql_v = lambda k: "NULL" if g.get(k) is None else int(g[k])  # noqa: E731
    spark.sql(f"""UPDATE {S}trial_build_runs SET finished_at = current_timestamp(), status = '{status}',
      api_table_version = {sql_v("api_table_version")}, entities_table_version = {sql_v("entities_table_version")},
      aliases_table_version = {sql_v("aliases_table_version")}, links_table_version = {sql_v("links_table_version")},
      details = :d WHERE run_id = '{RUN_ID}'""", args={"d": json.dumps(details, default=str)[:100000]})

# COMMAND ----------

try:
    if "silver" in STAGES:
        out["silver"] = silver.run(spark, S, sources, LIB)
    if "ids" in STAGES:
        out["ids"] = trial_ids.run(spark, S, RUN_ID, dbutils.widgets.get("bootstrap_registry").strip(),
                                   int(dbutils.widgets.get("bootstrap_max") or 0))
    if "gold" in STAGES:
        steps = [x.strip() for x in dbutils.widgets.get("steps_done").split(",") if x.strip()]
        parsers = {x["registry"]: x["parser"] for x in sources if x["enabled"] and x["served"]}
        out["gold"] = gold.run(spark, S, RUN_ID, CONTRACT, parsers, steps,
                               copy_table=dbutils.widgets.get("registry_copy_table").strip() or None)
except Exception as e:
    finish("FAILED", dict(out, error=f"{type(e).__name__}: {e}"[:5000]))
    raise
finish("SUCCEEDED", out)
dbutils.notebook.exit(json.dumps(out, default=str))
