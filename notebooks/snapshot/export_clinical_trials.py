# Databricks notebook source
# MAGIC %md
# MAGIC # Export clinical trials to the snapshot (oxjob #3261)
# MAGIC Reads the last released gold (`clinical_trials_api_release`, written by Nightly Clinical Trials' release task only
# MAGIC when the whole night passed), keeps exactly the contract's top-level fields in contract order (an allowlist, the
# MAGIC same projection the search index gets), and writes `s3://openalex-snapshots/full/{date}/{format}/clinical-trials/`.
# MAGIC Held out of the public release until launch: `snapshot_full.yaml` runs it, and `update_meta` / `sync_to_public`
# MAGIC list `clinical-trials`, only from the launch commit.

# COMMAND ----------

# MAGIC %run ./_utils

# COMMAND ----------

import os, sys
from pyspark.sql import functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.getcwd()), "clinical_trials", "index"))
import trials_mapping as tm

RELEASE = "openalex.clinical_trials.trial_release"
SOURCE = "openalex.clinical_trials.clinical_trials_api_release"
CANARY = "OPENALEX-CANARY-3257"
fields, sha = tm.load_fields()
release = spark.sql(f"SELECT release_id, created_at, contract_sha256 FROM {RELEASE} ORDER BY created_at DESC LIMIT 1").collect()
assert release, "NO_TRIALS_RELEASE"
assert release[0].contract_sha256 == sha, f"CONTRACT_MISMATCH: release {release[0].contract_sha256[:12]} repo {sha[:12]}"
cols = tm.top_level_fields(fields)
print("release", release[0].release_id, release[0].created_at, "| contract", sha[:12], "|", len(cols), "fields")

outside = tm.schema_outside_contract(spark.read.table(SOURCE).schema, fields)
assert not outside, f"GOLD_SCHEMA_OUTSIDE_CONTRACT: {outside[:10]}"   # nested leaves too: nothing the contract doesn't name
df = (spark.read.table(SOURCE)
      .withColumn("id", F.concat(F.lit("https://openalex.org/R"), F.col("id")))
      .select(*cols))
leaks = df.filter(F.instr(F.lower(F.to_json(F.struct(*cols))), CANARY.lower()) > 0).limit(5).select("id").collect()
assert not leaks, f"CANARY_IN_SNAPSHOT: {[r.id for r in leaks]}"
df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("openalex.clinical_trials.openalex_clinical_trials_snapshot")

# COMMAND ----------

date_str = get_snapshot_date()
df = spark.read.table("openalex.clinical_trials.openalex_clinical_trials_snapshot")
export_partitioned_all_formats(spark, dbutils, df, date_str, "clinical-trials")
