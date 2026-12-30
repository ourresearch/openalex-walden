# Databricks notebook source
# MAGIC %md
# MAGIC # An export that breaks half way leaves nothing behind (oxjob #3261)
# MAGIC `_utils.py`'s OPTIONAL_ENTITIES code on real storage, under a private path. Run by hand with `jobs submit`:
# MAGIC `part=export` on the exports' kind of cluster, `part=settle` on serverless, where `update_meta` runs.

# COMMAND ----------

# MAGIC %run ../_utils

# COMMAND ----------

dbutils.widgets.text("private_base", "")
dbutils.widgets.text("part", "export")
PRIVATE_BASE, PART = dbutils.widgets.get("private_base").strip().rstrip("/"), dbutils.widgets.get("part")
assert PRIVATE_BASE.startswith("s3://") and not PRIVATE_BASE.startswith(f"s3://{S3_BUCKET}"), "PRIVATE_BASE_NOT_PRIVATE"
S3_BASE, PARTITION_CUTOFFS_TABLE = f"{PRIVATE_BASE}/{PART}", "openalex.clinical_trials.no_such_table_rehearsal"
PLAIN_PARTITION_ENTITIES = {"clinical-trials"}      # no cutoff is read or written
DATE, E = "2000-01-01", "clinical-trials"
folders = [f"{S3_BASE}/{DATE}/{f}/{E}" for f in ("jsonl", "parquet")]
metas = [f"{S3_BASE}/{DATE}/_meta/{f}/{E}.json" for f in ("jsonl", "parquet")]
there = lambda: [p for p in folders + metas if _path_exists(dbutils, p)]
results = {}

# COMMAND ----------

good = spark.range(5).select(F.concat(F.lit("R"), "id").alias("id"), F.current_timestamp().alias("updated_date"),
                             F.current_timestamp().alias("created_date"))
if PART == "export":
    export_optional_entity(spark, dbutils, good, DATE, E)
    assert len(there()) == 4, there()
    assert drop_unfinished_optional_entities(dbutils, DATE) == [] and len(there()) == 4
    results["whole export"] = "ships"
    try:                                            # JSON takes a column with no type, parquet refuses it
        export_optional_entity(spark, dbutils, good.withColumn("bad", F.lit(None)), DATE, E)
        raise AssertionError("the broken export passed")
    except AssertionError:
        raise
    except Exception as e:
        results["broken export raised"] = str(e)[:160]
    assert there() == [], there()
    results["after a broken export"] = "nothing left, the earlier whole one included"
else:
    for name, files, meta in (("nothing written", (), ()), ("killed while writing", ("jsonl",), ()),
                              ("killed before parquet was done", ("jsonl", "parquet"), ("jsonl",))):
        for f in files:
            dbutils.fs.put(f"{S3_BASE}/{DATE}/{f}/{E}/updated_date=2000-01-01/part_0000.gz", "x", overwrite=True)
        for f in meta:
            dbutils.fs.put(f"{S3_BASE}/{DATE}/_meta/{f}/{E}.json", json.dumps({"record_count": 5}), overwrite=True)
        before = len(there())
        assert before == len(files) + len(meta), (name, there())
        assert drop_unfinished_optional_entities(dbutils, DATE) == [E] and there() == [], (name, there())
        results[name] = f"left out, {before} paths removed"

# COMMAND ----------

dbutils.fs.rm(S3_BASE, recurse=True)
dbutils.notebook.exit(json.dumps(results))
