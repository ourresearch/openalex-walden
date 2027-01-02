# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.66-py3-none-any.whl

# COMMAND ----------

# oxjob #4562, never merged: Repo.py's own repo_enriched_kci (under a stand-in dlt module, as RepoReparse.py does) on a scratch
# copy of kci_parsed, into a scratch table: the keys and columns repo_works would get.
import os, sys, types
spark.conf.set("spark.sql.ansi.enabled", "false")
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
dbutils.widgets.text("parsed", ""); dbutils.widgets.text("out", "")
PARSED, OUT = dbutils.widgets.get("parsed"), dbutils.widgets.get("out")
assert PARSED.startswith("openalex.oxlane.") and OUT.startswith("openalex.oxlane."), "scratch tables only"
import pyspark.sql.functions as F
_dlt = types.ModuleType("dlt")
def _decorator(*args, **kwargs):
    return args[0] if args and callable(args[0]) and not kwargs else (lambda f: f)
for _n in ("table", "view", "expect", "expect_or_drop", "expect_all", "expect_or_fail"): setattr(_dlt, _n, _decorator)
for _n in ("create_streaming_table", "apply_changes", "create_auto_cdc_flow", "read"): setattr(_dlt, _n, lambda *a, **k: None)
_dlt.read_stream = lambda name: spark.table(PARSED).withColumn("_change_type", F.lit("insert")).withColumn("_commit_version", F.lit(1).cast("bigint")) if name == "repo_parsed_kci" else None
sys.modules["dlt"] = _dlt
_path = os.path.join(os.getcwd(), "Repo.py")
repo = {"spark": spark, "dbutils": dbutils, "__name__": "kci_dry_run"}
exec(compile(open(_path).read(), _path, "exec"), repo)
df = repo["repo_enriched_kci"]()
df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(OUT)
display(spark.sql(f"""SELECT count(*) n, count(DISTINCT merge_key.title_author) keys, count_if(merge_key.title_author LIKE 'kci-article:%') own, count_if(coalesce(merge_key.title_author,'')='') nokey, count_if(type='article') article, count_if(language='ko') ko FROM {OUT}"""))
