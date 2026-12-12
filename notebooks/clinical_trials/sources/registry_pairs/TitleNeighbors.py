# Databricks notebook source
# MAGIC %md
# MAGIC Nearest titles between clinical trial registries, in any language (oxjob #3265): `title_neighbors.py`, run by itself.
# MAGIC `BuildRegistryPairs` runs the same step inside the nightly; this notebook is for measuring it on dev tables.

# COMMAND ----------

import os, sys
dbutils.widgets.text("schema", "openalex.clinical_trials")
dbutils.widgets.text("table_prefix", "", "dev_... writes beside the real tables")
dbutils.widgets.text("registries", "drks,eclaire,humres,renis,healthcanada,tfda")
dbutils.widgets.text("min_score", "", "another floor, to measure it")
dbutils.widgets.text("top", "", "another number of nearest records per registry, to measure it")
dbutils.widgets.text("out", "registry_title_neighbors")
sys.path.insert(0, os.getcwd())
import title_neighbors as tn  # noqa: E402

P = f'{dbutils.widgets.get("schema")}.{dbutils.widgets.get("table_prefix")}'
if dbutils.widgets.get("min_score"):
    tn.MIN_SCORE = float(dbutils.widgets.get("min_score"))
if dbutils.widgets.get("top"):
    tn.TOP = int(dbutils.widgets.get("top"))
n = tn.refresh(spark, f"{P}registry_pair_sides", f"{P}registry_title_vectors", f'{P}{dbutils.widgets.get("out")}',
               [r.strip() for r in dbutils.widgets.get("registries").split(",")])
dbutils.notebook.exit(str(n))
