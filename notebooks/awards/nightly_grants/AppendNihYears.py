# Databricks notebook source
# MAGIC %md
# MAGIC # Append new NIH year records to the fold list
# MAGIC Daily task of the job Produce NIH PubMed Relinks (22:30 UTC), before Nightly Grants binds the list at 00:00 UTC (oxjob #2326).
# MAGIC Each NIH feed record whose number parses to a project the list already folds into one survivor is appended to
# MAGIC `openalex.awards.award_migration_manifest` as batch `nih-years-<UTC date>`, built and gated exactly as the hand batches
# MAGIC nih-years-00 and -01 were; that night re-proves and retires it like any batch. Most days there is nothing to add. Code and
# MAGIC every guard: `lib/nih_years_append.py`; the builder and gates: `lib/nih_fold.py` (years_batch_sql, years_batch_gates).
# MAGIC Parameters: `manifest` (the production list, or an openalex_dev.rohan_lab copy for a dry run), `max_rows` (fuse, at most
# MAGIC 50,000), `dry_run` (true: build and gate, write nothing).

# COMMAND ----------

import json, os, sys

dbutils.widgets.text("manifest", "openalex.awards.award_migration_manifest")
dbutils.widgets.text("max_rows", "50000")
dbutils.widgets.text("dry_run", "false")
sys.path.insert(0, os.path.join(os.getcwd(), "lib"))   # this notebook's folder in the git checkout, as NightlyGrants.py

import nih_years_append

result = nih_years_append.run(spark, manifest=dbutils.widgets.get("manifest").strip(), max_rows=dbutils.widgets.get("max_rows").strip(),
                              dry_run=dbutils.widgets.get("dry_run").strip())
print(json.dumps(result, default=str))
