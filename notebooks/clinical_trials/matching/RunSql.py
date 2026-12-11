# Databricks notebook source
# MAGIC %md
# MAGIC # Clinical trials matching: run SQL files with the job's pins (oxjob #3260)
# MAGIC
# MAGIC Runs each `sql/<file>` of the comma-separated `sql` list, in order and in one Spark session, with the job's
# MAGIC parameters and the contract's struct shapes as pins (`ctm.pins`). Files: `inputs.sql` (this run's registrations and
# MAGIC printed slots from silver), `institutions.sql`, `awards.sql` (awards and funders), `authors.sql`, `publish.sql`
# MAGIC (the match key function and what the run serves), `merge.sql` (every check, then one MERGE per served table, then
# MAGIC the run log).
# MAGIC `since_date`: empty = full run; a date = registrations whose inputs changed or updated since; `auto` =
# MAGIC `ctm.resolve_since` (the nightly).

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.getcwd())
import ctm  # noqa: E402

dbutils.widgets.text("sql", "")
PINS = ctm.pins(ctm.params(dbutils, spark))
for f in [x.strip() for x in dbutils.widgets.get("sql").split(",") if x.strip()]:
    ctm.log(f"== {f}")
    ctm.run_sql_file(spark, f, PINS)
