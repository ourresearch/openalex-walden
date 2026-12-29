# Databricks notebook source
# MAGIC %md
# MAGIC ## Fetch one funder's awards into the S3 prefix the Awards job reads
# MAGIC
# MAGIC `fetcher`: a module in `lib/` without `_awards` (`nih` runs `lib/nih_awards.py`). `target`:
# MAGIC - `volume` (the default, so a hand run never publishes by accident) fetches into the staging Volume, which nothing reads,
# MAGIC   and reports rows and new ids against the newest S3 file, for a person to check;
# MAGIC - `staged` publishes that checked file to `s3://openalex-ingest/awards/<source>/<UTC date>.parquet` without fetching again;
# MAGIC - `s3` fetches and publishes in one run (the schedule's, once the job is unpaused).
# MAGIC `accept_new_ids`: for one run, the exact count of new ids a person checked, when it is above the source's ceiling.
# MAGIC The checks are in `lib/award_fetch.py`. One job per fetcher in `jobs/award_fetchers.yaml`, so each has its own schedule,
# MAGIC run history and failure email (atlas gap 6, oxjob #2014).

# COMMAND ----------

import importlib
import os
import sys

dbutils.widgets.text("fetcher", "", "module in lib/ without _awards, e.g. nih")
dbutils.widgets.dropdown("target", "volume", ["volume", "staged", "s3"], "volume: fetch to check; staged: publish the checked file; s3: fetch and publish")
dbutils.widgets.text("accept_new_ids", "", "one run: the exact new-id count a person checked")
dbutils.widgets.text("staging_volume", "openalex.awards.fetch_staging", "catalog.schema.volume staged in before S3")
FETCHER = dbutils.widgets.get("fetcher").strip()
TARGET = dbutils.widgets.get("target")
VOLUME = dbutils.widgets.get("staging_volume").strip()
ACCEPT = dbutils.widgets.get("accept_new_ids").strip()
assert ACCEPT == "" or ACCEPT.isdigit(), ACCEPT
assert FETCHER.isidentifier(), FETCHER
assert len(VOLUME.split(".")) == 3 and all(p.isidentifier() for p in VOLUME.split(".")), VOLUME

sys.path.insert(0, os.path.join(os.getcwd(), "lib"))
from pathlib import Path

import award_fetch

# The staging Volume: serverless copies to S3 only from a Volume path. A file stays there only after a parity run.
spark.sql(f"CREATE VOLUME IF NOT EXISTS {VOLUME} COMMENT "
          "'Award fetchers stage each file here before copying it to s3://openalex-ingest/awards/ (notebooks/awards/fetchers)'")
award_fetch.STAGING = Path("/Volumes/" + VOLUME.replace(".", "/"))
award_fetch.ACCEPT_NEW_IDS = int(ACCEPT) if ACCEPT else None

# COMMAND ----------

importlib.import_module(f"{FETCHER}_awards").main(target=TARGET)
