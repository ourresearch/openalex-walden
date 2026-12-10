# Databricks notebook source
# MAGIC %md
# MAGIC # ISRCTN fetch (oxjob #3265)
# MAGIC
# MAGIC Harvests ISRCTN trial records (~29K, UK registry) from its public API into one fetch-run folder,
# MAGIC `s3://openalex-ingest/clinical-trials/isrctn/<YYYY-MM-DD>/<run_id>/`: parquet files with exactly the bronze
# MAGIC columns of `openalex.clinical_trials.clinical_trials_raw`, then `_MANIFEST.json`, written last (its presence
# MAGIC means the run is complete; the clinical-trials loader, `notebooks/clinical_trials/ingest/`, takes it from there).
# MAGIC
# MAGIC - `mode=full`: every record, windowed by apply date (~60 requests, ~15 min).
# MAGIC - `mode=incremental`: records edited since `since` (YYYY-MM-DD); empty `since` = the newest complete run's
# MAGIC   start date minus `overlap_days`. `mode=auto` (the default): incremental when a complete run exists, else full.
# MAGIC
# MAGIC The client is single-threaded with a pause between requests, as ISRCTN asks; schedule it at an odd minute.
# MAGIC Each record's `rights` says what its metadata may be used for ('cc0' or 'isrctn-permission',
# MAGIC `isrctn_harvest.py`); personal contact details are stripped before anything is written.
# MAGIC A failed or retried attempt leaves a folder without a manifest, which the loader ignores.

# COMMAND ----------

import datetime as dt
import json
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.getcwd())
import isrctn_harvest as h  # noqa: E402

dbutils.widgets.dropdown("mode", "auto", ["auto", "full", "incremental"], "full, incremental, or auto")
dbutils.widgets.text("since", "", "incremental: records edited since YYYY-MM-DD (empty = newest run minus overlap)")
dbutils.widgets.text("overlap_days", "2", "incremental: days of overlap with the newest complete run")
dbutils.widgets.text("prefix", "s3://openalex-ingest/clinical-trials/isrctn/", "output prefix")
dbutils.widgets.text("per_file", "2000", "records per parquet file")
MODE = dbutils.widgets.get("mode")
SINCE = dbutils.widgets.get("since").strip()
OVERLAP = int(dbutils.widgets.get("overlap_days"))
PREFIX = dbutils.widgets.get("prefix").rstrip("/") + "/"
PER_FILE = int(dbutils.widgets.get("per_file"))
STAGE = "/Volumes/openalex/authors/oxjob_tmp/isrctn_harvest"   # serverless can't cp from a local file: path

SCHEMA = pa.schema([
    ("registry", pa.string()), ("registration_number", pa.string()), ("raw_format", pa.string()),
    ("raw", pa.string()), ("registry_last_updated", pa.timestamp("us", tz="UTC")),
    ("registry_version", pa.string()), ("rights", pa.string()), ("fetched_at", pa.timestamp("us", tz="UTC")),
    ("content_hash", pa.string()), ("source_object", pa.string()), ("fetch_run_id", pa.string()),
])

# COMMAND ----------


def ls(path):
    try:
        return dbutils.fs.ls(path)
    except Exception as e:  # the prefix doesn't exist before the first run
        if "FileNotFoundException" in str(e) or "does not exist" in str(e):
            return []
        raise


def newest_manifest():
    """The newest complete run's manifest, or None."""
    for d in sorted((f.path for f in ls(PREFIX) if f.name.endswith("/")), reverse=True):
        for r in sorted((f.path for f in ls(d) if f.name.endswith("/")), reverse=True):
            if any(f.name == "_MANIFEST.json" for f in ls(r)):
                return json.loads(dbutils.fs.head(r + "_MANIFEST.json", 1_000_000))
    return None


started = dt.datetime.utcnow()
run_id = started.strftime("%Y%m%dT%H%M%SZ")
prev = newest_manifest()
mode = MODE if MODE != "auto" else ("incremental" if prev else "full")
since = None
if mode == "incremental":
    if SINCE:
        since = dt.date.fromisoformat(SINCE)
    elif prev:
        since = dt.date.fromisoformat(prev["started_at"][:10]) - dt.timedelta(days=OVERLAP)
    else:
        raise ValueError("incremental run with no since and no earlier complete run: run mode=full first")

if since is None:
    expected = h.count("lastEdited GE 1900-01-01T00:00:00")
else:
    expected = h.count(f"lastEdited GE {since:%Y-%m-%d}T00:00:00")
out_dir = f"{PREFIX}{started:%Y-%m-%d}/{run_id}/"
local = os.path.join(STAGE, run_id)
os.makedirs(local, exist_ok=True)
print(f"mode {mode}, since {since}, expected {expected} records, into {out_dir}")

# COMMAND ----------

files, buf, n, newest = [], [], 0, None


def flush():
    name = f"isrctn_{run_id}_{len(files) + 1:04d}.parquet"
    for r in buf:
        r["source_object"] = out_dir + name
    path = os.path.join(local, name)
    pq.write_table(pa.Table.from_pylist(buf, schema=SCHEMA), path, compression="zstd")
    dbutils.fs.cp(path, out_dir + name)   # written whole, then copied: no reader sees a partial file
    os.remove(path)
    files.append(name)
    print(f"{name}: {len(buf)} records | {n} so far of ~{expected}")
    buf.clear()


for row in h.harvest(run_id, since=since):
    buf.append(row)
    n += 1
    lu = row["registry_last_updated"]
    newest = lu if newest is None or (lu and lu > newest) else newest
    if len(buf) >= PER_FILE:
        flush()
if buf:
    flush()

# COMMAND ----------

# Completeness: a full run must hold every record ISRCTN counted at the start (records added during the run may
# push it a little over; anything short means a window was missed, and the run ends here without a manifest).
# An incremental run's count moves with edits made while it runs, so its manifest leaves expected_records null.
if mode == "full" and not (expected <= n <= expected * 1.005 + 5):
    raise RuntimeError(f"full run harvested {n} records, ISRCTN counted {expected}: no manifest written")
manifest = {"registry": "isrctn", "run_id": run_id, "mode": mode, "since": since.isoformat() if since else None,
            "records": n, "expected_records": expected if mode == "full" else None, "files": files, "started_at": started.isoformat() + "Z",
            "finished_at": dt.datetime.utcnow().isoformat() + "Z",
            "source_timestamp": newest.isoformat() + "Z" if newest else None}
dbutils.fs.put(out_dir + "_MANIFEST.json", json.dumps(manifest, indent=1), overwrite=False)
print(json.dumps(manifest, indent=1))
