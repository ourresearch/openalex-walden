# Databricks notebook source
# MAGIC %md
# MAGIC # ISRCTN fetch (oxjob #3265)
# MAGIC
# MAGIC Harvests ISRCTN trial records (~29K, UK registry) from its public API into one fetch-run folder,
# MAGIC `s3://openalex-ingest/clinical-trials/isrctn/<YYYY-MM-DD>/<run_id>/`: parquet files with exactly the bronze
# MAGIC columns of `openalex.clinical_trials.clinical_trials_raw`, then `_MANIFEST.json`, written last (its presence
# MAGIC means the run is complete; the clinical-trials loader, `notebooks/clinical_trials/ingest/`, takes it from there).
# MAGIC
# MAGIC - `mode=full` (the default, and the schedule's): every record, windowed by apply date (~300 requests, ~12 min).
# MAGIC   Each full landing is also the reconciliation: a record it no longer holds was removed at ISRCTN.
# MAGIC - `mode=incremental`: records edited since `since` (YYYY-MM-DD, required), for a manual catch-up only. Nothing
# MAGIC   reads an incremental run as a checkpoint, so one can't make a later run skip edits.
# MAGIC
# MAGIC The client is single-threaded with a pause between requests, as ISRCTN asks; schedule it at an odd minute.
# MAGIC Each record's `rights` says what its metadata may be used for ('cc0' or 'isrctn-permission',
# MAGIC `isrctn_harvest.py`); private contacts, contact details, CC BY sections and stray emails are removed before
# MAGIC anything is written (`isrctn_harvest.clean`). Public contacts' email addresses go only to `emails_table`, in catalog
# MAGIC `openalex_restricted`, for author matching (`ingest/lib/contact_emails.py`); never to the landing files or bronze.
# MAGIC A failed or retried attempt leaves a folder without a manifest, which the loader ignores.

# COMMAND ----------

import datetime as dt
import json
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.getcwd())
sys.path.insert(0, os.path.join(os.getcwd(), "..", "..", "ingest", "lib"))
import contact_emails as ce  # noqa: E402
import isrctn_harvest as h  # noqa: E402

dbutils.widgets.dropdown("mode", "full", ["full", "incremental"], "full (scheduled) or incremental (manual)")
dbutils.widgets.text("since", "", "incremental only: records edited since YYYY-MM-DD")
dbutils.widgets.text("prefix", "s3://openalex-ingest/clinical-trials/isrctn/", "output prefix")
dbutils.widgets.text("per_file", "2000", "records per parquet file")
dbutils.widgets.text("emails_table", "openalex_restricted.author_emails.clinical_trial_contact_emails",
                     "internal table for contacts' emails; empty = don't keep them")
MODE = dbutils.widgets.get("mode")
SINCE = dbutils.widgets.get("since").strip()
PREFIX = dbutils.widgets.get("prefix").rstrip("/") + "/"
PER_FILE = int(dbutils.widgets.get("per_file"))
EMAILS = dbutils.widgets.get("emails_table").strip()
STAGE = "/Volumes/openalex/clinical_trials/staging/isrctn_fetch"   # serverless can't cp from a local file: path

SCHEMA = pa.schema([
    ("registry", pa.string()), ("registration_number", pa.string()), ("raw_format", pa.string()),
    ("raw", pa.string()), ("registry_last_updated", pa.timestamp("us", tz="UTC")),
    ("registry_version", pa.string()), ("rights", pa.string()), ("fetched_at", pa.timestamp("us", tz="UTC")),
    ("content_hash", pa.string()), ("source_object", pa.string()), ("fetch_run_id", pa.string()),
])

# COMMAND ----------


started = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
run_id = started.strftime("%Y%m%dT%H%M%SZ")
mode = MODE
since = None
if mode == "incremental":
    if not SINCE:
        raise ValueError("an incremental run needs since=YYYY-MM-DD")
    since = dt.date.fromisoformat(SINCE)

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
emails, emails_done = {}, [0, 0]   # {registration number: rows} of the file being filled


def flush():
    name = f"isrctn_{run_id}_{len(files) + 1:04d}.parquet"
    for r in buf:
        r["source_object"] = out_dir + name
    path = os.path.join(local, name)
    pq.write_table(pa.Table.from_pylist(buf, schema=SCHEMA), path, compression="zstd")
    dbutils.fs.cp(path, out_dir + name)   # written whole, then copied: no reader sees a partial file
    os.remove(path)
    files.append(name)
    k, a = ce.write(spark, EMAILS, "isrctn", emails, buf[-1]["fetched_at"], run_id)
    emails_done[0] += k
    emails_done[1] += a
    print(f"{name}: {len(buf)} records | {n} so far of ~{expected} | contact emails: {a} addresses for {k} records")
    buf.clear()
    emails.clear()


try:
    for row in h.harvest(run_id, since=since):
        emails[row["registration_number"]] = row.pop("contact_emails")   # never into the landing file
        buf.append(row)
        n += 1
        lu = row["registry_last_updated"]
        newest = lu if newest is None or (lu and lu > newest) else newest
        if len(buf) >= PER_FILE:
            flush()
    if buf:
        flush()
finally:
    import shutil
    shutil.rmtree(local, ignore_errors=True)

# COMMAND ----------

# Completeness: a full run must hold every record ISRCTN counted at the start (records added during the run may
# push it a little over; anything short means a window was missed, and the run ends here without a manifest).
# An incremental run can only gain records while it runs (an edit moves a record into its range), so it must hold
# at least what ISRCTN counted; its manifest leaves expected_records null, since the count moves with edits.
# Records can also leave ISRCTN during the run, so the bounds take ISRCTN's count at both ends.
expected_end = h.count("lastEdited GE 1900-01-01T00:00:00") if mode == "full" else expected
if mode == "full" and not (min(expected, expected_end) <= n <= max(expected, expected_end) * 1.005 + 5):
    raise RuntimeError(f"full run harvested {n} records, ISRCTN counted {expected}: no manifest written")
if mode == "incremental" and n < expected:
    raise RuntimeError(f"incremental run harvested {n} records, ISRCTN counted {expected}: no manifest written")
manifest = {"registry": "isrctn", "run_id": run_id, "mode": mode, "since": since.isoformat() if since else None,
            "records": n, "expected_records": expected if mode == "full" else None, "files": files, "started_at": started.isoformat() + "Z",
            "finished_at": dt.datetime.now(dt.timezone.utc).replace(tzinfo=None).isoformat() + "Z",
            "source_timestamp": newest.isoformat() + "Z" if newest else None,
            "dropped_unknown_paths": dict(h.DROPPED_UNKNOWN),   # new ISRCTN fields kept out until reviewed
            "contact_emails": {"records": emails_done[0], "addresses": emails_done[1]}}
dbutils.fs.put(out_dir + "_MANIFEST.json", json.dumps(manifest, indent=1), overwrite=False)
print(json.dumps(manifest, indent=1))
