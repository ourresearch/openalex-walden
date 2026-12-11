# Databricks notebook source
# MAGIC %md
# MAGIC # Fetch ClinicalTrials.gov (oxjob #3257, bronze landing)
# MAGIC
# MAGIC Pages the ClinicalTrials.gov API v2 (`/studies`, JSON, 1,000 a page) and lands each page as a parquet file of
# MAGIC bronze rows under `s3://openalex-ingest/clinical-trials/ctgov/<date>/<run_id>/`, then `_MANIFEST.json` last.
# MAGIC `LoadRaw` merges complete runs into `openalex.clinical_trials.clinical_trials_raw`.
# MAGIC
# MAGIC - `mode=auto` (default): a full pull when no full ClinicalTrials.gov run was loaded in the last 7 days
# MAGIC   (`full_every_days`; the weekly reconciliation that finds removed records), else every study whose
# MAGIC   `LastUpdatePostDate` is on or after the last LOADED run's data date minus `overlap_days`. The watermark comes
# MAGIC   only from runs the loader finished (`fetch_runs`), never from MAX over the raw table, so a partial load can't
# MAGIC   move it. `since=YYYY-MM-DD` overrides it; `mode=full` pulls everything.
# MAGIC - Contact details are stripped before anything is written (SCHEMA.md § 7; `lib/ctgov_fetch.strip_contacts`).
# MAGIC   Contacts' email addresses are read first and go only to `emails_table`, in catalog `openalex_restricted`, for
# MAGIC   author matching (`lib/contact_emails.py`); never to the landing files or bronze.
# MAGIC - Polite: one request at a time, at least 1.5 s apart, generic User-Agent, backoff on 429 and 5xx.
# MAGIC - Batch rules: a line per page with count, rate and ETA; a page is written whole or not at all; a failed run
# MAGIC   leaves no manifest, so nothing reads it, and the next run starts fresh.

# COMMAND ----------

import json
import os
import sys
import time
from datetime import date, timedelta

dbutils.widgets.text("mode", "auto", "auto | full | incremental")
dbutils.widgets.text("full_every_days", "7", "auto: pull everything when the last loaded full run is this old")
dbutils.widgets.text("since", "", "incremental from this LastUpdatePostDate (YYYY-MM-DD); overrides the watermark")
dbutils.widgets.text("overlap_days", "3", "days of overlap with the last loaded run")
dbutils.widgets.text("max_pages", "0", "stop after this many pages (tests); 0 = all")
dbutils.widgets.text("prefix", "s3://openalex-ingest/clinical-trials/ctgov/", "landing prefix")
dbutils.widgets.text("runs_table", "openalex.clinical_trials.fetch_runs", "the loader's run ledger (watermark)")
dbutils.widgets.text("staging", "/Volumes/openalex/clinical_trials/staging/fetch", "local staging (UC Volume)")
dbutils.widgets.text("emails_table", "openalex_restricted.author_emails.clinical_trial_contact_emails",
                     "internal table for contacts' emails; empty = don't keep them")
MODE = dbutils.widgets.get("mode").strip()
SINCE = dbutils.widgets.get("since").strip() or None
FULL_EVERY_DAYS = int(dbutils.widgets.get("full_every_days") or 7)
OVERLAP = int(dbutils.widgets.get("overlap_days"))
MAX_PAGES = int(dbutils.widgets.get("max_pages"))
PREFIX = dbutils.widgets.get("prefix").rstrip("/") + "/"
RUNS = dbutils.widgets.get("runs_table").strip()
STAGING = dbutils.widgets.get("staging").rstrip("/")
EMAILS = dbutils.widgets.get("emails_table").strip()
assert MODE in ("auto", "full", "incremental"), MODE

sys.path.insert(0, os.path.join(os.getcwd(), "lib"))
import contact_emails as ce
import ctgov_fetch as cf
import landing

# COMMAND ----------


def last_loaded_date(full_only=False):
    """The data date of the newest LOADED ClinicalTrials.gov run (full runs only, if asked), or None."""
    try:
        row = spark.sql(f"""SELECT max(to_date(source_timestamp)) d FROM {RUNS} WHERE registry = 'nct'
          AND status = 'LOADED' {"AND mode = 'full'" if full_only else ""}""").first()
        return row.d if row else None
    except Exception as e:
        if "TABLE_OR_VIEW_NOT_FOUND" in str(e):
            return None
        raise


# Weekly, auto mode pulls everything: the loader's reconciliation needs a complete run to tell a record the
# registry removed from one a page never returned (incrementals can't see removals).
last_full = last_loaded_date(full_only=True) if MODE == "auto" and not SINCE else None
full_due = MODE == "auto" and not SINCE and (last_full is None or date.today() - last_full >= timedelta(days=FULL_EVERY_DAYS))
if MODE == "full" or full_due:
    since = None
elif SINCE:
    since = date.fromisoformat(SINCE).isoformat()
else:
    last = last_loaded_date()
    if last is None:
        assert MODE == "auto", "incremental asked for, but no loaded run gives a watermark: pass since="
        since = None
    else:
        since = (last - timedelta(days=OVERLAP)).isoformat()
mode = "incremental" if since else "full"
version = cf.get("version")
started = landing.utcnow()
run = landing.run_id("nct", started)
out_dir = f"{PREFIX}{started.date().isoformat()}/{run}/"
local = f"{STAGING}/{run}"
os.makedirs(local, exist_ok=True)
print(f"run {run}: {mode}{' since ' + since if since else ''}; API {version.get('apiVersion')}, data {version.get('dataTimestamp')}")
print(f"landing {out_dir}")

# COMMAND ----------

token, page, records, files, expected = None, 0, 0, [], None
seen = set()
emails, emails_done = {}, [0, 0]  # {registration number: rows}, flushed every 50 pages


def flush_emails():
    n, k = ce.write(spark, EMAILS, "nct", emails, fetched_at, run)
    emails_done[0] += n
    emails_done[1] += k
    print(f"  contact emails: {k} addresses for {n} records (internal table)")
    emails.clear()


t0 = time.time()
while True:
    t_req = time.time()
    body = cf.get("studies", cf.page_params(1000, since, token, count_total=(page == 0)))
    if page == 0:
        expected = body.get("totalCount")
        print(f"expected {expected} studies")
    studies = body.get("studies") or []
    page += 1
    name = f"page-{page:05d}.parquet"
    fetched_at = landing.utcnow()
    if EMAILS:  # before bronze_row, which strips the contacts
        emails.update((s["protocolSection"]["identificationModule"]["nctId"], ce.ctgov(s)) for s in studies)
    rows = [cf.bronze_row(s, fetched_at, run, out_dir + name) for s in studies]
    seen.update(r["registration_number"] for r in rows)
    if rows:
        path = f"{local}/{name}"
        landing.write_parquet(rows, path)
        dbutils.fs.cp(path, out_dir + name)  # serverless refuses a local file: path; the Volume copy is whole
        os.remove(path)
        files.append(name)
        records += len(rows)
    rate = records / max(time.time() - t0, 1)
    eta = ((expected or records) - records) / max(rate, 0.01) / 60
    print(f"{name}: {len(rows)} | {records}/{expected} ({len(seen)} distinct) | {rate:.0f}/s | ETA {eta:.1f} min")
    token = body.get("nextPageToken")
    if page % 50 == 0 or not token or (MAX_PAGES and page >= MAX_PAGES):
        flush_emails()
    if not token or (MAX_PAGES and page >= MAX_PAGES):
        break
    time.sleep(max(0.0, cf.PAUSE - (time.time() - t_req)))

# COMMAND ----------

version_end = cf.get("version")
finished = landing.utcnow()
complete = not token
dbutils.fs.put(out_dir + landing.MANIFEST, landing.manifest(
    "nct", run, mode, since, records, expected, files, started, finished, version.get("dataTimestamp"),
    extra={"api_version": version.get("apiVersion"), "data_timestamp_end": version_end.get("dataTimestamp"),
           "distinct_records": len(seen), "complete": complete, "max_pages": MAX_PAGES,
           "contact_emails": {"records": emails_done[0], "addresses": emails_done[1]}}), overwrite=True)
os.rmdir(local)
print(f"done: {records} records ({len(seen)} distinct) in {len(files)} files, {(time.time() - t0) / 60:.1f} min; "
      f"complete={complete}; data {version.get('dataTimestamp')} -> {version_end.get('dataTimestamp')}")
dbutils.notebook.exit(json.dumps({"run_id": run, "out_dir": out_dir, "records": records, "expected": expected,
                                  "complete": complete}))
