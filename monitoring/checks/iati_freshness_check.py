"""IATI awards freshness check (oxjob #1570). Read-only.

Fails (non-zero exit, so the job's on_failure email fires) when:
  1. a publisher's folder s3://openalex-ingest/awards/iati_<slug>/ has no object newer than MAX_AGE_DAYS (the weekly fetch
     stopped; since 2 Dec the fetcher writes dated objects there and the Awards job reads the newest), or
  2. an enabled IATI provenance has no rows in openalex_awards_raw at the IATI priority, or
  3. an IATI provenance in openalex_awards_raw is short in the served awards table (awards_api) by more than
     MAX_SERVED_GAP (the nightly dropped it), ignoring rows the nightly folded into another award.
Run it locally after the hand-run fetch (scripts/local/iati_to_s3.py); the never-deployed weekly job file was removed 4 Dec 2026:
  DATABRICKS_CONFIG_PROFILE=dbc-ce570f73-0362 python monitoring/checks/iati_freshness_check.py
"""
import os, sys, json, time

MAX_AGE_DAYS = float(os.getenv("MAX_AGE_DAYS", "8"))
MAX_SERVED_GAP = float(os.getenv("MAX_SERVED_GAP", "0.02"))
PRIORITY = int(os.getenv("IATI_PRIORITY", "600"))
PROVENANCES = [p.strip() for p in os.getenv("IATI_PROVENANCES", "iati_fcdo,iati_sida,iati_norad").split(",") if p.strip()]

if os.getenv("DATABRICKS_RUNTIME_VERSION"):            # job task on Databricks
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
else:                                                   # laptop, Databricks Connect
    from databricks.connect import DatabricksSession
    spark = DatabricksSession.builder.profile(os.getenv("DATABRICKS_CONFIG_PROFILE", "dbc-ce570f73-0362")).serverless(True).getOrCreate()

problems, report = [], {}
for p in PROVENANCES:
    folder = f"s3://openalex-ingest/awards/{p}/"
    files = [r for r in spark.sql(f"LIST '{folder}'").collect() if r["name"].endswith(".parquet")]
    newest = max(files, key=lambda r: r["modification_time"], default=None)
    age = None if newest is None else (time.time() * 1000 - newest["modification_time"]) / 86400000.0
    report[f"{p}_newest"] = None if newest is None else {"file": newest["name"], "age_days": round(age, 2)}
    if age is None or age > MAX_AGE_DAYS:
        problems.append(f"{folder}: no object newer than {MAX_AGE_DAYS} days (newest: {report[f'{p}_newest']})")

raw = {r["provenance"]: r["n"] for r in spark.sql(
    f"SELECT provenance, count(*) n FROM openalex.awards.openalex_awards_raw "
    f"WHERE provenance RLIKE '^iati_[a-z0-9_]+$' AND priority = {PRIORITY} GROUP BY 1").collect()}
served = {r["provenance"]: r["n"] for r in spark.sql(
    "SELECT provenance, count(*) n FROM openalex.awards.awards_api WHERE provenance RLIKE '^iati_[a-z0-9_]+$' GROUP BY 1").collect()}
report["raw"], report["served"] = raw, served
for p in PROVENANCES:
    if not raw.get(p):
        problems.append(f"{p}: no rows in openalex_awards_raw at priority {PRIORITY}")
    elif served.get(p, 0) < (1 - MAX_SERVED_GAP) * raw[p]:
        problems.append(f"{p}: {served.get(p, 0)} served vs {raw[p]} in openalex_awards_raw (gap > {MAX_SERVED_GAP:.0%})")

print(json.dumps(report, indent=1, default=str))
if problems:
    msg = "IATI AWARDS STALE OR SHORT:\n- " + "\n- ".join(problems)
    print(msg)
    sys.exit(msg)
print("OK: every IATI folder has an object within", MAX_AGE_DAYS, "days; every IATI provenance published and served")
