# Databricks notebook source
# MAGIC %md
# MAGIC # Fetch one clinical-trial registry into the landing folder (oxjob #3265)
# MAGIC
# MAGIC One notebook for every registry whose harvester is `sources/<registry>/harvest_<registry>.py` (ClinicalTrials.gov
# MAGIC and ISRCTN have their own). It writes `<prefix><registry>/<YYYY-MM-DD>/<run_id>/`: parquet files with the bronze
# MAGIC columns, then `_MANIFEST.json` last (its presence means the run is complete). `ingest/LoadRaw` takes it from there.
# MAGIC
# MAGIC Each harvester gives `expected()` (how many records the registry says it holds, or None) and `harvest()` (one
# MAGIC cleaned row per record, contact details already out). A run that falls short of the registry's own count, holds a
# MAGIC number twice, or still shows an email address writes no manifest, so nothing of it loads.

# COMMAND ----------

import datetime as dt
import importlib
import os
import re
import shutil
import sys

HERE = os.getcwd()
sys.path.insert(0, os.path.join(HERE, "..", "..", "ingest", "lib"))
import landing  # noqa: E402

dbutils.widgets.text("registry", "", "the registry's key, e.g. drks")
dbutils.widgets.text("prefix", "s3://openalex-ingest/clinical-trials/", "landing root")
dbutils.widgets.text("per_file", "2000", "records per parquet file")
REGISTRY = dbutils.widgets.get("registry").strip()
PREFIX = dbutils.widgets.get("prefix").rstrip("/") + "/"
PER_FILE = int(dbutils.widgets.get("per_file"))
if not re.fullmatch(r"[a-z0-9_]+", REGISTRY):
    raise ValueError(f"bad registry {REGISTRY!r}")
sys.path.insert(0, os.path.join(HERE, "..", REGISTRY))
h = importlib.import_module(f"harvest_{REGISTRY}")
SHORT = 0.005      # a full run may miss this share of the registry's count (records removed while it runs)
EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)*\.[A-Za-z]{2,}")

# COMMAND ----------

started = landing.utcnow()
run_id = landing.run_id(REGISTRY, started)
out_dir = f"{PREFIX}{REGISTRY}/{started:%Y-%m-%d}/{run_id}/"
stage = f"/Volumes/openalex/clinical_trials/staging/registry_fetch/{run_id}"
os.makedirs(stage, exist_ok=True)
expected = h.expected()
print(f"{REGISTRY}: expecting {expected} records, into {out_dir}")

files, buf, seen, rights, newest = [], [], set(), {}, None


def flush():
    name = f"{run_id}_{len(files) + 1:04d}.parquet"
    for r in buf:
        r["source_object"] = out_dir + name
    path = os.path.join(stage, name)
    landing.write_parquet(buf, path)
    dbutils.fs.cp(path, out_dir + name)   # written whole, then copied: no reader sees a partial file
    os.remove(path)
    files.append(name)
    took = (landing.utcnow() - started).total_seconds()
    print(f"{name}: {len(buf)} records | {len(seen)} of ~{expected} | {len(seen) / max(took, 1):.1f}/s")
    buf.clear()


try:
    for r in h.harvest():
        n = r["registration_number"]
        if not n or n != n.strip():
            raise RuntimeError(f"BAD_NUMBER: {n!r}")
        if n in seen:
            raise RuntimeError(f"NUMBER_TWICE: {n}")
        leak = EMAIL.search(r["raw"])
        if leak:
            raise RuntimeError(f"EMAIL_LEFT: record {n} still holds an email address after cleaning")
        seen.add(n)
        rights[r["rights"]] = rights.get(r["rights"], 0) + 1
        lu = r.get("registry_last_updated")
        newest = lu if newest is None or (lu and lu > newest) else newest
        buf.append({**r, "registry": REGISTRY, "fetched_at": landing.utcnow(), "fetch_run_id": run_id,
                    "content_hash": landing.sha256(r["raw"])})
        if len(buf) >= PER_FILE:
            flush()
    if buf:
        flush()
finally:
    shutil.rmtree(stage, ignore_errors=True)

# COMMAND ----------

if not seen or (expected is not None and len(seen) < expected * (1 - SHORT)):
    raise RuntimeError(f"SHORT_RUN: harvested {len(seen)} records, the registry counts {expected}: no manifest written")
body = landing.manifest(REGISTRY, run_id, "full", None, len(seen), len(seen), files, started, landing.utcnow(),
                        newest.isoformat() + "Z" if newest else None,
                        {"registry_count": expected, "rights": rights,
                         "dropped_unknown_paths": dict(getattr(h, "DROPPED_UNKNOWN", {}))})
dbutils.fs.put(out_dir + landing.MANIFEST, body, overwrite=False)
print(body)
dbutils.notebook.exit(body)
