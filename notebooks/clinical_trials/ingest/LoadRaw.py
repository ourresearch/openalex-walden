# Databricks notebook source
# MAGIC %md
# MAGIC # Load landed registry runs into bronze (oxjob #3257)
# MAGIC
# MAGIC For each enabled row of `sources.csv`, reads every landed run under
# MAGIC `s3://openalex-ingest/clinical-trials/<folder>/<date>/<run_id>/` whose `_MANIFEST.json` exists and which
# MAGIC `fetch_runs` doesn't hold yet, oldest first, and MERGEs it into `clinical_trials_raw`:
# MAGIC
# MAGIC - keyed (registry, registration_number); a row changes only when its content hash differs and the landed copy is
# MAGIC   newer; never a DELETE. A replayed or repeated run changes nothing.
# MAGIC - a run is refused (status REJECTED, nothing written, the job fails at the end after the other runs) when its
# MAGIC   manifest says it stopped early, its row count isn't the manifest's, or a full run is short of the registry's
# MAGIC   own count by more than 0.5% or of bronze by more than the row floor.
# MAGIC - a full run that passes is also the reconciliation: records it no longer holds get `source_removed_at` (a
# MAGIC   tombstone that flows to gold), records that come back lose it; more than 1% removed refuses the run.
# MAGIC - `fetch_runs` gets one row per run read; only LOADED rows move FetchCtgov's watermark.
# MAGIC - Last, the canary (OPENALEX-CANARY-3257) is planted in the prose fields of one real record; the build and the
# MAGIC   index check that it never reaches anything served.

# COMMAND ----------

import json
import os
import sys

dbutils.widgets.text("schema", "openalex.clinical_trials", "target schema")
dbutils.widgets.text("table_prefix", "", "'' in prod; dev_ for a test")
dbutils.widgets.text("landing_root", "s3://openalex-ingest/clinical-trials/", "root of the landing folders")
dbutils.widgets.text("allow_partial", "false", "load runs that stopped early (tests only)")
dbutils.widgets.text("registries", "", "only these registries (comma-separated); empty = every enabled row")
S = dbutils.widgets.get("schema").strip() + "." + dbutils.widgets.get("table_prefix").strip()
ROOT = dbutils.widgets.get("landing_root").rstrip("/") + "/"
ALLOW_PARTIAL = dbutils.widgets.get("allow_partial").strip().lower() == "true"
ONLY = {x.strip() for x in dbutils.widgets.get("registries").split(",") if x.strip()}
RAW, RUNS = f"{S}clinical_trials_raw", f"{S}fetch_runs"

HERE = os.getcwd()
sys.path.insert(0, os.path.join(HERE, "lib"))
import load_rules as lr

ddl = "\n".join(line for line in open(os.path.join(HERE, "sql", "DDL.sql")) if not line.lstrip().startswith("--"))
for stmt in ddl.replace("{S}", S).split(";"):
    if stmt.strip():
        spark.sql(stmt)
sources = [r for r in lr.read_sources(os.path.join(HERE, "sources.csv")) if r["enabled"] and (not ONLY or r["registry"] in ONLY)]
print("sources:", [r["registry"] for r in sources], "->", RAW)

# COMMAND ----------


def ls(path):
    try:
        return dbutils.fs.ls(path)
    except Exception as e:
        if "FileNotFoundException" in str(e) or "does not exist" in str(e) or "NOT_FOUND" in str(e):
            return []
        raise


def landed_runs(folder):
    """(manifest dict, run dir) for every complete landing folder under the registry's prefix."""
    out = []
    for day in ls(f"{ROOT}{folder}/"):
        if not day.name.endswith("/"):
            continue
        for run in ls(day.path):
            if run.name.endswith("/") and any(f.name == MANIFEST for f in ls(run.path)):
                out.append((json.loads(dbutils.fs.head(run.path + MANIFEST, 10_000_000)), run.path))
    return sorted(out, key=lambda x: x[0]["started_at"])


MANIFEST = "_MANIFEST.json"  # written last by the fetcher: a folder without it is a fetch still running or one that died
known = {r.run_id for r in spark.sql(f"SELECT run_id FROM {RUNS}").collect()}
COLS = ["registry", "registration_number", "raw_format", "raw", "registry_last_updated", "registry_version", "rights",
        "fetched_at", "content_hash", "source_object", "fetch_run_id"]


def record(manifest, path, status, reason=None, counts=None, version=None):
    c = counts or {}
    row = [(manifest["registry"], manifest["run_id"], manifest.get("mode"), manifest.get("since"), path,
            manifest.get("source_timestamp"), manifest.get("records"), manifest.get("expected_records"),
            c.get("distinct"), c.get("inserted"), c.get("updated"), c.get("removed"), status, reason,
            manifest.get("started_at"), manifest.get("finished_at"), version, json.dumps(manifest)[:100000])]
    spark.createDataFrame(row, "registry string, run_id string, mode string, since string, path string, "
                               "source_timestamp string, records bigint, expected_records bigint, distinct_records bigint, "
                               "inserted bigint, updated bigint, removed bigint, status string, reason string, "
                               "started_at string, finished_at string, raw_version bigint, manifest string"
                          ).createOrReplaceTempView("run_row")
    spark.sql(f"""INSERT INTO {RUNS} SELECT registry, run_id, mode, to_date(since), path, to_timestamp(source_timestamp),
      records, expected_records, distinct_records, inserted, updated, removed, status, reason, to_timestamp(started_at),
      to_timestamp(finished_at), current_timestamp(), raw_version, manifest FROM run_row""")


def last_version(table):
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()


# COMMAND ----------

refused = []
for src in sources:
    reg = src["registry"]
    runs = [(m, p) for m, p in landed_runs(src["folder"]) if m["run_id"] not in known]
    print(f"{reg}: {len(runs)} new landed runs")
    for manifest, path in runs:
        if not manifest.get("files") and not manifest.get("records") and manifest.get("mode") != "full":
            # an incremental run that found nothing (manual runs): nothing to merge, and it moves no watermark
            print(f"  EMPTY {manifest['run_id']}: no files, no records")
            record(manifest, path, "EMPTY", "no records", {"distinct": 0, "inserted": 0, "updated": 0, "removed": 0})
            known.add(manifest["run_id"])
            continue
        df = spark.read.parquet(path + "*.parquet").select(*COLS)
        df.createOrReplaceTempView("landed")
        stats = spark.sql("""SELECT count(*) n, count(DISTINCT registration_number) d,
            count_if(registration_number IS NULL OR registry IS NULL OR raw IS NULL OR content_hash IS NULL) bad,
            count(DISTINCT registry) regs, max(registry) reg FROM landed""").first()
        raw_rows = spark.sql(f"SELECT count(*) n FROM {RAW} WHERE registry = '{reg}' AND source_removed_at IS NULL").first().n
        why = lr.refusal(manifest, reg, stats.n, stats.d, raw_rows, src["row_floor_pct"], ALLOW_PARTIAL)
        if not why and (stats.bad or stats.regs != 1 or stats.reg != reg):
            why = f"{stats.bad} rows with a null key or raw; registries in the files: {stats.regs} ({stats.reg})"
        removed = 0
        if not why and manifest.get("mode") == "full" and manifest.get("complete", True):
            removed = spark.sql(f"""SELECT count(*) n FROM {RAW} t LEFT ANTI JOIN landed s USING (registry, registration_number)
                WHERE t.registry = '{reg}' AND t.source_removed_at IS NULL""").first().n
            why = lr.removal_refusal(removed, raw_rows)
        if why:
            print(f"  REJECTED {manifest['run_id']}: {why}")
            record(manifest, path, "REJECTED", why)
            refused.append((manifest["run_id"], why))
            continue
        # one row per key: the newest copy in the run (a page repeated across a data refresh lands twice)
        spark.sql("""SELECT * FROM landed QUALIFY row_number() OVER (PARTITION BY registry, registration_number
            ORDER BY fetched_at DESC, content_hash) = 1""").createOrReplaceTempView("incoming")
        spark.sql(f"""MERGE INTO {RAW} t USING incoming s
          ON t.registry = s.registry AND t.registration_number = s.registration_number
          WHEN MATCHED AND s.fetched_at > t.fetched_at AND (t.content_hash <> s.content_hash OR t.source_removed_at IS NOT NULL)
            THEN UPDATE SET raw_format = s.raw_format, raw = s.raw, registry_last_updated = s.registry_last_updated,
              registry_version = s.registry_version, rights = s.rights, fetched_at = s.fetched_at,
              content_hash = s.content_hash, source_object = s.source_object, fetch_run_id = s.fetch_run_id,
              loaded_at = current_timestamp(), source_removed_at = NULL
          WHEN NOT MATCHED THEN INSERT (registry, registration_number, raw_format, raw, registry_last_updated,
              registry_version, rights, fetched_at, content_hash, source_object, fetch_run_id, first_fetched_at, loaded_at,
              source_removed_at)
            VALUES (s.registry, s.registration_number, s.raw_format, s.raw, s.registry_last_updated, s.registry_version,
              s.rights, s.fetched_at, s.content_hash, s.source_object, s.fetch_run_id, s.fetched_at, current_timestamp(), NULL)""")
        h = last_version(RAW)
        mt = h.operationMetrics or {}
        counts = {"distinct": stats.d, "inserted": int(mt.get("numTargetRowsInserted", 0)),
                  "updated": int(mt.get("numTargetRowsUpdated", 0)), "removed": removed}
        if removed:
            spark.sql(f"""MERGE INTO {RAW} t USING (SELECT t.registry, t.registration_number FROM {RAW} t
                LEFT ANTI JOIN landed s USING (registry, registration_number) WHERE t.registry = '{reg}' AND t.source_removed_at IS NULL) g
              ON t.registry = g.registry AND t.registration_number = g.registration_number
              WHEN MATCHED THEN UPDATE SET source_removed_at = to_timestamp('{manifest['started_at']}')""")
        version = last_version(RAW).version
        record(manifest, path, "LOADED", None, counts, version)
        known.add(manifest["run_id"])
        print(f"  LOADED {manifest['run_id']} ({manifest.get('mode')}): {stats.n} rows, {stats.d} distinct; "
              f"inserted {counts['inserted']}, updated {counts['updated']}, removed {removed}; raw v{version}")

# COMMAND ----------

# The canary: prose planted in one real record's prose fields after every load. Its facts stay as fetched.
reg, num = lr.CANARY_RECORD
row = spark.sql(f"SELECT raw FROM {RAW} WHERE registry = '{reg}' AND registration_number = '{num}'").first()
if row and lr.CANARY not in row.raw:
    planted = lr.plant_canary(row.raw)
    spark.createDataFrame([(reg, num, planted)], "registry string, registration_number string, raw string").createOrReplaceTempView("canary")
    spark.sql(f"""MERGE INTO {RAW} t USING canary c ON t.registry = c.registry AND t.registration_number = c.registration_number
      WHEN MATCHED THEN UPDATE SET raw = c.raw, content_hash = sha2(c.raw, 256)""")
    print(f"canary planted in {reg}:{num}")
n_canary = spark.sql(f"SELECT count(*) n FROM {RAW} WHERE contains(raw, '{lr.CANARY}')").first().n
print(f"bronze rows holding the canary: {n_canary}")

# COMMAND ----------

# How to credit each registry, and when its data was last obtained, which some ask to see stated: the docs' table of registries.
credit_rows = lr.read_credits(os.path.join(HERE, "credits.csv"), lr.read_sources(os.path.join(HERE, "sources.csv")))
spark.createDataFrame([[r[c] for c in lr.CREDIT_COLUMNS] for r in credit_rows], ", ".join(f"{c} string" for c in lr.CREDIT_COLUMNS)).createOrReplaceTempView("credit_rows")
spark.sql(f"""CREATE OR REPLACE TABLE {S}registry_credits
  COMMENT 'One row per clinical trial registry we load: its credit line, its licence and the day its data was last obtained (ingest/credits.csv and fetch_runs)' AS
  SELECT c.registry, c.name, c.holder, c.licence, c.licence_url,
    replace(c.credit, '{{year}}', cast(year(f.obtained) AS STRING)) credit, to_date(f.obtained) last_obtained, current_timestamp() written_at
  FROM credit_rows c LEFT JOIN (SELECT registry, max(started_at) obtained FROM {RUNS} WHERE status IN ('LOADED', 'EMPTY') GROUP BY 1) f USING (registry)""")
# COMMAND ----------

summary = spark.sql(f"SELECT registry, count(*) n, count_if(source_removed_at IS NOT NULL) removed, max(fetched_at) newest FROM {RAW} GROUP BY 1").collect()
print([r.asDict() for r in summary])
if refused:
    raise RuntimeError(f"{len(refused)} landed runs refused: {refused}")
dbutils.notebook.exit(json.dumps({"bronze": [r.asDict() for r in summary]}, default=str))
