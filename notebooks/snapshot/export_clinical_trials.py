# Databricks notebook source
# MAGIC %md
# MAGIC # Export clinical trials to the snapshot (oxjob #3261)
# MAGIC Reads the released gold (`clinical_trials_api_release`, written by Nightly Clinical Trials' release task only
# MAGIC when the whole night passed) at the version the last `trial_release` row names, keeps exactly the contract's
# MAGIC top-level fields in contract order (an allowlist, the same projection the search index gets), and writes
# MAGIC `s3://openalex-snapshots/full/{date}/{format}/clinical-trials/`. Held out of the public release until launch:
# MAGIC `snapshot_full.yaml` runs it, and `update_meta` / `sync_to_public` list `clinical-trials`, only from the launch commit.
# MAGIC
# MAGIC **Checked before any file exists.** Daily-snapshot customers can read and list every key of `openalex-snapshots`
# MAGIC (role OpenAlexSnapshotReader, policy OpenAlexSnapshotReadFull: `openalex-snapshots/*`) and `aws s3 sync` whole dated
# MAGIC folders, so a folder there is published the moment it is written, manifest or not, and CC0 files can't be recalled.
# MAGIC So the checks run on the private Unity Catalog table written first: its rows equal the release's count, no id
# MAGIC twice, no canary text, no email address, and every ISRCTN registration is a bronze record whose rights its `sources.csv` row clears
# MAGIC (Jason's ISRCTN answer lives there), covering at least that row's floor. A failure stops the task before a file is
# MAGIC written. `write_files=false` builds and checks only: a rehearsal, with `table` pointed at a scratch table.

# COMMAND ----------

# MAGIC %run ./_utils

# COMMAND ----------

import json, os, sys
from pyspark.sql import functions as F

HERE = os.path.dirname(os.getcwd())
sys.path.insert(0, os.path.join(HERE, "clinical_trials", "index"))
sys.path.insert(0, os.path.join(HERE, "clinical_trials", "ingest", "lib"))
import trials_mapping as tm
import load_rules

dbutils.widgets.text("table", "openalex.clinical_trials.openalex_clinical_trials_snapshot")
dbutils.widgets.text("write_files", "true")
TABLE = dbutils.widgets.get("table").strip()
WRITE_FILES = dbutils.widgets.get("write_files").strip().lower() == "true"
RELEASE = "openalex.clinical_trials.trial_release"
SOURCE = "openalex.clinical_trials.clinical_trials_api_release"
BRONZE = "openalex.clinical_trials.clinical_trials_raw"
CANARY = load_rules.CANARY
fields, sha = tm.load_fields()
release = spark.sql(f"""SELECT release_id, created_at, contract_sha256, api_release_version, counts FROM {RELEASE}
                        ORDER BY created_at DESC LIMIT 1""").collect()
assert release, "NO_TRIALS_RELEASE"
rel = release[0]
assert rel.contract_sha256 == sha, f"CONTRACT_MISMATCH: release {rel.contract_sha256[:12]} repo {sha[:12]}"
assert rel.api_release_version is not None, f"RELEASE_WITHOUT_VERSION: {rel.release_id}"
src = spark.sql(f"SELECT * FROM {SOURCE} VERSION AS OF {int(rel.api_release_version)}")
# A field is in gold only once its step has run over every trial (contract legend: fills), so the snapshot projects what
# gold has, as the index does (sync_clinical_trials stage); a missing day-one or build field is a broken build.
fills = {e["path"]: e.get("fills") for e in fields["fields"]}
top = tm.top_level_fields(fields)
missing = [f for f in top if f not in src.columns and fills.get(f) in ("day-one", "build")]
assert not missing, f"GOLD_MISSING_FIELDS: {missing[:10]}"
cols = [f for f in top if f in src.columns]
print("release", rel.release_id, rel.created_at, "| api_release version", rel.api_release_version, "| contract", sha[:12],
      "|", len(cols), "fields | table", TABLE, "| write_files", WRITE_FILES)
print("fields not in gold yet (their step hasn't run), left out as in the index:", [f for f in top if f not in cols])
outside = tm.schema_outside_contract(src.schema, fields)
assert not outside, f"GOLD_SCHEMA_OUTSIDE_CONTRACT: {outside[:10]}"   # nested leaves too: nothing the contract doesn't name
df = src.withColumn("id", F.concat(F.lit("https://openalex.org/R"), F.col("id"))).select(*cols)
df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TABLE)

# COMMAND ----------

# The checks, on the private table, before any file (see the top cell).
snap = spark.table(TABLE)
n_release = src.count()
expected = json.loads(rel.counts or "{}").get("expected")
n, n_ids = snap.select(F.count("*"), F.countDistinct("id")).first()
problems = []
if n != n_release or (expected is not None and n != expected):
    problems.append(f"ROW_COUNT: snapshot {n:,}, release table {n_release:,}, trial_release expected {expected}")
if n_ids != n:
    problems.append(f"DUPLICATE_IDS: {n - n_ids:,}")
leaks = snap.filter(F.instr(F.lower(F.to_json(F.struct(*cols))), CANARY.lower()) > 0).limit(5).select("id").collect()
if leaks:
    problems.append(f"CANARY_IN_SNAPSHOT: {[r.id for r in leaks]}")
# No email-shaped string in any field (contract v2.1), by the same test the index sync applies; ids only, never an address.
mails = snap.select("id", F.to_json(F.struct(*cols)).alias("j")).filter(F.expr(tm.email_in_json_sql("j"))).limit(5).select("id").collect()
if mails:
    problems.append(f"EMAIL_IN_SNAPSHOT: {[r.id for r in mails]}")

# ISRCTN: every registration in the snapshot is a bronze record its sources.csv row clears ("cc0" alone keeps out the
# records ISRCTN licenses only by permission); a served registry covers at least its row floor of those records.
src_rows = {s["registry"]: s for s in load_rules.read_sources(os.path.join(HERE, "clinical_trials", "ingest", "sources.csv"))}
isr = src_rows["isrctn"]
cleared = isr["rights_cleared"] if isr["enabled"] and isr["served"] else []
spark.createDataFrame([(r,) for r in cleared] or [("",)], "rights STRING").filter("rights <> ''").createOrReplaceTempView("ct_cleared")
snap.createOrReplaceTempView("ct_snap")
i = spark.sql(f"""
WITH s AS (SELECT DISTINCT upper(r.registration_number) num FROM ct_snap LATERAL VIEW explode(registrations) z AS r
           WHERE upper(r.registration_number) LIKE 'ISRCTN%'),
b AS (SELECT upper(registration_number) num, max_by(rights, registry_last_updated) rights,
             bool_and(source_removed_at IS NOT NULL) removed FROM {BRONZE} WHERE registry = 'isrctn' GROUP BY 1),
ok AS (SELECT b.* FROM b LEFT SEMI JOIN ct_cleared c ON c.rights = b.rights WHERE NOT b.removed)
SELECT (SELECT count(*) FROM s) in_snapshot,
       (SELECT count(*) FROM s LEFT ANTI JOIN ok USING (num)) not_cleared,
       (SELECT count(*) FROM ok) cleared_records,
       (SELECT count(*) FROM s LEFT SEMI JOIN ok USING (num)) covered,
       (SELECT count(*) FROM s JOIN b USING (num) WHERE b.rights = 'isrctn-permission') permission_only""").first()
print(f"ISRCTN: rights cleared {cleared or 'none (not served)'}; in snapshot {i.in_snapshot:,} "
      f"(covered {i.covered:,} of {i.cleared_records:,} cleared records; isrctn-permission {i.permission_only:,})")
if i.not_cleared:
    problems.append(f"ISRCTN_NOT_CLEARED: {i.not_cleared:,} registrations whose bronze rights {cleared} don't clear")
if i.cleared_records and i.covered < isr["row_floor_pct"] / 100 * i.cleared_records:
    problems.append(f"ISRCTN_COVERAGE: {i.covered:,} of {i.cleared_records:,} cleared records (< {isr['row_floor_pct']}%)")
summary = dict(release_id=rel.release_id, rows=n, release_rows=n_release, isrctn=i.asDict(), problems=problems)
print(json.dumps(summary, default=str))
assert not problems, f"SNAPSHOT_CHECK_FAILED, no file written: {problems}"

# COMMAND ----------

if not WRITE_FILES:
    dbutils.notebook.exit(json.dumps({**summary, "files": "not written (write_files=false)"}, default=str))
date_str = get_snapshot_date()
export_partitioned_all_formats(spark, dbutils, spark.table(TABLE), date_str, "clinical-trials")
