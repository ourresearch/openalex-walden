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
# MAGIC twice, no canary text, no email address, and every registration of a registry other than ClinicalTrials.gov is a bronze
# MAGIC record whose rights that registry's `sources.csv` row clears, covering at least that row's floor. A failure stops the task before a file is
# MAGIC written, and the snapshot goes out without trials (`_utils.py`, OPTIONAL_ENTITIES).
# MAGIC
# MAGIC **Phone numbers** some registries type into a name or an affiliation are taken out here as the API takes them out of
# MAGIC what it serves (`clinical_trials/index/phones.py`): the released gold keeps them.
# MAGIC
# MAGIC Rehearsals, with `table` pointed at a scratch table: `write_files=false` builds and checks only; `private_base` (an
# MAGIC `s3://` path outside `openalex-snapshots`) writes the files there, and the partition cutoff to `{table}_cutoffs`.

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
import phones
from pyspark import cloudpickle
cloudpickle.register_pickle_by_value(phones)   # the workers have no notebooks/ on their path

dbutils.widgets.text("table", "openalex.clinical_trials.openalex_clinical_trials_snapshot")
dbutils.widgets.text("write_files", "true")
dbutils.widgets.text("private_base", "")
TABLE = dbutils.widgets.get("table").strip()
WRITE_FILES = dbutils.widgets.get("write_files").strip().lower() == "true"
PRIVATE_BASE = dbutils.widgets.get("private_base").strip().rstrip("/")
if PRIVATE_BASE:   # a rehearsal: _utils' functions read these two names, and neither may touch the real snapshot
    assert PRIVATE_BASE.startswith("s3://") and not PRIVATE_BASE.startswith(f"s3://{S3_BUCKET}"), "PRIVATE_BASE_NOT_PRIVATE"
    assert TABLE != "openalex.clinical_trials.openalex_clinical_trials_snapshot", "REHEARSAL_NEEDS_A_SCRATCH_TABLE"
    S3_BASE, PARTITION_CUTOFFS_TABLE = PRIVATE_BASE, f"{TABLE}_cutoffs"
RELEASE = "openalex.clinical_trials.trial_release"
SOURCE = "openalex.clinical_trials.clinical_trials_api_release"
BRONZE = "openalex.clinical_trials.clinical_trials_raw"
MEMBERS = "openalex.clinical_trials.trial_members"
CANARY = load_rules.CANARY
fields, sha = tm.load_fields()
release = spark.sql(f"""SELECT release_id, created_at, contract_sha256, api_release_version, counts FROM {RELEASE}
                        ORDER BY created_at DESC LIMIT 1""").collect()
assert release, "NO_TRIALS_RELEASE"
rel = release[0]
if rel.contract_sha256 != sha:
    # main's contract changed since the nightly built this release. The newest contract rules: below, a field it doesn't
    # name (GOLD_SCHEMA_OUTSIDE_CONTRACT) or a required one gold lacks (GOLD_MISSING_FIELDS) still stops the export. A change
    # that only adds or relabels must not cost the snapshot its trials (30 Dec 2026: #4249's did, between two nightlies).
    print(f"contract {sha[:12]} is newer than the release's {rel.contract_sha256[:12]}")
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


# Phone numbers out. Only a string with 6 digits or more can hold one (phones.py), so only those lists go to Python.
def digits(c):
    return F.length(F.regexp_replace(c, r"[^\p{N}]", "")) >= 6


def place_digits(x):
    return digits(x["raw_institution_name"]) | digits(x["institution"]["display_name"])


may_hold_phone = {
    "investigators": lambda x: (digits(x["raw_author_name"]) | digits(x["author"]["display_name"])
                                | F.exists(x["raw_affiliation_strings"], digits)
                                | F.exists(x["affiliations"], lambda a: digits(a["raw_affiliation_string"]))),
    "sites": place_digits, "sponsors": place_digits, "secondary_ids": digits}
assert set(may_hold_phone) == set(phones.CLEANERS) and set(may_hold_phone) <= set(cols), "PHONE_FIELDS_CHANGED"


def cleaned(name):
    clean = phones.CLEANERS[name]
    plain = lambda xs: None if xs is None else clean([x.asDict(recursive=True) if hasattr(x, "asDict") else x for x in xs])
    held = F.when(F.exists(F.col(name), may_hold_phone[name]), F.col(name))
    return F.coalesce(F.udf(plain, df.schema[name].dataType)(held), F.col(name))


df = df.withColumns({name: cleaned(name) for name in phones.CLEANERS})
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
# What the phone step changed, by field: ids only, never a number.
raw = src.select(F.concat(F.lit("https://openalex.org/R"), F.col("id")).alias("id"),
                 *[F.to_json(F.struct(c)).alias(f"raw_{c}") for c in phones.CLEANERS])
diff = snap.join(raw, "id").select("id", *[(F.to_json(F.struct(c)) != F.col(f"raw_{c}")).alias(c) for c in phones.CLEANERS])
phone_ids = {c: [r.id.rsplit("/", 1)[1] for r in diff.filter(F.col(c)).select("id").orderBy("id").collect()] for c in phones.CLEANERS}
print("trials with a phone number taken out:", {c: len(v) for c, v in phone_ids.items()})
# No email-shaped string in any field (contract v2.1), by the same test the index sync applies; ids only, never an address.
mails = snap.select("id", F.to_json(F.struct(*cols)).alias("j")).filter(F.expr(tm.email_in_json_sql("j"))).limit(5).select("id").collect()
if mails:
    problems.append(f"EMAIL_IN_SNAPSHOT: {[r.id for r in mails]}")

# Every registry but ClinicalTrials.gov: each registration in the snapshot is a bronze record whose rights its sources.csv
# row clears (for ISRCTN, "cc0" alone keeps out the records it licenses only by permission), a served registry covers at
# least its row floor of its registrations that have a trial ID, and no registration is of a registry that isn't served.
# Not bronze's count: the build holds back registrations that may repeat a trial we have (30 Dec 2026: about 2,800, 7% of
# ECLAIRE's). Nor only records the registry still lists: the build keeps a withdrawn one for 8 days (trial_ids.GRACE_DAYS).
# A registration's id is "<registry>:<number>".
src_rows = {s["registry"]: s for s in load_rules.read_sources(os.path.join(HERE, "clinical_trials", "ingest", "sources.csv"))}
served = {k: s for k, s in src_rows.items() if s["enabled"] and s["served"] and k != "nct"}
spark.createDataFrame([(k, r) for k, s in served.items() for r in s["rights_cleared"]] or [("", "")],
                      "registry STRING, rights STRING").createOrReplaceTempView("ct_cleared")
snap.createOrReplaceTempView("ct_snap")
registries = {r.registry: r for r in spark.sql(f"""
WITH s AS (SELECT DISTINCT split(r.id, ':', 2)[0] registry, upper(split(r.id, ':', 2)[1]) num
           FROM ct_snap LATERAL VIEW explode(registrations) z AS r WHERE r.id NOT LIKE 'nct:%'),
b AS (SELECT b.registry, upper(b.registration_number) num, bool_and(c.rights IS NOT NULL) cleared
      FROM {BRONZE} b LEFT JOIN ct_cleared c ON c.registry = b.registry AND c.rights = b.rights
      WHERE b.registry <> 'nct' GROUP BY 1, 2),
m AS (SELECT DISTINCT registry, upper(registration_number) num FROM {MEMBERS} WHERE registry <> 'nct'),
j AS (SELECT registry, num, s.num IS NOT NULL in_s, m.num IS NOT NULL in_m FROM s FULL JOIN m USING (registry, num))
SELECT registry, count_if(in_s) in_snapshot, count_if(in_s AND NOT coalesce(b.cleared, false)) not_cleared,
       count_if(in_m) with_trial_id, count_if(in_s AND in_m) covered
FROM j LEFT JOIN b USING (registry, num) GROUP BY 1""").collect()}
for reg in sorted({*registries, *served}):
    i = registries.get(reg)
    if reg not in served:
        problems.append(f"REGISTRY_NOT_SERVED: {i.in_snapshot:,} {reg} registrations, and sources.csv doesn't serve {reg}")
        continue
    if i is None:
        problems.append(f"REGISTRY_EMPTY: {reg} is served, and neither the snapshot nor trial_members has a record of it")
        continue
    print(f"{reg}: rights cleared {served[reg]['rights_cleared']}; in snapshot {i.in_snapshot:,} "
          f"(covered {i.covered:,} of {i.with_trial_id:,} with a trial ID)")
    if not served[reg]["rights_cleared"]:
        problems.append(f"NO_RIGHTS_NAMED: {reg} is served and its sources.csv row clears no rights")
    if i.not_cleared:
        problems.append(f"NOT_CLEARED: {i.not_cleared:,} {reg} registrations whose rights sources.csv doesn't clear")
    if i.covered < served[reg]["row_floor_pct"] / 100 * i.with_trial_id:
        problems.append(f"COVERAGE: {reg} {i.covered:,} of {i.with_trial_id:,} registrations with a trial ID (< {served[reg]['row_floor_pct']}%)")
summary = dict(release_id=rel.release_id, rows=n, release_rows=n_release, registries={k: r.asDict() for k, r in sorted(registries.items())},
               phones_taken_out={c: len(v) for c, v in phone_ids.items()}, phone_ids={c: v[:200] for c, v in phone_ids.items()},
               problems=problems)
print(json.dumps(summary, default=str))
assert not problems, f"SNAPSHOT_CHECK_FAILED, no file written: {problems}"

# COMMAND ----------

if not WRITE_FILES:
    dbutils.notebook.exit(json.dumps({**summary, "files": "not written (write_files=false)"}, default=str))
date_str = get_snapshot_date()
export_optional_entity(spark, dbutils, spark.table(TABLE), date_str, "clinical-trials")   # whole, or no file at all
dbutils.notebook.exit(json.dumps({**summary, "files": f"{S3_BASE}/{date_str}"}, default=str))
