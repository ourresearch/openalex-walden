# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.56-py3-none-any.whl

# COMMAND ----------

# MAGIC %md
# MAGIC # DOI registration agencies beyond Crossref and DataCite: one table, `openalex.ra.ra_works` (oxjob #2955 M5)
# MAGIC
# MAGIC mEDRA (#2955), KISTI (#2956), the EU Publications Office (#2957) and the agencies after them each hold the
# MAGIC registry record of their own DOIs. Each agency's job parses its records into a table of its own; this notebook loads
# MAGIC one such table into `openalex.ra.ra_works`, a table shaped like a `locations_parsed` row, which the Union pipeline
# MAGIC reads as one source (`UPSTREAM_SOURCES["ra"]`), so a new agency needs rows, never a pipeline change.
# MAGIC
# MAGIC ```
# MAGIC <agency's parsed table> --(this notebook, per provenance)--> openalex.ra.ra_works (change feed)
# MAGIC   --> Union pipeline --> locations_parsed --> CreateSuperLocations ra_superlocations arm --> works
# MAGIC   --> CreateWorkDatePrecision (date_precision)
# MAGIC ```
# MAGIC
# MAGIC **Input contract** (columns by name; any other column is ignored, a missing one is NULL): `native_id` (the DOI),
# MAGIC `title`, `authors`, `ids`, `raw_type`, `type`, `version`, `license` (or `raw_license`, normalized here),
# MAGIC `language`, `published_date`, `date_precision` (`day`, `month` or `year`: how much of `published_date` the
# MAGIC record states), `created_date`, `updated_date`, `issue`, `volume`, `first_page`, `last_page`, `is_retracted`,
# MAGIC `abstract`, `source_name`, `publisher`, `funders`, `references`, `urls`, `mesh`, `is_oa`, `ingested_at`.
# MAGIC One row per DOI, and the table holds the agency's whole set (or a prefix's, for a pilot): a DOI it lacks is
# MAGIC deleted. `type` is the agency's own reading in OpenAlex's vocabulary: the nightly type step keeps it wherever its
# MAGIC rules on `raw_type` fall through to their default. The derived columns (normalized title, author keys, cleaned
# MAGIC abstract and its inverted index, `merge_key`, `best_doi`, the `*_exist` flags) are made here with the same
# MAGIC `dlt_utils` functions every ingest uses.
# MAGIC
# MAGIC **What a run does**, for one `provenance` (optionally only the DOIs under `doi_prefixes`, for a pilot): stages the
# MAGIC rows, then MERGEs them by (provenance, native_id): new DOIs insert, rows whose content changed update, and rows
# MAGIC of that provenance (and prefixes) the table no longer has are deleted. Unchanged rows are not touched, so a rerun
# MAGIC writes nothing. `updated_date` is the day this table last changed the row (never the agency's own date): the Union
# MAGIC pipeline sequences on it, so it must only move forward, also across a delete and a reload of the same DOI.
# MAGIC
# MAGIC **Guards:** the provenance must be in `DOI_RA_PROVENANCES` (`notebooks/utils/doi_ra_provenances.py`), so its
# MAGIC records are treated as registry records everywhere before any reaches `locations_parsed`; one row per DOI; every
# MAGIC `native_id` a DOI; a run that would delete more than `max_delete_share` of the rows in its scope stops.
# MAGIC
# MAGIC **Revert** an agency: `DELETE FROM openalex.ra.ra_works WHERE provenance = '<p>'` (the change feed carries the
# MAGIC deletes, and its works leave on the next nightly), then its `priority_table` row and its `DOI_RA_PROVENANCES` entry.

# COMMAND ----------

import re

import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType

from openalex.dlt.normalize import (authors_row_udf, normalize_doi_spark_col, normalize_license_udf, normalize_title_udf,
                                    walden_works_schema)
from openalex.dlt.transform import apply_final_merge_key_and_filter, apply_initial_processing, enrich_with_features_and_author_keys

# The ingests' Spark settings, so the shared dlt_utils functions behave as they do there (DLT runs ANSI off; with it on,
# authors[0] of a record with no authors fails the whole run).
spark.conf.set("spark.sql.ansi.enabled", "false")

dbutils.widgets.text("provenance", "", "agency provenance, e.g. medra")
dbutils.widgets.text("source_table", "", "the agency's parsed table")
dbutils.widgets.text("doi_prefixes", "", "optional: comma-separated DOI prefixes (a pilot loads and deletes only these)")
dbutils.widgets.text("target_table", "openalex.ra.ra_works", "target (a scratch table for tests)")
dbutils.widgets.dropdown("dry_run", "true", ["true", "false"], "true = stage and count, write nothing to the target")
dbutils.widgets.text("max_delete_share", "0.05", "stop if a run would delete more than this share of its scope")
dbutils.widgets.dropdown("require_listed", "true", ["true", "false"], "provenance must be in DOI_RA_PROVENANCES")

PROVENANCE = dbutils.widgets.get("provenance").strip().lower()
SOURCE = dbutils.widgets.get("source_table").strip()
PREFIXES = [p.strip().lower() for p in dbutils.widgets.get("doi_prefixes").split(",") if p.strip()]
TARGET = dbutils.widgets.get("target_table").strip()
DRY_RUN = dbutils.widgets.get("dry_run") == "true"
MAX_DELETE_SHARE = float(dbutils.widgets.get("max_delete_share"))
REQUIRE_LISTED = dbutils.widgets.get("require_listed") == "true"
STAGE = f"{TARGET}_stage_{PROVENANCE}"

TABLE_NAME = r"[a-z0-9_]+\.[a-z0-9_]+\.[a-z0-9_]+"
assert re.fullmatch(r"[a-z][a-z0-9_]{1,30}", PROVENANCE), f"bad provenance {PROVENANCE!r}"
assert PROVENANCE not in ("crossref", "datacite"), "Crossref and DataCite have their own ingests"
assert re.fullmatch(TABLE_NAME, SOURCE.lower()), f"bad source_table {SOURCE!r}"
assert re.fullmatch(TABLE_NAME, TARGET.lower()), f"bad target_table {TARGET!r}"
assert all(re.fullmatch(r"10\.[0-9]{4,9}", p) for p in PREFIXES), f"bad doi_prefixes {PREFIXES}"
assert 0.0 <= MAX_DELETE_SHARE <= 1.0, f"max_delete_share must be in [0, 1], not {MAX_DELETE_SHARE}"
assert REQUIRE_LISTED or TARGET.lower() != "openalex.ra.ra_works", "require_listed=false is for scratch targets only"
LISTED = ("crossref", "datacite", "medra", "kisti", "op", "airiti")  # DOI_RA: doi_ra_provenances.py --write keeps this equal to DOI_RA_PROVENANCES
assert not REQUIRE_LISTED or PROVENANCE in LISTED, (
    f"{PROVENANCE} is not in DOI_RA_PROVENANCES {LISTED}: add it there first (notebooks/utils/doi_ra_provenances.py --write)")

print(f"provenance={PROVENANCE} source={SOURCE} prefixes={PREFIXES or 'all'} target={TARGET} dry_run={DRY_RUN}")

# COMMAND ----------

# The target: a locations_parsed row, columns taken from locations_parsed itself (the Union selects them by name;
# key_provenance is the Union's), plus date_precision (read by CreateWorkDatePrecision) and content_hash.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {TARGET.rsplit('.', 1)[0]}")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET}
CLUSTER BY (provenance, native_id)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', 'delta.enableDeletionVectors' = 'true')
COMMENT 'oxjob #2955 M5: registry records of the DOI registration agencies beyond Crossref and DataCite (mEDRA, KISTI, EU Publications Office ...), one row per (provenance, DOI), shaped like a locations_parsed row. Loaded by notebooks/ingest/RegistrationAgencyWorks; read by the Union pipeline (source ra) and CreateWorkDatePrecision. date_precision: day, month or year, how much of published_date the record states. content_hash: of every column but updated_date and ingested_at; a load updates a row only when it changes.'
AS SELECT * EXCEPT (key_provenance), CAST(NULL AS STRING) AS date_precision, CAST(NULL AS BIGINT) AS content_hash
FROM openalex.works.locations_parsed WHERE 1 = 0
""")
TARGET_COLUMNS = [f.name for f in spark.table(TARGET).schema.fields]

# COMMAND ----------

# MAGIC %md ### Stage: the agency's rows, with the derived columns every ingest makes

# COMMAND ----------

src = spark.table(SOURCE)
src_cols = set(src.columns)
assert "native_id" in src_cols, f"{SOURCE} has no native_id"
if "license" not in src_cols and "raw_license" in src_cols:
    src = src.withColumn("license", normalize_license_udf(F.col("raw_license")))
src = src.withColumn("native_id_namespace", F.lit("doi"))
# The bare DOI (the ingests' own normalizer), before the prefix filter reads it; a native_id with no DOI in it stays as
# it was and fails the stage check below.
src = src.withColumn("native_id", F.coalesce(F.nullif(normalize_doi_spark_col(F.col("native_id")), F.lit("")),
                                             F.col("native_id")))
if PREFIXES:
    src = src.filter(F.split(F.col("native_id"), "/").getItem(0).isin(PREFIXES))

# walden_works_schema with the column names locations_parsed uses (raw_type), plus date_precision.
input_schema = StructType(
    [StructField("raw_type", f.dataType, True) if f.name == "raw_native_type" else f for f in walden_works_schema.fields]
    + [StructField("date_precision", StringType(), True)])
df = apply_initial_processing(src, PROVENANCE, input_schema)  # provenance, schema alignment, DOI normalization
# The record's own DOI first in ids: merge_key.doi is the first doi-namespace id (create_merge_column), so a related
# DOI an agency lists in ids must never come before it.
df = df.withColumn("ids", F.expr("concat(array(named_struct('id', native_id, 'namespace', 'doi', 'relationship', 'self')), "
                                 "coalesce(filter(ids, x -> NOT (lower(x.namespace) = 'doi' AND x.id = native_id)), array()))"))
df = df.withColumn("normalized_title", normalize_title_udf(F.col("title")))
df = enrich_with_features_and_author_keys(df, authors_udf=authors_row_udf)  # author keys, abstract, *_exist, best_doi
df = apply_final_merge_key_and_filter(df)  # merge_key (from the original title), then the display title is cleaned
df = df.withColumn("date_precision",
                   F.when(F.lower(F.col("date_precision")).isin("day", "month", "year"), F.lower(F.col("date_precision"))))
df = df.withColumn("endpoint_id", F.lit(None).cast("string"))

HASHED = [c for c in TARGET_COLUMNS if c not in ("updated_date", "ingested_at", "content_hash")]
# Hash a named serialization that keeps NULL fields: xxhash64 over the columns themselves skips NULLs, so a value that
# moves from one nullable column to another (issue '1' to volume '1') would hash the same and never update.
df = df.withColumn("content_hash", F.xxhash64(F.to_json(F.struct(*[F.col(f"`{c}`") for c in HASHED]),
                                                       {"ignoreNullFields": "false"})))
df.select(*TARGET_COLUMNS).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(STAGE)

# COMMAND ----------

# MAGIC %md ### Checks on the stage

# COMMAND ----------

n_source = src.count()
chk = spark.sql(f"""
SELECT count(*) AS n, count(DISTINCT native_id) AS n_doi,
       count_if(NOT (native_id_namespace <=> 'doi') OR NOT native_id RLIKE '^10[.][0-9]{{4,9}}/.+') AS not_doi,
       count_if(title IS NULL OR length(trim(title)) = 0) AS untitled,
       count_if(published_date IS NULL) AS undated,
       count_if(date_precision IS NOT NULL) AS with_precision,
       count_if(NOT (merge_key.doi <=> native_id)) AS doi_key_not_own
FROM {STAGE}""").first().asDict()
print(f"source rows in scope: {n_source:,}; staged: {chk}")
assert chk["n"] == chk["n_doi"], f"{SOURCE}: a DOI is listed twice ({chk['n'] - chk['n_doi']:,} extra rows)"
assert chk["not_doi"] == 0, f"{SOURCE}: {chk['not_doi']:,} rows whose native_id is not a DOI"
assert chk["doi_key_not_own"] == 0, f"{SOURCE}: {chk['doi_key_not_own']:,} rows whose merge key DOI is not their own"
assert chk["n"] == n_source, f"{n_source - chk['n']:,} source rows were dropped while staging (no merge key?)"

# COMMAND ----------

# MAGIC %md ### What the MERGE would do, and the delete guard

# COMMAND ----------

scope = f"t.provenance = '{PROVENANCE}'"
if PREFIXES:
    scope += " AND split(t.native_id, '/')[0] IN (" + ", ".join(f"'{p}'" for p in PREFIXES) + ")"
# Every stage row is inside the scope, so one join of the stage with the target's scope gives all four counts.
plan = spark.sql(f"""
SELECT count_if(t.native_id IS NOT NULL) AS in_scope,
       count_if(t.native_id IS NULL) AS to_insert,
       count_if(s.native_id IS NOT NULL AND t.native_id IS NOT NULL AND NOT (t.content_hash <=> s.content_hash)) AS to_update,
       count_if(s.native_id IS NULL) AS to_delete
FROM {STAGE} s
FULL JOIN (SELECT * FROM {TARGET} t WHERE {scope}) t ON t.provenance = s.provenance AND t.native_id = s.native_id
""").first().asDict()
print(plan)
if plan["to_delete"] > MAX_DELETE_SHARE * plan["in_scope"]:
    raise Exception(f"would delete {plan['to_delete']:,} of {plan['in_scope']:,} {PROVENANCE} rows (over "
                    f"{MAX_DELETE_SHARE:.0%}); check {SOURCE}, or rerun with a higher max_delete_share")

# COMMAND ----------

# MAGIC %md ### MERGE

# COMMAND ----------

if DRY_RUN:
    dbutils.notebook.exit(f"dry run: {plan}")

set_cols = [c for c in TARGET_COLUMNS if c not in ("provenance", "native_id", "updated_date")]
update_set = ",\n    ".join([f"t.`{c}` = s.`{c}`" for c in set_cols]
                           + ["t.updated_date = greatest(current_date(), t.updated_date)"])
insert_vals = ", ".join("current_date()" if c == "updated_date" else f"s.`{c}`" for c in TARGET_COLUMNS)
# shortcut: WHEN NOT MATCHED BY SOURCE reads the whole target (every agency's rows); fine at a few million rows. Past
# that, flag the scope's deletes in the stage and match ON t.provenance = '<p>' so other agencies' files are skipped.
merged = spark.sql(f"""
MERGE INTO {TARGET} t
USING {STAGE} s
ON t.provenance = s.provenance AND t.native_id = s.native_id
WHEN MATCHED AND NOT (t.content_hash <=> s.content_hash) THEN UPDATE SET
    {update_set}
WHEN NOT MATCHED THEN INSERT ({", ".join(f"`{c}`" for c in TARGET_COLUMNS)}) VALUES ({insert_vals})
WHEN NOT MATCHED BY SOURCE AND {scope} THEN DELETE
""").first().asDict()
print(merged)

# COMMAND ----------

display(spark.sql(f"""
SELECT provenance, count(*) AS n, count_if(published_date IS NOT NULL) AS dated, count_if(date_precision IS NOT NULL) AS with_precision,
       count_if(authors_exist) AS with_authors, count_if(abstract IS NOT NULL) AS with_abstract, max(updated_date) AS last_changed
FROM {TARGET} WHERE provenance = '{PROVENANCE}' GROUP BY provenance"""))
