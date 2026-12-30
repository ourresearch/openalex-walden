# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.56-py3-none-any.whl

# COMMAND ----------

# oxjob #2651: OSTI.GOV (the US Department of Energy's report archive) read from OSTI itself. OSTI's Crossref deposits (DOI
# prefix 10.2172) list its research organisations and sponsors ('USDOE') as authors, and our copy of OSTI's OAI-PMH feed
# (endpoint rxvVMHMKBKeG3hsnTZpz, frozen since March 2025) packs each byline into one 'author' string and dates every record
# by its harvest. OSTI's own records keep people (with affiliations and ORCIDs), research orgs and sponsors apart.
#
# Writes openalex.repo.osti_parsed (irdb_parsed's columns plus OSTI's own os_* columns, change feed on), which Repo.py streams
# into repo_works through its own CDC flow (repo_works_osti). Native id 'oai:osti.gov:<osti_id>', the OAI copy's own key, so
# each row REPLACES that copy in place (same native_id, same work id: nothing is retired). updated_date is the export's
# date, not OSTI's entry_date: on 903,781 of 1,521,355 records entry_date is older than the OAI copy's datestamp, and the
# CDC sequence's first term is updated_date, so entry_date would leave the stale copy in place.
#
# What changes on a replaced copy: the byline (OSTI's people; for a record that lists no person, its research org(s) as
# name-only authors, typed organization downstream; sponsors never), published_date (OSTI's publication date; the OAI copy
# carried its datestamp) and the abstract (OSTI's description; the OAI abstract is kept where OSTI has none or a stand-in, 164 records).
# Every other column (ids, urls, version, licence, is_oa, type, language, venue) is the OAI copy's, so locations, types and
# merges don't move. A record with no OAI copy enters only when its DOI is 10.2172 (OSTI's own report: it binds to the
# Crossref work by DOI); everything else in the export waits for its own decision (CLAUDE.md 'New coverage sources').
# Whose byline a work serves is decided downstream: OSTI's own Crossref deposits (10.2172) still outrank this record, except on
# works CreateWorksBaseBylines lists in openalex.works.osti_byline_first (OSTI's list names every person the deposit names;
# Nick, 16 Dec 2026).
#
# Input: one staging row per OSTI record (oxjob 2651 work/osti_rows.py, from OSTI's bulk JSONL export), as Parquet at
# `rows_path`. The export was given to OpenAlex on the condition it stays inside the team: rows live only in team storage.
# Upserts the rows given; it never deletes.
# Revert: DELETE FROM openalex.repo.osti_parsed; the Repo pipeline carries the deletes into repo_works (CDC), which removes
# the OSTI locations; re-run RepoReparse for endpoint rxvVMHMKBKeG3hsnTZpz to bring the OAI copies back.

import pyspark.sql.functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

from openalex.dlt.normalize import normalize_title_udf

dbutils.widgets.text("rows_path", "")
dbutils.widgets.text("release_date", "")  # the export's date (required); becomes updated_date (the CDC sequence's first term)
dbutils.widgets.text("target", "openalex.repo.osti_parsed")  # a rehearsal writes a copy (e.g. openalex.oxlane.*)
dbutils.widgets.text("repo_works", "openalex.repo.repo_works")  # where the OAI copies are read
ROWS_PATH = dbutils.widgets.get("rows_path")
RELEASE_DATE = dbutils.widgets.get("release_date")
TARGET = dbutils.widgets.get("target")
REPO_WORKS = dbutils.widgets.get("repo_works")
assert ROWS_PATH, "rows_path is required"
assert RELEASE_DATE, "release_date is required (the export's date, YYYY-MM-DD)"
ENDPOINT_ID = "rxvVMHMKBKeG3hsnTZpz"  # OSTI's OAI endpoint: the location's source stays the OSTI.GOV repository

# COMMAND ----------

AFF = ArrayType(StructType([StructField("name", StringType()), StructField("department", StringType()),
                            StructField("ror_id", StringType())]))
AUTHOR = StructType([
    StructField("given", StringType()), StructField("family", StringType()), StructField("name", StringType()),
    StructField("orcid", StringType()), StructField("affiliations", AFF), StructField("is_corresponding", StringType()),
])
ID = StructType([StructField("id", StringType()), StructField("namespace", StringType()), StructField("relationship", StringType())])

rows = spark.read.parquet(ROWS_PATH).filter("osti_id IS NOT NULL").dropDuplicates(["native_id"])

# the OAI copies, with the columns a replaced row keeps
oai = (spark.table(REPO_WORKS)
       .filter(F.col("native_id").startswith("oai:osti.gov:"))
       .select("native_id",
               *[F.col(c).alias(f"o_{c}") for c in (
                   "native_id_namespace", "title", "ids", "raw_native_type", "type", "version", "license", "language",
                   "published_date", "created_date", "issue", "volume", "first_page", "last_page", "is_retracted",
                   "abstract", "source_name", "publisher", "funders", "references", "urls", "mesh", "is_oa",
                   "endpoint_id")]))

j = rows.join(oai, "native_id", "left")
has_oai = F.col("o_native_id_namespace").isNotNull()
is_2172 = F.coalesce(F.col("doi").startswith("10.2172/"), F.lit(False))
j = j.filter(has_oai | is_2172)

authors = F.transform(F.col("authors"), lambda a: F.struct(
    a["given"].alias("given"), a["family"].alias("family"), a["name"].alias("name"), a["orcid"].alias("orcid"),
    F.transform(a["affiliations"], lambda s: F.struct(s.alias("name"), F.lit(None).cast("string").alias("department"),
                                                       F.lit(None).cast("string").alias("ror_id"))).alias("affiliations"),
    F.lit(None).cast("string").alias("is_corresponding"))).cast(ArrayType(AUTHOR))

# a 10.2172 record with no OAI copy: the location the OAI feed would have given (OSTI's landing page, its full text when
# OSTI holds one, the DOI), open when OSTI holds the text, as the OAI copies are
new_urls = F.filter(F.array(
    F.struct(F.coalesce(F.col("citation_url"), F.concat(F.lit("https://www.osti.gov/biblio/"), F.col("osti_id"))).alias("url"),
             F.lit("html").alias("content_type")),
    F.struct(F.col("fulltext_url").alias("url"), F.lit("pdf").alias("content_type")),
    F.struct(F.concat(F.lit("https://doi.org/"), F.col("doi")).alias("url"), F.lit("html").alias("content_type"))),
    lambda u: u["url"].isNotNull())
new_ids = F.array(
    F.struct(F.col("doi").alias("id"), F.lit("doi").alias("namespace"), F.lit(None).cast("string").alias("relationship")),
    F.struct(F.col("native_id").alias("id"), F.lit("pmh").alias("namespace"), F.lit("self").alias("relationship")))

# oxjob #2651 (21 Dec 2026): OSTI writes a stand-in where a report has no abstract ("Abstract not provided." 60,885 records of
# the 30 Nov export, "Not available" 56,697, "No abstract prepared." 6,208, "None", "N/A", "."; 138,245 in all). Stored as
# the abstract, it kept a PDF's or landing page's abstract from filling the work, and walden then dropped it as junk: 8
# OSTI-only works lost the abstract they had before night 2026-12-17. A stand-in is no abstract, so it falls through to the
# OAI copy's and then to the work's other sources. Revert: back to F.coalesce("description", "o_abstract").
ABSTRACT_STAND_IN = r"^(abstract not (provided|available)|no abstract( (prepared|provided|available))?|not (available|applicable|provided)|none|n/?a|[^\p{L}\p{N}]*)$"


def real_abstract(col):
    key = F.regexp_replace(F.lower(F.trim(F.col(col))), r"[.\s]+$", "")
    return F.when(key.rlike(ABSTRACT_STAND_IN), F.lit(None).cast("string")).otherwise(F.col(col))


pub_date = F.to_date("publication_date")
parsed = j.select(
    F.col("native_id"),
    F.coalesce("o_native_id_namespace", F.lit("pmh")).alias("native_id_namespace"),
    F.coalesce("o_title", "title").alias("title"),
    normalize_title_udf(F.coalesce("o_title", "title")).alias("normalized_title"),
    authors.alias("authors"),
    F.when(has_oai, F.col("o_ids")).otherwise(new_ids).cast(ArrayType(ID)).alias("ids"),
    F.col("o_raw_native_type").alias("raw_native_type"),
    F.col("o_type").alias("type"),
    F.when(has_oai, F.col("o_version")).otherwise(F.lit("submittedVersion")).alias("version"),
    F.col("o_license").alias("license"),
    F.col("o_language").alias("language"),
    F.when(pub_date.between(F.lit("1500-01-01"), F.lit(RELEASE_DATE)), pub_date)
     .otherwise(F.col("o_published_date")).alias("published_date"),
    F.col("o_created_date").alias("created_date"),
    F.lit(RELEASE_DATE).cast("date").alias("updated_date"),
    F.col("o_issue").alias("issue"), F.col("o_volume").alias("volume"),
    F.col("o_first_page").alias("first_page"), F.col("o_last_page").alias("last_page"),
    F.col("o_is_retracted").alias("is_retracted"),
    F.coalesce(real_abstract("description"), real_abstract("o_abstract")).alias("abstract"),
    F.col("o_source_name").alias("source_name"),
    F.col("o_publisher").alias("publisher"),
    F.col("o_funders").alias("funders"),
    F.col("o_references").alias("references"),
    F.when(has_oai, F.col("o_urls")).otherwise(new_urls).alias("urls"),
    F.col("o_mesh").alias("mesh"),
    F.when(has_oai, F.col("o_is_oa")).otherwise(F.col("fulltext_url").isNotNull()).alias("is_oa"),
    F.coalesce("o_endpoint_id", F.lit(ENDPOINT_ID)).alias("endpoint_id"),
    F.current_timestamp().alias("ingested_at"),
    # OSTI's own facts, beyond irdb_parsed's columns (Repo.py's schema drops them): what the organisation typing
    # (byline_kind, research_orgs) and the funding handoff (sponsors, contract numbers; PLAN 'Funder data goes to Rohan') read
    F.col("osti_id").alias("os_osti_id"),
    F.col("doi").alias("os_doi"),
    F.col("byline_kind").alias("os_byline_kind"),
    F.col("research_orgs").alias("os_research_orgs"),
    F.col("sponsor_orgs").alias("os_sponsor_orgs"),
    F.col("doe_contract_number").alias("os_doe_contract_number"),
    F.col("contract_number").alias("os_contract_number"),
    F.col("product_type").alias("os_product_type"),
    F.col("report_number").alias("os_report_number"),
    F.col("entry_date").alias("os_entry_date"),
)
parsed.createOrReplaceTempView("osti_new")
display(spark.sql("SELECT os_byline_kind, native_id_namespace IS NOT NULL AS ok, count(*) n FROM osti_new GROUP BY 1, 2"))

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET}
COMMENT 'oxjob #2651: OSTI.GOV records from OSTI itself (bulk export, then the API), replacing the frozen OAI copies in place (native_id oai:osti.gov:<id>). Written by notebooks/ingest/OSTI.py; streamed into repo_works by Repo.py (repo_works_osti). OSTI asked that the export stay inside the OpenAlex team.'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
AS SELECT * FROM osti_new WHERE FALSE
""")

CONTENT = [c for c in spark.table("osti_new").columns if c not in ("updated_date", "ingested_at")]
_t = ", ".join(f"t.`{c}`" for c in CONTENT)
_s = ", ".join(f"s.`{c}`" for c in CONTENT)
spark.sql(f"""
MERGE INTO {TARGET} t
USING osti_new s ON t.native_id = s.native_id
WHEN MATCHED AND s.updated_date >= t.updated_date
  -- every content column (all but the two timestamps), so a correction to any of them is taken; an unchanged row is left as
  -- it is, so a re-run streams nothing
  AND to_json(struct({_t})) <> to_json(struct({_s}))
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
print(spark.sql(f"SELECT count(*) AS n FROM {TARGET}").first().n, "rows in", TARGET)
