# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.55-py3-none-any.whl

# COMMAND ----------

# oxjob #2938: zbMATH Open's bibliographic records for the mathematics OpenAlex lacks (~1M documents zbMATH indexes that no
# OpenAlex work holds: older journal articles, proceedings papers and books). Writes openalex.repo.zbmath_parsed
# (irdb_parsed's columns plus zbMATH's serial facts, change feed on), which Repo.py streams into repo_works through its own
# CDC flow (repo_works_zbmath). A record joins the work that already holds its DOI or arXiv id, or the work the location
# matcher finds, or mints a new one. Its location's source is the repository 'zbMATH Open' (endpoint zbmath_open in the
# registry); its landing page is the zbMATH record, https://zbmath.org/<document id>.
#
# Licence: zbMATH Open's API terms put the dataset under CC-BY-SA 4.0 and call its bibliographic metadata non-copyrighted;
# we take only those facts (title, names, year, type, language, DOI / arXiv id / ISBN, serial, volume, issue, pages), never
# what zbMATH writes itself (reviews, MSC classes, keywords, author codes). The location (source + landing page) is the credit.
#
# Input: one staging row per zbMATH document (oxjob 2938 work/shape_rows.py, from zbMATH Open's REST API), as Parquet at
# `rows_path`. `mode`: 'merge' upserts the rows given (a pilot, a wave); 'full' also deletes documents the rows no longer
# hold (refused when they hold under 90% of the rows loaded).
# Revert: DELETE FROM openalex.repo.zbmath_parsed; the Repo pipeline carries the deletes into repo_works (CDC), and the next
# End 2 End drops the locations (works minted for them go with them).

import pyspark.sql.functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

from openalex.dlt.normalize import normalize_title_udf

dbutils.widgets.text("rows_path", "")
dbutils.widgets.dropdown("mode", "merge", ["merge", "full"])
dbutils.widgets.text("release_date", "2026-12-05")  # the harvest's date; becomes updated_date (the CDC sequence's first term)
dbutils.widgets.text("target", "openalex.repo.zbmath_parsed")  # a rehearsal can write a copy (e.g. openalex.oxlane.*)
ROWS_PATH = dbutils.widgets.get("rows_path")
MODE = dbutils.widgets.get("mode")
RELEASE_DATE = dbutils.widgets.get("release_date")
TARGET = dbutils.widgets.get("target")
assert ROWS_PATH, "rows_path is required"
ENDPOINT_ID = "zbmath_open"

# COMMAND ----------

AUTHOR = StructType([
    StructField("given", StringType()), StructField("family", StringType()), StructField("name", StringType()),
    StructField("orcid", StringType()),
    StructField("affiliations", ArrayType(StructType([
        StructField("name", StringType()), StructField("department", StringType()), StructField("ror_id", StringType())]))),
    StructField("is_corresponding", StringType()),
])
ID = StructType([StructField("id", StringType()), StructField("namespace", StringType()), StructField("relationship", StringType())])


def id_list(col, namespace, prefix=""):
    return F.transform(F.coalesce(F.col(col), F.array().cast("array<string>")), lambda i: F.struct(
        F.concat(F.lit(prefix), i).alias("id"), F.lit(namespace).alias("namespace"),
        F.lit(None).cast("string").alias("relationship")))


rows = spark.read.parquet(ROWS_PATH).filter("zbmath_id IS NOT NULL AND title IS NOT NULL AND raw_native_type IS NOT NULL")
parsed = (
    rows
    .select(
        F.concat(F.lit("zbmath:"), F.col("zbmath_id").cast("string")).alias("native_id"),
        F.lit("zbmath").alias("native_id_namespace"),
        F.col("title"),
        normalize_title_udf(F.col("title")).alias("normalized_title"),
        # zbMATH writes 'Family, Given'; shape_rows.py split it (name = 'Given Family')
        F.transform(F.coalesce(F.col("authors"), F.array()), lambda a: F.struct(
            a["given"].alias("given"), a["family"].alias("family"), a["name"].alias("name"),
            F.lit(None).cast("string").alias("orcid"), F.array().cast(AUTHOR["affiliations"].dataType).alias("affiliations"),
            F.lit(None).cast("string").alias("is_corresponding"))).cast(ArrayType(AUTHOR)).alias("authors"),
        # the zbMATH document id is the record's own id; its DOI(s) and arXiv id bind it to the work that holds them
        # (match_locations_by_identifier; the first DOI is the merge key's). arXiv ids in the 'arXiv:<id>' form arXiv's own
        # records carry.
        F.concat(
            F.array(F.struct(F.col("zbmath_id").cast("string").alias("id"), F.lit("zbmath").alias("namespace"),
                             F.lit("self").alias("relationship"))),
            F.when(F.col("zbl").isNotNull(), F.array(F.struct(F.col("zbl").alias("id"), F.lit("zbl").alias("namespace"),
                                                             F.lit(None).cast("string").alias("relationship"))))
             .otherwise(F.array().cast(ArrayType(ID))),
            id_list("dois", "doi"),
            id_list("arxiv_ids", "arxiv", "arXiv:"),
            id_list("isbns", "isbn"),
        ).cast(ArrayType(ID)).alias("ids"),
        F.col("raw_native_type"),  # 'article', 'book part' or 'book': CreateLocationsWithTypes' repo dictionary types them
        F.lit(None).cast("string").alias("type"),
        F.lit(None).cast("string").alias("version"),  # a bibliographic record holds no copy of the text
        F.lit(None).cast("string").alias("license"),
        F.col("language"),  # ISO 639-1 (shape_rows.py); the paper's language, even where the title is a translation
        F.when(F.col("year").between(1500, 2030), F.make_date(F.col("year"), F.lit(1), F.lit(1))).alias("published_date"),
        F.lit(None).cast("date").alias("created_date"),
        F.lit(RELEASE_DATE).cast("date").alias("updated_date"),
        F.col("issue"), F.col("volume"), F.col("first_page"), F.col("last_page"),
        F.lit(False).alias("is_retracted"),
        F.lit(None).cast("string").alias("abstract"),  # zbMATH's reviews are its own content (CC-BY-SA): never taken
        # the serial zbMATH names (journal or book series): the record's raw venue. The location's source stays zbMATH Open
        # (endpoint_to_source); the matcher reads this name as the venue.
        F.col("serial_title").alias("source_name"),
        F.col("publisher"),
        F.array().cast("array<struct<doi:string,ror:string,name:string,awards:array<string>>>").alias("funders"),
        F.array().cast("array<struct<doi:string,pmid:string,arxiv:string,title:string,authors:string,year:string,raw:string>>").alias("references"),
        F.array(F.struct(F.col("landing_page_url").alias("url"), F.lit("html").alias("content_type"))).alias("urls"),
        F.lit(None).cast("string").alias("mesh"),
        F.lit(False).alias("is_oa"),  # a bibliographic record and review page is never an open copy of the paper
        F.lit(ENDPOINT_ID).alias("endpoint_id"),
        F.current_timestamp().alias("ingested_at"),
        # zbMATH's serial facts, beyond irdb_parsed's columns (Repo.py's schema drops them): the journal's ISSNs and the title
        # zbMATH translated, kept for a later journal location (#2755) and for checks
        F.col("issns").alias("zb_issns"),
        F.col("title_english").alias("zb_title_english"),
        F.col("source_string").alias("zb_source"),
        F.col("document_type").alias("zb_document_type"),
    )
    .dropDuplicates(["native_id"])
)
parsed.createOrReplaceTempView("zbmath_new")
n_new = spark.table("zbmath_new").count()
print(f"{n_new:,} rows from {ROWS_PATH}")

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET}
COMMENT 'oxjob #2938: zbMATH Open bibliographic records (facts only; zbMATH API terms CC-BY-SA 4.0, bibliographic metadata non-copyrighted) for documents OpenAlex lacked. Written by notebooks/ingest/ZbmathOpen.py; streamed into repo_works by Repo.py (repo_works_zbmath).'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
AS SELECT * FROM zbmath_new WHERE FALSE
""")
if MODE == "full":
    have = spark.table(TARGET).count()
    assert n_new >= 0.9 * have, f"full load refused: {n_new:,} rows given for {have:,} loaded (partial harvest?)"
spark.sql(f"""
MERGE INTO {TARGET} t
USING zbmath_new s ON t.native_id = s.native_id
WHEN MATCHED AND s.updated_date >= t.updated_date
  AND xxhash64(t.title, t.published_date, t.language, t.raw_native_type, t.source_name, t.volume, t.issue, t.first_page,
               to_json(t.authors), to_json(t.ids))
   <> xxhash64(s.title, s.published_date, s.language, s.raw_native_type, s.source_name, s.volume, s.issue, s.first_page,
               to_json(s.authors), to_json(s.ids))
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""" + ("WHEN NOT MATCHED BY SOURCE THEN DELETE" if MODE == "full" else ""))
print(spark.sql(f"SELECT count(*) AS n FROM {TARGET}").first().n, "rows in", TARGET)
display(spark.sql(f"""SELECT raw_native_type, count(*) n, count_if(exists(ids, x -> x.namespace = 'doi')) with_doi,
  count_if(size(authors) = 0) no_authors, count(source_name) with_serial, min(published_date) first, max(published_date) last
  FROM {TARGET} GROUP BY 1 ORDER BY 2 DESC"""))
