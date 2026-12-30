# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.56-py3-none-any.whl

# COMMAND ----------

# oxjob #2571 (Casey's go 21 Dec 2026): ERIC's own records (US Department of Education, Institute of Education Sciences;
# public domain; https://eric.ed.gov) for the MAG-only works whose MAG record is an ERIC page or ERIC PDF
# (eric.ed.gov/?id=EJ314588, files.eric.ed.gov/fulltext/ED123456.pdf). Writes openalex.repo.eric_parsed (irdb_parsed's
# columns, change feed on), which Repo.py streams into repo_works through its own CDC flow (repo_works_eric), and
# openalex.works.eric_id_mag (ERIC id -> the MAG record whose URLs carry it), which Map_Work_Ids' eric tier reads: a record
# binds only to the one work holding that MAG record and never mints a work of its own. Its location's source is the
# repository 'ERIC' (endpoint 'eric' in the registry); on these works MAG's record ranks last (cinii_books_mag_last).
#
# Input: one row per ERIC id at `rows_path` (Parquet; oxjob 2571 work/eric/shape_rows.py, from ERIC's keyless API,
# api.ies.ed.gov/eric, read 21 Dec 2026): only ids that sit on exactly one MAG-only work, so this lane changes no other work.
# `mode`: 'merge' upserts the rows given (a pilot slice), 'full' also deletes ids the new rows no longer have.
# Revert: DELETE FROM openalex.repo.eric_parsed (the CDC flow deletes the records from repo_works and the next End 2 End
# drops the locations), then revert the walden commit and delete the registry endpoint 'eric', then its source.

import pyspark.sql.functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

from openalex.dlt.normalize import normalize_title_udf

dbutils.widgets.text("rows_path", "")
dbutils.widgets.dropdown("mode", "merge", ["merge", "full"])
dbutils.widgets.text("release_date", "2026-12-21")  # the day the records were read from ERIC; becomes updated_date
# the two output tables, as widgets so a rehearsal can write copies (e.g. openalex.oxlane.*)
dbutils.widgets.text("target", "openalex.repo.eric_parsed")
dbutils.widgets.text("eric_mag_table", "openalex.works.eric_id_mag")
ROWS_PATH = dbutils.widgets.get("rows_path")
MODE = dbutils.widgets.get("mode")
RELEASE_DATE = dbutils.widgets.get("release_date")
TARGET = dbutils.widgets.get("target")
ERIC_MAG = dbutils.widgets.get("eric_mag_table")
assert ROWS_PATH, "rows_path is required"
ENDPOINT_ID = "eric"

# COMMAND ----------

AUTHOR = StructType([
    StructField("given", StringType()), StructField("family", StringType()), StructField("name", StringType()),
    StructField("orcid", StringType()),
    StructField("affiliations", ArrayType(StructType([
        StructField("name", StringType()), StructField("department", StringType()), StructField("ror_id", StringType())]))),
    StructField("is_corresponding", StringType()),
])
ID = StructType([StructField("id", StringType()), StructField("namespace", StringType()), StructField("relationship", StringType())])

rows = spark.read.parquet(ROWS_PATH)
parsed = (
    rows
    .withColumn("eric_id", F.upper(F.col("eric_id")))
    .select(
        F.concat(F.lit("eric:"), F.col("eric_id")).alias("native_id"),
        F.lit("eric").alias("native_id_namespace"),
        F.col("title"),
        normalize_title_udf(F.col("title")).alias("normalized_title"),
        # ERIC prints 'Family, Given' (shape_rows.py split it; 'And Others' and the Ed./Comp. marks dropped); no affiliations
        F.transform(F.coalesce(F.col("authors"), F.array()), lambda a: F.struct(
            a["given"].alias("given"), a["family"].alias("family"), a["name"].alias("name"),
            F.lit(None).cast("string").alias("orcid"), F.array().cast(AUTHOR["affiliations"].dataType).alias("affiliations"),
            F.lit(None).cast("string").alias("is_corresponding"))).cast(ArrayType(AUTHOR)).alias("authors"),
        F.concat(
            F.array(F.struct(F.col("eric_id").alias("id"), F.lit("eric").alias("namespace"), F.lit("self").alias("relationship"))),
            F.transform(F.coalesce(F.col("issns"), F.array().cast("array<string>")),
                        lambda i: F.struct(i.alias("id"), F.lit("issn").alias("namespace"), F.lit(None).cast("string").alias("relationship"))),
            F.transform(F.coalesce(F.col("isbns"), F.array().cast("array<string>")),
                        lambda i: F.struct(i.alias("id"), F.lit("isbn").alias("namespace"), F.lit(None).cast("string").alias("relationship"))),
        ).cast(ArrayType(ID)).alias("ids"),
        # 'journal article', 'report', 'doctoral thesis', 'book' or COAR c_5794 (meeting paper): rows CreateLocationsWithTypes'
        # repo dictionary already maps (article, report, dissertation, book, conference-paper)
        F.col("raw_native_type"),
        F.lit(None).cast("string").alias("type"),
        F.lit(None).cast("string").alias("version"),
        F.lit(None).cast("string").alias("license"),
        F.col("language"),
        F.to_date(F.col("published_date")).alias("published_date"),
        F.lit(None).cast("date").alias("created_date"),
        F.lit(RELEASE_DATE).cast("date").alias("updated_date"),
        F.col("issue"), F.col("volume"), F.col("first_page"), F.col("last_page"),
        F.lit(False).alias("is_retracted"),
        F.col("abstract"),
        F.col("source_name"),  # the journal ERIC names (EJ records); the location's source stays the endpoint's, ERIC
        # no publisher: ERIC indexes other publishers' work, and a book's publisher string would send it to the ebook-platform
        # source tier (#1528) instead of the endpoint's ERIC source
        F.lit(None).cast("string").alias("publisher"),
        F.array().cast("array<struct<doi:string,ror:string,name:string,awards:array<string>>>").alias("funders"),
        F.array().cast("array<struct<doi:string,pmid:string,arxiv:string,title:string,authors:string,year:string,raw:string>>").alias("references"),
        F.when(F.col("pdf_url").isNotNull(), F.array(
            F.struct(F.col("landing_page_url").alias("url"), F.lit("html").alias("content_type")),
            F.struct(F.col("pdf_url").alias("url"), F.lit("pdf").alias("content_type"))))
         .otherwise(F.array(F.struct(F.col("landing_page_url").alias("url"), F.lit("html").alias("content_type"))))
         .alias("urls"),
        F.lit(None).cast("string").alias("mesh"),
        F.col("is_oa"),  # true only where ERIC serves the full text (e_fulltextauth = 1)
        F.lit(ENDPOINT_ID).alias("endpoint_id"),
        F.current_timestamp().alias("ingested_at"),
    )
    .dropDuplicates(["native_id"])
)
parsed.createOrReplaceTempView("eric_new")
print(f"{parsed.count():,} rows from {ROWS_PATH}")

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET}
COMMENT 'oxjob #2571: ERIC records (US Department of Education, IES; public domain) for MAG-only works whose MAG record is an ERIC page. Written by notebooks/ingest/Eric.py; streamed into repo_works by Repo.py (repo_works_eric).'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
AS SELECT * FROM eric_new WHERE FALSE
""")
spark.sql(f"""
MERGE INTO {TARGET} t
USING eric_new s ON t.native_id = s.native_id
WHEN MATCHED AND (t.updated_date < s.updated_date OR xxhash64(t.title, t.abstract, t.published_date, t.language, t.raw_native_type,
                  t.source_name, to_json(t.authors), to_json(t.ids), to_json(t.urls)) <> xxhash64(s.title, s.abstract,
                  s.published_date, s.language, s.raw_native_type, s.source_name, to_json(s.authors), to_json(s.ids),
                  to_json(s.urls)))
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""" + ("WHEN NOT MATCHED BY SOURCE THEN DELETE" if MODE == "full" else ""))
print(spark.sql(f"SELECT count(*) AS n FROM {TARGET}").first().n, "rows in", TARGET)

# COMMAND ----------

# ERIC id -> the MAG record whose URLs carry it (MAG is frozen, so this changes only if mag_works does). Map_Work_Ids' eric
# tier joins it to the registry: an eric record binds to the work that holds this MAG record, when exactly one work does.
spark.sql(f"""
CREATE OR REPLACE TABLE {ERIC_MAG}
COMMENT 'oxjob #2571: ERIC id -> MAG native_id for MAG records with an ERIC URL (eric.ed.gov/?id=<id>, files.eric.ed.gov/fulltext/<id>.pdf). Built by notebooks/ingest/Eric.py.'
AS
SELECT DISTINCT upper(regexp_extract(u.url, '(?i)eric[.]ed[.]gov/[^ ]*?(E[JD][0-9]{{6,7}})', 1)) AS eric_id,
       m.native_id AS mag_native_id
FROM openalex.mag.mag_works m LATERAL VIEW explode(m.urls) x AS u
WHERE u.url RLIKE '(?i)eric[.]ed[.]gov/[^ ]*?E[JD][0-9]{{6,7}}'
""")
print(spark.sql(f"SELECT count(*) AS n, count(DISTINCT eric_id) AS ids FROM {ERIC_MAG}").first())
