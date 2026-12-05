# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.56-py3-none-any.whl

# COMMAND ----------

# oxjob #2943 (from #2847's OpenAIRE comparison): the public deliverables of EU research projects (Horizon 2020 and Horizon
# Europe), as CORDIS publishes them on the EU Open Data Portal (data.europa.eu datasets cordish2020projects and
# cordis-eu-research-projects-under-horizon-europe-2021-2027). Grey literature: reports, data management plans, websites,
# demonstrators, data sets. Writes openalex.repo.cordis_deliverables_parsed (irdb_parsed's columns, change feed on), which
# Repo.py streams into repo_works through its own CDC flow (repo_works_cordis_deliverables). Each record mints its own work:
# Repo.py keys it on its CORDIS id, never on its title (titles are generic: 9,273 'Data management plan'), and
# location_matching/sql/frame.sql keeps it from the location matcher. Its EC grant (the project's number, in
# `funders`) is linked by notebooks/awards/CreateFunderReportedLinks.sql (cordis / erc, tier work).
#
# Input: one staging row per deliverable (oxjob 2943 work/parse_cordis_xml.py, from CORDIS's per-project XML bundles, which
# carry the titles the deliverables CSV lacks), as Parquet at `rows_path`. Run by hand per CORDIS release (oxjob #2943).
# `mode`: 'merge' upserts the rows given; 'full' also deletes deliverables the new release no longer has (refused when the
# release holds under 90% of the rows loaded: a partial export). `limit` > 0 loads only that many new deliverables (a
# pilot), chosen by hash. A row is rewritten only when its content changes, and never by an older release.
# Left out: deliverables OpenAlex already holds (a copy with the same title on a work linked to the same EC grant, or a
# location with the same EC document link; listed with that work in openalex.repo.cordis_deliverables_held), titles in
# openalex.system.bad_titles or under 5 characters (they could never become works), and rows with no link.
# Revert: DELETE FROM openalex.repo.cordis_deliverables_parsed and let the Repo pipeline carry the deletes into repo_works
# before reverting Repo.py's flow; for the links run after that night, file a shrink override in
# openalex.awards.funder_reported_links_gate_overrides for cordis (and erc), or the gate keeps their links.

import pyspark.sql.functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

from openalex.dlt.normalize import normalize_title_udf

dbutils.widgets.text("rows_path", "")
dbutils.widgets.dropdown("mode", "merge", ["merge", "full"])
dbutils.widgets.text("limit", "0")
dbutils.widgets.text("release_date", "2026-11-05")  # CORDIS's file date; becomes updated_date (the CDC sequence's first term)
dbutils.widgets.text("target", "openalex.repo.cordis_deliverables_parsed")
ROWS_PATH = dbutils.widgets.get("rows_path")
MODE = dbutils.widgets.get("mode")
LIMIT = int(dbutils.widgets.get("limit") or 0)
RELEASE_DATE = dbutils.widgets.get("release_date")
TARGET = dbutils.widgets.get("target")
assert ROWS_PATH, "rows_path is required"
assert not (MODE == "full" and LIMIT), "a full release load takes every row"
ENDPOINT_ID = "cordis_deliverables"

# COMMAND ----------

# CORDIS deliverable type -> a raw type CreateLocationsWithTypes already maps: R (documents, reports), D (demonstrators,
# pilots, prototypes: the public deliverable is the document describing it) and E (ethics) are reports; DATA is a dataset;
# DMP and ORDP (H2020's Open Research Data Pilot deliverable, the project's data management plan) map as DataCite's
# OutputManagementPlan (other); DEC (websites, patent filings, videos) and O (other) stay other.
RAW_TYPE = {"/R": "report", "/D": "report", "/E": "report", "/DATA": "dataset", "/DMP": "outputmanagementplan",
            "/ORDP": "outputmanagementplan", "/DEC": "other", "/O": "other"}
raw_type_map = F.create_map(*[F.lit(x) for kv in RAW_TYPE.items() for x in kv])

AUTHOR = StructType([
    StructField("given", StringType()), StructField("family", StringType()), StructField("name", StringType()),
    StructField("orcid", StringType()),
    StructField("affiliations", ArrayType(StructType([
        StructField("name", StringType()), StructField("department", StringType()), StructField("ror_id", StringType())]))),
    StructField("is_corresponding", StringType()),
])
ID = StructType([StructField("id", StringType()), StructField("namespace", StringType()), StructField("relationship", StringType())])

_nt = lambda c: F.regexp_replace(F.lower(F.coalesce(c, F.lit(""))), r"[^\p{L}\p{N}]+", "")  # titles as the dedup compares them

rows = (spark.read.parquet(ROWS_PATH)
        .withColumn("title", F.trim(F.regexp_replace("title", r"\s+", " ")))
        .withColumn("description", F.trim(F.regexp_replace("description", r"\s+", " ")))
        .withColumn("url", F.regexp_replace(F.trim("url"), "&amp;", "&"))
        .withColumn("native_id", F.concat(F.lit("cordis:"), F.trim("deliverable_id")))
        .filter("title IS NOT NULL AND title <> '' AND url IS NOT NULL AND url <> '' AND deliverable_id IS NOT NULL"))
rows = rows.dropDuplicates(["native_id"])
rows.createOrReplaceTempView("cordis_rows")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET} (
  native_id STRING, native_id_namespace STRING, title STRING, normalized_title STRING,
  authors ARRAY<STRUCT<given:STRING,family:STRING,name:STRING,orcid:STRING,affiliations:ARRAY<STRUCT<name:STRING,department:STRING,ror_id:STRING>>,is_corresponding:STRING>>,
  ids ARRAY<STRUCT<id:STRING,namespace:STRING,relationship:STRING>>, raw_native_type STRING, type STRING, version STRING,
  license STRING, language STRING, published_date DATE, created_date DATE, updated_date DATE, issue STRING, volume STRING,
  first_page STRING, last_page STRING, is_retracted BOOLEAN, abstract STRING, source_name STRING, publisher STRING,
  funders ARRAY<STRUCT<doi:STRING,ror:STRING,name:STRING,awards:ARRAY<STRING>>>,
  references ARRAY<STRUCT<doi:STRING,pmid:STRING,arxiv:STRING,title:STRING,authors:STRING,year:STRING,raw:STRING>>,
  urls ARRAY<STRUCT<url:STRING,content_type:STRING>>, mesh STRING, is_oa BOOLEAN, endpoint_id STRING, ingested_at TIMESTAMP)
COMMENT 'oxjob #2943: public deliverables of EU research projects (H2020, Horizon Europe) from CORDIS on the EU Open Data Portal. Written by notebooks/ingest/CordisDeliverables.py; streamed into repo_works by Repo.py (repo_works_cordis_deliverables).'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

# COMMAND ----------

# Deliverables OpenAlex already holds, left out (a deliverable already loaded is never left out, so a later release cannot drop
# our own records through the works they became): (1) a served work linked to the same grant whose title is the deliverable's
# title (normalized; or contains it when that is 25+ characters), not itself one of ours; (2) a location carrying the same EC
# document link. Measured 4 Dec 2026: 13,808 + 111 of 261,316, nearly all Zenodo copies (DOIs 10.5281/zenodo.*).
held = spark.sql(f"""
WITH ours AS (SELECT DISTINCT work_id FROM openalex.works.location_work_ids
              WHERE provenance = 'repo' AND native_id_namespace = 'cordis' AND work_id IS NOT NULL),
r AS (SELECT native_id, project_id, regexp_replace(lower(title), '[^\\\\p{{L}}\\\\p{{N}}]+', '') AS t,
             lower(regexp_extract(url, '(?i)documentIds=([0-9a-f]+)', 1)) AS doc
      FROM cordis_rows WHERE native_id NOT IN (SELECT native_id FROM {TARGET})),
wa AS (SELECT DISTINCT wa.work_id, wa.award.funder_award_id AS fa FROM openalex.awards.work_awards wa
       WHERE wa.award.funder_award_id IN (SELECT DISTINCT project_id FROM r)
         AND wa.award.funder_id IN (SELECT DISTINCT concat('https://openalex.org/F', funder_id)
                                    FROM openalex.awards.openalex_awards_raw
                                    WHERE provenance IN ('cordis', 'erc'))),   -- EC grants only: numbers are not unique
w AS (SELECT wa.fa, wa.work_id, regexp_replace(lower(o.title), '[^\\\\p{{L}}\\\\p{{N}}]+', '') AS t
      FROM wa JOIN openalex.works.openalex_works o ON o.id = wa.work_id
      WHERE wa.work_id NOT IN (SELECT work_id FROM ours)),
by_grant AS (SELECT r.native_id, min(w.work_id) AS work_id FROM r JOIN w ON w.fa = r.project_id
             AND (w.t = r.t OR (length(r.t) >= 25 AND w.t LIKE concat('%', r.t, '%'))) GROUP BY r.native_id),
by_link AS (SELECT r.native_id, min(l.work_id) AS work_id FROM r JOIN (
              SELECT lower(regexp_extract(concat_ws(' ', landing_page_url, pdf_url), '(?i)documentIds=([0-9a-f]+)', 1)) AS doc,
                     work_id
              FROM openalex.works.locations_mapped
              WHERE (landing_page_url ILIKE '%research/participants/documents/downloadPublic%'
                     OR pdf_url ILIKE '%research/participants/documents/downloadPublic%')
                AND NOT (provenance = 'repo' AND native_id_namespace = 'cordis')) l ON l.doc = r.doc AND r.doc <> ''
            GROUP BY r.native_id)
SELECT native_id, 'same_grant_title' AS why, work_id FROM by_grant
UNION ALL SELECT native_id, 'same_document_link', work_id FROM by_link WHERE native_id NOT IN (SELECT native_id FROM by_grant)
UNION ALL SELECT r.native_id, 'bad_title', CAST(NULL AS BIGINT) FROM cordis_rows r
  JOIN (SELECT DISTINCT lower(trim(title)) AS title FROM openalex.system.bad_titles) b ON b.title = lower(r.title)
  WHERE r.native_id NOT IN (SELECT native_id FROM {TARGET})
-- Repo.py's policy filter would drop these downstream (MIN_TITLE_LENGTH)
UNION ALL SELECT native_id, 'short_title', CAST(NULL AS BIGINT) FROM cordis_rows
  WHERE length(title) < 5 AND native_id NOT IN (SELECT native_id FROM {TARGET})
""")
HELD = TARGET.replace("_parsed", "_held")
held.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(HELD)  # the evidence: each left-out row and why
held = spark.table(HELD)
held.createOrReplaceTempView("cordis_held")
print(held.groupBy("why").count().collect())

# COMMAND ----------

parsed = (
    spark.table("cordis_rows")
    .join(spark.table("cordis_held").select("native_id").distinct(), "native_id", "left_anti")
    .select(
        F.col("native_id"),
        F.lit("cordis").alias("native_id_namespace"),
        F.col("title"),
        normalize_title_udf(F.col("title")).alias("normalized_title"),
        F.array().cast(ArrayType(AUTHOR)).alias("authors"),  # CORDIS names no authors; the consortium wrote it
        F.array(F.struct(F.trim("deliverable_id").alias("id"), F.lit("cordis").alias("namespace"),
                         F.lit("self").alias("relationship"))).cast(ArrayType(ID)).alias("ids"),
        F.coalesce(raw_type_map[F.col("type_code")], F.lit("other")).alias("raw_native_type"),  # 35 carry no type
        F.lit(None).cast("string").alias("type"),
        F.lit("publishedVersion").alias("version"),  # the deliverable as the project submitted it to the Commission
        F.lit(None).cast("string").alias("license"),  # CORDIS states none
        F.lit(None).cast("string").alias("language"),
        # the date the deliverable was submitted (or last resubmitted) in the Commission's system: CORDIS gives no other. More
        # than a year after the project's end it is the date of a bulk load into that system (12,723 rows of release
        # 2026-11-05, most on 2018-07-12 or 2019-02-20), not the deliverable's: no date then.
        F.when(F.to_date(F.substring("source_update", 1, 10)) <= F.date_add(F.to_date("project_end"), 365),
               F.to_date(F.substring("source_update", 1, 10))).alias("published_date"),
        F.lit(None).cast("date").alias("created_date"),
        F.lit(RELEASE_DATE).cast("date").alias("updated_date"),
        *[F.lit(None).cast("string").alias(c) for c in ["issue", "volume", "first_page", "last_page"]],
        F.lit(False).alias("is_retracted"),
        # CORDIS's description of the deliverable; left out when it only repeats the title
        F.when(_nt(F.col("description")) == _nt(F.col("title")), F.lit(None)).otherwise(F.col("description")).alias("abstract"),
        F.lit(None).cast("string").alias("source_name"),  # the source is CORDIS, from endpoint_to_source
        F.lit(None).cast("string").alias("publisher"),
        # the project's grant agreement number; CreateFunderReportedLinks.sql links the work to that cordis / erc award
        F.array(F.struct(F.lit(None).cast("string").alias("doi"), F.lit(None).cast("string").alias("ror"),
                         F.lit("European Commission").alias("name"), F.array(F.trim("project_id")).alias("awards"))
                ).cast("array<struct<doi:string,ror:string,name:string,awards:array<string>>>").alias("funders"),
        F.array().cast("array<struct<doi:string,pmid:string,arxiv:string,title:string,authors:string,year:string,raw:string>>").alias("references"),
        # the Commission's download page (it serves the file through a script, so it is a page, not a PDF link)
        F.array(F.struct(F.col("url").alias("url"), F.lit("html").alias("content_type"))).alias("urls"),
        F.lit(None).cast("string").alias("mesh"),
        F.lit(True).alias("is_oa"),  # public deliverables, free to read
        F.lit(ENDPOINT_ID).alias("endpoint_id"),
        F.current_timestamp().alias("ingested_at"),
    )
)
if LIMIT:
    new = parsed.join(spark.table(TARGET).select("native_id"), "native_id", "left_anti")
    parsed = new.orderBy(F.xxhash64("native_id")).limit(LIMIT)
parsed.createOrReplaceTempView("cordis_new")
print(f"{spark.table('cordis_new').count():,} rows to write from {ROWS_PATH}")

# COMMAND ----------

if MODE == "full":
    have, new_n = spark.table(TARGET).count(), spark.table("cordis_new").count()
    assert new_n >= 0.9 * have, f"full load refused: the release gives {new_n:,} rows for {have:,} loaded (partial export?)"
spark.sql(f"""
MERGE INTO {TARGET} t
USING cordis_new s ON t.native_id = s.native_id
WHEN MATCHED AND s.updated_date >= t.updated_date
  AND xxhash64(t.title, t.abstract, t.published_date, t.raw_native_type, to_json(t.urls), to_json(t.funders))
   <> xxhash64(s.title, s.abstract, s.published_date, s.raw_native_type, to_json(s.urls), to_json(s.funders))
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""" + ("WHEN NOT MATCHED BY SOURCE THEN DELETE" if MODE == "full" else ""))
print(spark.sql(f"SELECT count(*) AS n FROM {TARGET}").first().n, "rows in", TARGET)
display(spark.sql(f"SELECT raw_native_type, count(*) n, count(abstract) with_abstract, min(published_date) first, max(published_date) last FROM {TARGET} GROUP BY 1 ORDER BY 2 DESC"))
