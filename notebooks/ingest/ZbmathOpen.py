# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.56-py3-none-any.whl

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
# `rows_path`. Upserts the rows given (a pilot, a wave); it never deletes: a document zbMATH withdraws is removed by an
# explicit DELETE of its native_id, chosen and checked by hand (a row-count test cannot prove a harvest complete).
# Revert: DELETE FROM openalex.repo.zbmath_parsed; the Repo pipeline carries the deletes into repo_works (CDC), and the next
# End 2 End drops the locations (works minted for them go with them).

import pyspark.sql.functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

from openalex.dlt.normalize import normalize_title_udf

dbutils.widgets.text("rows_path", "")
dbutils.widgets.text("release_date", "")  # the harvest's date (required); becomes updated_date (the CDC sequence's first term)
dbutils.widgets.text("target", "openalex.repo.zbmath_parsed")  # a rehearsal can write a copy (e.g. openalex.oxlane.*)
ROWS_PATH = dbutils.widgets.get("rows_path")
RELEASE_DATE = dbutils.widgets.get("release_date")
TARGET = dbutils.widgets.get("target")
assert ROWS_PATH, "rows_path is required"
assert RELEASE_DATE, "release_date is required (the harvest's date, YYYY-MM-DD)"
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
# COMMAND ----------

# Documents OpenAlex already holds under a form its title matcher may miss (a Cyrillic or other-language title, a year off by
# one or two: ~18% of a 40-record read of the unmatched), left out and listed with that work in {TARGET}'s _held twin. Two
# language-independent keys: (1) a work on a source carrying one of the record's ISSNs, same volume, same first page, year
# within 2, same issue when both name one; (2) a work whose title is zbMATH's English translation of the record's title, year within 1. A record already
# loaded is never left out. Rehearsal on the 10K pilot (5 Dec 2026): 357 + 6 held; 13 of 14 read were the same paper (the
# other a different paper on the same page), so a wrong hold costs one record, never a wrong merge.
HELD = TARGET.replace("_parsed", "_held")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {HELD} (native_id STRING, why STRING, work_id BIGINT, held_at TIMESTAMP)
COMMENT 'oxjob #2938: zbMATH records left out of {TARGET} because OpenAlex already holds the paper (written by ZbmathOpen.py).'
""")
spark.sql(f"""
WITH r AS (
  SELECT native_id, zb_issns, volume, issue, first_page, year(published_date) AS y,
         regexp_replace(lower(coalesce(zb_title_english, '')), '[^\\\\p{{L}}\\\\p{{N}}]+', '') AS te
  FROM zbmath_new WHERE native_id NOT IN (SELECT native_id FROM {TARGET}) AND native_id NOT IN (SELECT native_id FROM {HELD})
),
rk AS (
  SELECT DISTINCT r.native_id, r.volume, r.issue, r.first_page, r.y, concat('https://openalex.org/S', s.id) AS sid
  FROM (SELECT native_id, volume, issue, first_page, y, explode(zb_issns) AS issn FROM r
        WHERE volume IS NOT NULL AND first_page IS NOT NULL) r
  JOIN (SELECT id, i FROM openalex.sources.sources LATERAL VIEW explode(issns) t AS i) s ON s.i = r.issn
),
w AS (
  SELECT o.id, o.publication_year, o.biblio.volume AS v, o.biblio.issue AS iss, o.biblio.first_page AS fp, l.source.id AS sid
  FROM openalex.works.openalex_works o LATERAL VIEW explode(o.locations) t AS l
  WHERE o.biblio.first_page IN (SELECT first_page FROM rk) AND o.biblio.volume IN (SELECT volume FROM rk)
),
by_page AS (
  SELECT rk.native_id, min(w.id) AS work_id FROM rk JOIN w ON w.sid = rk.sid AND w.v = rk.volume AND w.fp = rk.first_page
    AND abs(w.publication_year - rk.y) <= 2
    -- the issue too when both name one: a journal paginated per issue repeats first pages within a volume (pilot gate, 6 Dec)
    AND (coalesce(trim(rk.issue), '') = '' OR coalesce(trim(w.iss), '') = '' OR trim(w.iss) = trim(rk.issue))
  GROUP BY rk.native_id
),
partner AS (
  -- the sources of each record's translation partner journal: its English title must not hold it against its translation
  SELECT DISTINCT e.native_id, concat('https://openalex.org/S', s.id) AS sid
  FROM (SELECT native_id, explode(zb_issns) AS issn FROM r) e
  JOIN openalex.repo.zbmath_translation_pairs tp ON tp.issn = e.issn
  JOIN (SELECT id, i FROM openalex.sources.sources LATERAL VIEW explode(issns) t AS i) s ON s.i = tp.partner_issn
),
by_title AS (
  SELECT r.native_id, min(o.id) AS work_id
  FROM r JOIN openalex.works.openalex_works o
    ON regexp_replace(lower(o.title), '[^\\\\p{{L}}\\\\p{{N}}]+', '') = r.te AND abs(o.publication_year - r.y) <= 1
  LEFT JOIN partner pt ON pt.native_id = r.native_id AND pt.sid = o.primary_location.source.id
  WHERE length(r.te) >= 20 AND pt.native_id IS NULL
  GROUP BY r.native_id
)
INSERT INTO {HELD}
SELECT native_id, 'issn_volume_page', work_id, current_timestamp() FROM by_page
UNION ALL
SELECT native_id, 'english_title', work_id, current_timestamp() FROM by_title WHERE native_id NOT IN (SELECT native_id FROM by_page)
""")
display(spark.sql(f"SELECT why, count(*) n FROM {HELD} GROUP BY 1"))
spark.table("zbmath_new").join(spark.table(HELD).select("native_id"), "native_id", "left_anti").createOrReplaceTempView("zbmath_load")
print(f"{spark.table('zbmath_load').count():,} rows to merge after the held check")

# COMMAND ----------

CONTENT = [c for c in spark.table("zbmath_new").columns if c not in ("updated_date", "ingested_at")]
_t = ", ".join(f"t.`{c}`" for c in CONTENT)
_s = ", ".join(f"s.`{c}`" for c in CONTENT)
spark.sql(f"""
MERGE INTO {TARGET} t
USING zbmath_load s ON t.native_id = s.native_id
WHEN MATCHED AND s.updated_date >= t.updated_date
  -- every content column (all but the two timestamps), so a correction to any of them is taken; an unchanged row is left as
  -- it is, so a re-run streams nothing
  AND to_json(struct({_t})) <> to_json(struct({_s}))
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
print(spark.sql(f"SELECT count(*) AS n FROM {TARGET}").first().n, "rows in", TARGET)

# COMMAND ----------

# Translation twins (pilot gate, 6 Dec 2026): a translation is its own work, linked to its original, never merged with it.
# zbMATH files a translated paper under one journal of a pair (a Russian journal and its English cover-to-cover translation)
# and the location matcher bound 33 of the pilot's 107 such records to the other journal's work. Each loaded record in a
# journal of a pair (openalex.repo.zbmath_translation_pairs: ISSN -> partner ISSN, mined from zbMATH's own "translation in /
# translation from" notes by oxjob 2938 work/translation_pairs.py) whose twin is already a work in the partner journal (same
# volume, years within 1, the same title or the same first author's family name) is listed here; the matcher's zbMATH veto
# (notebooks/location_matching/sql/decisions.sql) mints instead of binding it to that work. A veto list, not proof of a
# translation: a translation link needs stronger evidence.
TWINS = TARGET.replace("_parsed", "_translation_twins")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TWINS} (native_id STRING, twin_work_id BIGINT, found_at TIMESTAMP)
COMMENT 'oxjob #2938: zbMATH records whose translation (or original) is already a work in the partner journal; the location matcher never binds a record to its twin (written by ZbmathOpen.py).'
""")
spark.sql(f"""
WITH s AS (SELECT concat('https://openalex.org/S', id) AS sid, i FROM openalex.sources.sources LATERAL VIEW explode(issns) t AS i),
r AS (
  SELECT p.native_id, p.volume, year(p.published_date) AS y,
    regexp_replace(lower(translate(coalesce(p.zb_title_english, p.title), 'áàâäãåçéèêëíìîïñóòôöõúùûüýÿ', 'aaaaaaceeeeiiiinooooouuuuyy')), '[^a-z0-9]', '') AS t,
    regexp_replace(lower(translate(get(p.authors, 0).family, 'áàâäãåçéèêëíìîïñóòôöõúùûüýÿĭ', 'aaaaaaceeeeiiiinooooouuuuyyi')), '[^a-z]', '') AS fam,
    e.issn
  FROM {TARGET} p LATERAL VIEW explode(p.zb_issns) e AS issn
  WHERE length(trim(p.volume)) > 0 AND p.native_id IN (SELECT native_id FROM zbmath_load)
    AND NOT EXISTS (SELECT 1 FROM {TWINS} x WHERE x.native_id = p.native_id)
),
own AS (SELECT DISTINCT r.native_id, s.sid FROM r JOIN s ON s.i = r.issn),
rp AS (
  -- a partner source that is also one of the record's own sources (a journal and its translation under one OpenAlex source,
  -- or a record carrying both ISSNs) is no partner
  SELECT DISTINCT r.native_id, r.volume, r.y, r.t, r.fam, s.sid AS partner_src
  FROM r JOIN openalex.repo.zbmath_translation_pairs tp ON tp.issn = r.issn JOIN s ON s.i = tp.partner_issn
  LEFT JOIN own ON own.native_id = r.native_id AND own.sid = s.sid
  WHERE own.native_id IS NULL
),
w AS (
  SELECT w.id, w.publication_year AS y, w.biblio.volume AS volume, w.primary_location.source.id AS src,
    regexp_replace(lower(translate(w.title, 'áàâäãåçéèêëíìîïñóòôöõúùûüýÿ', 'aaaaaaceeeeiiiinooooouuuuyy')), '[^a-z0-9]', '') AS t,
    regexp_replace(lower(translate(get(w.authorships, 0).author.display_name, 'áàâäãåçéèêëíìîïñóòôöõúùûüýÿĭ', 'aaaaaaceeeeiiiinooooouuuuyyi')), '[^a-z]', '') AS a1
  FROM openalex.works.openalex_works w
  WHERE w.primary_location.source.id IN (SELECT DISTINCT partner_src FROM rp)
)
INSERT INTO {TWINS}
SELECT rp.native_id, w.id, current_timestamp()
FROM rp JOIN w ON w.src = rp.partner_src AND w.volume = rp.volume AND abs(w.y - rp.y) <= 1
WHERE (w.t = rp.t AND length(rp.t) >= 12) OR (length(rp.fam) >= 3 AND w.a1 LIKE concat('%', rp.fam))
GROUP BY rp.native_id, w.id
""")
display(spark.sql(f"SELECT count(*) AS twin_rows, count(DISTINCT native_id) AS records FROM {TWINS}"))
display(spark.sql(f"""SELECT raw_native_type, count(*) n, count_if(exists(ids, x -> x.namespace = 'doi')) with_doi,
  count_if(size(authors) = 0) no_authors, count(source_name) with_serial, min(published_date) first, max(published_date) last
  FROM {TARGET} GROUP BY 1 ORDER BY 2 DESC"""))
