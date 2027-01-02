# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.66-py3-none-any.whl

# COMMAND ----------

# MAGIC %md
# MAGIC # LoadPrintedContentsBylines (oxjob #4086)
# MAGIC
# MAGIC Keeps `openalex.works.printed_contents_bylines`: per book chapter DOI, the people the book's own printed contents
# MAGIC credit with that chapter.
# MAGIC
# MAGIC Why: about 180,000 Taylor & Francis, CRC and Informa chapters (DOI prefixes 10.4324, 10.1201, 10.3109) have a Crossref
# MAGIC record with no `author`, and their landing page lists the BOOK's editors, or nobody. The names here are read from the
# MAGIC publisher's free preview PDF of each book.
# MAGIC
# MAGIC Readers: CreateDoiSuperAuthorships takes a row as the DOI's author list while the current Crossref record names no author
# MAGIC (`printed_contents_bylines_tonight`). When Crossref names one, Crossref wins by itself; nothing to delete here.
# MAGIC
# MAGIC Run by hand, one batch at a time. Staging table: one row per chapter with `doi`, `names` (array of full names, in
# MAGIC printed order), `book_doi`, `source_url`, `pdf_sha256`, `printed_line`, `model`. A DOI already in the table under
# MAGIC another batch is replaced. Running a batch twice changes nothing.
# MAGIC
# MAGIC `authors` has the type of `locations_parsed.authors`. Given, family and author_key come from `udf_last_name_only`, the
# MAGIC function the landing-page and Crossref paths use, so keys match theirs. (Not the SQL function
# MAGIC `openalex.works.udf_last_name_only`: same name, older code, no key.)
# MAGIC
# MAGIC Revert one batch: `DELETE FROM openalex.works.printed_contents_bylines WHERE batch = '<batch>'`. Revert all: empty the
# MAGIC table. The next End 2 End goes back to the page's list. Don't drop it while CreateDoiSuperAuthorships reads it.

# COMMAND ----------

dbutils.widgets.text("staging", "")
dbutils.widgets.text("batch", "")
dbutils.widgets.text("target", "openalex.works.printed_contents_bylines")
STAGING, BATCH, TARGET = (dbutils.widgets.get(k).strip() for k in ("staging", "batch", "target"))

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET} (
  doi STRING NOT NULL COMMENT 'Chapter DOI, lower case, no https prefix: native_id of provenance crossref.',
  authors ARRAY<STRUCT<given: STRING, family: STRING, name: STRING, orcid: STRING,
    affiliations: ARRAY<STRUCT<name: STRING, department: STRING, ror_id: STRING>>, is_corresponding: BOOLEAN, author_key: STRING>>
    COMMENT 'The people printed with the chapter, in order. Type of locations_parsed.authors; no affiliations, no flag.',
  book_doi STRING COMMENT 'DOI of the book.',
  source_url STRING COMMENT 'The PDF the contents were read from.',
  pdf_sha256 STRING COMMENT 'SHA-256 of that PDF.',
  printed_line STRING COMMENT 'The contents line as printed.',
  model STRING COMMENT 'The model that read it.',
  batch STRING COMMENT 'The load this row came with; delete by it to revert.',
  added_at TIMESTAMP COMMENT 'When the row was loaded.'
) COMMENT 'oxjob #4086: authors of book chapters whose Crossref record names none, read from the book''s printed contents. Kept; loaded by notebooks/maintenance/LoadPrintedContentsBylines.py, read by CreateDoiSuperAuthorships.'
""")

# COMMAND ----------

if STAGING:
    from pyspark.sql import functions as F

    from openalex.dlt.normalize import udf_last_name_only

    assert BATCH, "name the batch"
    dup, bad = spark.sql(f"""SELECT COUNT(*) - COUNT(DISTINCT doi),
        COUNT_IF(doi IS NULL OR doi <> LOWER(TRIM(doi)) OR NOT doi LIKE '10.%') FROM {STAGING}""").first()
    assert not dup and not bad, f"{dup} repeated DOIs, {bad} not in native_id form"

    spark.sql(f"""
      SELECT doi, book_doi, source_url, pdf_sha256, printed_line, model,
        TRANSFORM(FILTER(names, n -> TRIM(n) <> ''), n -> NAMED_STRUCT(
          'given', CAST(NULL AS STRING), 'family', CAST(NULL AS STRING), 'name', TRIM(n), 'orcid', CAST(NULL AS STRING),
          'affiliations', CAST(ARRAY() AS ARRAY<STRUCT<name: STRING, department: STRING, ror_id: STRING>>),
          'is_corresponding', FALSE)) AS authors
      FROM {STAGING}
    """).filter("SIZE(authors) > 0").withColumn("authors", udf_last_name_only(F.col("authors"))).createOrReplaceTempView("keyed")

    spark.sql(f"""
      MERGE INTO {TARGET} t USING keyed s ON t.doi = s.doi
      WHEN MATCHED AND t.batch IS DISTINCT FROM '{BATCH}' THEN UPDATE SET authors = s.authors, book_doi = s.book_doi,
        source_url = s.source_url, pdf_sha256 = s.pdf_sha256, printed_line = s.printed_line, model = s.model,
        batch = '{BATCH}', added_at = current_timestamp()
      WHEN NOT MATCHED THEN INSERT (doi, authors, book_doi, source_url, pdf_sha256, printed_line, model, batch, added_at)
        VALUES (s.doi, s.authors, s.book_doi, s.source_url, s.pdf_sha256, s.printed_line, s.model, '{BATCH}', current_timestamp())
    """).show()

    spark.sql(f"""SELECT COUNT(*) AS dois, SUM(SIZE(authors)) AS seats,
        COUNT_IF(EXISTS(authors, a -> a.author_key IS NULL OR a.author_key LIKE ';%')) AS dois_with_a_keyless_name
      FROM {TARGET} WHERE batch = '{BATCH}'""").show()
