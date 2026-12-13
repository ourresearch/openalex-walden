-- Databricks notebook source
-- oxjob #3339: build openalex.works.datacite_biblio_fix, the one-time volume / issue / pages of DataCite records parsed
-- before DataCite.py read them (12 Dec 2026; the parser had written NULL for all four). datacite_works re-parses a record
-- only when DataCite re-sends it, so ~377K DOIs whose record states its volume or pages in a relatedItem with relationType
-- IsPublishedIn (University Library Tuebingen's digitised journals ~104K works, Dagstuhl LIPIcs, OJS journals, ...) still
-- hold none. One row per DataCite DOI whose parsed location holds no biblio and whose latest record yields one under
-- DataCite.py's rule. The four expressions are DataCite.py's DATACITE_BIBLIO_ITEM_SQL, DATACITE_VOLUME_SQL,
-- DATACITE_ISSUE_SQL, DATACITE_FIRST_PAGE_SQL and DATACITE_LAST_PAGE_SQL, copied verbatim (notebooks/ingest/tests/
-- test_datacite_biblio.py checks the copy).
--
-- Reads locations_w_types (the parsed biblio, before CreateLocationsMapped's override), never locations_mapped, so a
-- re-run rebuilds the same rows. Latest record per DOI = the one DataCite.py's apply_changes keeps (attributes.updated,
-- then ingested_at; oxjob #2091: ~200M rows have NULL ingested_at), and only where its updated day is the one the
-- location holds. CreateLocationsMapped applies a row only while the location still holds no biblio AND the updated_date
-- it was built against, so a record DataCite re-sends takes its own freshly parsed biblio. CreateWorksBase reads DataCite
-- biblio only on works that hold no Crossref record.
-- Revert: TRUNCATE TABLE openalex.works.datacite_biblio_fix (or DROP it: CreateLocationsMapped creates it empty again if
-- missing); the next nightly serves these locations with no biblio again.

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.works.datacite_biblio_fix
COMMENT 'oxjob #3339: volume / issue / pages of DataCite records parsed before DataCite.py read the IsPublishedIn relatedItem; applied by CreateLocationsMapped while the location still holds no biblio and fix_updated_date'
AS
WITH raw AS (
  SELECT id AS native_id,
         max_by(named_struct('relatedItems', attributes.relatedItems, 'updated', attributes.updated),
                struct(try_cast(attributes.updated AS TIMESTAMP) AS u, coalesce(ingested_at, TIMESTAMP'1970-01-01') AS i)) AS attributes
  FROM openalex.datacite.datacite_items
  GROUP BY id
),
it AS (
  SELECT native_id, to_date(attributes.updated) AS rec_updated_date,
         get(filter(transform(attributes.relatedItems, x -> from_json(x, 'struct<relationType:string,relatedItemType:string,volume:string,issue:string,firstPage:string,lastPage:string>')), r -> lower(trim(r.relationType)) = 'ispublishedin' AND NOT coalesce(lower(trim(r.relatedItemType)) IN ('journalarticle', 'bookchapter', 'conferencepaper', 'datapaper', 'peerreview', 'preprint'), false) AND coalesce(nullif(trim(r.volume), ''), nullif(trim(r.issue), ''), nullif(trim(r.firstPage), ''), nullif(trim(r.lastPage), '')) IS NOT NULL), 0) AS _dc_biblio
  FROM raw
  WHERE exists(attributes.relatedItems, x -> lower(x) LIKE '%ispublishedin%')
),
bib AS (
  SELECT native_id, rec_updated_date,
         CASE WHEN length(trim(_dc_biblio.volume)) BETWEEN 1 AND 20 AND (trim(_dc_biblio.volume) RLIKE '[0-9]' OR trim(_dc_biblio.volume) RLIKE '(?i)^[ivxlcdm]+$') THEN trim(_dc_biblio.volume) END AS volume,
         CASE WHEN length(trim(_dc_biblio.issue)) BETWEEN 1 AND 15 AND (trim(_dc_biblio.issue) RLIKE '[0-9]' OR trim(_dc_biblio.issue) RLIKE '(?i)^[ivxlcdm]+$') THEN trim(_dc_biblio.issue) END AS issue,
         CASE WHEN length(trim(_dc_biblio.firstPage)) BETWEEN 1 AND 20 AND (trim(_dc_biblio.firstPage) RLIKE '[0-9]' OR trim(_dc_biblio.firstPage) RLIKE '(?i)^[ivxlcdm]+$') THEN trim(_dc_biblio.firstPage) END AS first_page,
         CASE WHEN (CASE WHEN length(trim(_dc_biblio.firstPage)) BETWEEN 1 AND 20 AND (trim(_dc_biblio.firstPage) RLIKE '[0-9]' OR trim(_dc_biblio.firstPage) RLIKE '(?i)^[ivxlcdm]+$') THEN trim(_dc_biblio.firstPage) END) IS NOT NULL THEN CASE WHEN length(trim(_dc_biblio.lastPage)) BETWEEN 1 AND 20 AND (trim(_dc_biblio.lastPage) RLIKE '[0-9]' OR trim(_dc_biblio.lastPage) RLIKE '(?i)^[ivxlcdm]+$') THEN trim(_dc_biblio.lastPage) END END AS last_page
  FROM it
  WHERE _dc_biblio IS NOT NULL
),
lt AS (
  SELECT native_id_namespace, native_id, volume, issue, first_page, last_page, updated_date
  FROM openalex.works.locations_w_types
  WHERE provenance = 'datacite'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY provenance, native_id_namespace, native_id ORDER BY updated_date DESC) = 1
)
SELECT lt.native_id_namespace, lt.native_id, bib.volume, bib.issue, bib.first_page, bib.last_page,
       lt.updated_date AS fix_updated_date, current_timestamp() AS built_at
FROM lt JOIN bib ON bib.native_id = lt.native_id AND bib.rec_updated_date = lt.updated_date
WHERE coalesce(lt.volume, lt.issue, lt.first_page, lt.last_page) IS NULL
  AND coalesce(bib.volume, bib.issue, bib.first_page, bib.last_page) IS NOT NULL

-- COMMAND ----------

SELECT count(*) AS rows, count(DISTINCT native_id_namespace, native_id) AS keys, count(volume) AS volume,
       count(issue) AS issue, count(first_page) AS first_page, count(last_page) AS last_page
FROM openalex.works.datacite_biblio_fix
