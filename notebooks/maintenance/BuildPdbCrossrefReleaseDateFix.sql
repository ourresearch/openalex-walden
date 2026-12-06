-- Databricks notebook source
-- oxjob #3030: build openalex.works.pdb_crossref_release_date_fix, the date fix CreateLocationsMapped applies to the
-- Crossref records of Protein Data Bank structures (DOI 10.2210/pdb...). One row per such Crossref location whose stored
-- date is not the structure's release date.
--
-- A structure is public from its release, months or years after its deposition. doi.org names DataCite as the agency
-- for 10.2210, and the DataCite record states the release as Available ("Release date", the record's publicationYear).
-- The Crossref copies state the deposition day as issued and the release only as published-print (10.2210/pdb6vxx/pdb:
-- issued 2020-02-25 = deposition, published-print 2020-03-11 = release), or, for structures registered at deposition,
-- no date at all, so Crossref.py falls back to the record's creation day (10.2210/pdb21do/pdb: created 2025-12-15,
-- released 2026-11-18). Crossref outranks DataCite for a work's date, so ~104K structures served the year they were
-- deposited. New date = the earliest Available date (1900 to today) of the DOI's latest DataCite record. A DataCite record
-- that states no release (theoretical models moved to ModelArchive, placeholders titled ':null') gives no row: those
-- keep their Crossref date. Unreleased structures (DataCite ':null' placeholders, ~36K on 6 Dec 2026, e.g. 9YYR on hold)
-- get a row only from the first build after their release: rebuild weekly.
--
-- Reads locations_w_types (the parsed dates, before CreateLocationsMapped's override), never locations_mapped, so a re-run
-- rebuilds the same rows. The override applies only while the location still holds fix_old_date. Structures released
-- after a build keep their Crossref date until the next build (re-run this notebook; it is cheap).
-- Latest DataCite record per DOI = the one DataCite.py's apply_changes keeps (attributes.updated, then ingested_at).
-- Revert: drop the px WHEN line and the px join in CreateLocationsMapped first, then this table (the LEFT JOIN fails on a
-- missing table). Emptying the table alone also reverts: the next nightly serves the parsed dates again.

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.works.pdb_crossref_release_date_fix
COMMENT 'oxjob #3030: Protein Data Bank structures (10.2210/pdb...): the release date (DataCite Available) for Crossref locations dated by deposition or by the Crossref record''s creation day. Applied by CreateLocationsMapped while the location still holds fix_old_date'
AS
WITH dc AS (
  SELECT lower(id) AS doi,
         max_by(attributes.dates,
                struct(try_cast(attributes.updated AS TIMESTAMP) AS u, coalesce(ingested_at, TIMESTAMP'1970-01-01') AS i)) AS dates
  FROM openalex.datacite.datacite_items
  WHERE lower(id) LIKE '10.2210/pdb%'
  GROUP BY lower(id)
),
rel AS (
  SELECT doi,
         -- earliest Available at the precision each states, as DataCite.py's _dc_earliest (a year-only "2020" never beats
         -- "2020-03-11"); every PDB Available stated a full day on 6 Dec 2026 (0 partial, 0 records with two)
         array_min(transform(filter(dates, d -> coalesce(lower(d.dateType) = 'available', false)
                                     AND coalesce(try_cast(d.date AS DATE) >= DATE'1900-01-01' AND try_cast(d.date AS DATE) <= current_date(), false)),
                             d -> named_struct('y', year(try_cast(d.date AS DATE)),
                                               'm', CASE WHEN length(trim(d.date)) >= 7 THEN month(try_cast(d.date AS DATE)) ELSE 13 END,
                                               'd', CASE WHEN length(trim(d.date)) >= 10 THEN day(try_cast(d.date AS DATE)) ELSE 32 END,
                                               'x', try_cast(d.date AS DATE)))).x AS release_date
  FROM dc
),
lt AS (
  SELECT native_id_namespace, native_id, published_date
  FROM openalex.works.locations_w_types
  WHERE provenance = 'crossref' AND lower(native_id) LIKE '10.2210/pdb%'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY provenance, native_id_namespace, native_id ORDER BY updated_date DESC) = 1
)
SELECT lt.native_id_namespace, lt.native_id,
       lt.published_date AS fix_old_date,
       rel.release_date AS fix_new_date,
       current_timestamp() AS built_at
FROM lt JOIN rel ON rel.doi = lower(lt.native_id)
WHERE rel.release_date IS NOT NULL
  AND lt.published_date IS NOT NULL
  AND rel.release_date <> lt.published_date

-- COMMAND ----------

-- fails the notebook if a key repeats (CreateLocationsMapped's LEFT JOIN would duplicate locations)
SELECT assert_true(count(*) = count(DISTINCT native_id_namespace, native_id)) AS unique_keys,
       count(*) AS rows, count(DISTINCT native_id_namespace, native_id) AS keys,
       count_if(year(fix_new_date) <> year(fix_old_date)) AS year_changes,
       count_if(fix_new_date < fix_old_date) AS earlier
FROM openalex.works.pdb_crossref_release_date_fix
