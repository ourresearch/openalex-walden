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
-- get a row only from the first build after their release: jobs/pdb_crossref_release_date_fix_weekly.yaml rebuilds the
-- table every Wednesday 18:00 UTC. The PDB's DataCite records land here on Tuesdays (~03:00 UTC) stating the coming
-- Wednesday as Available, so that week's releases (~300 with a Crossref copy, ~150 change year) reach Thursday's End 2 End.
--
-- Reads locations_w_types (the parsed dates, before CreateLocationsMapped's override), never locations_mapped, so a re-run
-- rebuilds the same rows. The override applies only while the location still holds fix_old_date. Structures released
-- after a build keep their Crossref date until the next build (re-run this notebook; it is cheap).
-- Latest DataCite record per DOI = the one DataCite.py's apply_changes keeps (attributes.updated, then ingested_at).
-- The rebuild is ONE statement: it builds the rows, compares them with the live table and overwrites the live table
-- only if the build is non-empty, has unique keys and differs from the live table by no more than a normal week could
-- (at most 5,000 rows added, 1,000 removed, 1,000 changed; a normal week adds ~300). Otherwise it fails, the live table
-- keeps its last build and the failure reaches Sentry (databricks-jobs). A planned large change: raise the limits in a
-- commit that says why. INSERT OVERWRITE needs only MODIFY, so the bundle's service principal can run it on a table it
-- doesn't own; the table must exist (first build: CREATE TABLE ... AS the same SELECT, by hand).
-- Undo a bad rebuild: RESTORE TABLE openalex.works.pdb_crossref_release_date_fix TO VERSION AS OF <n> (DESCRIBE HISTORY).
-- Revert: drop the px WHEN line and the px join in CreateLocationsMapped first, then this table (the LEFT JOIN fails on a
-- missing table), and the weekly job. Emptying the table alone also reverts (the next nightly serves the parsed dates
-- again), but pause the weekly job first: its guard fails on a build that adds ~196K rows.

-- COMMAND ----------

INSERT OVERWRITE openalex.works.pdb_crossref_release_date_fix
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
),
build AS (
  SELECT lt.native_id_namespace, lt.native_id,
         lt.published_date AS fix_old_date,
         rel.release_date AS fix_new_date,
         current_timestamp() AS built_at
  FROM lt JOIN rel ON rel.doi = lower(lt.native_id)
  WHERE rel.release_date IS NOT NULL
    AND lt.published_date IS NOT NULL
    AND rel.release_date <> lt.published_date
),
diff AS (
  SELECT count_if(b.native_id IS NOT NULL) AS build_rows,
         count(DISTINCT b.native_id_namespace, b.native_id) AS build_keys,
         count_if(o.native_id IS NULL) AS added,
         count_if(b.native_id IS NULL) AS removed,
         count_if(b.native_id IS NOT NULL AND o.native_id IS NOT NULL
                  AND (NOT (b.fix_new_date <=> o.fix_new_date) OR NOT (b.fix_old_date <=> o.fix_old_date))) AS changed
  FROM build b
  FULL OUTER JOIN openalex.works.pdb_crossref_release_date_fix o
    ON o.native_id_namespace = b.native_id_namespace AND o.native_id = b.native_id
),
guard AS (
  -- each assert_true is NULL when it holds and raises when it doesn't; the WHERE below makes every one run
  SELECT coalesce(
           assert_true(build_rows > 0, 'pdb px: the build is empty'),
           assert_true(build_rows = build_keys, 'pdb px: a key repeats in the build'),
           assert_true(added <= 5000, concat('pdb px: ', cast(added AS STRING), ' rows added (limit 5,000)')),
           assert_true(removed <= 1000, concat('pdb px: ', cast(removed AS STRING), ' rows removed (limit 1,000)')),
           assert_true(changed <= 1000, concat('pdb px: ', cast(changed AS STRING), ' rows change a date (limit 1,000)'))
         ) AS failed
  FROM diff
)
SELECT b.native_id_namespace, b.native_id, b.fix_old_date, b.fix_new_date, b.built_at
FROM build b CROSS JOIN guard
WHERE guard.failed IS NULL

-- COMMAND ----------

-- what the rebuild left: the counts, the newest release it carries, and when the PDB's DataCite records last arrived
SELECT count(*) AS rows, count(DISTINCT native_id_namespace, native_id) AS keys,
       count_if(year(fix_new_date) <> year(fix_old_date)) AS year_changes,
       count_if(fix_new_date < fix_old_date) AS earlier,
       max(fix_new_date) AS latest_release,
       max(built_at) AS built_at,
       (SELECT max(ingested_at) FROM openalex.datacite.datacite_items WHERE lower(id) LIKE '10.2210/pdb%') AS latest_pdb_datacite_ingest
FROM openalex.works.pdb_crossref_release_date_fix
