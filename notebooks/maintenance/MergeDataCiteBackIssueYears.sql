-- Databricks notebook source
-- oxjob #3338 (12 Dec 2026): digitised back issues dated by the day they went online. University Library Tuebingen
-- scans the back runs of theology journals (Theologisch-praktische Quartalschrift from 1848, Stimmen der Zeit from 1871,
-- Lutherjahrbuch, Katechetische Blaetter ...) into OJS sites and registers a DataCite DOI per article (clients
-- awzy.*, ~100 journals, DOIs <prefix>/<journal>.v<volume>i<issue>.<id>). Every date the records state is the upload
-- day (Submitted = Updated = Issued, publicationYear its year: 10.82519/thpq.v52i1.36705, 2025-06-27, printed 1899);
-- the older clients state Issued 1970-01-01 / publicationYear 1970 and give the year only in the issue label
-- ('Herder Korrespondenz, Bd. 10 (1955)'). So ~137K works served 2025-26 and ~37K served 1970 (or no year).
--
-- openalex.works.datacite_back_issue_years holds the year each DOI was printed, one row per DOI, with its source
-- (oxjob #3338's harvest of the K10plus union catalogue, where the library catalogues each digitised article with its
-- DOI and its volume's year; else the record's own issue label; else the volume's neighbours). This MERGE writes it
-- into openalex.works.datacite_publication_year_fix as rule '3338_tue' (1 Jan of that year), applied by
-- CreateLocationsMapped while the location still holds the date it was built against (fix_old_date). One row per DOI:
-- a DOI that already holds a row (the 1970 class's '126_late' rows, a few '126_prepub1' / '2947_*') has it REPLACED,
-- never a second row (the LEFT JOIN would double the location). Only an earlier year moves a date: a DOI whose stored
-- date already has the printed year loses a row that would move it to another year (126_late's 1970-01-01; the stored
-- date stands), and a printed year later than the stored date's is left alone (born-digital issues, ~50 DOIs).
-- BuildDataCitePublicationYearFix.sql builds the same rows in a full rebuild (rule 3338_tue there).
-- New DOIs: a new harvest appends to datacite_back_issue_years, then re-run this notebook.
--
-- Revert: DELETE FROM openalex.works.datacite_publication_year_fix WHERE rule = '3338_tue'; then INSERT INTO it
-- SELECT * FROM openalex.oxlane.oxjob3338_fix_replaced (the rows this MERGE replaced, saved by the cell below)
-- (or RESTORE TABLE openalex.works.datacite_publication_year_fix TO VERSION AS OF the version before the MERGE).

-- COMMAND ----------

-- Before: save the rows the MERGE will replace or delete (the revert re-inserts them). Appends, so a re-run after a
-- new harvest keeps the rows the first run replaced (those are 3338_tue by then and not saved twice).
CREATE TABLE IF NOT EXISTS openalex.oxlane.oxjob3338_fix_replaced AS
SELECT * FROM openalex.works.datacite_publication_year_fix WHERE false

-- COMMAND ----------

INSERT INTO openalex.oxlane.oxjob3338_fix_replaced
SELECT f.*
FROM openalex.works.datacite_publication_year_fix f
JOIN openalex.works.datacite_back_issue_years y
  ON y.native_id_namespace = f.native_id_namespace AND y.native_id = f.native_id
JOIN (SELECT native_id_namespace, native_id, published_date FROM openalex.works.locations_w_types
      WHERE provenance = 'datacite' AND EXISTS(ids, x -> x.namespace = 'datacite_client' AND x.id LIKE 'awzy.%')
      QUALIFY ROW_NUMBER() OVER (PARTITION BY provenance, native_id_namespace, native_id ORDER BY updated_date DESC) = 1) lt
  ON lt.native_id_namespace = f.native_id_namespace AND lt.native_id = f.native_id
WHERE f.rule <> '3338_tue' AND y.year <= year(lt.published_date)
  AND (y.year < year(lt.published_date) OR year(f.fix_new_date) <> y.year)

-- COMMAND ----------

MERGE INTO openalex.works.datacite_publication_year_fix f
USING (
  WITH lt AS (
    SELECT native_id_namespace, native_id, published_date
    FROM openalex.works.locations_w_types
    WHERE provenance = 'datacite' AND EXISTS(ids, x -> x.namespace = 'datacite_client' AND x.id LIKE 'awzy.%')
    QUALIFY ROW_NUMBER() OVER (PARTITION BY provenance, native_id_namespace, native_id ORDER BY updated_date DESC) = 1
  )
  SELECT lt.native_id_namespace, lt.native_id, y.publication_year, y.year, lt.published_date AS fix_old_date,
         make_date(y.year, 1, 1) AS fix_new_date, y.year < year(lt.published_date) AS moves
  FROM lt
  JOIN openalex.works.datacite_back_issue_years y
    ON y.native_id_namespace = lt.native_id_namespace AND y.native_id = lt.native_id
  WHERE y.year <= year(lt.published_date)
) s
ON f.native_id_namespace = s.native_id_namespace AND f.native_id = s.native_id
WHEN MATCHED AND s.moves THEN UPDATE SET
  publication_year = s.publication_year, fix_old_date = s.fix_old_date, fix_new_date = s.fix_new_date,
  rule = '3338_tue', built_at = current_timestamp()
WHEN MATCHED AND NOT s.moves AND year(f.fix_new_date) <> s.year THEN DELETE
WHEN NOT MATCHED AND s.moves THEN INSERT (native_id_namespace, native_id, publication_year, fix_old_date, fix_new_date, rule, built_at)
  VALUES (s.native_id_namespace, s.native_id, s.publication_year, s.fix_old_date, s.fix_new_date, '3338_tue', current_timestamp())

-- COMMAND ----------

-- After: one row per key, and the counts by rule (every rule but 3338_tue and the replaced ones unchanged)
SELECT rule, count(*) AS rows, count(DISTINCT native_id_namespace, native_id) AS keys
FROM openalex.works.datacite_publication_year_fix
GROUP BY rule
ORDER BY rule
