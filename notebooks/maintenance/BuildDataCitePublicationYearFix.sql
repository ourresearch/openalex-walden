-- Databricks notebook source
-- oxjob #2091 + #126: build openalex.works.datacite_publication_year_fix, the one-time date fix CreateLocationsMapped
-- applies to DataCite locations parsed before DataCite.py's date rules. One row per DataCite DOI whose stored date the
-- current rules would change; `rule` says which:
--   2091_nodates: the latest record has no dates[], its parsed location date IS the record's registration date
--     (least(registered, created)), and its publicationYear (1900 .. this year) is earlier than that date's year. New
--     date = 1 Jan of publicationYear. EMSL/PNNL (10.25582) is ~1.33M of the ~2.0M rows (Sun 8 Nov 2026).
--   126_late / 126_content / 126_prepub1: the latest record HAS dates[] and DataCite.py's DATACITE_PY_AGREE_SQL (oxjob
--     #126, 16 Nov 2026) moves its stored date: a pick later than the record's own publicationYear, or a Collected/
--     Coverage/Valid pick (any year earlier), or a Submitted/Accepted/Created pick the year before, replaced by the
--     record's own Issued/Available/Copyrighted date (or 1 Jan of publicationYear). The CASE below is that expression
--     verbatim (notebooks/ingest/tests/test_datacite_py_agree.py checks they stay identical); it reads the stored date
--     as published_date and the record as attributes.
--   2947_issued / 2947_nonpaper (oxjob #2947, 5 Dec 2026): the same expression's two newer cases. issued: an Issued date
--     earlier than the stored date wins (NIFS 10.57451's batch releases over its later DOI deposit dates, ~46.4M rows).
--     nonpaper: a dataset / sample / image record's Collected, Coverage, Valid, Updated, Accepted or Other
--     date before publicationYear (Created only at NAKALA and the FAO genebanks) gives way to the earliest Issued /
--     Available / Copyrighted date up to publicationYear, else 1 Jan of publicationYear (~8.2M rows). `rule` comes from
--     DataCite.py's DATACITE_PY_AGREE_RULE_SQL, also verbatim. A 126_* row whose record now meets a 2947 case first is
--     relabelled (and re-dated where the new case gives another date).
--   2994_sameyear (oxjob #2994, 5 Dec 2026): a Collected / Coverage / Valid stored date in publicationYear itself (and
--     not also the record's Submitted date) gives way to the record's earliest release date (Issued, Available,
--     Copyrighted; not DANS Issued; IPK Created) later than it in that year (~25K rows, half of them Zenodo). Every
--     other case needs a pick outside publicationYear or an earlier Issued date, so adding or removing it changes no
--     other row.
--   3030_pdb (oxjob #3030, 6 Dec 2026): a Protein Data Bank (10.2210) structure dated by its Submitted (deposition) date
--     takes its earliest Available (release) date after it. Tried last, so adding or removing it changes no other row;
--     revert alone = DELETE FROM openalex.works.datacite_publication_year_fix WHERE rule = '3030_pdb'.
--     Added without a full rebuild: this SELECT's 3030_pdb rows (inputs limited to 10.2210/pdb%) written with INSERT INTO
--     ... REPLACE WHERE rule = '3030_pdb' (oxjob #3030 work/launch.sql), as #2994 added its rows.
--   3338_tue (oxjob #3338, 12 Dec 2026): a digitised back-issue article of University Library Tuebingen's journals
--     (DataCite clients awzy.*), whose record states only the day it went online (or 1970-01-01 and the year in its
--     issue label), takes 1 Jan of the year it was printed: openalex.works.datacite_back_issue_years, one row per DOI
--     (K10plus's catalogue record for the DOI or its volume; else the record's issue label), when that year is earlier
--     than the stored date's. It wins over every other rule for its DOIs (the 1970 class's 126_late rows), except a 126 or
--     2947 row that gives the same year, often with its day. A DOI whose
--     stored date already has that year takes no row from a rule that would move it to another year (126_late's
--     1970-01-01); a printed year later than the stored date's is left alone (born-digital issues, ~50 DOIs).
--     Added without a full rebuild by notebooks/maintenance/MergeDataCiteBackIssueYears.sql (a MERGE: those DOIs held
--     126_late rows). Revert alone: DELETE ... WHERE rule = '3338_tue', then re-insert openalex.oxlane.oxjob3338_fix_replaced
--     (that notebook's header has the statement).
--
-- Reads locations_w_types (the parsed dates, before CreateLocationsMapped's override), never locations_mapped, so a
-- re-run rebuilds the same rows instead of finding the fixed dates and emptying the table. Records re-parsed under the
-- new rules drop out by themselves (their stored date changes, so fix_old_date no longer matches and the override stops
-- applying).
-- Revert: #2947 only: RESTORE TABLE openalex.works.datacite_publication_year_fix TO VERSION AS OF the version before
-- its build (named in oxjob #2947's write-log row), or rebuild from the reverted builder; a DELETE of the '2947%' rows
-- would also drop the ~1.2M relabelled 126 rows. #126 only: DELETE FROM openalex.works.datacite_publication_year_fix WHERE rule LIKE '126%' (the next nightly
-- serves the old dates again). All: drop the fx join and CASE in CreateLocationsMapped first, then this table (the LEFT
-- JOIN fails on a missing table). Emptying the table alone also reverts.
--
-- Latest record per DOI = the one DataCite.py's apply_changes keeps (attributes.updated, then ingested_at). Never
-- max_by(..., ingested_at) alone: ~200M of the 240M datacite_items rows have NULL ingested_at (pre-streaming backfill)
-- and max_by skips NULL keys, which hid ~95M DOIs from the first build (9 Nov 2026: 2.0M -> 7.7M rows, +5.6M works,
-- 5.5M of them xpac Geoscience Australia samples).

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.works.datacite_publication_year_fix
COMMENT 'oxjob #2091 + #126: corrected dates for DataCite locations parsed before DataCite.py''s date rules (rule: 2091_nodates, 126_late, 126_content, 126_prepub1, 2947_issued, 2947_nonpaper, 2994_sameyear, 3030_pdb, 3338_tue); applied by CreateLocationsMapped while the location still holds fix_old_date'
AS
WITH raw AS (
  SELECT id AS native_id,
         max_by(struct(attributes.publicationYear AS py, attributes.dates AS dates,
                       attributes.registered AS registered, attributes.created AS created,
                       attributes.types.resourceTypeGeneral AS rtg),
                struct(try_cast(attributes.updated AS TIMESTAMP) AS u, coalesce(ingested_at, TIMESTAMP'1970-01-01') AS i)) AS r
  FROM openalex.datacite.datacite_items
  GROUP BY id
),
nodates AS (
  SELECT native_id, try_cast(r.py AS INT) AS py,
         least(to_date(r.registered), to_date(r.created)) AS reg_date
  FROM raw
  WHERE r.dates IS NULL OR size(r.dates) = 0
),
lt AS (
  SELECT native_id_namespace, native_id, published_date
  FROM openalex.works.locations_w_types
  WHERE provenance = 'datacite'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY provenance, native_id_namespace, native_id ORDER BY updated_date DESC) = 1
),
-- oxjob #3338: every DOI with a known printed year; it takes a row from another rule only when that gives the same year
back_issue AS (
  SELECT lt.native_id_namespace, lt.native_id, y.publication_year, y.year, lt.published_date AS fix_old_date,
         make_date(y.year, 1, 1) AS fix_new_date, y.year < year(lt.published_date) AS moves
  FROM lt
  JOIN openalex.works.datacite_back_issue_years y
    ON y.native_id_namespace = lt.native_id_namespace AND y.native_id = lt.native_id
  WHERE y.year <= year(lt.published_date)
),
withdates AS (
  SELECT lt.native_id_namespace, lt.native_id, lt.published_date,
         named_struct('publicationYear', try_cast(raw.r.py AS INT), 'dates', raw.r.dates,
                      'types', named_struct('resourceTypeGeneral', raw.r.rtg)) AS attributes
  FROM lt JOIN raw ON raw.native_id = lt.native_id
  WHERE size(raw.r.dates) > 0 AND lt.published_date IS NOT NULL
),
fix126 AS (
  SELECT native_id_namespace, native_id, attributes, attributes.publicationYear AS publication_year,
         published_date AS fix_old_date,
         -- DataCite.py DATACITE_PY_AGREE_SQL, verbatim
         CASE
           WHEN published_date IS NULL OR attributes.dates IS NULL OR size(attributes.dates) = 0 OR NOT coalesce(attributes.publicationYear BETWEEN 1900 AND year(current_date()), false) THEN published_date
           WHEN year(published_date) > CAST(attributes.publicationYear AS INT) THEN
             coalesce(array_min(filter(transform(filter(attributes.dates, d -> lower(d.dateType) = 'issued' AND length(trim(d.date)) >= 7), d -> try_cast(d.date AS DATE)), x -> x >= DATE'1900-01-01' AND x <= make_date(CAST(attributes.publicationYear AS INT), 12, 31))),
                      coalesce(array_min(filter(transform(filter(attributes.dates, d -> lower(d.dateType) IN ('issued', 'available', 'copyrighted') AND length(trim(d.date)) >= 7), d -> try_cast(d.date AS DATE)), x -> year(x) = CAST(attributes.publicationYear AS INT))), array_min(filter(transform(filter(attributes.dates, d -> lower(d.dateType) IN ('issued', 'available', 'copyrighted')), d -> try_cast(d.date AS DATE)), x -> year(x) = CAST(attributes.publicationYear AS INT)))),
                      array_min(filter(transform(filter(attributes.dates, d -> lower(d.dateType) = 'issued'), d -> try_cast(d.date AS DATE)), x -> x >= DATE'1900-01-01' AND x <= make_date(CAST(attributes.publicationYear AS INT), 12, 31))),
                      make_date(CAST(attributes.publicationYear AS INT), 1, 1))
           WHEN array_min(transform(filter(attributes.dates, d -> coalesce(lower(d.dateType) = 'issued' AND NOT coalesce(lower(native_id) LIKE '10.17026/%', false), false) AND coalesce(try_cast(d.date AS DATE) >= DATE'1900-01-01' AND try_cast(d.date AS DATE) < published_date AND (length(trim(d.date)) >= 10 OR (length(trim(d.date)) >= 7 AND trunc(try_cast(d.date AS DATE), 'MM') < trunc(published_date, 'MM')) OR year(try_cast(d.date AS DATE)) < year(published_date)), false)), d -> named_struct('y', year(try_cast(d.date AS DATE)), 'm', CASE WHEN length(trim(d.date)) >= 7 THEN month(try_cast(d.date AS DATE)) ELSE 13 END, 'd', CASE WHEN length(trim(d.date)) >= 10 THEN day(try_cast(d.date AS DATE)) ELSE 32 END, 'x', try_cast(d.date AS DATE)))).x IS NOT NULL AND NOT exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('issued', 'available', 'copyrighted') OR (lower(d.dateType) = 'created' AND coalesce(lower(native_id) LIKE '10.25642/%', false)), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) THEN array_min(transform(filter(attributes.dates, d -> coalesce(lower(d.dateType) IN ('issued', 'available') AND NOT coalesce(lower(native_id) LIKE '10.17026/%', false), false) AND coalesce(try_cast(d.date AS DATE) >= DATE'1900-01-01' AND try_cast(d.date AS DATE) < published_date AND (length(trim(d.date)) >= 10 OR (length(trim(d.date)) >= 7 AND trunc(try_cast(d.date AS DATE), 'MM') < trunc(published_date, 'MM')) OR year(try_cast(d.date AS DATE)) < year(published_date)), false)), d -> named_struct('y', year(try_cast(d.date AS DATE)), 'm', CASE WHEN length(trim(d.date)) >= 7 THEN month(try_cast(d.date AS DATE)) ELSE 13 END, 'd', CASE WHEN length(trim(d.date)) >= 10 THEN day(try_cast(d.date AS DATE)) ELSE 32 END, 'x', try_cast(d.date AS DATE)))).x
           WHEN year(published_date) < CAST(attributes.publicationYear AS INT) AND coalesce(attributes.types.resourceTypeGeneral IN ('Dataset', 'PhysicalObject', 'Image', 'Collection', 'Sound', 'Audiovisual', 'Film', 'Model', 'Software', 'Workflow', 'ComputationalNotebook', 'InteractiveResource', 'Instrument', 'Service', 'Event', 'Other'), false) AND NOT exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('issued', 'available', 'copyrighted') OR (lower(d.dateType) = 'created' AND coalesce(lower(native_id) LIKE '10.25642/%', false)), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) AND (exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('collected', 'coverage', 'valid', 'updated', 'accepted', 'other'), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) OR (coalesce((lower(native_id) LIKE '10.34847/%' OR lower(native_id) LIKE '10.18730/%'), false) AND exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('created'), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)))) THEN coalesce(array_min(transform(filter(attributes.dates, d -> coalesce(coalesce((lower(d.dateType) IN ('issued', 'available', 'copyrighted') AND NOT (lower(d.dateType) = 'issued' AND coalesce(lower(native_id) LIKE '10.17026/%', false))) OR (lower(d.dateType) = 'created' AND coalesce(lower(native_id) LIKE '10.25642/%', false)), false), false) AND coalesce(try_cast(d.date AS DATE) >= DATE'1900-01-01' AND year(try_cast(d.date AS DATE)) <= CAST(attributes.publicationYear AS INT), false)), d -> named_struct('y', year(try_cast(d.date AS DATE)), 'm', CASE WHEN length(trim(d.date)) >= 7 THEN month(try_cast(d.date AS DATE)) ELSE 13 END, 'd', CASE WHEN length(trim(d.date)) >= 10 THEN day(try_cast(d.date AS DATE)) ELSE 32 END, 'x', try_cast(d.date AS DATE)))).x, make_date(CAST(attributes.publicationYear AS INT), 1, 1))
           WHEN year(published_date) = CAST(attributes.publicationYear AS INT) AND NOT exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('issued', 'available', 'copyrighted') OR (lower(d.dateType) = 'created' AND coalesce(lower(native_id) LIKE '10.25642/%', false)), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) AND NOT exists(attributes.dates, d -> coalesce(lower(d.dateType) = 'submitted', false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) AND exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('collected', 'coverage', 'valid'), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) AND array_min(transform(filter(attributes.dates, d -> coalesce(coalesce((lower(d.dateType) IN ('issued', 'available', 'copyrighted') AND NOT (lower(d.dateType) = 'issued' AND coalesce(lower(native_id) LIKE '10.17026/%', false))) OR (lower(d.dateType) = 'created' AND coalesce(lower(native_id) LIKE '10.25642/%', false)), false), false) AND coalesce(year(try_cast(d.date AS DATE)) = CAST(attributes.publicationYear AS INT) AND try_cast(d.date AS DATE) > published_date AND try_cast(d.date AS DATE) <= current_date(), false)), d -> named_struct('y', year(try_cast(d.date AS DATE)), 'm', CASE WHEN length(trim(d.date)) >= 7 THEN month(try_cast(d.date AS DATE)) ELSE 13 END, 'd', CASE WHEN length(trim(d.date)) >= 10 THEN day(try_cast(d.date AS DATE)) ELSE 32 END, 'x', try_cast(d.date AS DATE)))).x IS NOT NULL THEN array_min(transform(filter(attributes.dates, d -> coalesce(coalesce((lower(d.dateType) IN ('issued', 'available', 'copyrighted') AND NOT (lower(d.dateType) = 'issued' AND coalesce(lower(native_id) LIKE '10.17026/%', false))) OR (lower(d.dateType) = 'created' AND coalesce(lower(native_id) LIKE '10.25642/%', false)), false), false) AND coalesce(year(try_cast(d.date AS DATE)) = CAST(attributes.publicationYear AS INT) AND try_cast(d.date AS DATE) > published_date AND try_cast(d.date AS DATE) <= current_date(), false)), d -> named_struct('y', year(try_cast(d.date AS DATE)), 'm', CASE WHEN length(trim(d.date)) >= 7 THEN month(try_cast(d.date AS DATE)) ELSE 13 END, 'd', CASE WHEN length(trim(d.date)) >= 10 THEN day(try_cast(d.date AS DATE)) ELSE 32 END, 'x', try_cast(d.date AS DATE)))).x
           WHEN year(published_date) < CAST(attributes.publicationYear AS INT) AND NOT exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('issued', 'available', 'copyrighted') OR (lower(d.dateType) = 'created' AND coalesce(lower(native_id) LIKE '10.25642/%', false)), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) AND (exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('collected', 'coverage', 'valid'), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) OR (year(published_date) = CAST(attributes.publicationYear AS INT) - 1 AND exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('submitted', 'accepted', 'created'), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)))) THEN coalesce(coalesce(array_min(filter(transform(filter(attributes.dates, d -> lower(d.dateType) IN ('issued', 'available', 'copyrighted') AND length(trim(d.date)) >= 7), d -> try_cast(d.date AS DATE)), x -> year(x) = CAST(attributes.publicationYear AS INT))), array_min(filter(transform(filter(attributes.dates, d -> lower(d.dateType) IN ('issued', 'available', 'copyrighted')), d -> try_cast(d.date AS DATE)), x -> year(x) = CAST(attributes.publicationYear AS INT)))), published_date)
           WHEN coalesce(lower(native_id) LIKE '10.2210/pdb%', false) AND exists(attributes.dates, d -> coalesce(lower(d.dateType) = 'submitted', false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) AND NOT exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('issued', 'available', 'copyrighted') OR (lower(d.dateType) = 'created' AND coalesce(lower(native_id) LIKE '10.25642/%', false)), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) AND array_min(transform(filter(attributes.dates, d -> coalesce(lower(d.dateType) = 'available', false) AND coalesce(try_cast(d.date AS DATE) > published_date AND try_cast(d.date AS DATE) <= current_date(), false)), d -> named_struct('y', year(try_cast(d.date AS DATE)), 'm', CASE WHEN length(trim(d.date)) >= 7 THEN month(try_cast(d.date AS DATE)) ELSE 13 END, 'd', CASE WHEN length(trim(d.date)) >= 10 THEN day(try_cast(d.date AS DATE)) ELSE 32 END, 'x', try_cast(d.date AS DATE)))).x IS NOT NULL THEN array_min(transform(filter(attributes.dates, d -> coalesce(lower(d.dateType) = 'available', false) AND coalesce(try_cast(d.date AS DATE) > published_date AND try_cast(d.date AS DATE) <= current_date(), false)), d -> named_struct('y', year(try_cast(d.date AS DATE)), 'm', CASE WHEN length(trim(d.date)) >= 7 THEN month(try_cast(d.date AS DATE)) ELSE 13 END, 'd', CASE WHEN length(trim(d.date)) >= 10 THEN day(try_cast(d.date AS DATE)) ELSE 32 END, 'x', try_cast(d.date AS DATE)))).x
           ELSE published_date
         END AS fix_new_date,
         -- DataCite.py DATACITE_PY_AGREE_RULE_SQL, verbatim
         CASE
           WHEN published_date IS NULL OR attributes.dates IS NULL OR size(attributes.dates) = 0 OR NOT coalesce(attributes.publicationYear BETWEEN 1900 AND year(current_date()), false) THEN NULL
           WHEN year(published_date) > CAST(attributes.publicationYear AS INT) THEN '126_late'
           WHEN array_min(transform(filter(attributes.dates, d -> coalesce(lower(d.dateType) = 'issued' AND NOT coalesce(lower(native_id) LIKE '10.17026/%', false), false) AND coalesce(try_cast(d.date AS DATE) >= DATE'1900-01-01' AND try_cast(d.date AS DATE) < published_date AND (length(trim(d.date)) >= 10 OR (length(trim(d.date)) >= 7 AND trunc(try_cast(d.date AS DATE), 'MM') < trunc(published_date, 'MM')) OR year(try_cast(d.date AS DATE)) < year(published_date)), false)), d -> named_struct('y', year(try_cast(d.date AS DATE)), 'm', CASE WHEN length(trim(d.date)) >= 7 THEN month(try_cast(d.date AS DATE)) ELSE 13 END, 'd', CASE WHEN length(trim(d.date)) >= 10 THEN day(try_cast(d.date AS DATE)) ELSE 32 END, 'x', try_cast(d.date AS DATE)))).x IS NOT NULL AND NOT exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('issued', 'available', 'copyrighted') OR (lower(d.dateType) = 'created' AND coalesce(lower(native_id) LIKE '10.25642/%', false)), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) THEN '2947_issued'
           WHEN year(published_date) < CAST(attributes.publicationYear AS INT) AND coalesce(attributes.types.resourceTypeGeneral IN ('Dataset', 'PhysicalObject', 'Image', 'Collection', 'Sound', 'Audiovisual', 'Film', 'Model', 'Software', 'Workflow', 'ComputationalNotebook', 'InteractiveResource', 'Instrument', 'Service', 'Event', 'Other'), false) AND NOT exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('issued', 'available', 'copyrighted') OR (lower(d.dateType) = 'created' AND coalesce(lower(native_id) LIKE '10.25642/%', false)), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) AND (exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('collected', 'coverage', 'valid', 'updated', 'accepted', 'other'), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) OR (coalesce((lower(native_id) LIKE '10.34847/%' OR lower(native_id) LIKE '10.18730/%'), false) AND exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('created'), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)))) THEN '2947_nonpaper'
           WHEN year(published_date) = CAST(attributes.publicationYear AS INT) AND NOT exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('issued', 'available', 'copyrighted') OR (lower(d.dateType) = 'created' AND coalesce(lower(native_id) LIKE '10.25642/%', false)), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) AND NOT exists(attributes.dates, d -> coalesce(lower(d.dateType) = 'submitted', false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) AND exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('collected', 'coverage', 'valid'), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) AND array_min(transform(filter(attributes.dates, d -> coalesce(coalesce((lower(d.dateType) IN ('issued', 'available', 'copyrighted') AND NOT (lower(d.dateType) = 'issued' AND coalesce(lower(native_id) LIKE '10.17026/%', false))) OR (lower(d.dateType) = 'created' AND coalesce(lower(native_id) LIKE '10.25642/%', false)), false), false) AND coalesce(year(try_cast(d.date AS DATE)) = CAST(attributes.publicationYear AS INT) AND try_cast(d.date AS DATE) > published_date AND try_cast(d.date AS DATE) <= current_date(), false)), d -> named_struct('y', year(try_cast(d.date AS DATE)), 'm', CASE WHEN length(trim(d.date)) >= 7 THEN month(try_cast(d.date AS DATE)) ELSE 13 END, 'd', CASE WHEN length(trim(d.date)) >= 10 THEN day(try_cast(d.date AS DATE)) ELSE 32 END, 'x', try_cast(d.date AS DATE)))).x IS NOT NULL THEN '2994_sameyear'
           WHEN year(published_date) < CAST(attributes.publicationYear AS INT) AND NOT exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('issued', 'available', 'copyrighted') OR (lower(d.dateType) = 'created' AND coalesce(lower(native_id) LIKE '10.25642/%', false)), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) AND (exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('collected', 'coverage', 'valid'), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) OR (year(published_date) = CAST(attributes.publicationYear AS INT) - 1 AND exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('submitted', 'accepted', 'created'), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)))) THEN
             CASE WHEN exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('collected', 'coverage', 'valid'), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) THEN '126_content' ELSE '126_prepub1' END
           WHEN coalesce(lower(native_id) LIKE '10.2210/pdb%', false) AND exists(attributes.dates, d -> coalesce(lower(d.dateType) = 'submitted', false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) AND NOT exists(attributes.dates, d -> coalesce(lower(d.dateType) IN ('issued', 'available', 'copyrighted') OR (lower(d.dateType) = 'created' AND coalesce(lower(native_id) LIKE '10.25642/%', false)), false) AND coalesce(try_cast(d.date AS DATE) = published_date, false)) AND array_min(transform(filter(attributes.dates, d -> coalesce(lower(d.dateType) = 'available', false) AND coalesce(try_cast(d.date AS DATE) > published_date AND try_cast(d.date AS DATE) <= current_date(), false)), d -> named_struct('y', year(try_cast(d.date AS DATE)), 'm', CASE WHEN length(trim(d.date)) >= 7 THEN month(try_cast(d.date AS DATE)) ELSE 13 END, 'd', CASE WHEN length(trim(d.date)) >= 10 THEN day(try_cast(d.date AS DATE)) ELSE 32 END, 'x', try_cast(d.date AS DATE)))).x IS NOT NULL THEN '3030_pdb'
         END AS rule
  FROM withdates
)
SELECT lt.native_id_namespace, lt.native_id, n.py AS publication_year,
       lt.published_date AS fix_old_date, make_date(n.py, 1, 1) AS fix_new_date,
       '2091_nodates' AS rule, current_timestamp() AS built_at
FROM lt JOIN nodates n ON n.native_id = lt.native_id
LEFT ANTI JOIN back_issue b ON b.native_id_namespace = lt.native_id_namespace AND b.native_id = lt.native_id
                            AND (b.moves OR b.year <> n.py)
WHERE n.py BETWEEN 1900 AND year(current_date())
  AND year(lt.published_date) > n.py
  AND lt.published_date = n.reg_date
UNION ALL
SELECT f.native_id_namespace, f.native_id, f.publication_year, f.fix_old_date, f.fix_new_date, f.rule, current_timestamp() AS built_at
FROM fix126 f
LEFT ANTI JOIN back_issue b ON b.native_id_namespace = f.native_id_namespace AND b.native_id = f.native_id
                            AND b.year <> year(f.fix_new_date)
WHERE f.fix_new_date IS NOT NULL AND f.fix_new_date <> f.fix_old_date
UNION ALL
SELECT b.native_id_namespace, b.native_id, b.publication_year, b.fix_old_date, b.fix_new_date, '3338_tue' AS rule,
       current_timestamp() AS built_at
FROM back_issue b
LEFT ANTI JOIN fix126 f ON f.native_id_namespace = b.native_id_namespace AND f.native_id = b.native_id
                        AND f.fix_new_date <> f.fix_old_date AND year(f.fix_new_date) = b.year
WHERE b.moves

-- COMMAND ----------

SELECT rule, count(*) AS rows, count(DISTINCT native_id_namespace, native_id) AS keys,
       count_if(native_id LIKE '10.25582/%') AS emsl, min(publication_year) AS min_py, max(publication_year) AS max_py
FROM openalex.works.datacite_publication_year_fix
GROUP BY rule
