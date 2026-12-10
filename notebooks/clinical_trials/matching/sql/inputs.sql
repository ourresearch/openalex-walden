-- Clinical trials matching (oxjob #3260): this run's registrations and their printed slots, from silver (__SRC__,
-- openalex.clinical_trials.registrations: one row per registration, keyed (registry, registration_number)).
-- An incremental run (since_date set) takes only registrations the registry updated on or after it (registry_last_updated);
-- a full run takes all (the weekly full run also catches parser changes, new matcher answers, awards and profiles).
-- Positions are the indexes of the registry's printed lists, as silver gives them; gold joins on them.
CREATE OR REPLACE TABLE __P__regs CLUSTER BY (registration_number) AS
SELECT registry, registration_number, registration_id, study_type,
  year(start_date) AS start_year, year(registration_date) AS registration_year
FROM __SRC__
WHERE registration_number IS NOT NULL AND (NOT __INCREMENTAL__ OR registry_last_updated >= DATE'__SINCE__')
;
-- Organisations: the lead sponsor (position 0), collaborators and sites. class is ClinicalTrials.gov's sponsor class
-- (INDIV = a person: never matched to an institution).
CREATE OR REPLACE TABLE __P__org_slots CLUSTER BY (registration_number) AS
WITH r AS (SELECT s.* FROM __SRC__ s LEFT SEMI JOIN __P__regs g USING (registry, registration_number))
SELECT registry, registration_number, 'lead-sponsor' AS role, 0 AS position, trim(lead_sponsor.raw_institution_name) AS raw_name,
  lead_sponsor.class AS class, CAST(NULL AS STRING) AS city, CAST(NULL AS STRING) AS state, CAST(NULL AS STRING) AS country,
  CAST(NULL AS STRING) AS country_code, CAST(NULL AS DOUBLE) AS lat, CAST(NULL AS DOUBLE) AS lon
FROM r WHERE lead_sponsor IS NOT NULL
UNION ALL
SELECT registry, registration_number, 'collaborator', c.position, trim(c.raw_institution_name), c.class, NULL, NULL, NULL, NULL, NULL, NULL
FROM r LATERAL VIEW explode(collaborators) t AS c
UNION ALL
SELECT registry, registration_number, 'site', l.position, trim(l.raw_institution_name), NULL, trim(l.city), trim(l.state), trim(l.country), l.country_code,
  CAST(l.lat AS DOUBLE), CAST(l.lon AS DOUBLE)
FROM r LATERAL VIEW explode(sites) t AS l
;
-- Officials (overallOfficials): position = the index silver gives; the affiliation as printed.
CREATE OR REPLACE TABLE __P__official_slots CLUSTER BY (registration_number) AS
SELECT s.registry, s.registration_number, o.position, trim(o.raw_author_name) AS raw_author_name, o.role,
  nullif(trim(o.affiliation), '') AS affiliation
FROM __SRC__ s LEFT SEMI JOIN __P__regs g USING (registry, registration_number)
LATERAL VIEW explode(s.officials) t AS o
;
-- Grant numbers the registry lists (ClinicalTrials.gov secondary IDs of type NIH or OTHER_GRANT; domain names the funder)
CREATE OR REPLACE TABLE __P__grant_slots CLUSTER BY (registration_number) AS
SELECT s.registry, s.registration_number, CAST(pos AS INT) AS position, trim(x.id) AS raw_id, x.type, nullif(trim(x.domain), '') AS domain
FROM __SRC__ s LEFT SEMI JOIN __P__regs g USING (registry, registration_number)
LATERAL VIEW posexplode(s.secondary_ids) t AS pos, x
WHERE x.type IN ('NIH', 'OTHER_GRANT') AND trim(coalesce(x.id, '')) <> ''
;
-- The trial's own papers: references the registry types RESULT or DERIVED (BACKGROUND is other people's reading), by
-- PMID, through work_id_map and the merged-work map to the live work.
CREATE OR REPLACE TABLE __P__papers CLUSTER BY (registration_number) AS
WITH ref AS (
  SELECT DISTINCT s.registry, s.registration_number, regexp_extract(r.pmid, '([0-9]+)', 1) AS pmid
  FROM __SRC__ s LEFT SEMI JOIN __P__regs g USING (registry, registration_number)
  LATERAL VIEW explode(s.`references`) t AS r
  WHERE r.type IN ('RESULT', 'DERIVED') AND regexp_extract(coalesce(r.pmid, ''), '([0-9]+)', 1) <> ''
),
w AS (SELECT pmid, min(id) AS work_id FROM openalex.works.work_id_map WHERE pmid IS NOT NULL GROUP BY 1)
SELECT DISTINCT ref.registry, ref.registration_number, coalesce(m.merge_into_id, w.work_id) AS work_id
FROM ref JOIN w ON w.pmid = ref.pmid
LEFT JOIN (SELECT id, max(merge_into_id) AS merge_into_id FROM openalex.works.merged_work_ids_map GROUP BY 1) m ON m.id = w.work_id
;
SELECT (SELECT count(*) FROM __P__regs) AS regs, (SELECT count(*) FROM __P__org_slots) AS org_slots,
  (SELECT count(*) FROM __P__official_slots) AS officials, (SELECT count(*) FROM __P__grant_slots) AS grants,
  (SELECT count(*) FROM __P__papers) AS paper_links
