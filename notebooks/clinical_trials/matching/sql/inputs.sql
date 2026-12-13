-- Clinical trials matching (oxjob #3260): this run's registrations and their printed slots, from silver (__SRC__,
-- openalex.clinical_trials.registrations: one row per registration, keyed (registry, registration_number)).
-- Silver is read once (__P__src), so every slot table sees the same snapshot.
-- An incremental run (since_date set) takes the registrations whose inputs to matching changed since the last run that
-- saw them (input_hash vs __P__inputs_seen, written by merge.sql; new ones too), plus any the registry updated on or
-- after since_date. A full run takes all; the weekly full run also catches new matcher answers, awards and profiles.
-- Positions are the indexes of the registry's printed lists, as silver gives them.
CREATE TABLE IF NOT EXISTS __P__inputs_seen (registry STRING, registration_number STRING, input_hash BIGINT, run_date DATE)
CLUSTER BY (registration_number)
;
CREATE OR REPLACE TABLE __P__src CLUSTER BY (registration_number) AS
WITH s AS (
  SELECT registry, registration_number, registration_id, study_type, start_date, registration_date, registry_last_updated,
    lead_sponsor, collaborators, sites, officials, secondary_ids, `references`,
    xxhash64(to_json(struct(registration_id, study_type, start_date, registration_date, lead_sponsor, collaborators, sites,
      officials, secondary_ids, `references`))) AS input_hash
  FROM __SRC__ WHERE registration_number IS NOT NULL AND registration_id IS NOT NULL
)
SELECT s.* FROM s LEFT JOIN __P__inputs_seen v USING (registry, registration_number)
WHERE NOT __INCREMENTAL__ OR v.input_hash IS NULL OR v.input_hash <> s.input_hash OR s.registry_last_updated >= DATE'__SINCE__'
;
CREATE OR REPLACE TABLE __P__regs CLUSTER BY (registration_number) AS
SELECT registry, registration_number, registration_id, study_type, input_hash,
  year(start_date) AS start_year, year(registration_date) AS registration_year
FROM __P__src
;
-- Where a city is: the middle of the coordinates registries print for its sites, read from every registration.
-- ClinicalTrials.gov prints them, ISRCTN never does. A city with under three placed sites, or whose sites lie far apart
-- (two places with one name, or badly placed), is left out. Cities move a little as trials arrive: the weekly full run
-- carries that to unchanged registrations, as it does new matcher answers.
CREATE OR REPLACE TABLE __P__city_places AS
SELECT l.country_code, lower(trim(l.city)) AS city,
  percentile_approx(CAST(l.lat AS DOUBLE), 0.5) AS lat, percentile_approx(CAST(l.lon AS DOUBLE), 0.5) AS lon
FROM __SRC__ LATERAL VIEW explode(sites) t AS l
WHERE l.lat IS NOT NULL AND l.lon IS NOT NULL AND trim(l.city) <> '' AND l.country_code IS NOT NULL
GROUP BY 1, 2
HAVING count(*) >= 3 AND percentile_approx(CAST(l.lat AS DOUBLE), 0.95) - percentile_approx(CAST(l.lat AS DOUBLE), 0.05) < 0.3
  AND percentile_approx(CAST(l.lon AS DOUBLE), 0.95) - percentile_approx(CAST(l.lon AS DOUBLE), 0.05) < 0.4
;
-- Organisations: the lead sponsor (position 0), collaborators and sites. class is ClinicalTrials.gov's sponsor class
-- (INDIV = a person: never matched to an institution). ror: the ROR id ISRCTN prints beside a sponsor. A site printed
-- without coordinates takes its city's.
CREATE OR REPLACE TABLE __P__org_slots CLUSTER BY (registration_number) AS
WITH r AS (SELECT * FROM __P__src)
SELECT registry, registration_number, 'lead-sponsor' AS role, 0 AS position, nullif(trim(lead_sponsor.raw_institution_name), '') AS raw_name,
  lead_sponsor.class AS class, CAST(NULL AS STRING) AS city, CAST(NULL AS STRING) AS state, CAST(NULL AS STRING) AS country,
  CAST(NULL AS STRING) AS country_code, CAST(NULL AS DOUBLE) AS lat, CAST(NULL AS DOUBLE) AS lon, lead_sponsor.ror AS ror
FROM r WHERE lead_sponsor IS NOT NULL
UNION ALL
SELECT registry, registration_number, 'collaborator', c.position, nullif(trim(c.raw_institution_name), ''), c.class, NULL, NULL, NULL, NULL, NULL, NULL, c.ror
FROM r LATERAL VIEW explode(collaborators) t AS c
UNION ALL
SELECT registry, registration_number, 'site', l.position, nullif(trim(l.raw_institution_name), ''), NULL, nullif(trim(l.city), ''),
  nullif(trim(l.state), ''), nullif(trim(l.country), ''), nullif(trim(l.country_code), ''),
  coalesce(cp.lat, CAST(l.lat AS DOUBLE)), coalesce(cp.lon, CAST(l.lon AS DOUBLE)), NULL
FROM (SELECT registry, registration_number, l FROM r LATERAL VIEW explode(sites) t AS l)
LEFT JOIN __P__city_places cp ON (l.lat IS NULL OR l.lon IS NULL) AND cp.country_code = l.country_code AND cp.city = lower(trim(l.city))
;
-- Companies: industry sponsors of __COMPANY_MIN_TRIALS__+ trials, by letters and digits, so authors.sql knows an official
-- printed as one ("Bristol Myers Squibb", 64 trials) is not a person. Read from every registration, since a nightly run
-- holds only changed ones. People are industry sponsors too, on at most 5 trials each (11 Dec 2026; companies 16+).
CREATE OR REPLACE TABLE __P__company_names AS
SELECT regexp_replace(lower(o.nm), '[^\\p{L}0-9]+', '') AS nm
FROM (SELECT registry, registration_number,
        explode(concat(array(named_struct('nm', lead_sponsor.raw_institution_name, 'class', lead_sponsor.class)),
          transform(coalesce(collaborators, array()), c -> named_struct('nm', c.raw_institution_name, 'class', c.class)))) AS o
      FROM __SRC__)
WHERE o.class = 'INDUSTRY' AND o.nm IS NOT NULL
GROUP BY 1 HAVING count(DISTINCT struct(registry, registration_number)) >= __COMPANY_MIN_TRIALS__
;
-- Officials (overallOfficials): position = the index silver gives; the affiliation as printed, the ORCID as silver
-- normalises it (ISRCTN).
CREATE OR REPLACE TABLE __P__official_slots CLUSTER BY (registration_number) AS
SELECT s.registry, s.registration_number, o.position, nullif(trim(o.raw_author_name), '') AS raw_author_name, o.role,
  nullif(trim(o.affiliation), '') AS affiliation, nullif(trim(o.raw_orcid), '') AS raw_orcid
FROM __P__src s
LATERAL VIEW explode(s.officials) t AS o
;
-- Grant numbers the registry lists (ClinicalTrials.gov secondary IDs of type NIH or OTHER_GRANT; domain names the funder)
CREATE OR REPLACE TABLE __P__grant_slots CLUSTER BY (registration_number) AS
SELECT s.registry, s.registration_number, CAST(pos AS INT) AS position, trim(x.id) AS raw_id, x.type, nullif(trim(x.domain), '') AS domain
FROM __P__src s
LATERAL VIEW posexplode(s.secondary_ids) t AS pos, x
WHERE x.type IN ('NIH', 'OTHER_GRANT') AND trim(coalesce(x.id, '')) <> ''
;
-- The trial's own papers, as the registry types them: ClinicalTrials.gov RESULT or DERIVED (BACKGROUND is other people's
-- reading), ISRCTN's results and protocol papers (its otherpublications may be anyone's). By PMID, else DOI, through
-- work_id_map and the merged-work map to the live work.
CREATE OR REPLACE TABLE __P__papers CLUSTER BY (registration_number) AS
WITH ref AS (
  SELECT DISTINCT s.registry, s.registration_number, nullif(regexp_extract(r.pmid, '([0-9]+)', 1), '') AS pmid, nullif(lower(trim(r.doi)), '') AS doi
  FROM __P__src s
  LATERAL VIEW explode(s.`references`) t AS r
  WHERE r.type IN ('RESULT', 'DERIVED', 'resultsarticle', 'interimresults', 'abstract', 'preprint', 'protocolarticle', 'protocolpreprint')
),
w AS (
  SELECT ref.registry, ref.registration_number, coalesce(p.id, d.id) AS work_id
  FROM ref LEFT JOIN (SELECT pmid, min(id) AS id FROM openalex.works.work_id_map WHERE pmid IS NOT NULL GROUP BY 1) p ON p.pmid = ref.pmid
  LEFT JOIN (SELECT doi, min(id) AS id FROM openalex.works.work_id_map WHERE doi IN (SELECT doi FROM ref) GROUP BY 1) d ON d.doi = ref.doi
  WHERE coalesce(p.id, d.id) IS NOT NULL
)
SELECT DISTINCT w.registry, w.registration_number, coalesce(m.merge_into_id, w.work_id) AS work_id
FROM w
LEFT JOIN (SELECT id, max(merge_into_id) AS merge_into_id FROM openalex.works.merged_work_ids_map GROUP BY 1) m ON m.id = w.work_id
;
SELECT (SELECT count(*) FROM __P__regs) AS regs, (SELECT count(*) FROM __P__org_slots) AS org_slots,
  (SELECT count(*) FROM __P__official_slots) AS officials, (SELECT count(*) FROM __P__grant_slots) AS grants,
  (SELECT count(*) FROM __P__papers) AS paper_links
