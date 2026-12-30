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
WITH c AS (   -- the trial's contacts as the contact route reads them (authors_decide.sql), when it is on: a contact added,
              -- dropped or put on the do-not-collect list changes the input hash, so the next nightly matches the trial again
  SELECT c.registry, c.registration_number,
    sha2(array_join(array_sort(collect_set(concat(lower(trim(c.person_name)), ' ', c.email))), ' '), 256) AS contacts
  FROM openalex_restricted.author_emails.clinical_trial_contact_emails c
  LEFT ANTI JOIN openalex_restricted.author_emails.seat_emails_suppress s ON s.email_sha256 = sha2(lower(trim(c.email)), 256)
  WHERE __CONTACT_ON__ AND c.email LIKE '%@%' AND c.person_name IS NOT NULL
  GROUP BY 1, 2
),
s AS (
  SELECT registry, registration_number, registration_id, study_type, start_date, registration_date, registry_last_updated,
    lead_sponsor, collaborators, sites, officials, secondary_ids, `references`, funders,
    xxhash64(to_json(struct(registration_id, study_type, start_date, registration_date, lead_sponsor, collaborators, sites,
      officials, secondary_ids, `references`, funders, c.contacts))) AS input_hash   -- no contacts: null, dropped by to_json
  FROM __SRC__ LEFT JOIN c USING (registry, registration_number)
  WHERE registration_number IS NOT NULL AND registration_id IS NOT NULL
    AND registry IN (__REGISTRIES__)   -- a registry whose links nobody has judged yet gets none (ctm.REGISTRIES)
)
SELECT s.* FROM s LEFT JOIN __P__inputs_seen v USING (registry, registration_number)
WHERE NOT __INCREMENTAL__ OR v.input_hash IS NULL OR v.input_hash <> s.input_hash OR s.registry_last_updated >= DATE'__SINCE__'
;
CREATE OR REPLACE TABLE __P__regs CLUSTER BY (registration_number) AS
SELECT registry, registration_number, registration_id, study_type, input_hash,
  year(start_date) AS start_year, year(registration_date) AS registration_year
FROM __P__src
;
-- A city's key: accents, hyphens and French "Cedex 9" folded away ("Saint-Étienne Cedex 2" = "St Etienne").
CREATE OR REPLACE FUNCTION __P__place_key(city STRING) RETURNS STRING
RETURN trim(regexp_replace(regexp_replace(translate(replace(replace(regexp_replace(lower(trim(city)), '[ -]+cedex.*$', ''), 'ß', 'ss'), 'œ', 'oe'),
  '__ACCENTED__', '__PLAIN__'), '[^\\p{L}0-9]+', ' '), '^(st|ste|saint|sainte|sankt) ', 'st '))
;
-- Where a city is, for sites: the middle of the coordinates registries print for its sites, read from every registration
-- (ClinicalTrials.gov prints them, ISRCTN, DRKS and ECLAIRE never do). A city with under three placed sites, or whose
-- sites lie far apart (two places with one name, or badly placed), is left out. Cities move a little as trials arrive:
-- the weekly full run carries that to unchanged registrations, as it does new matcher answers. A city no registry places
-- stands where ROR puts its institutions. listed: the reviewed cities of site_cities.csv (the pin __SITE_CITIES__), whose local
-- name ROR spells in English ("Köln") or which ClinicalTrials.gov itself puts elsewhere ("Roma" near Ferrara, "München"
-- near Berlin, half of "Milan" in Umbria): they stand where ROR puts the city. A site in one that prints coordinates keeps
-- them too: its institution may be near either (Frankfurt an der Oder is also "Frankfurt").
CREATE OR REPLACE TABLE __P__city_places AS
WITH ror AS (
  SELECT country_code, city, percentile_approx(lat, 0.5) AS lat, percentile_approx(lon, 0.5) AS lon,
    percentile_approx(lat, 0.9) - percentile_approx(lat, 0.1) < 0.3 AND percentile_approx(lon, 0.9) - percentile_approx(lon, 0.1) < 0.4 AS one_place
  FROM (SELECT country_code, __P__place_key(geo.city) AS city, try_cast(geo.latitude AS DOUBLE) AS lat, try_cast(geo.longitude AS DOUBLE) AS lon
        FROM openalex.institutions.institutions_api WHERE country_code IS NOT NULL AND trim(geo.city) <> '')
  WHERE lat IS NOT NULL AND lon IS NOT NULL GROUP BY 1, 2
),
printed AS (
  SELECT country_code, city, percentile_approx(lat, 0.5) AS lat, percentile_approx(lon, 0.5) AS lon, count(*) AS n,
    percentile_approx(lat, 0.95) - percentile_approx(lat, 0.05) < 0.3 AND percentile_approx(lon, 0.95) - percentile_approx(lon, 0.05) < 0.4 AS one_place
  FROM (SELECT l.country_code, __P__place_key(l.city) AS city, CAST(l.lat AS DOUBLE) AS lat, CAST(l.lon AS DOUBLE) AS lon
        FROM __SRC__ LATERAL VIEW explode(sites) t AS l
        WHERE l.lat IS NOT NULL AND l.lon IS NOT NULL AND trim(l.city) <> '' AND l.country_code IS NOT NULL)
  GROUP BY 1, 2 HAVING count(*) >= 3
),
listed AS (
  SELECT c.country_code, c.city, ror.lat, ror.lon FROM (__SITE_CITIES__) c
  JOIN ror ON ror.country_code = c.country_code AND ror.city = c.place
)
SELECT country_code, city, lat, lon, true AS listed FROM listed
UNION ALL
SELECT p.country_code, p.city, p.lat, p.lon, false FROM printed p LEFT ANTI JOIN listed l USING (country_code, city) WHERE p.one_place
UNION ALL
SELECT r.country_code, r.city, r.lat, r.lon, false FROM ror r LEFT ANTI JOIN listed l USING (country_code, city) LEFT ANTI JOIN printed p USING (country_code, city) WHERE r.one_place
;
-- Organisations: the lead sponsor (position 0), collaborators and sites. class is ClinicalTrials.gov's sponsor class
-- (INDIV = a person: never matched to an institution). ror: the ROR id ISRCTN prints beside a sponsor. A site printed
-- without coordinates takes its city's; one that prints them in a listed city has both (city_lat, city_lon).
CREATE OR REPLACE TABLE __P__org_slots CLUSTER BY (registration_number) AS
WITH r AS (SELECT * FROM __P__src)
SELECT registry, registration_number, 'lead-sponsor' AS role, 0 AS position, nullif(trim(lead_sponsor.raw_institution_name), '') AS raw_name,
  lead_sponsor.class AS class, CAST(NULL AS STRING) AS city, CAST(NULL AS STRING) AS state, CAST(NULL AS STRING) AS country,
  CAST(NULL AS STRING) AS country_code, CAST(NULL AS DOUBLE) AS lat, CAST(NULL AS DOUBLE) AS lon, lead_sponsor.ror AS ror,
  CAST(NULL AS DOUBLE) AS city_lat, CAST(NULL AS DOUBLE) AS city_lon
FROM r WHERE lead_sponsor IS NOT NULL
UNION ALL
SELECT registry, registration_number, 'collaborator', c.position, nullif(trim(c.raw_institution_name), ''), c.class, NULL, NULL, NULL, NULL, NULL, NULL, c.ror, NULL, NULL
FROM r LATERAL VIEW explode(collaborators) t AS c
UNION ALL
SELECT registry, registration_number, 'site', l.position, nullif(trim(l.raw_institution_name), ''), NULL, nullif(trim(l.city), ''),
  nullif(trim(l.state), ''), nullif(trim(l.country), ''), nullif(trim(l.country_code), ''),
  CASE WHEN l.lat IS NULL OR l.lon IS NULL THEN cp.lat ELSE CAST(l.lat AS DOUBLE) END,
  CASE WHEN l.lat IS NULL OR l.lon IS NULL THEN cp.lon ELSE CAST(l.lon AS DOUBLE) END, NULL,
  CASE WHEN cp.listed THEN cp.lat END, CASE WHEN cp.listed THEN cp.lon END
FROM (SELECT registry, registration_number, l FROM r LATERAL VIEW explode(sites) t AS l)
LEFT JOIN __P__city_places cp ON (cp.listed OR l.lat IS NULL OR l.lon IS NULL) AND cp.country_code = l.country_code AND cp.city = __P__place_key(l.city)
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
-- Who paid, as the registry's own funding field prints it (ISRCTN, DRKS; ClinicalTrials.gov has no such field)
CREATE OR REPLACE TABLE __P__funder_slots CLUSTER BY (registration_number) AS
SELECT s.registry, s.registration_number, f.position, trim(f.raw_funder_name) AS raw_funder_name
FROM __P__src s
LATERAL VIEW explode(s.funders) t AS f
WHERE trim(coalesce(f.raw_funder_name, '')) <> ''
;
-- The reviewed names, by letters and digits: which institution a printed sponsor means (sponsor_institutions.csv; a null
-- institution = none of ours), and which funder a printed funder or sponsor is (trial_funders.csv). A name whose institution
-- is no longer live links nowhere: the matcher's own answer to it is the one the review replaced.
CREATE OR REPLACE TABLE __P__reviewed_institutions AS
SELECT regexp_replace(lower(name), '[^\\p{L}0-9]+', '') AS name_key, institution_id FROM (__REVIEWED_INSTITUTIONS__)
;
CREATE OR REPLACE TABLE __P__reviewed_funders AS
SELECT DISTINCT regexp_replace(lower(name), '[^\\p{L}0-9]+', '') AS name_key, funder_id, printed_as FROM (__REVIEWED_FUNDERS__)
;
-- The trial's own papers, as the registry types them: ClinicalTrials.gov RESULT or DERIVED (BACKGROUND is other people's
-- reading), ISRCTN's and DRKS's results and protocol papers (their other publications may be anyone's). By PMID, else
-- DOI, through work_id_map and the merged-work map to the live work.
CREATE OR REPLACE TABLE __P__papers CLUSTER BY (registration_number) AS
WITH ref AS (
  SELECT DISTINCT s.registry, s.registration_number, nullif(regexp_extract(r.pmid, '([0-9]+)', 1), '') AS pmid, nullif(lower(trim(r.doi)), '') AS doi
  FROM __P__src s
  LATERAL VIEW explode(s.`references`) t AS r
  WHERE r.type IN ('RESULT', 'DERIVED', 'resultsarticle', 'interimresults', 'abstract', 'preprint', 'protocolarticle', 'protocolpreprint')
    OR (s.registry = 'drks' AND r.type IN ('result', 'studyabstract'))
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
  (SELECT count(*) FROM __P__funder_slots) AS funders_printed, (SELECT count(*) FROM __P__reviewed_institutions) AS reviewed_institutions,
  (SELECT count(*) FROM __P__reviewed_funders) AS reviewed_funders, (SELECT count(*) FROM __P__papers) AS paper_links
