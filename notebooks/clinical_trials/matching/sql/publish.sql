-- Clinical trials matching (oxjob #3260): the served tables #3257's gold reads through extra_inputs, keyed
-- (registry, registration_number, [role,] position), one row per processed slot (or registration, for awards and funders):
-- no row = not processed; a row with a null object = processed, nothing served (status says why); "registry gave none"
-- is silver's (no slot). Objects are shaped by the contract (ctm.contract_pins). Each match type serves only while its
-- switch is on (types_on): off, its objects are null and its statuses stay, for coverage counts.
-- Gold attaches a row only while the slot still prints the same raw name. A match whose entity is no longer live
-- (merged or deleted since the matcher answered) serves nothing: status target_gone.
CREATE TABLE IF NOT EXISTS __OUT__institutions (registry STRING, registration_number STRING, role STRING, position INT,
  raw_institution_name STRING, city STRING, country_code STRING, institution __INST_T__, status STRING, method STRING,
  row_hash BIGINT, run_date DATE)
CLUSTER BY (registration_number)
COMMENT 'oxjob #3260: trial sponsors, collaborators and sites -> institutions; one row per processed slot'
;
CREATE TABLE IF NOT EXISTS __OUT__authorships (registry STRING, registration_number STRING, position INT, raw_author_name STRING,
  author __AUTHOR_T__, institutions ARRAY<__INVINST_T__>, countries ARRAY<STRING>, affiliations ARRAY<__AFF_T__>,
  status STRING, affiliation_status STRING, method STRING, row_hash BIGINT, run_date DATE)
CLUSTER BY (registration_number)
COMMENT 'oxjob #3260: trial officials -> authors and their affiliations -> institutions; one row per processed official'
;
CREATE TABLE IF NOT EXISTS __OUT__awards (registry STRING, registration_number STRING, awards ARRAY<__AWARD_T__>,
  grant_ids_listed INT, grant_ids_matched INT, row_hash BIGINT, run_date DATE)
CLUSTER BY (registration_number)
COMMENT 'oxjob #3260: grant numbers a trial registration lists -> awards; one row per processed registration'
;
CREATE TABLE IF NOT EXISTS __OUT__funders (registry STRING, registration_number STRING, funders ARRAY<__FUNDER_T__>,
  row_hash BIGINT, run_date DATE)
CLUSTER BY (registration_number)
COMMENT 'oxjob #3260: funders a trial registration states (matched awards, NIH numbers); one row per processed registration'
;
-- What this run serves
CREATE OR REPLACE TABLE __P__serve_institutions CLUSTER BY (registration_number) AS
SELECT registry, registration_number, role, CAST(position AS INT) AS position, raw_institution_name, city, country_code, institution,
  status, method, xxhash64(to_json(named_struct('n', raw_institution_name, 'i', institution, 's', status, 'm', method))) AS row_hash,
  DATE'__RUN__' AS run_date
FROM (
  SELECT d.* EXCEPT (status), CASE WHEN d.status = 'matched' AND i.id IS NULL THEN 'target_gone' ELSE d.status END AS status,
    CASE WHEN (CASE WHEN d.role = 'site' THEN __ON_SITES__ ELSE __ON_SPONSORS__ END) AND d.status = 'matched' AND i.id IS NOT NULL
      THEN __INST_X__ END AS institution
  FROM __P__org_decisions d LEFT JOIN openalex.institutions.institutions_api i ON i.id = d.institution_id
)
;
CREATE OR REPLACE TABLE __P__serve_authorships CLUSTER BY (registration_number) AS
WITH inst AS (
  SELECT a.registry, a.registration_number, a.position,
    array_sort(collect_list(__INVINST_X__), (l, r) -> CASE WHEN l.id < r.id THEN -1 WHEN l.id > r.id THEN 1 ELSE 0 END) AS institutions,
    array_sort(collect_set(i.country_code)) AS countries
  FROM (SELECT a.registry, a.registration_number, a.position, iid
        FROM __P__affiliation_decisions a LATERAL VIEW explode(a.institution_ids) t AS iid) a
  JOIN openalex.institutions.institutions_api i ON i.id = a.iid
  WHERE __ON_AFFILIATIONS__ GROUP BY 1, 2, 3
),
b AS (
  SELECT d.registry, d.registration_number, CAST(d.position AS INT) AS position, d.raw_author_name,
    CASE WHEN __ON_AUTHORSHIPS__ AND d.status = 'matched' AND au.id IS NOT NULL THEN __AUTHOR_X__ END AS author,
    coalesce(inst.institutions, array()) AS institutions, filter(coalesce(inst.countries, array()), c -> c IS NOT NULL) AS countries,
    CASE WHEN a.affiliation IS NULL THEN array() ELSE array(named_struct('raw_affiliation_string', a.affiliation,
      'institution_ids', transform(coalesce(inst.institutions, array()), x -> x.id))) END AS affiliations,
    CASE WHEN d.status = 'matched' AND au.id IS NULL THEN 'target_gone' ELSE d.status END AS status,
    coalesce(a.status, 'none_printed') AS affiliation_status, array_join(d.methods, '+') AS method
  FROM __P__official_decisions d
  LEFT JOIN openalex.authors.openalex_authors au ON au.id = d.author_id
  LEFT JOIN __P__affiliation_decisions a USING (registry, registration_number, position)
  LEFT JOIN inst USING (registry, registration_number, position)
)
SELECT b.*, xxhash64(to_json(named_struct('n', raw_author_name, 'a', author, 'i', institutions, 'f', affiliations, 's', status,
  'as', affiliation_status, 'm', method))) AS row_hash, DATE'__RUN__' AS run_date
FROM b
;
CREATE OR REPLACE TABLE __P__serve_awards CLUSTER BY (registration_number) AS
WITH m AS (
  SELECT d.registry, d.registration_number,
    array_sort(collect_set(CASE WHEN __ON_AWARDS__ AND d.status = 'matched' THEN __AWARD_X__ END),
      (l, r) -> CASE WHEN l.id < r.id THEN -1 WHEN l.id > r.id THEN 1 ELSE 0 END) AS awards,
    CAST(count(*) AS INT) AS grant_ids_listed, CAST(count_if(d.status = 'matched') AS INT) AS grant_ids_matched
  FROM __P__grant_decisions d LEFT JOIN openalex.awards.awards_api aw ON aw.id = d.award_id GROUP BY 1, 2
)
SELECT r.registry, r.registration_number, coalesce(m.awards, array()) AS awards, coalesce(m.grant_ids_listed, 0) AS grant_ids_listed,
  coalesce(m.grant_ids_matched, 0) AS grant_ids_matched,
  xxhash64(to_json(named_struct('a', coalesce(m.awards, array()), 'l', coalesce(m.grant_ids_listed, 0), 'm', coalesce(m.grant_ids_matched, 0)))) AS row_hash,
  DATE'__RUN__' AS run_date
FROM __P__regs r LEFT JOIN m USING (registry, registration_number)
;
CREATE OR REPLACE TABLE __P__serve_funders CLUSTER BY (registration_number) AS
WITH m AS (
  SELECT d.registry, d.registration_number,
    array_sort(collect_set(__FUNDER_X__), (l, r) -> CASE WHEN l.id < r.id THEN -1 WHEN l.id > r.id THEN 1 ELSE 0 END) AS funders
  FROM __P__funder_decisions d JOIN openalex.funders.funders_api fu ON fu.id = d.funder_id
  WHERE __ON_FUNDERS__ GROUP BY 1, 2
)
SELECT r.registry, r.registration_number, coalesce(m.funders, array()) AS funders,
  xxhash64(to_json(coalesce(m.funders, array()))) AS row_hash, DATE'__RUN__' AS run_date
FROM __P__regs r LEFT JOIN m USING (registry, registration_number)
