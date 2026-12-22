-- Clinical trials matching (oxjob #3260): the served tables #3257's gold reads through extra_inputs, keyed
-- (registry, registration_number, [role,] position), one row per processed slot (or registration, for awards and funders):
-- no row = not processed; a row with a null object = processed, nothing served (status says why); "registry gave none"
-- is silver's (no slot). Objects are shaped by the contract (ctm.contract_pins). Each match type serves only while its
-- switch is on (types_on): off, its objects are null and its statuses stay, for coverage counts.
-- Gold joins rows by match_key (contract/match_keys.md: registration, kind, printed name, context). Rows that share a key
-- (the same name and context printed twice in one record) always carry the same answer: when their decisions differ,
-- none is served (status key_conflict). A match whose entity is no longer live (merged or deleted since the matcher
-- answered) serves nothing: status target_gone. row_hash covers every column but run_date (and matched_at).
-- Clinical trials matching (oxjob #3260): the match key that joins a parsed registration to the matchers' output
-- (contract/match_keys.md, #3244): sha1(norm(registration id) 0x1F kind 0x1F norm(raw name) 0x1F norm(context)),
-- norm = NFKC, whitespace runs to one space, " ,.;" stripped at both ends, casefold. A copy of render_ctgov.match_key,
-- in Python so NFKC and casefold are exactly Python's (SQL lower() is not casefold: ß).
CREATE OR REPLACE FUNCTION __P__match_key(registration_id STRING, kind STRING, raw_name STRING, context STRING)
RETURNS STRING LANGUAGE PYTHON
COMMENT 'oxjob #3260: trials match key (contract/match_keys.md), a copy of render_ctgov.match_key'
AS $$
import hashlib
import re
import unicodedata


def norm(x):
    return re.sub(r"\s+", " ", unicodedata.normalize("NFKC", x or "")).strip(" ,.;").casefold()


return hashlib.sha1("\x1f".join([norm(registration_id), kind, norm(raw_name), norm(context)]).encode()).hexdigest()
$$
;
CREATE TABLE IF NOT EXISTS __OUT__institutions (registry STRING, registration_number STRING, role STRING, position INT,
  raw_institution_name STRING, city STRING, country_code STRING, institution __INST_T__, status STRING, method STRING,
  row_hash BIGINT, run_date DATE, match_key STRING)
CLUSTER BY (registration_number)
COMMENT 'oxjob #3260: trial sponsors, collaborators and sites -> institutions; one row per processed slot'
;
CREATE TABLE IF NOT EXISTS __OUT__authorships (registry STRING, registration_number STRING, position INT, raw_author_name STRING,
  author __AUTHOR_T__, institutions ARRAY<__INVINST_T__>, countries ARRAY<STRING>, affiliations ARRAY<__AFF_T__>,
  status STRING, affiliation_status STRING, method STRING, row_hash BIGINT, run_date DATE, match_key STRING)
CLUSTER BY (registration_number)
COMMENT 'oxjob #3260: trial officials -> authors and their affiliations -> institutions; one row per processed official'
;
CREATE TABLE IF NOT EXISTS __OUT__awards (registry STRING, registration_number STRING, awards ARRAY<__AWARD_T__>,
  grant_ids_listed INT, grant_ids_matched INT, row_hash BIGINT, run_date DATE)
CLUSTER BY (registration_number)
COMMENT 'oxjob #3260: grant numbers a trial registration lists -> awards; one row per processed registration'
;
CREATE TABLE IF NOT EXISTS __OUT__matches (match_key STRING, kind STRING, registration_id STRING, raw_name STRING,
  context STRING, id STRING, score DOUBLE, method STRING, status STRING, institution_ids ARRAY<STRING>, row_hash BIGINT,
  matched_at TIMESTAMP)
CLUSTER BY (match_key)
COMMENT 'oxjob #3260: one row per match key (contract/match_keys.md): printed sponsors, sites and officials -> OpenAlex ids'
;
CREATE TABLE IF NOT EXISTS __OUT__funders (registry STRING, registration_number STRING, funders ARRAY<__FUNDER_T__>,
  row_hash BIGINT, run_date DATE)
CLUSTER BY (registration_number)
COMMENT 'oxjob #3260: funders a trial registration states (matched awards, NIH numbers, its funding field, sponsors that are public or charity funders); one row per processed registration'
;
-- What this run serves
CREATE OR REPLACE TABLE __P__serve_institutions CLUSTER BY (registration_number) AS
WITH x AS (
  SELECT d.registry, d.registration_number, d.role, CAST(d.position AS INT) AS position, d.raw_institution_name, d.city, d.country_code,
    CASE WHEN (CASE WHEN d.role = 'site' THEN __ON_SITES__ ELSE __ON_SPONSORS__ END) AND d.status = 'matched' AND i.id IS NOT NULL
      THEN __INST_X__ END AS institution,
    CASE WHEN d.status = 'matched' AND i.id IS NULL THEN 'target_gone' ELSE d.status END AS status, d.method,
    __P__match_key(g.registration_id, CASE d.role WHEN 'lead-sponsor' THEN 'lead_sponsor' ELSE d.role END, d.raw_institution_name,
      CASE WHEN d.role = 'site' THEN concat(coalesce(s.city, ''), ', ', coalesce(s.country, '')) ELSE '' END) AS match_key
  FROM __P__org_decisions d LEFT JOIN openalex.institutions.institutions_api i ON i.id = d.institution_id
  JOIN __P__regs g USING (registry, registration_number) JOIN __P__org_slots s USING (registry, registration_number, role, position)
),
k AS (SELECT match_key, count(DISTINCT coalesce(institution.id, '-')) AS answers FROM x GROUP BY 1),
y AS (
  SELECT x.registry, x.registration_number, x.role, x.position, x.raw_institution_name, x.city, x.country_code,
    CASE WHEN k.answers = 1 THEN x.institution END AS institution,
    CASE WHEN k.answers > 1 THEN 'key_conflict' ELSE x.status END AS status, CASE WHEN k.answers = 1 THEN x.method END AS method,
    x.match_key
  FROM x JOIN k USING (match_key)
)
SELECT registry, registration_number, role, position, raw_institution_name, city, country_code, institution, status, method,
  xxhash64(to_json(struct(y.*))) AS row_hash, DATE'__RUN__' AS run_date, match_key
FROM y
;
CREATE OR REPLACE TABLE __P__serve_authorships CLUSTER BY (registration_number) AS
WITH inst AS (
  SELECT d.registry, d.registration_number, d.position,
    array_sort(collect_list(__INVINST_X__), (l, r) -> CASE WHEN l.id < r.id THEN -1 WHEN l.id > r.id THEN 1 ELSE 0 END) AS institutions,
    array_sort(collect_set(i.country_code)) AS countries
  FROM (SELECT a.registry, a.registration_number, a.position, iid
        FROM __P__affiliation_decisions a LATERAL VIEW explode(a.institution_ids) t AS iid) d
  JOIN openalex.institutions.institutions_api i ON i.id = d.iid
  WHERE __ON_AFFILIATIONS__ GROUP BY 1, 2, 3
),
b AS (
  SELECT d.registry, d.registration_number, CAST(d.position AS INT) AS position, d.raw_author_name,
    CASE WHEN __ON_AUTHORSHIPS__ AND d.status = 'matched' AND au.id IS NOT NULL THEN __AUTHOR_X__ END AS author,
    coalesce(inst.institutions, array()) AS institutions, filter(coalesce(inst.countries, array()), c -> c IS NOT NULL) AS countries,
    CASE WHEN a.affiliation IS NULL THEN array() ELSE array(named_struct('raw_affiliation_string', a.affiliation,
      'institution_ids', transform(coalesce(inst.institutions, array()), x -> x.id))) END AS affiliations,
    CASE WHEN d.status = 'matched' AND au.id IS NULL THEN 'target_gone' ELSE d.status END AS status,
    coalesce(a.status, 'none_printed') AS affiliation_status, array_join(d.methods, '+') AS method,
    __P__match_key(g.registration_id, 'investigator', d.raw_author_name, coalesce(a.affiliation, '')) AS match_key
  FROM __P__official_decisions d JOIN __P__regs g USING (registry, registration_number)
  LEFT JOIN openalex.authors.openalex_authors au ON au.id = d.author_id
  LEFT JOIN __P__affiliation_decisions a USING (registry, registration_number, position)
  LEFT JOIN inst USING (registry, registration_number, position)
  WHERE d.raw_author_name IS NOT NULL
),
k AS (   -- slots sharing a key must agree on the author and on the affiliation's institutions
  SELECT match_key, count(DISTINCT to_json(named_struct('a', author.id, 'i', transform(institutions, x -> x.id)))) AS answers
  FROM b GROUP BY 1),
y AS (
  SELECT b.registry, b.registration_number, b.position, b.raw_author_name, CASE WHEN k.answers = 1 THEN b.author END AS author,
    CASE WHEN k.answers = 1 THEN b.institutions ELSE array() END AS institutions,
    CASE WHEN k.answers = 1 THEN b.countries ELSE array() END AS countries,
    CASE WHEN k.answers = 1 THEN b.affiliations
      ELSE transform(b.affiliations, f -> named_struct('raw_affiliation_string', f.raw_affiliation_string,
        'institution_ids', CAST(array() AS ARRAY<STRING>))) END AS affiliations,
    CASE WHEN k.answers > 1 THEN 'key_conflict' ELSE b.status END AS status,
    CASE WHEN k.answers > 1 THEN 'key_conflict' ELSE b.affiliation_status END AS affiliation_status,
    CASE WHEN k.answers = 1 THEN b.method END AS method, b.match_key
  FROM b JOIN k USING (match_key)
)
SELECT registry, registration_number, position, raw_author_name, author, institutions, countries, affiliations, status,
  affiliation_status, method, xxhash64(to_json(struct(y.*))) AS row_hash, DATE'__RUN__' AS run_date, match_key
FROM y
;
CREATE OR REPLACE TABLE __P__serve_awards CLUSTER BY (registration_number) AS
WITH m AS (
  SELECT d.registry, d.registration_number,
    array_sort(collect_set(CASE WHEN __ON_AWARDS__ AND d.status = 'matched' AND aw.id IS NOT NULL THEN __AWARD_X__ END),
      (l, r) -> CASE WHEN l.id < r.id THEN -1 WHEN l.id > r.id THEN 1 ELSE 0 END) AS awards,
    CAST(count(*) AS INT) AS grant_ids_listed, CAST(count_if(d.status = 'matched' AND aw.id IS NOT NULL) AS INT) AS grant_ids_matched
  FROM __P__grant_decisions d LEFT JOIN openalex.awards.awards_api aw ON aw.id = d.award_id GROUP BY 1, 2
)
SELECT r.registry, r.registration_number, coalesce(m.awards, array()) AS awards, coalesce(m.grant_ids_listed, 0) AS grant_ids_listed,
  coalesce(m.grant_ids_matched, 0) AS grant_ids_matched,
  xxhash64(to_json(named_struct('r', r.registry, 'n', r.registration_number, 'a', coalesce(m.awards, array()),
    'l', coalesce(m.grant_ids_listed, 0), 'm', coalesce(m.grant_ids_matched, 0)))) AS row_hash,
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
  xxhash64(to_json(named_struct('r', r.registry, 'n', r.registration_number, 'f', coalesce(m.funders, array())))) AS row_hash,
  DATE'__RUN__' AS run_date
FROM __P__regs r LEFT JOIN m USING (registry, registration_number)
;
-- One row per match key (contract/match_keys.md), from the two tables above (one decision, two shapes): kind
-- lead_sponsor | collaborator | site | investigator; context = an investigator's printed affiliation, a site's
-- "city, country", "" for sponsors; id null = processed, nothing served (status says why). Investigators also carry
-- the institutions of their affiliation (institution_ids). The rows of a key agree on id; one whole row is kept.
CREATE OR REPLACE TABLE __P__serve_matches CLUSTER BY (match_key) AS
WITH o AS (
  SELECT si.match_key, CASE si.role WHEN 'lead-sponsor' THEN 'lead_sponsor' ELSE si.role END AS kind, g.registration_id,
    si.raw_institution_name AS raw_name,
    CASE WHEN si.role = 'site' THEN concat(coalesce(s.city, ''), ', ', coalesce(s.country, '')) ELSE '' END AS context,
    si.institution.id AS id, CAST(NULL AS DOUBLE) AS score, si.method, si.status, CAST(NULL AS ARRAY<STRING>) AS institution_ids
  FROM __P__serve_institutions si JOIN __P__regs g USING (registry, registration_number)
  JOIN __P__org_slots s USING (registry, registration_number, role, position)
  UNION ALL
  SELECT sa.match_key, 'investigator', g.registration_id, sa.raw_author_name, coalesce(o.affiliation, ''), sa.author.id,
    CAST(NULL AS DOUBLE), sa.method, sa.status, transform(sa.institutions, x -> x.id)
  FROM __P__serve_authorships sa JOIN __P__regs g USING (registry, registration_number)
  JOIN __P__official_slots o USING (registry, registration_number, position)
),
w AS (SELECT min_by(struct(o.*), to_json(struct(o.*))) AS r FROM o GROUP BY match_key)
SELECT r.*, xxhash64(to_json(r)) AS row_hash, current_timestamp() AS matched_at FROM w
