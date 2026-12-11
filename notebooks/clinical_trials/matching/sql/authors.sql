-- Clinical trials matching (oxjob #3260): officials (overallOfficials) -> authors. Copied from Award Investigator Authors
-- (notebooks/awards/investigator_authors/: people.sql, routes.sql, shortlist.sql, decide.sql) and sharing its one
-- definition of "same name": its functions (openalex.awards.award_investigator_name_tokens, _family_keys, _names_agree) and every live
-- profile's name keys (openalex.awards.award_investigator_profile_names, rebuilt by that job each night).
-- Easy matches only (SCHEMA § 6): an official is linked when a trial signal and the name name one author:
--   linked_paper      on the trial's own papers (registry references typed RESULT or DERIVED), exactly one author
--                     whose name agrees (same-person rule 2), and no other official of the trial shares its key
--   name_institution  exactly one profile with the official's family key and full first name and an affiliation at
--                     the official's institution (or under it) in the window: 3 years before the start to 5 after
-- Two routes naming different authors: held (route_conflict). One author named for two officials of a trial printed
-- differently ("John A Smith", "John B Smith"): held; the same name printed twice (PI and chair) is one person.
--
-- People: a printed name cleaned of degrees and titles. ClinicalTrials.gov prints "First M Last, MD, PhD" (dots, stray
-- commas: "Glenn Jaffe,, MD"); a few print "Last, First" (read so only when the part before the comma is one word, or
-- particles and one word: "van der Berg, Jan", and the part after it reads as a given name: "Jonny, Sp.PD-KGH" has
-- none). Leading titles (Dr, Prof) are dropped. An all-capitals word after a
-- comma counts as a credential (FRCPC) unless the whole name is in capitals ("SMITH, JOHN"). Organisations and roles
-- printed as officials are skipped.
CREATE OR REPLACE TABLE __P__people CLUSTER BY (registration_number) AS
WITH orgs AS (   -- an official printed as the sponsor or a collaborator (an organisation, not a person; a person sponsor stays)
  SELECT DISTINCT registry, registration_number, lower(raw_name) AS nm FROM __P__org_slots
  WHERE role <> 'site' AND coalesce(class, '') <> 'INDIV' AND raw_name IS NOT NULL
),
o AS (
  SELECT s.*, coalesce(r.start_year, r.registration_year) AS y0, og.nm IS NOT NULL AS is_org,
    transform(split(regexp_replace(regexp_replace(coalesce(s.raw_author_name, ''), '(?i)^((dr|prof|professor|mr|mrs|ms|mx|sir|dame)[.]? +)+', ''), '[.]', ''), ','), x -> trim(x)) AS parts
  FROM __P__official_slots s JOIN __P__regs r USING (registry, registration_number)
  LEFT JOIN orgs og ON og.registry = s.registry AND og.registration_number = s.registration_number
    AND og.nm = lower(trim(s.raw_author_name))
),
d AS (  -- a part after the first comma made only of degrees, honours or credentials (MD, PhD, MPH, FRCPC, RN...)
  SELECT o.*, filter(slice(parts, 2, greatest(size(parts) - 1, 1)), x -> x <> '' AND size(filter(split(x, '[ /&]+'), t -> t <> ''
      AND NOT (upper(t) IN (__DEGREES__) OR (t RLIKE '^[A-Z]{2,6}$' AND get(parts, 0) <> upper(get(parts, 0)))))) > 0) AS name_rest
  FROM o
),
n AS (
  SELECT d.*,
    regexp_replace(get(parts, 0), '([ ]+(__DEGREES_RE__))+$', '') AS p0
  FROM d
),
lf AS (
  SELECT n.*, size(name_rest) >= 1 AND (size(split(trim(p0), ' +')) = 1
    OR p0 RLIKE '(?i)^((van|von|de|del|della|der|den|la|le|da|di|dos|das|du|st|ter|ten|el|al|bin|ibn) +)+[^ ]+$')
    AND (get(name_rest, 0) RLIKE '^[\\p{Lu}][\\p{Ll}]+([ -][\\p{Lu}][\\p{Ll}]*)*( [\\p{Lu}])?$'   -- "David", "Mary Ann", "John A"
      OR (get(parts, 0) = upper(get(parts, 0)) AND get(name_rest, 0) RLIKE '^[\\p{Lu}]+([ -][\\p{Lu}]+)*$')) AS last_first
  FROM n
),
k AS (
  SELECT lf.*,
    CASE WHEN last_first THEN p0 ELSE element_at(split(p0, ' +'), -1) END AS family_name,
    CASE WHEN last_first THEN regexp_replace(get(name_rest, 0), '(?i)^((dr|prof|professor|mr|mrs|ms|mx|sir|dame)[.]? +)+', '')
         ELSE array_join(slice(split(p0, ' +'), 1, greatest(size(split(p0, ' +')) - 1, 1)), ' ') END AS given_raw
  FROM lf
)
SELECT registry, registration_number, position, raw_author_name, role, affiliation, y0,
  CASE WHEN last_first OR size(split(trim(p0), ' +')) >= 2 THEN given_raw END AS given_name, family_name,
  lower(regexp_replace(concat_ws(' ', CASE WHEN last_first OR size(split(trim(p0), ' +')) >= 2 THEN given_raw END,
    family_name), '[^\\p{L}]+', ' ')) AS printed_name,
  openalex.awards.award_investigator_name_tokens(CASE WHEN last_first OR size(split(trim(p0), ' +')) >= 2 THEN given_raw END) AS gt,
  openalex.awards.award_investigator_name_tokens(family_name) AS ft, openalex.awards.award_investigator_family_keys(family_name) AS fam_keys,
  get(openalex.awards.award_investigator_name_tokens(CASE WHEN last_first OR size(split(trim(p0), ' +')) >= 2 THEN given_raw END), 0) AS given_key,
  is_org OR raw_author_name RLIKE '__NOT_A_PERSON_RE__' AS not_a_person,
  y0 - 3 AS lo, y0 + 5 AS hi
FROM k
;
CREATE OR REPLACE TABLE __P__people_keyed CLUSTER BY (registration_number) AS
SELECT p.*, concat(array_join(p.ft, ''), '|', coalesce(p.given_key, '')) AS person_key,
  coalesce(a.institution_ids, array()) AS insts
FROM __P__people p LEFT JOIN __P__affiliation_decisions a USING (registry, registration_number, position)
WHERE NOT p.not_a_person AND size(p.fam_keys) > 0 AND p.given_key IS NOT NULL
;
-- Route linked_paper: the trial's papers' authors (work_authors, live profiles with a name key)
CREATE OR REPLACE TABLE __P__routes CLUSTER BY (registration_number) AS
WITH pa AS (
  SELECT DISTINCT p.registry, p.registration_number, a.author_id
  FROM __P__papers p JOIN openalex.works.work_authors a ON a.work_id = p.work_id WHERE a.author_id IS NOT NULL
),
ek AS (SELECT registry, registration_number, position, person_key, given_key, k FROM __P__people_keyed LATERAL VIEW explode(fam_keys) t AS k),
ns AS (  -- another official of the trial shares the key + initial under a different first name: silent for both
  SELECT DISTINCT e.registry, e.registration_number, e.position FROM ek e
  JOIN (SELECT registry, registration_number, k, left(given_key, 1) AS gi FROM ek GROUP BY 1, 2, 3, 4
        HAVING count(DISTINCT CASE WHEN length(given_key) > 1 THEN given_key END) > 1) q
    ON q.registry = e.registry AND q.registration_number = e.registration_number AND q.k = e.k AND q.gi = left(e.given_key, 1)
),
lp AS (
  SELECT e.registry, e.registration_number, e.position, pa.author_id
  FROM ek e JOIN pa ON pa.registry = e.registry AND pa.registration_number = e.registration_number
  JOIN openalex.awards.award_investigator_profile_names pn ON pn.author_id = pa.author_id AND pn.last_key = e.k
  WHERE openalex.awards.award_investigator_names_agree(array(e.k), e.given_key, array(pn.last_key), pn.first_key)
  GROUP BY 1, 2, 3, 4
),
r_paper AS (
  SELECT l.registry, l.registration_number, l.position, min(l.author_id) AS author_id, 'linked_paper' AS method,
    to_json(named_struct('papers', count(*))) AS evidence
  FROM lp l LEFT ANTI JOIN ns ON ns.registry = l.registry AND ns.registration_number = l.registration_number AND ns.position = l.position
  GROUP BY 1, 2, 3 HAVING count(DISTINCT l.author_id) = 1
),
ei AS (   -- officials with a full first name and an institution, one row per (family key, institution)
  SELECT p.registry, p.registration_number, p.position, k, p.given_key, inst, p.lo, p.hi
  FROM __P__people_keyed p LATERAL VIEW explode(p.fam_keys) t AS k LATERAL VIEW explode(p.insts) t2 AS inst
  WHERE length(p.given_key) > 1 AND p.y0 IS NOT NULL
),
ai AS (   -- the profiles with those family keys: their institutions (and ancestors) with the years
  SELECT author_id, inst, array_distinct(flatten(collect_list(years))) AS years FROM (
    SELECT try_cast(regexp_extract(a.id, '([0-9]+)$', 1) AS BIGINT) AS author_id,
      try_cast(regexp_extract(l, '([0-9]+)$', 1) AS BIGINT) AS inst, af.years
    FROM openalex.authors.authors_api a LATERAL VIEW explode(coalesce(a.affiliations, array())) t AS af
    LATERAL VIEW explode(CASE WHEN size(af.institution.lineage) > 0 THEN af.institution.lineage ELSE array(af.institution.id) END) t2 AS l
    WHERE a.works_count > 0 AND size(coalesce(af.years, array())) > 0
      AND try_cast(regexp_extract(a.id, '([0-9]+)$', 1) AS BIGINT) IN (
        SELECT author_id FROM openalex.awards.award_investigator_profile_names WHERE last_key IN (SELECT k FROM ei)))
  GROUP BY 1, 2
),
sl AS (
  SELECT e.registry, e.registration_number, e.position, pn.author_id
  FROM ei e JOIN openalex.awards.award_investigator_profile_names pn ON pn.last_key = e.k AND pn.first_key = e.given_key
  JOIN ai ON ai.author_id = pn.author_id AND ai.inst = e.inst
  WHERE exists(ai.years, y -> y BETWEEN e.lo AND e.hi)
  GROUP BY 1, 2, 3, 4
),
r_inst AS (
  SELECT registry, registration_number, position, min(author_id) AS author_id, 'name_institution' AS method,
    to_json(named_struct('candidates', 1)) AS evidence
  FROM sl GROUP BY 1, 2, 3 HAVING count(DISTINCT author_id) = 1
)
SELECT * FROM r_paper UNION ALL SELECT * FROM r_inst
;
-- One decision per official slot, with a named status
CREATE OR REPLACE TABLE __P__official_decisions CLUSTER BY (registration_number) AS
WITH r AS (
  SELECT registry, registration_number, position, array_sort(collect_set(method)) AS methods,
    array_sort(collect_set(author_id)) AS authors, to_json(collect_list(named_struct('method', method, 'author_id', author_id,
      'evidence', evidence))) AS evidence
  FROM __P__routes GROUP BY 1, 2, 3
),
b AS (
  SELECT p.registry, p.registration_number, p.position, p.raw_author_name, p.not_a_person, p.given_key, p.fam_keys,
    trim(p.printed_name) AS person_key, r.methods, r.authors, r.evidence,
    CASE WHEN size(r.authors) = 1 THEN r.authors[0] END AS bound
  FROM __P__people p LEFT JOIN r USING (registry, registration_number, position)
),
x AS (SELECT b.*, size(collect_set(person_key) OVER (PARTITION BY registry, registration_number, bound)) AS bound_people FROM b)
SELECT registry, registration_number, position, raw_author_name,
  CASE WHEN bound IS NOT NULL AND bound_people = 1 THEN bound END AS author_id, methods, evidence,
  CASE WHEN not_a_person THEN 'not_a_person'
       WHEN size(fam_keys) = 0 OR given_key IS NULL THEN 'no_name_key'
       WHEN size(authors) > 1 THEN 'route_conflict'
       WHEN bound IS NOT NULL AND bound_people > 1 THEN 'guard_shared_author'
       WHEN bound IS NOT NULL THEN 'matched'
       ELSE 'no_match' END AS status
FROM x
;
SELECT status, array_join(methods, '+') AS methods, count(*) AS n FROM __P__official_decisions GROUP BY 1, 2 ORDER BY 3 DESC
