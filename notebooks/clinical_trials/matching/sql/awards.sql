-- Clinical trials matching (oxjob #3260): grant numbers the registry lists -> awards (openalex.awards.awards_api), and
-- the trial's funders. Only explicit statements (SCHEMA § 3.4, § 11): a number with no unique award stays unmatched, and a
-- sponsor or collaborator is a funder only when it is itself a public or charity funder (trial_funders.csv), never because
-- it is a company, a university or a hospital.
--   nih_core    an NIH number (type NIH, or any grant id carrying an NIH core: activity + institute + serial, the
--               pattern the awards routes use) -> the one award whose number IS that core (NIH RePORTER core projects)
--   nih_full    no core award: the full number (type digit, support year) equals one award's number (FDA, CDC yearly)
--   funder_number  OTHER_GRANT: the domain names exactly one funder (display name or alternate title, case folded),
--               and exactly one of that funder's awards has the same number (letters and digits only, upper case);
--               an award from a primary source wins over ones built from paper acknowledgements
CREATE OR REPLACE TABLE __P__grant_decisions CLUSTER BY (registration_number) AS
WITH g AS (
  SELECT gs.*, upper(regexp_replace(raw_id, '[^A-Za-z0-9]', '')) AS num,
    nullif(regexp_extract(upper(regexp_replace(raw_id, '[^A-Za-z0-9]', '')), '([A-Z][A-Z0-9]{2}[A-Z]{2}[0-9]{6})', 1), '') AS core,
    lower(trim(domain)) AS dom
  FROM __P__grant_slots gs
),
aw AS (
  SELECT id, funder_id, provenance, upper(regexp_replace(funder_award_id, '[^A-Za-z0-9]', '')) AS num,
    coalesce(provenance RLIKE '(work_funders|work\\.grants|pdf|fulltext)', true) AS from_papers   -- unknown: not primary
  FROM openalex.awards.awards_api WHERE funder_award_id IS NOT NULL
),
core_awards AS (SELECT num, min(id) AS award_id, count(*) AS n FROM aw WHERE provenance = 'nih_exporter' GROUP BY 1),
full_awards AS (SELECT num, min(id) AS award_id, count(*) AS n FROM aw WHERE NOT from_papers GROUP BY 1),
fname AS (   -- every funder name (display name + alternate titles), case folded, naming one funder only
  SELECT nm, min(id) AS funder_id FROM (
    SELECT id, lower(trim(display_name)) AS nm FROM openalex.funders.funders_api
    UNION SELECT id, lower(trim(t)) FROM openalex.funders.funders_api LATERAL VIEW explode(coalesce(alternate_titles, array())) x AS t)
  WHERE length(nm) >= 3 GROUP BY 1 HAVING count(DISTINCT id) = 1
),
fnum AS (
  SELECT funder_id, num, min_by(id, (from_papers, id)) AS award_id,
    count_if(NOT from_papers) AS n_primary, count(*) AS n
  FROM aw WHERE length(num) >= 4 GROUP BY 1, 2
),
m AS (
  SELECT g.*,
    CASE WHEN g.core IS NOT NULL AND c.n = 1 THEN c.award_id END AS core_award,
    CASE WHEN g.core IS NOT NULL AND f.n = 1 AND g.num <> g.core THEN f.award_id END AS full_award,
    fn.funder_id AS domain_funder,
    CASE WHEN fnum.n = 1 OR fnum.n_primary = 1 THEN fnum.award_id END AS funder_award
  FROM g
  LEFT JOIN core_awards c ON c.num = g.core
  LEFT JOIN full_awards f ON f.num = g.num
  LEFT JOIN fname fn ON fn.nm = g.dom
  LEFT JOIN fnum ON fnum.funder_id = fn.funder_id AND fnum.num = g.num
)
SELECT registry, registration_number, position, raw_id, type, domain,
  coalesce(core_award, full_award, CASE WHEN type = 'OTHER_GRANT' THEN funder_award END) AS award_id,
  CASE WHEN core_award IS NOT NULL THEN 'nih_core' WHEN full_award IS NOT NULL THEN 'nih_full'
       WHEN type = 'OTHER_GRANT' AND funder_award IS NOT NULL THEN 'funder_number' END AS method,
  CASE WHEN coalesce(core_award, full_award, CASE WHEN type = 'OTHER_GRANT' THEN funder_award END) IS NOT NULL THEN 'matched'
       WHEN type = 'OTHER_GRANT' AND core IS NULL AND domain_funder IS NULL THEN 'funder_unknown'
       ELSE 'no_match' END AS status
FROM m
;
SELECT type, status, method, count(*) AS n FROM __P__grant_decisions GROUP BY 1, 2, 3 ORDER BY 1, 4 DESC
;
-- Funders: each matched award's own funder (works serve one funder per explicit statement and add no ancestors), and
-- the NIH institute an NIH number names (SCHEMA § 6: explicit even when OpenAlex holds no award for the number). The
-- institute code (the core's 4th-5th letters: EY, HL, CA...) -> funder comes from a fixed, judged list
-- (nih_institute_funders.csv, the pin __NIH_INSTITUTES__): a code not on it names no funder. Then the names on the reviewed
-- list (trial_funders.csv; by name only, a registry's own funder numbers are never read): those the registry's funding
-- field prints (funding_field), and sponsors and collaborators that are themselves public or charity funders (sponsor).
-- A merged funder is served as the one it merged into.
CREATE OR REPLACE TABLE __P__funder_decisions CLUSTER BY (registration_number) AS
WITH ic AS (__NIH_INSTITUTES__),
fm AS (SELECT funder_id, coalesce(merge_into_id, funder_id) AS live_id FROM openalex.funders.funders),
f AS (
  SELECT d.registry, d.registration_number, a.funder_id, 'award' AS via, d.position
  FROM __P__grant_decisions d JOIN openalex.awards.awards_api a ON a.id = d.award_id WHERE d.status = 'matched'
  UNION ALL
  SELECT g.registry, g.registration_number, ic.funder_id, 'nih_number', g.position
  FROM (SELECT *, nullif(regexp_extract(upper(regexp_replace(raw_id, '[^A-Za-z0-9]', '')), '([A-Z][A-Z0-9]{2}[A-Z]{2}[0-9]{6})', 1), '') AS core
        FROM __P__grant_slots WHERE type = 'NIH') g
  JOIN ic ON ic.ic = substr(g.core, 4, 2)
  UNION ALL
  SELECT s.registry, s.registration_number, r.funder_id, 'funding_field', CAST(NULL AS INT)
  FROM __P__funder_slots s JOIN __P__reviewed_funders r ON r.printed_as = 'funder' AND r.name_key = regexp_replace(lower(s.raw_funder_name), '[^\\p{L}0-9]+', '')
  UNION ALL
  SELECT s.registry, s.registration_number, r.funder_id, 'sponsor', CAST(NULL AS INT)
  FROM __P__org_slots s JOIN __P__reviewed_funders r ON r.printed_as = 'sponsor' AND r.name_key = regexp_replace(lower(s.raw_name), '[^\\p{L}0-9]+', '')
  WHERE s.role <> 'site' AND coalesce(s.class, '') <> 'INDIV'
)
SELECT f.registry, f.registration_number, coalesce(fm.live_id, f.funder_id) AS funder_id,
  array_sort(collect_set(f.via)) AS via, array_sort(collect_set(f.position)) AS grant_positions
FROM f LEFT JOIN fm ON fm.funder_id = f.funder_id
JOIN openalex.funders.funders_api fa ON fa.id = coalesce(fm.live_id, f.funder_id)
GROUP BY 1, 2, 3
;
SELECT count(DISTINCT registration_number) AS registrations, count(*) AS pairs, count_if(array_contains(via, 'award')) AS via_award,
  count_if(array_contains(via, 'nih_number')) AS via_nih_number, count_if(array_contains(via, 'funding_field')) AS via_funding_field,
  count_if(array_contains(via, 'sponsor')) AS via_sponsor FROM __P__funder_decisions
