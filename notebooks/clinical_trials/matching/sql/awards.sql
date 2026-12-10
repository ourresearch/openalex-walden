-- Clinical trials matching (oxjob #3260): grant numbers the registry lists -> awards (openalex.awards.awards_api), and
-- the funders of the matched awards. Only explicit statements (SCHEMA § 3.4, § 11): a sponsor or collaborator is never a
-- funder by inference, and a number with no unique award stays unmatched.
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
    provenance RLIKE '(work_funders|work\\.grants|pdf|fulltext)' AS from_papers
  FROM openalex.awards.awards_api WHERE funder_award_id IS NOT NULL
),
core AS (SELECT num, min(id) AS award_id, count(*) AS n FROM aw WHERE provenance = 'nih_exporter' GROUP BY 1),
full AS (SELECT num, min(id) AS award_id, count(*) AS n FROM aw WHERE NOT from_papers GROUP BY 1),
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
  LEFT JOIN core c ON c.num = g.core
  LEFT JOIN full f ON f.num = g.num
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
