-- Map_Work_Ids 2/3, the location matcher: language-blind journal-page binds (oxjob #2619, NDL article index). An NDL article-index
-- record whose journal, volume / issue and pages match exactly one work at __V__ is that work, whatever language the work's title
-- is in. Japanese societies deposit English-only titles in Crossref and MAG often holds the English title, so the two share no
-- title words: on #2619's test (97,742 NDL records through this matcher, 30 Nov 2026) XGBoost minted ~3.4% of the records
-- OpenAlex already held beside their English-only copy. decisions.sql binds the work only where the model would mint (layer
-- lb_bind); a model bind is never overridden. On the test the rule bound 2,065 minted records: 125 of the 285 the matcher had
-- minted from the labelled pilot week (all to the labelled work), and 100 of 100 random binds read were the same article; where
-- the rule and Qwen both bound, they named the same work 20,209 times in 20,407 (the rest: OpenAlex holds the article twice)
-- (oxjobs #2619 work/lwm_test/, evidence/lwm_test_results.md).
-- Scope: NDL article-index records only (native id oai:ndlsearch.ndl.go.jp:R000000004-...), the feed it was measured on.
-- A pair qualifies when:
--   the work has a location in the record's journal (source id) and the same first page, publication years within 1;
--   a volume or issue number agrees (either field on either side: a running issue number, NDL's 通号, sits in OpenAlex's volume
--     field as often as in its issue field; NDL records carry it as the issue when there is no other issue number), no field
--     holds two different numbers (issue 3 vs 4 of one volume: monthly magazines restart page numbers every issue), and the last
--     page does not disagree; a matching last page alone is not enough (magazines without numbers repeat page runs);
--   title guard: when both titles carry Japanese script, character-bigram overlap >= 0.3 (same-language titles that differ are
--     different articles on one page); a work whose title has no Japanese script passes (the English-only copy);
--   a heading record (title containing 特集 / 講演録 / 誌上 / 紙上: NDL indexes a special feature's or lecture series' own heading
--     as an item, sharing its first page with the first piece) or a record spanning 40+ pages (a whole issue or feature) must
--     agree on the last page too.
-- A record binds only when exactly one work qualifies and no other record of the night claims that work.
CREATE OR REPLACE TABLE openalex.works.location_work_match_lb AS
WITH r AS (
  SELECT s.seed_id, r.source_id, year(r.published_date) AS yr, r.title,
    regexp_extract(r.volume, '([0-9]+)', 1) AS vol, regexp_extract(r.issue, '([0-9]+)', 1) AS iss,
    regexp_replace(regexp_extract(r.first_page, '([0-9]+)', 1), '^0+', '') AS fp,
    regexp_replace(regexp_extract(r.last_page, '([0-9]+)', 1), '^0+', '') AS lp,
    r.title RLIKE '特集|講演録|誌上|紙上' AS heading
  FROM openalex.works.location_work_match_seeds s
  JOIN openalex.works.location_work_match_records r
    ON r.provenance = s.provenance AND r.native_id_namespace = s.native_id_namespace AND r.native_id = s.native_id
  WHERE r.native_id LIKE 'oai:ndlsearch.ndl.go.jp:R000000004-%' AND r.source_id IS NOT NULL
    AND r.first_page RLIKE '[0-9]' AND r.published_date IS NOT NULL
),
w AS (
  SELECT w.id, w.publication_year AS yr, w.title, CAST(regexp_extract(l.source.id, '([0-9]+)$', 1) AS BIGINT) AS source_id,
    regexp_extract(w.biblio.volume, '([0-9]+)', 1) AS vol, regexp_extract(w.biblio.issue, '([0-9]+)', 1) AS iss,
    regexp_replace(regexp_extract(w.biblio.first_page, '([0-9]+)', 1), '^0+', '') AS fp,
    regexp_replace(regexp_extract(w.biblio.last_page, '([0-9]+)', 1), '^0+', '') AS lp
  FROM openalex.works.openalex_works VERSION AS OF __V__ w LATERAL VIEW explode(w.locations) e AS l
  WHERE l.source.id IS NOT NULL AND NOT (l.provenance <=> 'listing') -- oxjob #2755: a listing row (the journal PubMed names, no link) is our inference, never evidence
    AND w.biblio.first_page RLIKE '[0-9]'
    AND CAST(regexp_extract(l.source.id, '([0-9]+)$', 1) AS BIGINT) IN (SELECT DISTINCT source_id FROM r)
),
p AS (
  SELECT /*+ BROADCAST(r) */ DISTINCT r.seed_id, w.id AS work_id, r.title, w.title AS w_title, r.heading,
    -- the numbers each side gives for the issue (volume, issue; "0" is no number); a cross match counts (a running issue number
    -- sits in OpenAlex's volume field as often as in its issue field)
    size(array_intersect(filter(array(r.vol, r.iss), x -> x IS NOT NULL AND x NOT IN ('', '0')),
                         filter(array(w.vol, w.iss), x -> x IS NOT NULL AND x NOT IN ('', '0')))) > 0 AS num_agree,
    -- a clash: both sides fill the same field with different numbers (excused only when the record lacks the other field and
    -- its number is the work's other one: a running issue number the work keeps as its volume)
    (r.vol IS NOT NULL AND r.vol NOT IN ('', '0') AND w.vol IS NOT NULL AND w.vol NOT IN ('', '0') AND r.vol <> w.vol
       AND NOT (coalesce(r.iss, '') IN ('', '0') AND r.vol <=> w.iss))
      OR (r.iss IS NOT NULL AND r.iss NOT IN ('', '0') AND w.iss IS NOT NULL AND w.iss NOT IN ('', '0') AND r.iss <> w.iss
       AND NOT (coalesce(r.vol, '') IN ('', '0') AND r.iss <=> w.vol)) AS num_clash,
    -- a long span (40+ pages) is often a whole issue or a feature recorded as one item; it needs the last page to agree
    coalesce(CAST(r.lp AS INT) - CAST(r.fp AS INT) >= 40, false) AS long_span,
    CASE WHEN r.lp IS NULL OR r.lp = '' OR w.lp IS NULL OR w.lp = '' THEN 0 WHEN r.lp = w.lp THEN 1 ELSE -1 END AS l
  FROM r JOIN w ON w.source_id = r.source_id AND w.fp = r.fp AND abs(w.yr - r.yr) <= 1
),
g AS (
  SELECT seed_id, work_id,
    -- character bigrams of the titles, letters and digits only
    transform(sequence(1, greatest(length(a) - 1, 1)), k -> substr(a, k, 2)) AS ba,
    transform(sequence(1, greatest(length(b) - 1, 1)), k -> substr(b, k, 2)) AS bb,
    w_title RLIKE '[\\p{IsHiragana}\\p{IsKatakana}\\p{IsHan}]' AS w_ja
  FROM (SELECT seed_id, work_id, w_title,
          regexp_replace(lower(title), '[^\\p{L}\\p{N}]', '') AS a, regexp_replace(lower(w_title), '[^\\p{L}\\p{N}]', '') AS b
        FROM p WHERE num_agree AND NOT num_clash AND l >= 0 AND (NOT (heading OR long_span) OR l = 1))
),
ok AS (
  SELECT seed_id, work_id FROM g
  WHERE NOT coalesce(w_ja, false)
     OR size(array_intersect(array_distinct(ba), array_distinct(bb))) / size(array_union(array_distinct(ba), array_distinct(bb))) >= 0.3
),
one AS (SELECT seed_id, min(work_id) AS work_id FROM ok GROUP BY seed_id HAVING count(DISTINCT work_id) = 1)
SELECT o.seed_id, o.work_id FROM one o
WHERE o.work_id IN (SELECT work_id FROM one GROUP BY work_id HAVING count(*) = 1)
;
SELECT count(*) AS lb_seeds, count(DISTINCT work_id) AS works FROM openalex.works.location_work_match_lb
