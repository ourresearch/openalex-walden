-- Databricks notebook source
-- oxjob #2195: CyberLeninka feed. New CyberLeninka records get their journal and year from their own article page.
--
-- Why: CyberLeninka's OAI feed (oai_dc: title, creator, type, publisher, URL, but no journal, ISSN or date) puts every
-- article on the portal record S4306401404 'CyberLeninka', and about half come with no year. Each article page names its
-- journal, ISSN and year (citation_* meta tags). Waves 1-13 (13 Nov - 1 Dec 2026) moved ~560K works off the portal through
-- openalex.sources.article_page_journal_sources (read by CreateLocationsWithSources) and openalex.works.publication_date_fill
-- (read by CreateWorksBase), but ~650-1,300 visible works a day keep arriving. TaxiCab already reads their pages into
-- openalex.landing_page.meta_tags (Meta Tags Daily), so this feed binds them with no extra crawl.
--
-- Rule (oxjobs #2195 PLAN.md § Bar, 'Inflow feed', pre-registered 1 Dec 2026, v2 after outside review):
--   unit: a record on S4306401404 whose landing or PDF URL is a CyberLeninka article (https://cyberleninka.ru/article/n/<slug>)
--     and that has no row in the shared table. Page: TaxiCab's newest ok page for the slug (first citation_issn,
--     citation_journal_title, citation_publication_date's year).
--   journal, tier 'pair': the page's (journal title, ISSN) is a pair waves 1-13 decided, each behind its bar
--     (openalex.sources.cyberleninka_journal_pairs, frozen 1 Dec 2026: the feed's own rows never join it). Else tier 'issn':
--     exactly one journal-typed source holds the page ISSN (issns or issn_l). The two naming different sources: skipped (on
--     the 2,049 decided pairs the ISSN tier answers, it agreed 2,049 times). No title match, no new sources: a journal
--     OpenAlex lacks stays on the portal. A record whose slugs name different sources: skipped.
--   excluded: records the waves held (cyberleninka_feed_excluded).
--   year: a work with no publication year and no fill row gets 1 January of its CyberLeninka pages' year only when every one
--     of its CyberLeninka article slugs has a TaxiCab page giving a year, all the same, in 1900..this year
--     (fill_source 'cyberleninka-page', a year-precision fill).
-- Gates (fail before any write): over max_rows (job parameter, default 10,000) records or years in one run, a NULL or
-- duplicate key, a source that is not journal-typed, the pair or exclusion table missing or short, no CyberLeninka page
-- read by TaxiCab in 7 days, or under 80% of the last 7 days' CyberLeninka pages parsed (a markup change).
-- Writes are insert-only MERGEs (a key already present is never touched), then each written row is logged with the run time.
-- Shortcut: steps 1 and 3 rescan meta_tags' CyberLeninka rows and the yearless works each day (~30 s on an X-Large in
-- Dec 2026), make them incremental if that grows past a few minutes.
-- Revert one run (or all: drop the run_at filter):
--   MERGE INTO openalex.sources.article_page_journal_sources t USING (SELECT DISTINCT provenance, native_id, source_id FROM
--   openalex.sources.cyberleninka_feed_log WHERE kind = 'location' AND run_at = '<run_at>') s ON t.provenance = s.provenance
--   AND t.native_id = s.native_id AND t.source_id = s.source_id AND t.platform = 'cyberleninka' WHEN MATCHED THEN DELETE
--   MERGE INTO openalex.works.publication_date_fill t USING (SELECT DISTINCT work_id, make_date(year, 1, 1) AS d FROM
--   openalex.sources.cyberleninka_feed_log WHERE kind = 'year' AND run_at = '<run_at>') s ON t.work_id = s.work_id AND
--   t.fill_publication_date = s.d AND t.fill_source = 'cyberleninka-page' WHEN MATCHED THEN DELETE
--   The next End 2 End puts the records back on the portal. Stop the feed: pause jobs/cyberleninka_feed_daily.yaml.

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.sources.cyberleninka_journal_pairs (
  journal_title STRING, issn STRING, source_id BIGINT, rows_at_freeze BIGINT, frozen_at TIMESTAMP)
COMMENT 'oxjob #2195: (CyberLeninka page journal title, page ISSN) -> journal source, as waves 1-13 decided them (each wave behind its bar), frozen 1 Dec 2026. Read by notebooks/sources/FeedCyberLeninkaJournals.sql, never written by it.';

CREATE TABLE IF NOT EXISTS openalex.sources.cyberleninka_feed_excluded (
  provenance STRING, native_id STRING, reason STRING, added_at TIMESTAMP)
COMMENT 'oxjob #2195: CyberLeninka records the feed never binds (held by waves 1-13: a page ISSN that none of the title-matched source''s ISSNs equals, or a work with a copy on another journal). Read by notebooks/sources/FeedCyberLeninkaJournals.sql.';

CREATE TABLE IF NOT EXISTS openalex.sources.cyberleninka_feed_log (
  kind STRING, provenance STRING, native_id STRING, work_id BIGINT, source_id BIGINT, tier STRING, year INT, run_at TIMESTAMP)
COMMENT 'oxjob #2195: every row the CyberLeninka feed wrote (kind location: a row in openalex.sources.article_page_journal_sources, kind year: a row in openalex.works.publication_date_fill). Revert by these keys.';

-- COMMAND ----------

-- (1) The newest ok TaxiCab page of every CyberLeninka article slug.
CREATE OR REPLACE TABLE openalex.sources.cyberleninka_feed_pages AS
WITH m AS (
  SELECT lower(regexp_extract(native_id, '(?i)^https?://(?:www\\.)?cyberleninka\\.ru/article/n/([a-z0-9-]+)', 1)) AS slug, meta_tags, fetched_at
  FROM openalex.landing_page.meta_tags
  WHERE native_id LIKE 'https://cyberleninka.ru/article/n/%' AND status = 'ok'
    AND exists(meta_tags, t -> t LIKE '%citation_title%')
  QUALIFY row_number() OVER (PARTITION BY lower(regexp_extract(native_id, '(?i)^https?://(?:www\\.)?cyberleninka\\.ru/article/n/([a-z0-9-]+)', 1)) ORDER BY fetched_at DESC) = 1
),
p AS (
  SELECT slug,
    get(array_distinct(filter(transform(filter(meta_tags, t -> t RLIKE 'name="citation_issn"'),
        t -> upper(regexp_extract(t, 'content="\\s*([0-9]{4}-?[0-9]{3}[0-9Xx])\\s*"', 1))), x -> x <> '')), 0) AS issn_raw,
    nullif(trim(replace(replace(replace(replace(replace(regexp_extract(get(filter(meta_tags, t -> t RLIKE 'name="citation_journal_title"'), 0), 'content="([^"]*)"', 1), '&quot;', '"'), '&#39;', "'"), '&laquo;', '«'), '&raquo;', '»'), '&amp;', '&')), '') AS journal_title,
    try_cast(regexp_extract(get(filter(meta_tags, t -> t RLIKE 'name="citation_publication_date"'), 0), 'content="\\s*([0-9]{4})', 1) AS INT) AS year,
    fetched_at
  FROM m WHERE slug <> ''
)
SELECT slug,
  CASE WHEN issn_raw IS NULL THEN NULL WHEN issn_raw LIKE '%-%' THEN issn_raw ELSE concat(substr(issn_raw, 1, 4), '-', substr(issn_raw, 5)) END AS issn,
  journal_title, year, fetched_at
FROM p WHERE journal_title IS NOT NULL;

-- COMMAND ----------

-- (2) New journal rows: records on the portal with no row yet, bound by a decided pair or the page ISSN.
CREATE OR REPLACE TABLE openalex.sources.cyberleninka_feed_staging AS
WITH loc AS (
  SELECT l.provenance, l.native_id,
         coalesce(nullif(lower(regexp_extract(l.landing_page_url, '(?i)^https?://(?:www\\.)?cyberleninka\\.ru/article/n/([a-z0-9-]+)', 1)), ''),
                  nullif(lower(regexp_extract(l.pdf_url, '(?i)^https?://(?:www\\.)?cyberleninka\\.ru/article/n/([a-z0-9-]+)', 1)), '')) AS slug
  FROM openalex.works.locations_w_sources l
  WHERE l.source_id = 4306401404
),
new_loc AS (
  SELECT DISTINCT loc.provenance, loc.native_id, loc.slug FROM loc
  WHERE loc.slug IS NOT NULL AND loc.provenance IS NOT NULL AND loc.native_id IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM openalex.sources.article_page_journal_sources a WHERE a.provenance = loc.provenance AND a.native_id = loc.native_id)
    AND NOT EXISTS (SELECT 1 FROM openalex.sources.cyberleninka_feed_excluded e WHERE e.provenance = loc.provenance AND e.native_id = loc.native_id)
),
jsrc AS (
  SELECT id, array_distinct(transform(concat(coalesce(issns, array()), CASE WHEN issn_l IS NULL THEN array() ELSE array(issn_l) END), x -> upper(trim(x)))) AS issns
  FROM openalex.sources.sources WHERE type = 'journal'
),
pair AS (
  SELECT p.journal_title, p.issn, p.source_id FROM openalex.sources.cyberleninka_journal_pairs p JOIN jsrc s ON s.id = p.source_id
),
by_issn AS (
  SELECT i AS issn, min(id) AS source_id FROM jsrc LATERAL VIEW explode(issns) x AS i GROUP BY 1 HAVING count(DISTINCT id) = 1
),
cand AS (
  SELECT n.provenance, n.native_id, n.slug, pg.issn, pg.journal_title, pg.year AS page_year, pg.fetched_at,
         CASE WHEN pr.source_id IS NOT NULL THEN 'pair' ELSE 'issn' END AS tier,
         coalesce(pr.source_id, bi.source_id) AS source_id,
         pr.source_id IS NOT NULL AND bi.source_id IS NOT NULL AND pr.source_id <> bi.source_id AS tiers_disagree
  FROM new_loc n
  JOIN openalex.sources.cyberleninka_feed_pages pg ON pg.slug = n.slug
  LEFT JOIN pair pr ON pr.journal_title = pg.journal_title AND pr.issn <=> pg.issn
  LEFT JOIN by_issn bi ON bi.issn = pg.issn
),
keyed AS (
  -- one row per record: a record whose slugs disagree (or name no source) is skipped
  SELECT provenance, native_id FROM cand GROUP BY 1, 2
  HAVING count(DISTINCT source_id) = 1 AND count(*) = count(source_id) AND NOT bool_or(tiers_disagree)
)
SELECT c.provenance, c.native_id, c.source_id, CAST(4306401404 AS BIGINT) AS replaces_source_id,
       'cyberleninka' AS platform, c.issn, c.journal_title, c.fetched_at, 2195 AS oxjob, c.tier, c.slug, c.page_year
FROM cand c JOIN keyed k ON k.provenance = c.provenance AND k.native_id = c.native_id
QUALIFY row_number() OVER (PARTITION BY c.provenance, c.native_id ORDER BY c.fetched_at DESC, c.slug) = 1;

-- COMMAND ----------

-- (3) Years: works with no publication year (and no fill row) whose every CyberLeninka article slug has a page giving the
-- same year, in 1900..this year.
CREATE OR REPLACE TABLE openalex.works.cyberleninka_feed_year_staging AS
WITH t AS (
  SELECT DISTINCT w.id AS work_id, s.slug
  FROM openalex.works.openalex_works w LATERAL VIEW explode(w.locations) x AS l
  LATERAL VIEW explode(array(
      nullif(lower(regexp_extract(l.landing_page_url, '(?i)^https?://(?:www\\.)?cyberleninka\\.ru/article/n/([a-z0-9-]+)', 1)), ''),
      nullif(lower(regexp_extract(l.pdf_url, '(?i)^https?://(?:www\\.)?cyberleninka\\.ru/article/n/([a-z0-9-]+)', 1)), ''))) s AS slug
  WHERE w.publication_year IS NULL AND s.slug IS NOT NULL
)
SELECT t.work_id, make_date(min(pg.year), 1, 1) AS fill_publication_date, min(pg.year) AS year, count(*) AS pages
FROM t LEFT JOIN openalex.sources.cyberleninka_feed_pages pg ON pg.slug = t.slug
WHERE NOT EXISTS (SELECT 1 FROM openalex.works.publication_date_fill f WHERE f.work_id = t.work_id)
GROUP BY t.work_id
HAVING count(pg.year) = count(*) AND min(pg.year) = max(pg.year) AND min(pg.year) BETWEEN 1900 AND year(current_date());

-- COMMAND ----------

-- (4) Gates: nothing is written when one fails. The numbers first (kept, one row per run), then the checks.
CREATE OR REPLACE TABLE openalex.sources.cyberleninka_feed_gate AS
WITH recent AS (
  SELECT count(DISTINCT lower(regexp_extract(native_id, '(?i)^https?://(?:www\\.)?cyberleninka\\.ru/article/n/([a-z0-9-]+)', 1))) AS pages_read_7d,
         max(fetched_at) AS newest_page
  FROM openalex.landing_page.meta_tags
  WHERE native_id LIKE 'https://cyberleninka.ru/article/n/%' AND status = 'ok'
    AND exists(meta_tags, t -> t LIKE '%citation_title%')
    AND fetched_at >= current_timestamp() - INTERVAL 7 DAYS
),
parsed AS (SELECT count(*) AS pages_parsed_7d FROM openalex.sources.cyberleninka_feed_pages WHERE fetched_at >= current_timestamp() - INTERVAL 7 DAYS),
pairs AS (SELECT count(*) AS pairs FROM openalex.sources.cyberleninka_journal_pairs),
excl AS (SELECT count(*) AS excluded FROM openalex.sources.cyberleninka_feed_excluded),
st AS (
  SELECT count(*) AS records, count(DISTINCT provenance, native_id) AS record_keys,
         count_if(provenance IS NULL OR native_id IS NULL OR source_id IS NULL) AS null_keys,
         count_if(tier = 'pair') AS tier_pair, count_if(tier = 'issn') AS tier_issn, count(DISTINCT source_id) AS sources
  FROM openalex.sources.cyberleninka_feed_staging
),
nonjournal AS (
  SELECT count(*) AS non_journal FROM openalex.sources.cyberleninka_feed_staging s
  LEFT JOIN openalex.sources.sources j ON j.id = s.source_id AND j.type = 'journal' WHERE j.id IS NULL
),
yr AS (SELECT count(*) AS years FROM openalex.works.cyberleninka_feed_year_staging)
SELECT current_timestamp() AS checked_at, recent.pages_read_7d, recent.newest_page, parsed.pages_parsed_7d, pairs.pairs, excl.excluded,
       st.records, st.record_keys, st.null_keys, st.tier_pair, st.tier_issn, st.sources, nonjournal.non_journal, yr.years
FROM recent, parsed, pairs, excl, st, nonjournal, yr;

SELECT CASE
  WHEN pairs < 3000 THEN raise_error('cyberleninka feed: the decided-pair table is missing or short (expected >= 3,000 pairs)')
  WHEN excluded < 4871 THEN raise_error('cyberleninka feed: the exclusion table is missing or short (expected >= 4,871 records)')
  WHEN newest_page IS NULL OR pages_read_7d = 0 THEN raise_error('cyberleninka feed: TaxiCab has read no CyberLeninka page in 7 days')
  WHEN pages_parsed_7d < 0.8 * pages_read_7d
    THEN raise_error(concat('cyberleninka feed: only ', pages_parsed_7d, ' of ', pages_read_7d, ' CyberLeninka pages of the last 7 days parsed (markup change?)'))
  WHEN null_keys > 0 THEN raise_error('cyberleninka feed: a staging row has a NULL key or source')
  WHEN records <> record_keys THEN raise_error('cyberleninka feed: duplicate (provenance, native_id) in the staging rows')
  WHEN non_journal > 0 THEN raise_error('cyberleninka feed: a staging row names a source that is not journal-typed')
  WHEN records > coalesce(try_cast(:max_rows AS INT), 10000) OR years > coalesce(try_cast(:max_rows AS INT), 10000)
    THEN raise_error(concat('cyberleninka feed: ', records, ' records and ', years, ' years in one run, over max_rows. If planned, run with a higher max_rows.'))
  ELSE 'gates passed' END AS gates
FROM openalex.sources.cyberleninka_feed_gate;

-- COMMAND ----------

-- (5) Write (insert-only MERGEs: a key already present is never touched), then log what this run wrote.
DECLARE OR REPLACE VARIABLE feed_run_at TIMESTAMP;
SET VARIABLE feed_run_at = current_timestamp();

MERGE INTO openalex.sources.article_page_journal_sources t
USING openalex.sources.cyberleninka_feed_staging s
ON t.provenance = s.provenance AND t.native_id = s.native_id
WHEN NOT MATCHED THEN INSERT (provenance, native_id, source_id, replaces_source_id, platform, issn, journal_title, fetched_at, oxjob)
  VALUES (s.provenance, s.native_id, s.source_id, s.replaces_source_id, s.platform, s.issn, s.journal_title, s.fetched_at, s.oxjob);

MERGE INTO openalex.works.publication_date_fill t
USING openalex.works.cyberleninka_feed_year_staging y
ON t.work_id = y.work_id
WHEN NOT MATCHED THEN INSERT (work_id, fill_publication_date, fill_source, built_at)
  VALUES (y.work_id, y.fill_publication_date, 'cyberleninka-page', feed_run_at);

-- The log holds the staged rows now in the targets with this run's values (max_concurrent_runs 1, and no other job writes
-- CyberLeninka keys or these works' fills, so those are this run's inserts).
INSERT INTO openalex.sources.cyberleninka_feed_log
SELECT 'location', s.provenance, s.native_id, CAST(NULL AS BIGINT), s.source_id, s.tier, s.page_year, feed_run_at
FROM openalex.sources.cyberleninka_feed_staging s
WHERE EXISTS (SELECT 1 FROM openalex.sources.article_page_journal_sources a
              WHERE a.provenance = s.provenance AND a.native_id = s.native_id AND a.source_id = s.source_id AND a.platform = 'cyberleninka')
  AND NOT EXISTS (SELECT 1 FROM openalex.sources.cyberleninka_feed_log g
                  WHERE g.kind = 'location' AND g.provenance = s.provenance AND g.native_id = s.native_id);

INSERT INTO openalex.sources.cyberleninka_feed_log
SELECT 'year', CAST(NULL AS STRING), CAST(NULL AS STRING), y.work_id, CAST(NULL AS BIGINT), CAST(NULL AS STRING), y.year, feed_run_at
FROM openalex.works.cyberleninka_feed_year_staging y
WHERE EXISTS (SELECT 1 FROM openalex.works.publication_date_fill f
              WHERE f.work_id = y.work_id AND f.built_at = feed_run_at AND f.fill_source = 'cyberleninka-page');

-- COMMAND ----------

SELECT kind, tier, count(*) AS rows FROM openalex.sources.cyberleninka_feed_log WHERE run_at = feed_run_at GROUP BY ALL ORDER BY ALL;
