-- Match_Locations_To_Works (oxjob #1668) 6/6: one decision per seed record for night __NIGHT__ (mode __MODE__), next to what
-- the nightly did. The model (strategy 2026-10-15): no candidate or XGBoost top < 0.01 -> mint; else bind Qwen's top when
-- p >= 0.910 (ep2_9b_old's held-out 99% point; 0.887 for ep2_9b until 2026-10-30), or when its p plus the p of the candidates
-- that are copies of it reaches 0.910 (qwen_copy_bind, location_work_match_copy_sums from WriteDecisions, 2026-11-01), else mint. No fallback (Casey 2026-10-26): every record at >= 0.01 has a Qwen score or the run has already failed,
-- with one named exception (Casey 2026-10-27): qwen_over_cap = the record's prompt fills the token cap before its first
-- candidate, so Qwen saw nothing to compare; it mints. A record with no Qwen row at all is qwen_missing and fails the night.
-- Same page (oxjob #2026, 2026-11-14): where the model would mint a repository record whose page sits on exactly one work through
-- its repository or MAG copy with the same title (location_work_match_pages, pages.sql), bind that work (layer page_bind); a model
-- bind is never overridden. Replay on night 11-14: the rule fired on 21,433 records; where the model bound, it picked the same work
-- for 20,926 of 20,980; the 453 it minted are the copies #2026's cleanups merged by hand.
-- Language-blind journal pages (oxjob #2619, 2026-11-30): where the model would mint an NDL article-index record whose journal,
-- volume / issue and pages match exactly one work (location_work_match_lb, lb.sql), bind that work (layer lb_bind), unless a model
-- or page bind already took that work tonight; a model bind is never overridden.
-- zbMATH veto (oxjob #2938, 2026-12-06): a zbMATH Open record (namespace zbmath) the model, page or lb layer would bind mints
-- instead (layer zbmath_veto) when the work is its translation twin (openalex.repo.zbmath_translation_twins, written by
-- notebooks/ingest/ZbmathOpen.py), or when both print a first page and they differ by more than 2 (unless the record's first page
-- or the work's is 0 or 1 (a placeholder, or article-level pagination), or zbMATH prints a first page past a last page of
-- the same length (a typo; a shorter last page, "50-5", is an abbreviated range and the first page stands),
-- or the work's every location is a repository copy with its own pagination); when the record is itself the translation ("...;
-- translation from ...") and its twin sits at the record's own volume and first page while the original prints another first
-- page, the twin is the record's own publication filed under the other journal, so it binds (re-gate on pilot 2, 7 Dec: 9 of 30
-- vetoes were right binds, 6 of these shapes). Where translation and original share their page numbers (Theory Probab. Appl.
-- 29 = Teor. Veroyatn. Primen. 29), volume and page can't tell them apart, so the veto stands in both directions. A translation, a
-- reprint or a paper in another proceedings is its own work; on the pilot every wrong bind of a 100-bind sample printed a
-- different first page, and on all 1,512 pilot binds the rule took 79, about 85% of them wrong binds (replay of night 12-06).
-- A model bind only ever names a work that existed before the run. cmp: same_bind / both_mint / other_work (both bind, different works) / model_mints
-- (the nightly binds, the model mints) / model_binds (the nightly mints or parks, the model binds). rule_pick = the model's work
-- is the title tier's own pick; emb_only = the model's work came only from the embedding neighbours.
CREATE TABLE IF NOT EXISTS openalex.works.location_work_match_decisions (
  night DATE, mode STRING, provenance STRING, native_id_namespace STRING, native_id STRING, seed_id BIGINT, prov STRING,
  nightly_decision STRING, nightly_work BIGINT, model_work BIGINT, layer STRING, xgb_work BIGINT, xgb_p DOUBLE,
  qwen_work BIGINT, qwen_p DOUBLE, cmp STRING, rule_pick INT, emb_only INT, model_version INT, adapter STRING,
  decided_at TIMESTAMP)
CLUSTER BY (night)
COMMENT 'Match Locations To Works (oxjob #1668): one row per record that reached the model, per night and mode; mode shadow = never applied'
;
DELETE FROM openalex.works.location_work_match_decisions WHERE night = DATE'__NIGHT__' AND mode = '__MODE__'
;
INSERT INTO openalex.works.location_work_match_decisions
WITH x AS (
  SELECT seed_id, max_by(cid, p_raw) AS x_cid, max(p_raw) AS x_p, max(model_version) AS model_version
  FROM openalex.works.location_work_match_xgb GROUP BY seed_id
),
q AS (
  SELECT seed_id, max_by(cid, struct(p, cid)) FILTER (WHERE p IS NOT NULL) AS q_cid, max(p) AS q_p, max(adapter) AS adapter, bool_or(over_cap) AS over_cap
  FROM openalex.works.location_work_match_qwen GROUP BY seed_id
),
d AS (
  SELECT s.seed_id, s.provenance, s.native_id_namespace, s.native_id, s.prov, s.decision, s.work_id AS nightly_work,
    CASE WHEN s.decision = 'title_bind' THEN s.work_id END AS nightly_bind,
    x.x_cid, x.x_p, q.q_cid, q.q_p, x.model_version, q.adapter, c.cid AS c_cid,
    CASE WHEN x.x_p IS NULL THEN 'no_candidates'
         WHEN x.x_p < 0.01 THEN 'xgb_mint'
         WHEN q.over_cap AND q.q_p IS NULL THEN 'qwen_over_cap'
         WHEN q.q_p IS NULL THEN 'qwen_missing'
         WHEN q.q_p >= 0.910 THEN 'qwen_bind'
         WHEN c.p_sum >= 0.910 THEN 'qwen_copy_bind'
         ELSE 'qwen_mint' END AS layer
  FROM openalex.works.location_work_match_seeds s
  LEFT JOIN x USING (seed_id) LEFT JOIN q USING (seed_id)
  LEFT JOIN openalex.works.location_work_match_copy_sums c ON c.seed_id = s.seed_id
),
p AS (
  SELECT d.* EXCEPT (layer), pg.work_id AS p_cid,
    CASE WHEN pg.work_id IS NOT NULL AND d.layer IN ('no_candidates', 'xgb_mint', 'qwen_over_cap', 'qwen_mint') THEN 'page_bind' ELSE d.layer END AS layer
  FROM d LEFT JOIN openalex.works.location_work_match_pages pg ON pg.seed_id = d.seed_id
),
mb AS (SELECT DISTINCT CASE layer WHEN 'qwen_bind' THEN q_cid WHEN 'qwen_copy_bind' THEN c_cid WHEN 'page_bind' THEN p_cid END AS work_id
       FROM p WHERE layer IN ('qwen_bind', 'qwen_copy_bind', 'page_bind')),
pl AS (
  SELECT p.* EXCEPT (layer), lb.work_id AS l_cid,
    CASE WHEN lb.work_id IS NOT NULL AND p.layer IN ('no_candidates', 'xgb_mint', 'qwen_over_cap', 'qwen_mint')
          AND lb.work_id NOT IN (SELECT work_id FROM mb) THEN 'lb_bind' ELSE p.layer END AS layer
  FROM p LEFT JOIN openalex.works.location_work_match_lb lb ON lb.seed_id = p.seed_id
),
m0 AS (
  SELECT pl.*, CASE layer WHEN 'qwen_bind' THEN q_cid WHEN 'qwen_copy_bind' THEN c_cid WHEN 'page_bind' THEN p_cid
                          WHEN 'lb_bind' THEN l_cid END AS model_work FROM pl
),
zk AS (
  -- each zbMATH record's own publication, read from its citation (zb_source) with any "; translation from / in ..." and
  -- "(to appear)" cut: the venue as letters only (accents folded), the first number after it (volume or year; not for books,
  -- whose first number is an ISBN), the first page of an "a-b (year)" range, the issue ("No. x," but not "Paper No."), a
  -- book's extent ("x, 203~p."), the year, and whether the record is itself a translation. The structured fields can't be
  -- used here: on a "translation from" record they carry the original's journal and pages.
  SELECT native_id, transl, is_book, yr,
    nullif(regexp_replace(translate(lower(regexp_extract(h, '^([^0-9]*)', 1)),
                                    'áàâäãåéèêëíìîïóòôöõúùûüçñşţșțčšžřěůýłńśźżőű', 'aaaaaaeeeeiiiiooooouuuucnststcszreuylnszzou'),
                          '[^a-z]', ''), '') AS venue,
    CASE WHEN NOT is_book THEN nullif(regexp_extract(h, '^[^0-9]*(\\d+)', 1), '') END AS hvol,
    try_cast(nullif(regexp_extract(h, ', (\\d{1,6})-\\d{1,6} \\(', 1), '') AS BIGINT) AS hfp,
    nullif(translate(regexp_replace(lower(regexp_extract(h, '(?:^|, )No\\. ([^,]+),', 1)), '\\s+', ''), '/', '-'), '') AS hiss,
    CASE WHEN is_book THEN try_cast(nullif(regexp_extract(h, '(\\d+)\\s*~?\\s*(?:p|S)\\.', 1), '') AS BIGINT) END AS ext,
    -- a book's publisher words: imprint words of 4+ letters, accents folded, less generic words and cities
    CASE WHEN is_book THEN array_except(
      filter(split(regexp_replace(translate(lower(h), 'áàâäãåéèêëíìîïóòôöõúùûüçñşţșțčšžřěůýłńśźżőű',
                                            'aaaaaaeeeeiiiiooooouuuucnststcszreuylnszzou'), '[^a-z]+', ' '), ' '), w -> length(w) >= 4),
      array('press', 'university', 'univ', 'publishing', 'publications', 'publishers', 'publ', 'verlag', 'isbn', 'editions',
            'edition', 'series', 'mathematics', 'mathematical', 'lecture', 'notes', 'york', 'london', 'berlin', 'paris',
            'boston', 'amsterdam', 'heidelberg', 'moskva', 'moscow', 'hbk', 'pbk', 'ebook')) END AS pub
  FROM (SELECT native_id, year(published_date) AS yr, coalesce(raw_native_type = 'book', false) AS is_book,
               lower(coalesce(zb_source, '')) LIKE '%translation from%' AS transl,
               regexp_replace(regexp_replace(zb_source, '(?i);\\s*translation (from|in)\\b.*$', ''),
                              '(?i)\\(?(to appear|in press)\\)?', '') AS h
        FROM openalex.repo.zbmath_parsed)
),
zs AS (
  -- zbMATH siblings (oxjob #2938, 2026-12-09): a work that already carries another zbMATH record (an earlier night's; the night's
  -- own seeds are left out) takes this one only if some sibling is the same publication by both citations: same translation
  -- status; volume, first page and issue equal where both print them; and the same venue (year within 1 unless both print a
  -- first page; a same-venue book of the same extent is a reissue at any year) or, for a book, the same extent within a
  -- year. A zbMATH-minted work has only its zbMATH location, which the page veto below treats as a repository copy and skips;
  -- on night 12-09, 25 of 50 read binds to such works were a translation, an original, another journal or another edition
  -- of the sibling's publication.
  SELECT m0.seed_id,
    bool_or(r.transl = s.transl
            AND coalesce(r.hvol = s.hvol, true) AND coalesce(r.hfp = s.hfp, true) AND coalesce(r.hiss = s.hiss, true)
            AND ((coalesce(r.venue = s.venue
                           OR size(filter(sequence(1, least(length(r.venue), length(s.venue))),
                                          i -> substr(r.venue, 1, i) = substr(s.venue, 1, i)))
                              >= 0.8 * least(length(r.venue), length(s.venue)), false)
                  AND ((r.hfp IS NOT NULL AND s.hfp IS NOT NULL) OR coalesce(abs(r.yr - s.yr) <= 1, false)
                       OR coalesce(r.ext = s.ext, false)))
                 OR (coalesce(r.ext = s.ext, false)
                     AND (coalesce(abs(r.yr - s.yr) <= 1, false) OR arrays_overlap(r.pub, s.pub))))) AS agree
  FROM m0
  JOIN openalex.works.location_work_ids l
    ON l.work_id = m0.model_work AND l.native_id_namespace = 'zbmath' AND l.native_id <> m0.native_id
  JOIN zk r ON r.native_id = m0.native_id
  JOIN zk s ON s.native_id = l.native_id
  WHERE m0.native_id_namespace = 'zbmath' AND m0.model_work IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM openalex.works.location_work_match_seeds sd
                    WHERE sd.native_id_namespace = 'zbmath' AND sd.native_id = l.native_id)
  GROUP BY m0.seed_id
),
zv AS (
  SELECT DISTINCT m0.seed_id
  FROM m0
  LEFT JOIN (SELECT native_id, nullif(trim(volume), '') AS zvol, try_cast(nullif(trim(last_page), '') AS BIGINT) AS zlp,
               zb_source LIKE '%translation from%' AS is_transl,
               try_cast(nullif(regexp_extract(zb_source, 'translation from .*?(\\d{1,6})(?:-\\d{1,6})? \\(\\d{4}\\)', 1), '') AS BIGINT) AS ofp,
               try_cast(coalesce(nullif(trim(first_page), ''),
                                 nullif(regexp_extract(zb_source, ', (\\d{1,6})-\\d{1,6} \\(\\d{4}\\)\\.?$', 1), '')) AS BIGINT) AS zfp
             FROM openalex.repo.zbmath_parsed) z ON z.native_id = m0.native_id
  LEFT JOIN (SELECT cid, try_cast(nullif(trim(max(first_page)), '') AS BIGINT) AS fp, max(volume) AS vol, max(w_repo) AS w_repo,
                    max(locations_count) AS n_loc
             FROM openalex.works.location_work_match_fw
             WHERE cid IN (SELECT model_work FROM m0 WHERE native_id_namespace = 'zbmath' AND model_work IS NOT NULL)
             GROUP BY cid) f ON f.cid = m0.model_work
  LEFT JOIN openalex.repo.zbmath_translation_twins t ON t.native_id = m0.native_id AND t.twin_work_id = m0.model_work
  LEFT JOIN zs ON zs.seed_id = m0.seed_id
  WHERE m0.native_id_namespace = 'zbmath' AND m0.model_work IS NOT NULL
    AND ((t.native_id IS NOT NULL AND NOT coalesce(z.is_transl AND z.ofp <> z.zfp AND z.zvol = f.vol AND z.zfp = f.fp, false))
         OR (z.zfp IS NOT NULL AND z.zfp > 1 AND f.fp IS NOT NULL AND f.fp > 1 AND abs(z.zfp - f.fp) > 2
             AND NOT (z.zlp IS NOT NULL AND z.zlp < z.zfp AND length(cast(z.zlp AS STRING)) = length(cast(z.zfp AS STRING)))
             AND NOT (f.n_loc > 0 AND f.w_repo >= f.n_loc))
         OR (zs.seed_id IS NOT NULL AND NOT coalesce(zs.agree, true)))
),
m AS (
  SELECT m0.* EXCEPT (layer, model_work),
    CASE WHEN zv.seed_id IS NOT NULL THEN 'zbmath_veto' ELSE m0.layer END AS layer,
    CASE WHEN zv.seed_id IS NULL THEN m0.model_work END AS model_work
  FROM m0 LEFT JOIN zv ON zv.seed_id = m0.seed_id
)
SELECT DATE'__NIGHT__', '__MODE__', m.provenance, m.native_id_namespace, m.native_id, m.seed_id, m.prov, m.decision, m.nightly_work,
  m.model_work, m.layer, m.x_cid, m.x_p, m.q_cid, m.q_p,
  CASE WHEN m.nightly_bind IS NOT NULL AND m.model_work = m.nightly_bind THEN 'same_bind'
       WHEN m.nightly_bind IS NULL AND m.model_work IS NULL THEN 'both_mint'
       WHEN m.nightly_bind IS NOT NULL AND m.model_work IS NOT NULL THEN 'other_work'
       WHEN m.nightly_bind IS NOT NULL THEN 'model_mints'
       ELSE 'model_binds' END,
  CAST(xb.is_bound AS INT),
  CAST(e.channels IS NOT NULL AND array_contains(e.channels, 'emb') AND size(e.channels) = 1 AS INT),
  m.model_version, m.adapter, current_timestamp()
FROM m
LEFT JOIN openalex.works.location_work_match_xgb xb ON xb.seed_id = m.seed_id AND xb.cid = m.model_work
LEFT JOIN openalex.works.location_work_match_fp e ON e.seed_id = m.seed_id AND e.cid = m.model_work
;
-- The night's shortlists, kept (the working tables are overwritten by the next run): every record's top 10 candidates by
-- XGBoost with both scores, the title rule's pick and the channels that found each, so a later threshold, judged sample or
-- error read can see what the model chose from.
CREATE TABLE IF NOT EXISTS openalex.works.location_work_match_shortlists (
  night DATE, mode STRING, provenance STRING, native_id_namespace STRING, native_id STRING, seed_id BIGINT, cid BIGINT, rank INT,
  xgb_p DOUBLE, qwen_p DOUBLE, is_title_pick INT, channels ARRAY<STRING>, model_version INT, adapter STRING)
CLUSTER BY (night)
COMMENT 'Map_Work_Ids location matcher (oxjob #1668): each record''s top 10 candidate works per night with XGBoost and Qwen scores'
;
DELETE FROM openalex.works.location_work_match_shortlists WHERE night = DATE'__NIGHT__' AND mode = '__MODE__'
;
INSERT INTO openalex.works.location_work_match_shortlists
SELECT DATE'__NIGHT__', '__MODE__', s.provenance, s.native_id_namespace, s.native_id, x.seed_id, x.cid, x.rank, x.p_raw, q.p,
  x.is_bound, e.channels, x.model_version, q.adapter
FROM openalex.works.location_work_match_xgb x
JOIN openalex.works.location_work_match_seeds s ON s.seed_id = x.seed_id
LEFT JOIN openalex.works.location_work_match_qwen q ON q.seed_id = x.seed_id AND q.cid = x.cid
LEFT JOIN openalex.works.location_work_match_fp e ON e.seed_id = x.seed_id AND e.cid = x.cid
WHERE x.rank <= 10
;
SELECT cmp, layer, count(*) AS n FROM openalex.works.location_work_match_decisions
WHERE night = DATE'__NIGHT__' AND mode = '__MODE__' GROUP BY 1, 2 ORDER BY 1, 2
