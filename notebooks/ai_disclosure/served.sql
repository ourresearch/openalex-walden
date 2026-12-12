-- sql-template: run by ReadAiDisclosures.py; {{version}} is the reader version, {{target}} the table to build
-- oxjob #2788: one row per work that says AI was used to make it. CreateWorksEnriched reads this table.
-- A yes needs (the same rule as ai_disclosure.checker): the screen's yes alone on a declaration pattern or a Formal Papers
-- record it is sure of; otherwise the screen and the second reader agreeing, and for the weaker abstracts (abs_t2, abs_t3)
-- and full texts that only name a chatbot (ft_named) the second reader highly confident (12 Dec 2026, judged by two outside
-- models: ft_named 97.5% right without that, 99.0% with it on a fresh 200; every other class 99-100%).
-- Only the text the work has now counts: a text that is gone takes its disclosure with it. While a changed text waits to
-- be read, the decision on the one before it stands.
CREATE OR REPLACE TABLE {{target}} CLUSTER BY (work_id)
COMMENT 'oxjob #2788: works that say AI was used to make them, with their own statement (code cuts it from the source; first 100 words). did_the_work and ai_systems are internal, not served.' AS
WITH r AS (
  SELECT * FROM openalex.works.work_ai_disclosure_reads
  WHERE reader_version = '{{version}}' AND ai_used IS NOT NULL
  QUALIFY row_number() OVER (PARTITION BY work_id, text_kind, text_hash, role ORDER BY read_at DESC) = 1
),
-- one decision per text read; NULL while its second reader is still to come
d AS (
  SELECT s.work_id, s.text_kind, s.text_hash, s.stratum, greatest(s.read_at, c.read_at) AS decided_at,
    CASE WHEN NOT s.ai_used THEN FALSE
         WHEN s.stratum IN ('ft_decl', 'abs_formal') AND s.confidence = 'high' THEN TRUE
         WHEN c.work_id IS NULL THEN NULL
         ELSE c.ai_used AND (s.stratum NOT IN ('abs_t2', 'abs_t3', 'ft_named') OR c.confidence = 'high') END AS yes,
    -- the second reader's quote; the screen's only when the second reader's could not be placed, never when it chose none
    CASE WHEN c.work_id IS NULL OR (c.statement IS NULL AND c.statement_why <> 'empty') THEN s.statement ELSE c.statement END AS statement,
    coalesce(c.did_the_work, s.did_the_work) AS did_the_work, coalesce(c.ai_systems, s.ai_systems) AS ai_systems
  FROM r s LEFT JOIN r c ON c.role = 'check' AND c.work_id = s.work_id AND c.text_kind = s.text_kind AND c.text_hash = s.text_hash
  WHERE s.role = 'screen'
),
w AS (
  SELECT work_id, text_kind, text_hash FROM (
    SELECT id AS work_id, 'fulltext' AS text_kind, fulltext_hash AS text_hash FROM openalex.works.openalex_works
    WHERE NOT is_xpac AND publication_year >= 2023 AND has_fulltext
    UNION ALL
    SELECT id, 'abstract', xxhash64(abstract) FROM openalex.works.openalex_works
    WHERE NOT is_xpac AND publication_year >= 2023 AND abstract IS NOT NULL)
  LEFT SEMI JOIN d USING (work_id, text_kind)
),
-- the work's text now: decided; gone over and nothing to read (the patterns found nothing: no disclosure); or still waiting
f AS (
  SELECT w.work_id, w.text_kind, d.stratum, d.statement, d.did_the_work, d.ai_systems
  FROM w
  LEFT JOIN d n ON n.work_id = w.work_id AND n.text_kind = w.text_kind AND n.text_hash = w.text_hash AND n.yes IS NOT NULL
  LEFT JOIN (SELECT DISTINCT work_id, text_kind, text_hash FROM openalex.works.work_ai_disclosure_queue) q
    ON q.work_id = w.work_id AND q.text_kind = w.text_kind AND q.text_hash = w.text_hash
  LEFT JOIN (SELECT DISTINCT work_id, text_kind, text_hash FROM openalex.works.work_ai_disclosure_scanned) g
    ON g.work_id = w.work_id AND g.text_kind = w.text_kind AND g.text_hash = w.text_hash
  JOIN d ON d.work_id = w.work_id AND d.text_kind = w.text_kind AND d.yes IS NOT NULL
    AND CASE WHEN n.work_id IS NOT NULL THEN d.text_hash = w.text_hash
             ELSE q.work_id IS NOT NULL OR g.work_id IS NULL END
  QUALIFY row_number() OVER (PARTITION BY w.work_id, w.text_kind ORDER BY d.decided_at DESC) = 1 AND d.yes
)
SELECT work_id, TRUE AS has_ai_disclosure,
  min_by(statement, IF(text_kind = 'fulltext', 0, 1)) FILTER (WHERE statement IS NOT NULL) AS ai_disclosure,
  bool_or(did_the_work) AS did_the_work,
  max_by(ai_systems, size(ai_systems)) AS ai_systems,
  min_by(stratum, IF(text_kind = 'fulltext', 0, 1)) AS stratum,
  current_timestamp() AS built_at
FROM f LEFT ANTI JOIN openalex.works.work_ai_disclosure_suppressed s USING (work_id)
GROUP BY work_id
