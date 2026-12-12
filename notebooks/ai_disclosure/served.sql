-- sql-template: run by ReadAiDisclosures.py; {{version}} is the reader version
-- oxjob #2788: one row per work that says AI was used to make it. CreateWorksEnriched reads this table.
-- A yes needs: the screen's yes on a declaration pattern it is sure of; or the screen and the second reader agreeing (for
-- weaker abstracts, abs_t2 and abs_t3, the second reader must be highly confident). Only reads of the text the work has now.
CREATE OR REPLACE TABLE {{target}} CLUSTER BY (work_id)
COMMENT 'oxjob #2788: works that say AI was used to make them, with their own statement (code cuts it from the source; first 100 words). did_the_work and ai_systems are internal, not served.' AS
WITH r AS (
  SELECT * FROM openalex.works.work_ai_disclosure_reads
  WHERE reader_version = '{{version}}' AND ai_used IS NOT NULL
  QUALIFY row_number() OVER (PARTITION BY work_id, text_kind, text_hash, role ORDER BY read_at DESC) = 1
),
cur AS (
  SELECT work_id, text_kind, max_by(text_hash, scanned_at) AS text_hash
  FROM openalex.works.work_ai_disclosure_scanned GROUP BY work_id, text_kind
),
d AS (
  SELECT s.work_id, s.text_kind, s.stratum, coalesce(c.statement, s.statement) AS statement,
    coalesce(c.did_the_work, s.did_the_work) AS did_the_work, coalesce(c.ai_systems, s.ai_systems) AS ai_systems
  FROM r s
  JOIN cur ON cur.work_id = s.work_id AND cur.text_kind = s.text_kind AND cur.text_hash = s.text_hash
  LEFT JOIN r c ON c.role = 'check' AND c.work_id = s.work_id AND c.text_kind = s.text_kind AND c.text_hash = s.text_hash
  WHERE s.role = 'screen' AND s.ai_used
    AND ((s.stratum = 'ft_decl' AND s.confidence = 'high') OR s.stratum = 'abs_formal'
      OR (c.ai_used AND (s.stratum NOT IN ('abs_t2', 'abs_t3') OR c.confidence = 'high')))
)
SELECT work_id, TRUE AS has_ai_disclosure,
  min_by(statement, IF(text_kind = 'fulltext', 0, 1)) FILTER (WHERE statement IS NOT NULL) AS ai_disclosure,
  bool_or(did_the_work) AS did_the_work,
  max_by(ai_systems, size(ai_systems)) AS ai_systems,
  min_by(stratum, IF(text_kind = 'fulltext', 0, 1)) AS stratum,
  current_timestamp() AS built_at
FROM d GROUP BY work_id
