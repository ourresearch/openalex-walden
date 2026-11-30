-- Stage the daily sync of the semantic index on the Elasticsearch Serverless project (oxjob #2746). Runs as the `stage`
-- task of jobs/vector_sync_serverless.yaml, before sync_vector_index_serverless sends the staged works.
--
-- This pipeline is the project's only writer and keeps its own mirror (vector_filter_fields_sent_sl: id + filter_hash
-- of what the project holds) and watermark (vector_sync_sl_watermark: the stage time of the last clean run), so it
-- never depends on the old cluster's jobs and their shared mirror. It stages every work with a vector that:
--   unmirrored  has no mirror row (new since the last clean run);
--   changed     has a filter_hash that differs from its mirror row (14 filter fields moved);
--   reembedded  got a new embedding since the last clean run's stage time, with 24 h of overlap: the embed nightly stamps
--               embedded_at when a chunk's statement starts, commits when it ends, and runs up to ~2.5 h, so a vector
--               can appear after a stage with a stamp from before it. Re-sending a day of embeddings is harmless.
-- Mirror rows whose work no longer exists go to vector_sync_sl_deletes, rebuilt every run against the current mirror.
-- A full build (mode=full) seeds the mirror and the watermark (its staging time, T0), so nothing after T0 is missed.
--
-- Fail closed, before the expensive statement: no watermark row (never seeded) or a mirror far smaller than the index
-- would make the stage send ~450M docs or treat every embedding as unchanged.
--
-- IF NOT EXISTS: a run that ends unclean keeps its staging and the next run resumes it (its checkpoints are tied to that
-- staging's table id); the mirror and watermark move only after a clean run, so the run after picks up everything since
-- the old stage time. current_timestamp() is the same for the whole statement: staged_at is this stage's time.
--
-- The projection and hash must stay identical to stage_vector_filter_sync.sql, stage_vector_sync_qwen3.sql and the full
-- build in sync_vector_index_serverless.ipynb: change a field here and every work re-sends once. batch_id range must
-- match num_batches in the job yaml. pmod, not abs(hash) %: abs overflows on the ANSI warehouse for the id that hashes
-- to -2^31.

SELECT assert_true(
  (SELECT COUNT(*) FROM openalex.vector_search.vector_sync_sl_watermark) > 0,
  'vector sync (serverless): no watermark row; run a full build (mode=full) first (oxjob #2746)'
) AS watermark_ok;

SELECT assert_true(
  (SELECT COUNT(*) FROM openalex.vector_search.vector_filter_fields_sent_sl) >= 400000000,
  'vector sync (serverless): vector_filter_fields_sent_sl holds under 400M rows; it looks emptied or never seeded (oxjob #2746)'
) AS mirror_seeded;

CREATE TABLE IF NOT EXISTS openalex.vector_search.vector_sync_sl_staging
PARTITIONED BY (batch_id) AS
WITH wm AS (
  SELECT watermark - INTERVAL 24 HOURS AS since FROM openalex.vector_search.vector_sync_sl_watermark
  ORDER BY set_at DESC LIMIT 1
),
cur AS (
  SELECT
    CAST(w.id AS STRING) AS work_id,
    concat('https://openalex.org/W', CAST(w.id AS STRING)) AS id,
    w.publication_year,
    lower(w.type) AS type,
    w.open_access.is_oa AS is_oa,
    lower(w.language) AS language,
    array_compact(transform(w.authorships, a -> a.author.id)) AS author_ids,
    array_distinct(array_compact(flatten(transform(w.authorships, a -> transform(a.institutions, i -> i.id))))) AS institution_ids,
    array_distinct(array_compact(flatten(transform(w.authorships, a -> transform(a.institutions, i -> lower(i.country_code)))))) AS country_codes,
    w.is_retracted,
    w.primary_location.source.id AS source_id,
    w.cited_by_count,
    array_compact(transform(coalesce(w.funders, array()), f -> f.id)) AS funder_ids,
    w.fulltext IS NOT NULL AS has_fulltext,
    w.has_abstract,
    w.primary_location.license_id AS license_id
  FROM openalex.works.openalex_works w
  LEFT SEMI JOIN openalex.vector_search.work_embeddings_qwen3 e ON CAST(e.work_id AS BIGINT) = w.id
),
hashed AS (
  SELECT *, xxhash64(publication_year, type, is_oa, language, author_ids, institution_ids, country_codes, is_retracted, source_id, cited_by_count, funder_ids, has_fulltext, has_abstract, license_id) AS filter_hash FROM cur
),
reembedded AS (
  SELECT DISTINCT work_id FROM openalex.vector_search.work_embeddings_qwen3
  WHERE embedded_at >= (SELECT since FROM wm)
),
todo AS (
  SELECT h.*,
    CASE WHEN m.id IS NULL THEN 'unmirrored' WHEN m.filter_hash <> h.filter_hash THEN 'changed' ELSE 'reembedded' END AS send_reason
  FROM hashed h
  LEFT JOIN openalex.vector_search.vector_filter_fields_sent_sl m ON m.id = h.id
  LEFT JOIN reembedded r ON r.work_id = h.work_id
  WHERE m.id IS NULL OR m.filter_hash <> h.filter_hash OR r.work_id IS NOT NULL
)
SELECT
  t.id,
  e.embedding,
  t.publication_year,
  t.type,
  t.is_oa,
  t.language,
  t.author_ids,
  t.institution_ids,
  t.country_codes,
  t.is_retracted,
  t.source_id,
  t.cited_by_count,
  t.funder_ids,
  t.has_fulltext,
  t.has_abstract,
  t.license_id,
  t.filter_hash,
  t.send_reason,
  current_timestamp() AS staged_at,
  pmod(hash(t.id), 20) AS batch_id
FROM todo t
JOIN openalex.vector_search.work_embeddings_qwen3 e ON e.work_id = t.work_id;

CREATE OR REPLACE TABLE openalex.vector_search.vector_sync_sl_deletes AS
SELECT m.id
FROM openalex.vector_search.vector_filter_fields_sent_sl m
LEFT ANTI JOIN openalex.works.openalex_works w ON w.id = CAST(substring(m.id, 23) AS BIGINT);

-- A missing or emptied mirror (or a run before the full sync seeded it) would make every work 'unmirrored' (~450M
-- sends): fail instead. The old cluster's filter sync saw 5.6-6.0M unmirrored a night in its first week (Oct 2026).
SELECT assert_true(
  (SELECT COUNT(*) FROM openalex.vector_search.vector_sync_sl_staging WHERE send_reason = 'unmirrored') <= 20000000,
  'vector sync (serverless): more than 20M works with a vector have no mirror row; vector_filter_fields_sent_sl looks missing, emptied or not yet seeded by a full sync (oxjob #2746)'
) AS mirror_ok;
