-- #1348 Vector_Night: tonight's seats (vector_match_night_seats, from Vector_Pool) with tonight's vectors from Vector_Embed or its fallback.
-- Runs on the vector-matcher warehouse (a34475cc19d133a4, oxjob #1348); ~30 s.
CREATE OR REPLACE TABLE openalex.authors.vector_match_night CLUSTER BY (block_key) AS
SELECT s.work_id, s.author_sequence, s.block_key, s.block_size, s.tier, s.raw_name, s.pn_first, CAST(NULL AS STRING) AS match_outcome,
       CAST(NULL AS BIGINT) AS name_author_id, CAST(NULL AS BIGINT) AS orcid_author_id, CAST(NULL AS BIGINT) AS existing_author_id,
       e.ft_q, e.ft_s, e.st_q, e.st_s
FROM openalex.authors.vector_match_night_seats s
JOIN openalex.authors.seat_embeddings_daily e ON e.run_date = current_date() AND e.work_id = s.work_id AND e.author_sequence = s.author_sequence;
