-- oxjob #3346 ORCID sync, part 1 of 3 (reconcile): bring the sync's bookkeeping in line with work_authors. The job runs it twice:
-- before planning (to finish a run that stopped after its write, and to notice seats other writers moved overnight) and after the
-- write. Idempotent: run it again and nothing changes.
--   results: write.sql reads each act operation back (applied or missed); for a run that stopped between its MERGE and that read,
--            this file reads it back: applied if the seat sits at its target, else unknown (another writer may have moved it on since;
--            the sync never moves an unknown seat again)
--   owned:   one row per seat the sync placed and still holds; an undo removes it; a seat moved by anyone else is lost (and the sync
--            never moves it again); pins in author_rematch_pins (reason orcid-sync) mirror owned exactly
-- CELL setup
SET TIME ZONE 'UTC';
CREATE TABLE IF NOT EXISTS openalex.authors.author_orcid_sync_control (bucket STRING, mode STRING, max_seats BIGINT)
  COMMENT 'oxjob #3346: ORCID sync modes, one row per bucket (printed_blank, printed_idless, printed_otherid, claim_blank, claim_idless, claim_otherid, withdrawn) or * (default mode; its max_seats is the anomaly cap: a run that would apply more operations applies none; 300000 when empty). A bucket row''s max_seats limits that bucket''s operations per run (withdrawn: 10000 when empty). mode off | shadow | on; no row = shadow; two rows for one bucket or an unknown mode = off. mint_printed and mint_claim are always shadow.';
CREATE TABLE IF NOT EXISTS openalex.authors.orcid_sync_holders (author_id BIGINT, orcid STRING, ok BOOLEAN, rule STRING, checked_at TIMESTAMP)
  COMMENT 'oxjob #3346: (profile, ORCID iD) pairs the ORCID sync may move seats onto (every row for the pair ok = true). orcid = bare 19 characters, upper case. Filled by the receiving-profile check (rule v2) until #2225 fixes holders.';
CREATE TABLE IF NOT EXISTS openalex.authors.orcid_sync_exclusions (work_id BIGINT, author_sequence BIGINT, author_id BIGINT, reason STRING)
  COMMENT 'oxjob #3346: seats the ORCID sync never moves onto author_id (Unmix took them off that profile on purpose, #1868).';
CREATE TABLE IF NOT EXISTS openalex.authors.orcid_sync_guard (work_id BIGINT, author_sequence BIGINT, orcid STRING, from_author_id BIGINT,
  to_author_id BIGINT, seat_name STRING, whose STRING, to_is_owner STRING, reason STRING, model STRING, source STRING, read_at TIMESTAMP) CLUSTER BY (work_id)
  COMMENT 'oxjob #3346: the move guard''s answers, one row per move read (this seat with this printed name, this iD, from this profile to that one). whose = went_to (the seat is the receiving profile''s person: the move may go) | left | neither | unsure (held). Written by the ORCID Sync job''s guard task (guard.py), or loaded from a job''s own guard run (source).';
CREATE TABLE IF NOT EXISTS openalex.authors.orcid_sync_mint_queue (run_id STRING, work_id BIGINT, author_sequence BIGINT, orcid STRING,
  seat_name STRING, from_author_id BIGINT, pre_updated_at TIMESTAMP, queued_at TIMESTAMP)
  COMMENT 'oxjob #3346: printed seats of iDs with no profile left (every holder vetoed, #2225), queued each day for the nightly to blank and mint; from_author_id = where the seat sat, for the revert';
CREATE TABLE IF NOT EXISTS openalex.authors.orcid_sync_minted (run_id STRING, author_id BIGINT, orcid STRING, display_name STRING, minted_at TIMESTAMP)
  COMMENT 'oxjob #3346: profiles MatchAuthors minted from orcid_sync_mint_queue, one per iD (orcid = bare 19 characters)';
CREATE TABLE IF NOT EXISTS openalex.authors.author_orcid_holder_vetoes (author_id BIGINT, orcid STRING, rule STRING, run_id STRING, created_at TIMESTAMP)
  COMMENT 'oxjob #2225: (profile, ORCID iD) holds judged wrong (a namesake holding someone else''s iD). Written by #2225; the ORCID sync (#3346), MatchAuthors and CreateAuthors read it.';
CREATE TABLE IF NOT EXISTS openalex.authors.orcid_sync_runs (run_id STRING, started_at TIMESTAMP, records_fetched_recent BIGINT,
  active_records BIGINT, record_dois BIGINT, claims BIGINT, claims_ok BOOLEAN, withdrawals_ok BOOLEAN, ops_act BIGINT, status STRING,
  note STRING, write_ts TIMESTAMP, finished_at TIMESTAMP)
  COMMENT 'oxjob #3346: one row per ORCID sync run. status planning -> planned -> writing -> written -> complete, or abandoned (planned, never written). write_ts = the updated_at the run''s write stamps on every seat it moves (its proof of authorship).';
CREATE TABLE IF NOT EXISTS openalex.authors.orcid_sync_ops (run_id STRING, kind STRING, bucket STRING, ev STRING, work_id BIGINT,
  author_sequence BIGINT, orcid STRING, doi STRING, record_modified TIMESTAMP, seat_name STRING, from_author_id BIGINT, to_author_id BIGINT,
  pre_updated_at TIMESTAMP, origin_author_id BIGINT, status STRING, created_at TIMESTAMP) CLUSTER BY (work_id)
  COMMENT 'oxjob #3346: the operations of buckets that are on (kind move | undo; status act | held_cap | held_batch), written before the work_authors write. from_author_id and pre_updated_at are the seat as it stood (its pre-image); the write lands only where both still hold. origin_author_id = where the seat sat before the sync first moved it (from_author_id unless the sync placed it already).';
CREATE TABLE IF NOT EXISTS openalex.authors.orcid_sync_results (run_id STRING, work_id BIGINT, author_sequence BIGINT, result STRING, checked_at TIMESTAMP)
  CLUSTER BY (work_id)
  COMMENT 'oxjob #3346: what each act operation did, read back from work_authors: applied (seat at to_author_id carrying the run''s write_ts) or missed; unknown = a run stopped before its read-back and the seat was no longer at its target; lost = a seat the sync placed (run_id = the placing run) that another writer moved; unknown and lost seats are never moved again; reverted (revert.py).';
CREATE TABLE IF NOT EXISTS openalex.authors.orcid_sync_owned (work_id BIGINT, author_sequence BIGINT, orcid STRING, doi STRING, ev STRING,
  record_modified TIMESTAMP, seat_name STRING, from_author_id BIGINT, to_author_id BIGINT, run_id STRING, owned_at TIMESTAMP) CLUSTER BY (work_id)
  COMMENT 'oxjob #3346: seats the ORCID sync placed and that still sit where it put them, one row each. from_author_id = where the seat sat before the sync first moved it; record_modified = the ORCID record version the claim was read from.';
CREATE TABLE IF NOT EXISTS openalex.authors.orcid_sync_absent (work_id BIGINT, author_sequence BIGINT, orcid STRING, doi STRING, first_seen_at TIMESTAMP)
  COMMENT 'oxjob #3346: owned claim seats whose DOI a newer version of the iD''s record no longer lists, since when.';

-- CELL reconcile
DECLARE OR REPLACE VARIABLE rec_ts TIMESTAMP DEFAULT current_timestamp();

-- a plan that never reached its write is dropped (its operations were never applied)
UPDATE openalex.authors.orcid_sync_runs SET status = 'abandoned', finished_at = rec_ts
WHERE status IN ('planning', 'planned');

-- a run that stopped between its MERGE and its read-back: a seat at its target was moved (the nightly may have restamped
-- updated_at since); one elsewhere is unknown (maybe moved and then moved on), so it is never moved again. If no seat carries
-- the run's write_ts, its MERGE never committed (Delta writes all or nothing) and every operation missed.
INSERT INTO openalex.authors.orcid_sync_results
SELECT o.run_id, o.work_id, o.author_sequence,
       CASE WHEN wa.author_id <=> o.to_author_id THEN 'applied' WHEN r.merged THEN 'unknown' ELSE 'missed' END, rec_ts
FROM openalex.authors.orcid_sync_ops o
JOIN (SELECT r.run_id, EXISTS (SELECT 1 FROM openalex.authors.orcid_sync_ops o2
                               JOIN openalex.works.work_authors w2 ON w2.work_id = o2.work_id AND w2.author_sequence = o2.author_sequence
                               WHERE o2.run_id = r.run_id AND o2.status = 'act' AND w2.updated_at = r.write_ts) AS merged
      FROM openalex.authors.orcid_sync_runs r WHERE r.status = 'writing') r ON r.run_id = o.run_id
LEFT ANTI JOIN openalex.authors.orcid_sync_results x ON x.run_id = o.run_id AND x.work_id = o.work_id AND x.author_sequence = o.author_sequence
LEFT JOIN openalex.works.work_authors wa ON wa.work_id = o.work_id AND wa.author_sequence = o.author_sequence
WHERE o.status = 'act';
UPDATE openalex.authors.orcid_sync_runs SET status = 'written' WHERE status = 'writing';

-- applied operations of the runs that wrote, newest per seat, less placements already lost
CREATE OR REPLACE TABLE openalex.authors.orcid_sync_applied AS
SELECT o.* FROM openalex.authors.orcid_sync_ops o
JOIN openalex.authors.orcid_sync_runs u ON u.run_id = o.run_id AND u.status = 'written'
JOIN openalex.authors.orcid_sync_results r ON r.run_id = o.run_id AND r.work_id = o.work_id AND r.author_sequence = o.author_sequence AND r.result = 'applied'
LEFT ANTI JOIN openalex.authors.orcid_sync_results l ON l.run_id = o.run_id AND l.work_id = o.work_id AND l.author_sequence = o.author_sequence AND l.result = 'lost'
WHERE o.status = 'act'
QUALIFY row_number() OVER (PARTITION BY o.work_id, o.author_sequence ORDER BY o.run_id DESC) = 1;

-- owned keeps where the seat sat before the sync first moved it (origin_author_id), so an undo goes all the way back
MERGE INTO openalex.authors.orcid_sync_owned t
USING openalex.authors.orcid_sync_applied s
ON t.work_id = s.work_id AND t.author_sequence = s.author_sequence
WHEN MATCHED AND s.kind = 'undo' THEN DELETE
WHEN MATCHED AND t.run_id <> s.run_id THEN UPDATE SET
  t.from_author_id = s.origin_author_id, t.orcid = s.orcid, t.doi = s.doi, t.ev = s.ev, t.record_modified = s.record_modified,
  t.seat_name = s.seat_name, t.to_author_id = s.to_author_id, t.run_id = s.run_id, t.owned_at = rec_ts
WHEN NOT MATCHED AND s.kind = 'move' THEN INSERT (work_id, author_sequence, orcid, doi, ev, record_modified, seat_name, from_author_id, to_author_id, run_id, owned_at)
  VALUES (s.work_id, s.author_sequence, s.orcid, s.doi, s.ev, s.record_modified, s.seat_name, s.origin_author_id, s.to_author_id, s.run_id, rec_ts);

-- owned seats someone else has moved since are lost: recorded, released, and never moved by the sync again
CREATE OR REPLACE TABLE openalex.authors.orcid_sync_lost_now AS
SELECT o.run_id, o.work_id, o.author_sequence FROM openalex.authors.orcid_sync_owned o
LEFT JOIN openalex.works.work_authors wa ON wa.work_id = o.work_id AND wa.author_sequence = o.author_sequence
WHERE NOT (wa.author_id <=> o.to_author_id);

-- one loss per placement (run_id = the run that placed it), so a retry records nothing twice
INSERT INTO openalex.authors.orcid_sync_results
SELECT s.run_id, s.work_id, s.author_sequence, 'lost', rec_ts FROM openalex.authors.orcid_sync_lost_now s
LEFT ANTI JOIN openalex.authors.orcid_sync_results x ON x.run_id = s.run_id AND x.work_id = s.work_id AND x.author_sequence = s.author_sequence AND x.result = 'lost';

MERGE INTO openalex.authors.orcid_sync_owned t USING openalex.authors.orcid_sync_lost_now s
ON t.work_id = s.work_id AND t.author_sequence = s.author_sequence
WHEN MATCHED THEN DELETE;

-- pins = owned: PrepareAuthorRematch holds a pinned seat while it sits on the pinned profile
MERGE INTO openalex.authors.author_rematch_pins t
USING (SELECT work_id, author_sequence, to_author_id FROM openalex.authors.orcid_sync_owned) s
ON t.work_id = s.work_id AND t.author_sequence = s.author_sequence AND t.reason = 'orcid-sync'
WHEN MATCHED AND NOT (t.author_id <=> s.to_author_id) THEN UPDATE SET t.author_id = s.to_author_id, t.pinned_at = rec_ts
WHEN NOT MATCHED THEN INSERT (work_id, author_sequence, author_id, reason, pinned_at) VALUES (s.work_id, s.author_sequence, s.to_author_id, 'orcid-sync', rec_ts)
WHEN NOT MATCHED BY SOURCE AND t.reason = 'orcid-sync' THEN DELETE;

-- the day's metrics, replaced on every call (the job reconciles twice; the metrics sink keeps one row per key and day)
DELETE FROM openalex.monitoring.metrics
WHERE snapshot_date = current_date() AND component = 'orcid_sync' AND source = 'OrcidSyncReconcile';
INSERT INTO openalex.monitoring.metrics (snapshot_date, component, metric, dimension, value, source, computed_at)
SELECT current_date(), 'orcid_sync', metric, dimension, CAST(value AS DOUBLE), 'OrcidSyncReconcile', rec_ts
FROM (
  -- every result recorded today (applied, missed, unknown, lost) by bucket
  SELECT 'results' AS metric, concat(r.result, '|', o.bucket) AS dimension, count(*) AS value
  FROM openalex.authors.orcid_sync_results r
  JOIN openalex.authors.orcid_sync_ops o ON o.run_id = r.run_id AND o.work_id = r.work_id AND o.author_sequence = r.author_sequence
  WHERE r.checked_at >= CAST(current_date() AS TIMESTAMP)
  GROUP BY 2
  UNION ALL
  SELECT 'owned', ev, count(*) FROM openalex.authors.orcid_sync_owned GROUP BY 2)
WHERE value IS NOT NULL;

UPDATE openalex.authors.orcid_sync_runs SET status = 'complete', finished_at = rec_ts WHERE status = 'written';
