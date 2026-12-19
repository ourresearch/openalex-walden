-- oxjob #3346 ORCID sync, part 3 of 3 (write): apply today's planned operations to work_authors. Runs only after the gate task has
-- seen no End 2 End, Authors or ORCID Records run going or started since this job began, and stays one short MERGE.
-- Each seat moves only where it still holds its pre-image (profile and updated_at), and is stamped with the run's write_ts, the
-- proof that this run moved it. The results are read back in the same session, seconds later: applied (the seat sits at its target
-- carrying write_ts) or missed. If the job stops between the MERGE and that read, reconcile.sql finishes it more cautiously.
-- CELL write
SET TIME ZONE 'UTC';
DECLARE OR REPLACE VARIABLE sync_run_id STRING DEFAULT NULL;
DECLARE OR REPLACE VARIABLE sync_write_ts TIMESTAMP DEFAULT current_timestamp();
-- today's plan: the newest planned run, made in the last 6 hours (an older one is abandoned by reconcile.sql)
SET VAR sync_run_id = (SELECT max(run_id) FROM openalex.authors.orcid_sync_runs
                       WHERE status = 'planned' AND started_at >= current_timestamp() - INTERVAL 6 HOURS);
UPDATE openalex.authors.orcid_sync_runs SET status = 'writing', write_ts = sync_write_ts WHERE run_id = sync_run_id;

MERGE INTO openalex.works.work_authors t
USING (SELECT work_id, author_sequence, from_author_id, to_author_id, pre_updated_at FROM openalex.authors.orcid_sync_ops
       WHERE run_id = sync_run_id AND status = 'act' AND (kind = 'undo' OR to_author_id IS NOT NULL)) s
ON t.work_id = s.work_id AND t.author_sequence = s.author_sequence
   AND t.author_id <=> s.from_author_id AND t.updated_at <=> s.pre_updated_at
WHEN MATCHED THEN UPDATE SET t.author_id = s.to_author_id, t.updated_at = sync_write_ts;

INSERT INTO openalex.authors.orcid_sync_results
SELECT o.run_id, o.work_id, o.author_sequence,
       CASE WHEN wa.author_id <=> o.to_author_id AND wa.updated_at <=> sync_write_ts THEN 'applied' ELSE 'missed' END, current_timestamp()
FROM openalex.authors.orcid_sync_ops o
-- only the rows this MERGE wrote carry write_ts (file statistics skip the rest of the table)
LEFT JOIN (SELECT work_id, author_sequence, author_id, updated_at FROM openalex.works.work_authors WHERE updated_at = sync_write_ts) wa
  ON wa.work_id = o.work_id AND wa.author_sequence = o.author_sequence
WHERE o.run_id = sync_run_id AND o.status = 'act';

UPDATE openalex.authors.orcid_sync_runs SET status = 'written' WHERE run_id = sync_run_id;
