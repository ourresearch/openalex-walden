-- oxjob #3346 ORCID sync, part 3 of 3 (write): apply today's planned operations to work_authors. Runs only after the gate task has
-- seen no End 2 End, Authors or ORCID Records run going or started since this job began, and stays one short MERGE.
-- Each seat moves only where it still holds its pre-image (profile and updated_at), and is stamped with the run's write_ts, the
-- proof that this run moved it. The results are read back in the same session, seconds later: applied (the seat sits at its target
-- carrying write_ts) or missed. If the job stops between the MERGE and that read, reconcile.sql finishes it more cautiously.
-- First, profiles for the run's mint_printed operations (an iD whose every holder was vetoed): one per iD, ids and rows as MatchAuthors
-- creates them. The gate keeps the two apart (both number from the highest id), and an id used twice stops the run before any seat
-- moves. No seat is ever blank: it moves from the old profile to the new one in the MERGE below, and revert.py undoes it like any
-- move (DeleteEmptiedAuthors then removes the empty profile).
-- CELL mint
SET TIME ZONE 'UTC';
DECLARE OR REPLACE VARIABLE sync_run_id STRING DEFAULT NULL;
DECLARE OR REPLACE VARIABLE sync_write_ts TIMESTAMP DEFAULT current_timestamp();
-- today's plan: the newest planned run, made in the last 6 hours (an older one is abandoned by reconcile.sql)
SET VAR sync_run_id = (SELECT max(run_id) FROM openalex.authors.orcid_sync_runs
                       WHERE status = 'planned' AND started_at >= current_timestamp() - INTERVAL 6 HOURS);

-- a rerun of this task after it stopped in this cell: nothing is created twice. The next day's run starts clean, and the night in between
-- (DeleteEmptiedAuthors) removes any profile the stopped one left without seats
SELECT CASE WHEN EXISTS (SELECT 1 FROM openalex.authors.orcid_sync_minted WHERE run_id = sync_run_id)
            THEN raise_error('ORCID Sync: this run has created its profiles already; let the next daily run take over') END;

-- asked again now: the bucket is still on, and no live profile that isn't vetoed carries the iD. Named after the longest byline, without a
-- library catalogue's life dates, 'Last, First' turned round ('John Smith, Jr.' stays)
INSERT INTO openalex.authors.orcid_sync_minted
WITH s AS (SELECT orcid, max_by(nm, struct(length(nm), nm)) AS nm
           FROM (SELECT orcid, regexp_replace(regexp_replace(seat_name, '[ ,]+[(]?[0-9]{4} ?-( ?[0-9]{4})?[)]?[.]? *$', ''), '^[ ,]+|[ ,]+$', '') AS nm FROM openalex.authors.orcid_sync_ops
                 WHERE run_id = sync_run_id AND bucket = 'mint_printed' AND status = 'act') GROUP BY orcid),
carried AS (SELECT upper(right(trim(a.orcid), 19)) AS orcid FROM openalex.authors.authors a
            LEFT ANTI JOIN openalex.authors.orcid_sync_vetoes v ON v.author_id = a.id AND v.orcid = upper(right(trim(a.orcid), 19)) WHERE a.orcid IS NOT NULL)
SELECT sync_run_id, greatest((SELECT max(id) FROM openalex.authors.authors), (SELECT coalesce(max(author_id), 0) FROM openalex.authors.deleted_authors))
         + row_number() OVER (ORDER BY s.orcid), s.orcid,
       CASE WHEN size(split(nm, ',')) = 2 AND NOT lower(trim(split(nm, ',')[1])) RLIKE '^(jr|sr|ii|iii|iv|ph[.]? ?d|dds|esq|frs)[.]?$'
                 AND NOT (trim(split(nm, ',')[1]) RLIKE '^M[.]?D[.]?$' AND nm <> upper(nm))  -- 'Rahman, Md' is a given name
            THEN concat(trim(split(nm, ',')[1]), ' ', trim(split(nm, ',')[0])) ELSE nm END, sync_write_ts
FROM s LEFT ANTI JOIN carried c ON c.orcid = s.orcid
WHERE (SELECT count(*) = 1 AND bool_and(mode = 'on') FROM openalex.authors.author_orcid_sync_control WHERE bucket = 'mint_printed');

INSERT INTO openalex.authors.authors (id, display_name, full_name, orcid, created_date, updated_date)
SELECT author_id, display_name, display_name, concat('https://orcid.org/', orcid), sync_write_ts, sync_write_ts
FROM openalex.authors.orcid_sync_minted WHERE run_id = sync_run_id;

DECLARE OR REPLACE VARIABLE mint_twice BIGINT DEFAULT 0;
SET VAR mint_twice = (SELECT count(*) FROM (SELECT id FROM openalex.authors.authors WHERE id IN (SELECT author_id FROM openalex.authors.orcid_sync_minted WHERE run_id = sync_run_id)
                                            GROUP BY id HAVING count(*) > 1));
DELETE FROM openalex.authors.authors WHERE mint_twice > 0 AND created_date = sync_write_ts
  AND id IN (SELECT author_id FROM openalex.authors.orcid_sync_minted WHERE run_id = sync_run_id);
DELETE FROM openalex.authors.orcid_sync_minted WHERE mint_twice > 0 AND run_id = sync_run_id;
SELECT CASE WHEN mint_twice > 0 THEN raise_error(concat('ORCID Sync: ', mint_twice, ' new author ids were taken by another writer; its profiles are removed, no seat moved')) END;

MERGE INTO openalex.authors.orcid_sync_ops t
USING (SELECT author_id, orcid FROM openalex.authors.orcid_sync_minted WHERE run_id = sync_run_id) s
ON t.run_id = sync_run_id AND t.bucket = 'mint_printed' AND t.status = 'act' AND t.orcid = s.orcid
WHEN MATCHED THEN UPDATE SET t.to_author_id = s.author_id;
UPDATE openalex.authors.orcid_sync_ops SET status = 'held_mint' WHERE run_id = sync_run_id AND bucket = 'mint_printed' AND status = 'act' AND to_author_id IS NULL;

-- CELL write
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
