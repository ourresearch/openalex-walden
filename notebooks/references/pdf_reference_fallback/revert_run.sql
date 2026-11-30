-- oxjob #2354 revert of PDF Reference Fallback runs: rows still holding the list a run wrote, on the same parse, get
-- their old list back (empty or NULL); updated_date moves to the revert day so the union carries it, and
-- parse_work_references drops an emptied list's rows. Pause the job first (jobs/pdf_reference_fallback.yaml), then
-- replace REPLACE_WITH_RUN_ID with one run id from openalex.pdf.pdf_reference_fallback_runs (or with % for every run)
-- and run both statements. The 29 Nov 2026 backfill is reverted separately (oxjobs #2354 work/backfill/71_revert_pdf_works.sql).
MERGE INTO openalex.pdf.pdf_works t
USING (SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY native_id ORDER BY written_at DESC) AS rn
                      FROM openalex.pdf.pdf_reference_fallback_writes WHERE run_id LIKE 'REPLACE_WITH_RUN_ID')
       WHERE rn = 1) s
ON t.native_id = s.native_id
WHEN MATCHED AND t.references <=> s.new_references
  AND regexp_replace(get(filter(t.ids, x -> x.namespace = 'docs.parsed-pdf'), 0).id, '\\.xml\\.gz$', '') = s.pid
THEN UPDATE SET t.references = CASE WHEN s.old_is_null THEN NULL ELSE filter(t.references, x -> false) END,
                t.updated_date = current_date();

-- the reverted parses must not be written again by a later run
INSERT INTO openalex.pdf.pdf_reference_fallback
SELECT pid, native_id, 'reverted', array(), NULL, NULL, 'v3.0', 'revert', current_timestamp()
FROM openalex.pdf.pdf_reference_fallback_writes WHERE run_id LIKE 'REPLACE_WITH_RUN_ID';
