-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### Tag PDF Awards (Incremental)
-- MAGIC Incremental pipeline: extract funder sections from recent PDFs and (oxjob #2215) landing pages,
-- MAGIC match to screened funders, then match awards by funder.
-- MAGIC
-- MAGIC Writes to: `openalex.works.fulltext_work_funders`, `openalex.pdf.grobid_award_matches`, and its own state
-- MAGIC (`openalex.pdf.funder_award_parse_checkpoint`, `openalex.pdf.landing_page_funder_checkpoint`,
-- MAGIC `openalex.pdf.landing_page_funder_rows`, `openalex.pdf.funder_claims`, `openalex.pdf.award_number_checks`,
-- MAGIC `openalex.pdf.award_short_code_drops`, `openalex.pdf.grant_doi_mentions`)
-- MAGIC
-- MAGIC Uses a checkpoint table with two columns:
-- MAGIC - `window_start`: start of the range to process (set by previous run)
-- MAGIC - `run_cutoff`: set to `now()` at the start of each run, used as the end of the range
-- MAGIC
-- MAGIC Landing pages (oxjob #2215, 16 Nov 2026): Parseland's verbatim acknowledgments and funding statement, read in
-- MAGIC ingest order on their own checkpoint (steps 1a, 1b, 6b) and matched by the same steps. Rows only a landing page
-- MAGIC gave are logged (steps 4a, 5c). Revert: drop the landing-page branch and logging cells, then delete the logged rows with
-- MAGIC `MERGE INTO openalex.works.fulltext_work_funders t USING (SELECT DISTINCT work_id, funder_id FROM
-- MAGIC openalex.pdf.landing_page_funder_rows WHERE kind = 'funder') s ON t.work_id = s.work_id AND t.funder_id = s.funder_id
-- MAGIC WHEN MATCHED THEN DELETE`, and the same for `openalex.pdf.grobid_award_matches` on (paper_id, funder_id,
-- MAGIC funder_award_id) with kind = 'award' (proved on clones 16 Nov: both tables back to their exact row counts). Limit: a
-- MAGIC PDF that matches a logged pair later is not inserted (step 4 skips pairs already there), so a revert drops that pair
-- MAGIC until the PDF is matched again.
-- MAGIC
-- MAGIC Funding sentences (oxjob #2712, Nov 2026): a PDF's funding note often sits outside GROBID's acknowledgement and
-- MAGIC funding sections (a first-page footnote GROBID runs into the body, a figure note, an unrecognised heading). Step 1c's
-- MAGIC reader takes the sentences of the whole TEI that say who paid for the work and step 2 adds them as their own
-- MAGIC section (source 'pdf_sentence'); step 3 matches them like the others, with one more guard (an alias that is only part
-- MAGIC of a longer organisation's name), and step 3c has a model check each new pair before it is added. Pairs and awards only
-- MAGIC these sentences gave are logged (steps 4b, 5d). Revert: drop the step 1c cell, the 'pdf_sentence' branch of step 2, the
-- MAGIC guard in step 3 and steps 3c, 4b and 5d, then delete the logged rows: `MERGE INTO openalex.works.fulltext_work_funders t USING (SELECT DISTINCT work_id, funder_id FROM
-- MAGIC openalex.pdf.pdf_sentence_funder_rows WHERE kind = 'funder') s ON t.work_id = s.work_id AND t.funder_id = s.funder_id
-- MAGIC WHEN MATCHED THEN DELETE`, and the same for `openalex.pdf.grobid_award_matches` on (paper_id, funder_id,
-- MAGIC funder_award_id) with kind = 'award' (the limit above applies too).
-- MAGIC
-- MAGIC Open sentences (oxjob #2737, Dec 2026): a funding sentence whose subject is not the work ("Our project, which is
-- MAGIC funded by the FNR", "The first author was funded by", "The telescope operated by AURA is supported by the NSF") is a
-- MAGIC section of its own, source 'pdf_sentence_open': step 1c returns it after chr(2), from its start (the subject, as
-- MAGIC written) to the end of its funding clause (cut and tidied as a gated sentence's clause is), at most 4 a PDF. Step 3
-- MAGIC guards it as a funding sentence, and step 3c checks each new pair from it on Sonnet with its own opening and the job's
-- MAGIC written policy (the work's own project, programme, consortium or author funding is yes; what the text only
-- MAGIC describes, a facility, a conference, a centre's or publisher's standing funders, a biography, is no). The
-- MAGIC 'pdf_sentence' and 'pdf_tag' texts and prompts are unchanged. Pairs and awards only these sentences gave are logged
-- MAGIC as kind 'funder_open' and 'award_open' (steps 4b, 5d). Revert: the inverse commit, then the two deletes above with
-- MAGIC kind = 'funder_open' and kind = 'award_open' (the limit above applies too).
-- MAGIC
-- MAGIC Funder names (oxjob #2373, Dec 2026): the funder of a string found in the text is the shared funder name matcher's answer
-- MAGIC for that string and the paper's authors' countries, not the keep list row's fixed id (which named Zambia's NSTC on
-- MAGIC Taiwanese papers). Step 3 still finds the keep list's strings. Step 3a queues each (work, string) in
-- MAGIC `openalex.pdf.funder_claims`; the Funder Names job (19:30 UTC) stages the queue as source 'fulltext'
-- MAGIC (`StageFulltextFunderMentions`) and answers it; the next run's staging holds the answered pairs with the matcher's funder,
-- MAGIC so a pair is linked one run after it is found. The keep list's pair leaves only when the matcher decides the string
-- MAGIC by a grant number or the claim's own sentence (a claim verdict), drops on a decided "none"; unsure, held or a name answered
-- MAGIC by name alone keep the list's pair, still under step 3b (acronym twins abroad). Rows already in
-- MAGIC `fulltext_work_funders` are not re-answered. Revert: the inverse
-- MAGIC commit, then drop `openalex.pdf.funder_claims` (its pairs were found by runs whose windows are closed, so they
-- MAGIC stay unlinked); pairs linked meanwhile are found with a time-travel diff of `fulltext_work_funders` (RUN.md in the kit).
-- MAGIC
-- MAGIC Short numbers (oxjob #2952, Dec 2026): a number of 6 digits or fewer, or of 5 characters or fewer, is filed only when one
-- MAGIC of its funder's names stands within 300 characters of it, or the text cites the award's DOI (step 5s). Revert: drop the
-- MAGIC step 5s cells, then add to `openalex.pdf.grobid_award_matches` each row logged in `openalex.pdf.award_short_code_drops`
-- MAGIC whose (paper, funder, number) it lacks (work_id as paper_id, batch_time now()). NightlyGrants' PDF backfill applies the
-- MAGIC same rule and counts its drops (pdf_backfill_short_code_drops).
-- MAGIC
-- MAGIC Grant DOIs (oxjob #3124, Dec 2026): a text that cites the DOI one of our grants carries is logged in
-- MAGIC `openalex.pdf.grant_doi_mentions` (step 5e), which NightlyGrants reads (config extra_inputs.grant_doi_mentions). Revert: take
-- MAGIC that config line out; the links go at the next Nightly, and nothing else reads the table.

-- COMMAND ----------

-- Step 0: Initialize checkpoint table (first run only)
CREATE TABLE IF NOT EXISTS openalex.pdf.funder_award_parse_checkpoint (
  window_start TIMESTAMP,
  run_cutoff TIMESTAMP
);

-- COMMAND ----------

-- The model asks steps of this notebook stage (oxjob #2952 step 5p; #2205); Answer Model Asks, after this notebook, answers
-- them per token into openalex.pdf.model_replies, which it owns.
CREATE TABLE IF NOT EXISTS openalex.pdf.model_asks (step STRING, key STRING, endpoint STRING, prompt STRING, max_tokens INT,
  staged_at TIMESTAMP) COMMENT 'Model asks staged by steps of the PDF tagger, answered per token by Answer Model Asks (oxjob #2205)';

-- COMMAND ----------

-- One door (oxjob #2952): the grant backfills (NightlyGrants' pdf_backfill, the manual BackfillPdfAwardMatches) file nothing
-- themselves. They queue the PDF texts in which they found a funder's new grant numbers; step 1r takes them into this run.
CREATE TABLE IF NOT EXISTS openalex.pdf.retag_queue (work_id BIGINT, all_sections STRING, queued_at TIMESTAMP, reason STRING)
  COMMENT 'PDF texts the grant backfills queue for the next Tag Pdf Awards run, which tags them through every step (oxjob #2952)';

-- COMMAND ----------

-- Step 3a's queue, made here in step 0 because step 1r (oxjob #2952) counts its claims still waiting for the matcher.
-- Step 3a (oxjob #2373): the funder of each string found is the shared funder name matcher's answer for that string and
-- the paper's authors' countries, not the keep list row's fixed id. Each (work, string) joins a queue; the pairs the matcher
-- has answered become this run's staging rows, with its funder. The queue is the tagger's own state, like its checkpoints:
-- the matcher's mentions table has no room for the section text steps 3c and 5 read when the pair is linked a day later,
-- and staging can't keep unanswered rows without every later step skipping them. Rows leave when their work's strings are
-- all decided, or after 14 days unanswered (step 6c; step 6d fails the run past 5 days), so it holds about a day's finds.
CREATE TABLE IF NOT EXISTS openalex.pdf.funder_claims (
  mention_id STRING, work_id BIGINT, funder_name STRING, printed_name STRING, sentence STRING, grant_numbers ARRAY<STRING>,
  all_sections STRING, source STRING, found_at TIMESTAMP, decision STRING, decided_funder_id BIGINT, decided_at TIMESTAMP
);

-- COMMAND ----------

-- Seed with initial values if empty
INSERT INTO openalex.pdf.funder_award_parse_checkpoint
SELECT
  now() - INTERVAL 6 HOURS AS window_start,
  now() AS run_cutoff
WHERE NOT EXISTS (SELECT 1 FROM openalex.pdf.funder_award_parse_checkpoint);

-- COMMAND ----------

-- Step 1: Stamp run_cutoff to now() — captures the end of our processing window
-- before any queries run, so no rows are lost between query start and commit
UPDATE openalex.pdf.funder_award_parse_checkpoint
SET run_cutoff = now();

-- COMMAND ----------

-- Step 1r (oxjob #2952, one door): the texts the backfills queued before run_cutoff, oldest first, at most 2,000 works a run,
-- and none while the name matcher is behind (100,000 or more claims waiting for its answer); the rest wait for the next run.
-- A queued text's names become claims like a new PDF's (step 3a), answered by the name matcher (Funder Names) and, for names
-- several funders share, Funder Claim Verdicts (at most 200,000 a run, oldest first). A backfill's texts are longer than a
-- new PDF's and ~2.2 a work: the 17 Dec backfill (5,116 works) gave 46 claims a work, 237,680 in all, against 5.6 a work for
-- that night's new PDFs. 2,000 works give about 92,000 claims and, at roughly a quarter of the texts asked, ~1,100 step 5p
-- questions. Waiting on the matcher keeps a backfill from putting days of claims ahead of the night's new PDFs. "Waiting" is
-- step 3a's rule for a claim that stays queued, read before step 3a applies the matcher's latest answers: no final answer
-- row, or one with no matcher status and no funder, or the matcher's own 'awaiting_matcher' hold (18 Dec: a few dozen claims
-- older than a day). Step 2 adds the taken texts as PDF texts; step 5q takes them off the queue.
CREATE OR REPLACE TABLE openalex.pdf.retag_queue_run AS
WITH matcher AS (
  SELECT count(*) < 100000 AS has_room
  FROM openalex.pdf.funder_claims c
  LEFT JOIN openalex.funders.funder_mention_resolution fr ON fr.mention_id = c.mention_id
  WHERE c.decision IS NULL
    AND (fr.mention_id IS NULL
      OR (fr.matcher_status IS NULL AND ((fr.hold_reason IS NULL AND fr.funder_id IS NULL) OR fr.hold_reason = 'awaiting_matcher')))
),
taken AS (
  SELECT q.work_id
  FROM openalex.pdf.retag_queue q
  CROSS JOIN openalex.pdf.funder_award_parse_checkpoint cp
  CROSS JOIN matcher m
  WHERE q.queued_at < cp.run_cutoff AND m.has_room
  GROUP BY q.work_id
  ORDER BY min(q.queued_at), q.work_id
  LIMIT 2000
)
SELECT DISTINCT q.work_id, q.all_sections, q.queued_at
FROM openalex.pdf.retag_queue q
JOIN taken t ON t.work_id = q.work_id
CROSS JOIN openalex.pdf.funder_award_parse_checkpoint cp
WHERE q.queued_at < cp.run_cutoff;

-- COMMAND ----------

-- Step 1a (oxjob #2215): the landing-page checkpoint, (ingested_at, taxicab_id) after done_through up to run_through.
-- landing_page_parsed has one writer (the LandingPageWork pipeline), which stamps each
-- batch with one ingested_at and commits batches in order, so a batch still being written always sorts after every
-- page read here: nothing is skipped and no time lag is needed. Starts at the 14 Nov 2026 Parseland deploy that added
-- the sections (earlier rows have none).
CREATE TABLE IF NOT EXISTS openalex.pdf.landing_page_funder_checkpoint (
  done_through_ts TIMESTAMP,
  done_through_id STRING,
  run_through_ts TIMESTAMP,
  run_through_id STRING
);

-- COMMAND ----------

INSERT INTO openalex.pdf.landing_page_funder_checkpoint
SELECT TIMESTAMP'2026-11-14 16:00:00', '', TIMESTAMP'2026-11-14 16:00:00', ''
WHERE NOT EXISTS (SELECT 1 FROM openalex.pdf.landing_page_funder_checkpoint);

-- COMMAND ----------

-- Funder and award rows that only a landing page gave (oxjob #2215), so they can be found and removed.
CREATE TABLE IF NOT EXISTS openalex.pdf.landing_page_funder_rows (
  kind STRING,
  work_id BIGINT,
  funder_id STRING,
  funder_award_id STRING,
  logged_at TIMESTAMP
);

-- COMMAND ----------

-- Step 1b (oxjob #2215): this run's landing pages end at the 500,000th page with a section after done_through (or at the
-- last one). Fixed here, before step 2, so every read of funder_sections sees the same pages and a failed run retries
-- the same range.
-- shortcut: a fixed 500K cap for the daily run. A corpus re-parse drains in one run from a branch with a bigger cap
-- (21 Nov 2026: 28.9M pages, #2215 EXPLORE section 15).
-- The page filter here and in step 2's recent_pages must stay the same. The bare ingested_at bound repeats the struct
-- test so the scan can skip files; keep it.
MERGE INTO openalex.pdf.landing_page_funder_checkpoint t
USING (
  WITH cp AS (SELECT done_through_ts, done_through_id FROM openalex.pdf.landing_page_funder_checkpoint),
  pending AS (
    SELECT lp.ingested_at, coalesce(lp.taxicab_id, '') AS tid
    FROM openalex.landing_page.landing_page_parsed lp
    CROSS JOIN cp
    WHERE lp.ingested_at >= cp.done_through_ts
      AND struct(lp.ingested_at, coalesce(lp.taxicab_id, '')) > struct(cp.done_through_ts, cp.done_through_id)
      AND lp.had_error = false
      AND (lp.acknowledgments IS NOT NULL OR lp.funding_statement IS NOT NULL)
    ORDER BY lp.ingested_at, tid
    LIMIT 500000
  )
  SELECT max(struct(ingested_at, tid)) AS through FROM pending
) s
ON true
WHEN MATCHED THEN UPDATE SET
  t.run_through_ts = coalesce(s.through.ingested_at, t.done_through_ts),
  t.run_through_id = coalesce(s.through.tid, t.done_through_id);

-- COMMAND ----------

-- Step 1c (oxjob #2712): the funding-sentence reader, a temporary function for step 2. It returns the sentences of a
-- PDF's whole TEI that say who paid for the work, outside the sections step 2 already reads, cut to what step 3 should
-- read of each, and (oxjob #2737), after chr(2), those that name funding but whose subject is not the work. The rules
-- came from reading seeded samples of PDFs whose work served no funder (#2712 EXPLORE, #2737); each is named where it is
-- written. One expression, because a SQL function can't be called inside another's lambda. Every regex runs unchanged in
-- Python too (tests/test_tag_pdf_funding_sentences.py); none repeats an alternation without a bound, because Java
-- recurses on those and one PDF overflowed its stack.
CREATE OR REPLACE TEMPORARY FUNCTION tei_funding_sentences(xml STRING) RETURNS STRING
RETURN transform(array(
    -- The text: no bibliography (cut where it starts: GROBID writes it last), nothing step 2 reads already, no tables,
    -- no markup. Figures stay: GROBID often puts a page's footnotes, the funding note among them, in a figure's
    -- description.
    replace(regexp_replace(regexp_replace(regexp_replace(substring_index(xml, '<listBibl', 1),
      '(?s)<div[^>]*type="(?:acknowledgement|funding)"[^>]*>.*?</div>|<funder[^>]*>.*?</funder>|<table[^>]*>.*?</table>', ' '),
      '<[^>]+>', ' '), '\\s+', ' '), '&amp;', '&')
  ), t -> CASE
    -- A page of conference abstracts prints each abstract's funding note next to the next abstract's title, so its
    -- notes can't be told from their neighbours': skip it (poster or session codes, or two numbered all-capitals titles).
    WHEN t RLIKE '\\b\\d{1,4}-(?:Pos|Plat|Symp|Subg|Wkshp)\\b|\\bBoard B\\d{1,4}\\b|\\b\\d{1,2}:\\d{2} [0-9]?[A-Z]{1,6}\\d{1,2}\\.'
      OR size(regexp_extract_all(t, '(?<![\\w.])\\d{1,4}\\s+[A-Z][A-Z-]{2,}(?:\\s+(?:[A-Z][A-Z,:-]+|A)){4,30}', 0)) >= 2 THEN ''
    ELSE transform(array(transform(filter(
      -- Sentences end at . ! ? before a capital (not after an initial or a common abbreviation), and also at a footnote
      -- number, an address, a copyright or "Received" line run into the paragraph, and a period with no space before
      -- the next article's title.
      split(t, '(?<=[.!?])(?<!\\bNo\\.)(?<!\\bNos\\.)(?<!\\bno\\.)(?<!\\bnos\\.)(?<!\\bNr\\.)(?<!\\bnr\\.)(?<!\\bDr\\.)(?<!\\bProf\\.)(?<!\\bInc\\.)(?<!\\bCo\\.)(?<!\\bLtd\\.)(?<!\\bCorp\\.)(?<!\\bSt\\.)(?<!\\bJr\\.)(?<!\\bvs\\.)(?<!\\bal\\.)(?<!\\bMr\\.)(?<!\\bMs\\.)(?<!\\bFig\\.)(?<!\\bEq\\.)(?<!\\bRef\\.)(?<!\\bcf\\.)(?<!\\bGrant\\.)(?<!\\bgrant\\.)(?<!\\bContr\\.)(?<!\\bProj\\.)(?<!\\bUniv\\.)(?<!\\bDept\\.)(?<!\\bInst\\.)(?<!\\bNatl\\.)(?<!\\bSci\\.)(?<!\\bRes\\.)(?<!\\bFound\\.)(?<!\\bAssoc\\.)(?<!\\bSoc\\.)(?<!\\bAgric\\.)(?<!\\bMed\\.)(?<!\\bTech\\.)(?<!\\bAcad\\.)(?<!\\bMin\\.)(?<!\\bGov\\.)(?<!\\bGovt\\.)(?<!\\bDev\\.)(?<!\\bEduc\\.)(?<!\\bAdmin\\.)(?<!\\bMgmt\\.)(?<!\\bComm\\.)(?<!\\bCoop\\.)(?<!\\bDiv\\.)(?<!\\bLab\\.)(?<!\\bHosp\\.)(?<!\\bCtr\\.)(?<!\\bCent\\.)(?<!\\bFed\\.)(?<!\\bNat\\.)(?<!\\bAm\\.)(?<!\\bInt\\.)(?<!\\bSer\\.)(?<!\\bVol\\.)(?<!\\bSuppl\\.)(?<!\\bSect\\.)(?<!\\b[A-Z]\\.)\\s+(?=[A-Z])|(?<=[a-z0-9]{2}\\.)(?=[A-Z][a-z]{2,})|(?<=[.;:,)])\\s+(?=\\d{1,2}\\s?[A-Z][a-z])|(?<=[.!?][)\\]\\x22”])\\s+(?=[A-Z])|\\s+(?=\\(Corresponding author)|\\s+(?=(?:\\(?[a-z\\d]\\)\\s?)?(?:Present|Current|Permanent|Postal) [Aa]ddress|Also at\\b|[Aa]ddress\\s?:|E-?mail\\b|Corresponding author|©|Copyright\\b|Received\\b|Accepted\\b|Downloaded from\\b|Key ?words\\b|https?://|[Oo]n (?:study |sabbatical )?leave from\\b)'),
      s -> length(s) <= 1500
        -- a funding verb or phrase ("supported", "funded", "under grant", "financial support", "funding was provided")
        AND s RLIKE '(?i)\\b(?:supported|funded|sponsored|financed|subsidi[sz]ed|co-?funded|aided)\\b|financial(?:ly)? support|\\bunder\\s+(?:the\\s+)?(?:[\\w-]+\\s+){0,3}?(?:grants?|awards?|contracts?)\\b|\\backnowledges?\\s+(?:the\\s+)?(?:[\\w-]+\\s+){0,2}?(?:support|funding)|\\bfunding\\b.{0,60}?\\b(?:was|were|is|has been) (?:provided|received|obtained)\\b'
        -- not a report disclaimer, a "no funding" line, a conflict-of-interest line, a facility's boilerplate ("IRAM is
        -- supported by"), an idea supported by evidence, or a cited claim ("(Smith, 2017)")
        AND NOT s RLIKE '(?i)prepared as an account of work sponsored|neither the united states government|nor any agency thereof|\\bno (?:[\\w-]+ ){0,3}(?:funding|financial support|grants?|funds|sponsorship)\\b|\\bnot (?:[\\w-]+ ){0,2}(?:funded|supported|sponsored)\\b|\\bwithout (?:any )?(?:[\\w-]+ )?(?:funding|financial support)\\b|conflicts? of interest|competing interests?|consult(?:ing|ancy) fees|consultant (?:to|for)\\b|\\bhonorari|speakers?\\W? (?:bureau|fees)|advisory board|\\bstock\\b|\\bequity\\b|royalt|\\bemployee of|declarations? of (?:competing )?interests?|\\bIRAM is supported\\b|\\bis a (?:national )?facility\\b|\\b(?:supported|funded) by (?:(?:the|a|an|these|this|our|their|previous|recent|other|several|many|some) )*(?:theor|findings?\\b|results?\\b|data\\b|evidence|literature|stud(?:y|ies)\\b|observations?\\b|analys|experiments?\\b|arguments?\\b|facts?\\b|examples?\\b|reports?\\b|the fact\\b|research\\b|data ?sets?\\b)|\\([A-Z][\\w .&-]{1,60},? (?:19|20)\\d\\d[a-z]?\\)|\\b[A-Z][a-z]+ (?:et al\\. )?\\((?:19|20)\\d\\d[a-z]?\\)|nothing to disclose'
    ), s -> named_struct('s', s, 'c', regexp_extract(s, '((?i:\\b(?:supported|funded|sponsored|financed|subsidi[sz]ed|co-?funded|aided)\\b|financial(?:ly)? support|\\bunder\\s+(?:the\\s+)?(?:[\\w-]+\\s+){0,3}?(?:grants?|awards?|contracts?)\\b|\\backnowledges?\\s+(?:the\\s+)?(?:[\\w-]+\\s+){0,2}?(?:support|funding)|\\bfunding\\b.{0,60}?\\b(?:was|were|is|has been) (?:provided|received|obtained)\\b)(?:\\s*(?!(?:which|managed|operated|approved|[Ee]thics|[Ee]thical)\\b|(?:granted|awarded|allocated) to\\b)\\S+){0,80})', 1), 'kind', CASE
        -- oxjob #2737: a facility's boilerplate ("The telescope operated by AURA is supported by the NSF") is never gated,
        -- where its subject would be cut off; it can be an open sentence (below)
        WHEN s RLIKE '(?i)\\boperated by\\b' THEN CASE WHEN s RLIKE '(?i)\\b(?:supported|funded|sponsored|financed|subsidi[sz]ed|co-?funded)\\s+(?:(?:in part|partly|partially|jointly|mainly|primarily|largely|generously|financially|also|fully|wholly|principally|substantially|currently|additionally|kindly)\\s+){0,2}(?:by|from|through|under|via)\\b|\\b(?:supported|funded|sponsored|financed)\\s+with\\s+(?:a\\s+|an\\s+)?(?:[\\w-]+\\s+){0,2}?(?:grants?|funds?|funding|fellowships?|scholarships?|awards?)\\b|\\bfinancial(?:ly)?\\s+support|\\bfunding\\b.{0,60}?\\b(?:was|were|is|has been) (?:provided|received|obtained)\\b|\\bunder\\s+(?:the\\s+)?(?:[\\w-]+\\s+){0,3}?(?:grants?|awards?|contracts?)\\b|\\backnowledges?\\s+(?:the\\s+)?(?:[\\w-]+\\s+){0,2}?(?:funding|financial support)' AND NOT s RLIKE '(?i)\\bdisclos|\\breports? (?:financial support|grants?|funding) (?:was|were) provided by\\b' THEN 'open' END
        -- gated: it says this work was paid for, one of:
        -- the work as subject ("This work was partly supported by"; never through "which ... is funded by")
        WHEN s RLIKE '(?i)\\b(?:this|the present|the current|our|present)\\s+(?:[\\w-]+\\s+){0,2}?(?:work|research|study|project|paper|article|investigation|manuscript|publication|review|trial|thesis|dissertation|book|chapter|report|contribution|experiments?|analysis|survey|collaboration|effort|material|note|letter|communication)\\b(?:\\s+(?!(?:which|that|who|whose)\\b)[\\w,()-]+){0,6}?\\s+(?:was|were|is|are|has been|have been|being)\\s+(?:[\\w,-]+\\s+){0,3}?(?:supported|funded|sponsored|financed|aided|subsidi[sz]ed|co-?funded)\\b|\\bthe\\s+(?:work|research|study|project|investigation|paper|article)\\s+(?:was|were|is|are|has been|have been|being)\\s+(?:[\\w,-]+\\s+){0,3}?(?:supported|funded|sponsored|financed|aided|subsidi[sz]ed|co-?funded)\\b|(?-i:\\b(?:[A-Z]\\.\\s?)+[A-Z][a-z]+)[\\x27’]s\\s+(?:research|work|study|project)\\s+(?:was|were|is|are|has been|have been|being)\\s+(?:[\\w,-]+\\s+){0,3}?(?:supported|funded|sponsored|financed|aided|subsidi[sz]ed|co-?funded)\\b|\\bfunding (?:for|of) (?:this|the present|our) (?:[\\w-]+\\s+){0,2}?(?:work|research|study|project|paper|article|investigation|manuscript|publication|review|trial|thesis|dissertation|book|chapter|report|contribution|experiments?|analysis|survey|collaboration|effort|material|note|letter|communication)\\b.{0,40}?\\b(?:was|is) provided by\\b'
          -- a work noun right before the verb ("* The project supported by", "based upon work supported by")
          OR s RLIKE '(?:(?i:\\b(?:the|this|our)\\s+(?:project|work|research|study))|\\b(?:Project|Work|Research|Study))\\s+(?i:(?:(?:was|is|has been)\\s+)?(?:(?:partially|partly|in part|financially|jointly|mainly|also)\\s+)?(?:supported|funded|sponsored|financed)\\s+(?:in part\\s+)?by)\\b|(?i:\\bbased (?:in part )?(?:up)?on work supported (?:in part )?by\\b)'
          -- a note's opening ("Supported in part by NSF grant ...")
          OR s RLIKE '(?i)^\\W{0,3}(?:\\d{1,2}\\s+|[a-z]\\s+)?(?:(?:the|this)\\s+)?(?:(?:project|work|research|study|investigation|paper)\\s+)?(?:(?:was|is|has been)\\s+)?(?:(?:partially|partly|in part|financially|jointly|generously|also)\\s+)?(?:supported|funded|sponsored|financed|aided)\\b'
          -- a grant number ("grant #CCF-0431088", "Grant Nos. 11774131", "contract DE-AC02-05CH11231")
          OR s RLIKE '(?i)(?:\\b(?:grants?|awards?|contracts?|agreements?|fellowships?)\\b\\s*(?:no\\.?|nos\\.?|nr\\.?|numbers?|#|n°|n\\.°)?|\\bprojects?\\s*(?:no\\.?|nos\\.?|nr\\.?|numbers?|#|n°|n\\.°))\\s*[:#]?\\s*\\(?(?-i:[A-Z]{0,8})[-\\s/]?\\d[\\w/.-]*\\d'
          -- the authors' thanks that name money ("We acknowledge financial support from"; "the support of Dr. X" is help)
          OR s RLIKE '(?i)^(?=.*\\b(?:financial|financially|funding|funds?|grants?|fellowships?|scholarships?|awards?|contracts?|sponsor\\w*)\\b).*?(?:\\b(?:we|the authors?|authors?|I)\\s+(?:[\\w-]+\\s+){0,2}?(?:acknowledges?|thanks?|(?:is|are) grateful|gratefully acknowledges?)\\b.{0,120}?\\b(?:support|funding|grants?|fellowships?|scholarships?)\\b|\\b(?:financial|research)\\s+support\\s+(?:from|of|by)\\b.{0,160}?\\b(?:acknowledged|appreciated)\\b)'
          -- an author as subject ("H. Spinrad's research was supported by", "G. H. was supported by")
          OR s RLIKE '(?:\\b(?:[A-Z]\\.\\s?){1,3}\\s?[A-Z][a-z]+|\\b(?:[A-Z]\\.\\s?){2,3}|\\b[A-Z][a-z]+\\s+[A-Z][a-z]+|\\b[A-Z]{2,4})(?:[\\x27’]s)?\\s+(?:(?:research|work)\\s+)?(?:is|was|were|are|has been|have been)\\s+(?:(?:partially|partly|also|in part|financially|generously)\\s+)?(?:supported|funded)\\s+(?:in part\\s+)?by\\b' THEN 'gated'
        -- oxjob #2737: open, a funding sentence whose subject is not the work ("Our project, which is funded by the FNR",
        -- "The first author was funded by", "The BarnacleSat mission is supported by"), with a stricter cue: a funding verb
        -- used passively (supported / funded ... by, from, through, under), financial support, funding provided, an award
        -- or contract "under", or thanks that name funding (never a bare "aided" or "the support of Dr X"); never a
        -- disclosure ("Disclosure: X's position is funded through unrestricted financial support from", "X reports
        -- financial support was provided by")
        WHEN s RLIKE '(?i)\\b(?:supported|funded|sponsored|financed|subsidi[sz]ed|co-?funded)\\s+(?:(?:in part|partly|partially|jointly|mainly|primarily|largely|generously|financially|also|fully|wholly|principally|substantially|currently|additionally|kindly)\\s+){0,2}(?:by|from|through|under|via)\\b|\\b(?:supported|funded|sponsored|financed)\\s+with\\s+(?:a\\s+|an\\s+)?(?:[\\w-]+\\s+){0,2}?(?:grants?|funds?|funding|fellowships?|scholarships?|awards?)\\b|\\bfinancial(?:ly)?\\s+support|\\bfunding\\b.{0,60}?\\b(?:was|were|is|has been) (?:provided|received|obtained)\\b|\\bunder\\s+(?:the\\s+)?(?:[\\w-]+\\s+){0,3}?(?:grants?|awards?|contracts?)\\b|\\backnowledges?\\s+(?:the\\s+)?(?:[\\w-]+\\s+){0,2}?(?:funding|financial support)' AND NOT s RLIKE '(?i)\\bdisclos|\\breports? (?:financial support|grants?|funding) (?:was|were) provided by\\b' THEN 'open' END))),
    -- More than 4 gated sentences is a collection (a proceedings volume, an abstracts book, a review quoting each
    -- study's funding): none of them is the work's. Of each gated sentence step 3 reads from its first funding verb to
    -- 80 words on (c), since funders are named after the verb and what comes before it is the subject ("The National Drug
    -- and Alcohol Research Centre is supported by") or a heading or address run in. That stops before "which" (a
    -- funder's own funders), "managed", "operated", "approved", ethics, and "granted / awarded to"; a contract's other
    -- party ("under Contract No. X with the National Renewable Energy Laboratory") and " at / to <name>" (a programme's
    -- host, a grant's recipient) are dropped, except an institution's own funding unit ("Deanship of Scientific
    -- Research at King Saud University" becomes "..., King Saud University") and a campus ("University of California
    -- at Berkeley" keeps its " at ", marked with chr(1) while the hosts are dropped). The replacements are written
    -- with chr(36) because a job run blanks a literal dollar sign (#1932).
    -- oxjob #2737: an open sentence keeps what comes before its clause as written (its subject, which step 3c's model
    -- needs to tell whose funding it is) and its clause cut and tidied the same way, so its award numbers are the
    -- clause's. The open sentences come after chr(2) (step 2 makes them their own section, 'pdf_sentence_open'); more
    -- than 4 of them is prose, and a text that still holds more than 2 acknowledgement headings is a supplement
    -- of abstracts printed together: then none is read. The gated text before chr(2) is #2712's, unchanged.
    a -> CASE WHEN size(filter(a, x -> x.kind = 'gated')) <= 4 THEN transform(array(transform(
      filter(a, x -> x.kind IS NOT NULL), x -> named_struct('kind', x.kind, 't', concat(
        CASE WHEN x.kind = 'open' THEN substring(x.s, 1, instr(x.s, x.c) - 1) ELSE '' END,
        replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x.c,
          '\\b((?:Deanship|Graduate School|Research Fund|Research Foundation|Scientific Research Projects?|Research Office|Office of Research)\\b[^,;()]{0,40}?) at\\b', concat(chr(36), '1,')),
          '((?:[Cc]ontract|[Aa]greement)\\b[^,;()]{0,40}?) with (?:the )?(?:[A-Z][^\\s,;()]*\\s?(?:(?:of|for|and|de|du|für|di)\\s(?:the\\s)?)?)+', concat(chr(36), '1 ')),
          '\\b(Universit(?:y|é|à|ät|ad|ade|ate) of [A-Z][\\w.-]*(?: [A-Z][\\w.-]*){0,2}) at\\b', concat(chr(36), '1 ', chr(1), 'at')),
          ' (?:at|to) (?:the )?(?:[A-Z][^\\s,;()]*\\s?(?:(?:of|for|and|de|du|für|di)\\s(?:the\\s)?)?)+', ' '), chr(1), ''))))),
      b -> concat(array_join(transform(filter(b, x -> x.kind = 'gated'), x -> x.t), ' '), chr(2),
        CASE WHEN size(filter(b, x -> x.kind = 'open')) <= 4 AND size(regexp_extract_all(t, '\\bAcknowledge?ments?\\b', 0)) <= 2
          THEN array_join(transform(filter(b, x -> x.kind = 'open'), x -> x.t), ' ') ELSE '' END))[0]
      ELSE '' END)[0]
  END)[0];

-- COMMAND ----------

-- Funder and award rows that only the funding sentences gave (oxjob #2712), so they can be found and removed.
CREATE TABLE IF NOT EXISTS openalex.pdf.pdf_sentence_funder_rows (
  kind STRING,
  work_id BIGINT,
  funder_id STRING,
  funder_award_id STRING,
  logged_at TIMESTAMP
);

-- COMMAND ----------

-- Step 2: Extract funder/acknowledgement/funding sections from PDFs in window (and, oxjob #2215, from the landing
--         pages in step 1b's range), map (native_id, native_id_namespace) -> work_id; source = 'pdf' | 'landing_page'
--         (oxjob #2712: and a PDF's funding sentences outside those sections, source = 'pdf_sentence'; oxjob #2737: and
--         its open funding sentences, source = 'pdf_sentence_open')
CREATE OR REPLACE TEMP VIEW funder_sections AS
WITH checkpoint AS (
  SELECT window_start, run_cutoff FROM openalex.pdf.funder_award_parse_checkpoint
),
recent_pdfs AS (
  SELECT g.native_id, g.native_id_namespace, g.xml_content
  FROM openalex.pdf.grobid_processing_results g
  CROSS JOIN checkpoint cp
  -- oxjob #789: campaign RE-parses land in the window with fresh created_date
  -- but were already award-scanned from their original parse — skip them here.
  -- Their improved 0.9.1 sections get harvested in a deliberate batch later
  -- (the #738 extract-then-join precondition), not through the daily window.
  LEFT ANTI JOIN openalex.pdf.reparse_campaign_789 c
    ON g.source_pdf_id = c.source_pdf_id
  WHERE g.created_date >= cp.window_start
    AND g.created_date < cp.run_cutoff
    AND g.xml_content IS NOT NULL
),
work_id_map AS (
  SELECT
    rp.native_id, rp.native_id_namespace,
    MAX(lm.work_id) AS work_id
  FROM recent_pdfs rp
  JOIN openalex.works.locations_mapped lm
    ON rp.native_id = lm.native_id AND rp.native_id_namespace = lm.native_id_namespace
  WHERE lm.work_id IS NOT NULL
  GROUP BY rp.native_id, rp.native_id_namespace
),
with_work_id AS (
  SELECT DISTINCT wm.work_id, rp.xml_content
  FROM recent_pdfs rp
  JOIN work_id_map wm
    ON rp.native_id = wm.native_id AND rp.native_id_namespace = wm.native_id_namespace
),
tagged_xml AS (
  -- oxjob #2373 (finder): GROBID's own funder tags, one name each, kept as a list beside the joined text
  SELECT work_id, xml_content, flatten(transform(
      regexp_extract_all(xml_content, '<funder[^>]*>(.*?)</funder>', 1),
      block -> regexp_extract_all(block, '<orgName[^>]*>([^<]+)</orgName>', 1)
    )) AS funder_tags
  FROM with_work_id
),
raw_sections AS (
  SELECT
    work_id,
    array_join(funder_tags, ', ') AS funders,
    funder_tags,
    array_join(transform(
      regexp_extract_all(xml_content, '<div[^>]*type="acknowledgement"[^>]*>(.*?)</div>', 1),
      block -> regexp_replace(block, '<[^>]+>', ' ')
    ), ' ') AS acknowledgement,
    array_join(transform(
      regexp_extract_all(xml_content, '<div[^>]*type="funding"[^>]*>(.*?)</div>', 1),
      block -> regexp_replace(block, '<[^>]+>', ' ')
    ), ' ') AS funding,
    -- oxjob #3124: the PDF's own title and its authors' surnames, for step 5e to see whose text this is
    regexp_extract(substring_index(xml_content, '</teiHeader>', 1), '(?s)<titleStmt>\\s*<title[^>]*>([^<]*)</title>', 1) AS pdf_title,
    regexp_extract_all(substring_index(xml_content, '</teiHeader>', 1), '<surname>([^<]*)</surname>', 1) AS pdf_surnames,
    tei_funding_sentences(xml_content) AS sentences  -- oxjob #2712 (step 1c)
  FROM tagged_xml
),
-- oxjob #2215: landing pages in this run's range (step 1b), their sections as Parseland read them (verbatim text, no
-- markup), mapped to works through the record the page was fetched for (its DOI or repository id), as PDFs are.
lp_window AS (
  SELECT done_through_ts, done_through_id, run_through_ts, run_through_id
  FROM openalex.pdf.landing_page_funder_checkpoint
),
recent_pages AS (
  SELECT lp.native_id, lp.native_id_namespace,
    coalesce(lp.acknowledgments, '') AS acknowledgement,
    coalesce(lp.funding_statement, '') AS funding
  FROM openalex.landing_page.landing_page_parsed lp
  CROSS JOIN lp_window w
  WHERE lp.ingested_at >= w.done_through_ts AND lp.ingested_at <= w.run_through_ts
    AND struct(lp.ingested_at, coalesce(lp.taxicab_id, '')) > struct(w.done_through_ts, w.done_through_id)
    AND struct(lp.ingested_at, coalesce(lp.taxicab_id, '')) <= struct(w.run_through_ts, w.run_through_id)
    AND lp.had_error = false
    AND (lp.acknowledgments IS NOT NULL OR lp.funding_statement IS NOT NULL)
),
page_work_ids AS (
  SELECT rp.native_id, rp.native_id_namespace, MAX(lm.work_id) AS work_id
  FROM (SELECT DISTINCT native_id, native_id_namespace FROM recent_pages) rp
  JOIN openalex.works.locations_mapped lm
    ON rp.native_id = lm.native_id AND rp.native_id_namespace = lm.native_id_namespace
  WHERE lm.work_id IS NOT NULL
  GROUP BY rp.native_id, rp.native_id_namespace
),
page_sections AS (
  SELECT DISTINCT pw.work_id, '' AS funders, rp.acknowledgement, rp.funding
  FROM recent_pages rp
  JOIN page_work_ids pw
    ON rp.native_id = pw.native_id AND rp.native_id_namespace = pw.native_id_namespace
)
-- oxjob #2712: each PDF gives up to three sections, its funder / acknowledgement / funding text ('pdf'), its funding
-- sentences outside those ('pdf_sentence', step 1c's text before chr(2)) and (oxjob #2737) its open funding sentences,
-- whose subject is not the work ('pdf_sentence_open', after chr(2)). raw_sections is read once (an explode, not a second
-- UNION branch): each read of it scans the GROBID table again (~40 TB a run).
SELECT
  work_id, x.funders, x.acknowledgement, x.funding, x.all_sections, x.source, x.funder_tags, pdf_title, pdf_surnames,
  false AS retag
FROM raw_sections
LATERAL VIEW explode(array(
  named_struct('funders', funders, 'acknowledgement', acknowledgement, 'funding', funding,
    'all_sections', concat_ws(' ', funders, acknowledgement, funding), 'source', 'pdf', 'funder_tags', funder_tags),
  named_struct('funders', '', 'acknowledgement', '', 'funding', '',
    'all_sections', substring_index(sentences, chr(2), 1), 'source', 'pdf_sentence', 'funder_tags', CAST(array() AS ARRAY<STRING>)),
  named_struct('funders', '', 'acknowledgement', '', 'funding', '',
    'all_sections', substring_index(sentences, chr(2), -1), 'source', 'pdf_sentence_open', 'funder_tags', CAST(array() AS ARRAY<STRING>)))) e AS x
WHERE (x.source = 'pdf' AND (x.funders != '' OR x.acknowledgement != '' OR x.funding != ''))
  OR (x.source IN ('pdf_sentence', 'pdf_sentence_open') AND x.all_sections != '')
UNION ALL
SELECT
  work_id, funders, acknowledgement, funding,
  concat_ws(' ', funders, acknowledgement, funding) AS all_sections,
  'landing_page' AS source, CAST(array() AS ARRAY<STRING>) AS funder_tags, '' AS pdf_title, CAST(array() AS ARRAY<STRING>) AS pdf_surnames,
  false AS retag
FROM page_sections
WHERE acknowledgement != '' OR funding != ''
UNION ALL
-- oxjob #2952 (one door): the backfills' queued texts (step 1r), as PDF texts: built from the same XML by the same formula
-- (tag list, acknowledgement, funding), with no tag array and no sentences, so steps 3a, 3c and the sentence checks pass them;
-- no title or surnames either, so step 5e leaves them out (retag). A text queued twice is read once
SELECT work_id, '' AS funders, '' AS acknowledgement, '' AS funding, all_sections, 'pdf' AS source,
  CAST(array() AS ARRAY<STRING>) AS funder_tags, '' AS pdf_title, CAST(array() AS ARRAY<STRING>) AS pdf_surnames,
  true AS retag
FROM (SELECT DISTINCT work_id, all_sections FROM openalex.pdf.retag_queue_run);

-- COMMAND ----------

-- oxjob #2373 (finder): this run's sections, read once (each read of funder_sections scans the GROBID table again); step 3
-- matches the keep list's strings in them and step 3a claims GROBID's funder tags the keep list does not cover.
CREATE OR REPLACE TABLE openalex.pdf.funder_sections_run AS SELECT * FROM funder_sections;

-- COMMAND ----------

-- Step 3: Match sections to screened funders -> materialize as staging table
-- Persisting avoids re-evaluating funder_sections (XML-heavy) in later cells
CREATE OR REPLACE TABLE openalex.pdf.funder_matches_staging AS
WITH funder_regexes AS (
  SELECT
    fnk.name AS funder_name,
    LOWER(fnk.name) AS funder_name_lc,
    fnk.id AS funder_id,
    CAST(regexp_extract(fnk.id, 'F(\\d+)', 1) AS BIGINT) AS funder_id_numeric,
    fa.display_name AS funder_display_name,
    fa.ids.ror AS ror_id,
    fa.ids.doi AS doi,
    CONCAT(
      CASE
        WHEN fnk.id = 'https://openalex.org/F4320306076'
          AND LOWER(TRIM(fnk.name)) = 'national science foundation'
        THEN '(?i)(?<!\\bchinese\\s+)'
        WHEN fnk.id = 'https://openalex.org/F4320306076'
          AND LOWER(TRIM(fnk.name)) = 'nsf'
        THEN '(?<!(?i:\\bchinese)\\s+)'
        ELSE ''
      END,
      CASE
        WHEN fnk.name RLIKE '^[A-Z0-9\\.\\-\\s]+$' AND LENGTH(fnk.name) <= 10
        THEN CONCAT('\\b', regexp_replace(fnk.name, '([\\[\\](){}+*?^$.|\\\\])', '\\\\$1'), '\\b')
        ELSE CONCAT('(?i)\\b', regexp_replace(fnk.name, '([\\[\\](){}+*?^$.|\\\\])', '\\\\$1'), '\\b')
      END,
      CASE
        -- oxjob #874: these aliases prefix distinct funder names.
        WHEN fnk.id = 'https://openalex.org/F4320324089'
          AND LOWER(TRIM(fnk.name)) IN (
            'centre for quantum technologies',
            'center for quantum technologies'
          )
        THEN '(?i)(?!\\s*(?:,\\s*)?(?:and|&)\\s+applications\\b)'
        WHEN fnk.id = 'https://openalex.org/F4320306076'
          AND LOWER(TRIM(fnk.name)) IN (
            'national science foundation',
            'nsf'
          )
        THEN '(?i)(?!\\s*(?:,\\s*)?(?:\\(\\s*NSFC?\\s*\\)\\s*(?:,\\s*)?)?of\\s+china\\b)'
        ELSE ''
      END
    ) AS match_regex
  FROM openalex.common.funder_names_keep fnk
  JOIN openalex.funders.funders_api fa
    ON CAST(regexp_extract(fnk.id, 'F(\\d+)', 1) AS BIGINT) = fa.id
),
matched_aliases AS (
  SELECT DISTINCT fs.work_id, fs.all_sections, fs.source, fr.*
  -- oxjob #2215: the sections are spread over 1,024 tasks first. The cross join is CPU-bound on a few MB of text, so
  -- left to itself it ran in a handful of tasks (a 0.3% slice of the 21 Nov re-parse backlog: 292 s; spread: 51 s,
  -- the same rows).
  FROM (SELECT /*+ REPARTITION(1024) */ *, LOWER(all_sections) AS sections_lc FROM openalex.pdf.funder_sections_run) fs
  CROSS JOIN funder_regexes fr
  -- oxjob #2215: every alias regex matches the alias's own letters, so a section that does not contain the alias
  -- (case-folded) cannot match; the cheap test runs first and the regex, compiled anew for each pair, only on those.
  WHERE contains(fs.sections_lc, fr.funder_name_lc)
    AND fs.all_sections RLIKE fr.match_regex
),
alias_spans AS (
  -- Zero-width lookahead enumerates overlapping occurrences on ORIGINAL text.
  -- Capture the suffix after the literal alias; LENGTH gives 1-based [start,end).
  -- Existing regexes contain no capturing groups; do not slice away lookbehinds.
  SELECT m.*,
    LENGTH(m.all_sections) - LENGTH(tail) - LENGTH(m.funder_name) + 1 AS span_start,
    LENGTH(m.all_sections) - LENGTH(tail) + 1 AS span_end
  FROM matched_aliases m
  LATERAL VIEW explode(regexp_extract_all(
    m.all_sections, CONCAT('(?=(?:', m.match_regex, ')([\\s\\S]*))'), 1
  )) occurrences AS tail
),
parent_child AS (
  SELECT ror_id AS parent_ror, related_ror_id AS child_ror
  FROM openalex.institutions.ror_relationships
  WHERE LOWER(relationship_type) = 'child'
  UNION
  SELECT related_ror_id AS parent_ror, ror_id AS child_ror
  FROM openalex.institutions.ror_relationships
  WHERE LOWER(relationship_type) = 'parent'
),
nationalities AS (
  -- oxjob #2712: a country's adjective or name and the country it names, for embedded_spans
  SELECT * FROM VALUES
    ('American','US'),('US','US'),('U.S.','US'),('USA','US'),('British','GB'),('UK','GB'),('U.K.','GB'),('English','GB'),
    ('Scottish','GB'),('Welsh','GB'),('Irish','IE'),('Canadian','CA'),('Australian','AU'),('German','DE'),('French','FR'),
    ('Italian','IT'),('Spanish','ES'),('Portuguese','PT'),('Dutch','NL'),('Belgian','BE'),('Swiss','CH'),('Austrian','AT'),
    ('Swedish','SE'),('Danish','DK'),('Norwegian','NO'),('Finnish','FI'),('Icelandic','IS'),('Polish','PL'),('Czech','CZ'),
    ('Slovak','SK'),('Hungarian','HU'),('Romanian','RO'),('Bulgarian','BG'),('Greek','GR'),('Turkish','TR'),
    ('Russian','RU'),('Ukrainian','UA'),('Estonian','EE'),('Latvian','LV'),('Lithuanian','LT'),('Slovenian','SI'),
    ('Croatian','HR'),('Serbian','RS'),('Israeli','IL'),('Iranian','IR'),('Egyptian','EG'),('Chinese','CN'),
    ('Taiwanese','TW'),('Japanese','JP'),('Korean','KR'),('Indian','IN'),('Pakistani','PK'),('Thai','TH'),
    ('Vietnamese','VN'),('Malaysian','MY'),('Indonesian','ID'),('Brazilian','BR'),('Mexican','MX'),('Argentine','AR'),
    ('Argentinian','AR'),('Chilean','CL'),('Colombian','CO'),('Peruvian','PE'),('Nigerian','NG'),('Kenyan','KE'),
    ('Saudi','SA'),('Canada','CA'),('Sweden','SE'),('Denmark','DK'),('Norway','NO'),('Finland','FI'),('Germany','DE'),
    ('France','FR'),('Italy','IT'),('Spain','ES'),('Japan','JP'),('China','CN'),('Korea','KR'),('India','IN'),
    ('Brazil','BR'),('Russia','RU'),('Australia','AU')
  AS t(word, country)
),
embedded_spans AS (
  -- oxjob #2712: in a PDF's funding sentence (source 'pdf_sentence', or #2737's 'pdf_sentence_open'), an alias that is only part of a longer
  -- organisation's name names that other organisation: a different country's adjective right before it ("Swedish
  -- Medical Research Council" is not the UK's MRC; a funder with no country is never a mismatch), "<name> of" before it
  -- ("Natural Science Fund of Jiangsu Province"), " of <name>" after it when the funder's own name has no " of "
  -- ("National Cancer Institute of Canada", "Royal Society of Tropical Medicine"), or an organisation word after it
  -- ("Novo Nordisk Research Foundation"). Dropped like a covered span: a funder goes only when every span of it is.
  SELECT s.work_id, s.all_sections, s.funder_id_numeric, s.span_start, s.span_end
  FROM (
    SELECT a.*,
      substring(a.all_sections, greatest(1, a.span_start - 40), a.span_start - greatest(1, a.span_start - 40)) AS before,
      substring(a.all_sections, a.span_end, 40) AS after
    FROM alias_spans a
    WHERE a.source IN ('pdf_sentence', 'pdf_sentence_open')
  ) s
  JOIN openalex.funders.funders_api fa ON fa.id = s.funder_id_numeric
  LEFT JOIN nationalities n
    ON n.word = regexp_extract(s.before, '([A-Z][A-Za-z.]*)\\s+$', 1)
  WHERE (n.country IS NOT NULL AND fa.country_code IS NOT NULL AND n.country <> fa.country_code)
    OR s.before RLIKE '[A-Z][\\w-]*\\s+of\\s+(?:the\\s+)?$'
    OR (s.after RLIKE '^\\s+of\\s+(?:the\\s+)?[A-Z]' AND NOT fa.display_name RLIKE ' of ')
    OR s.after RLIKE '^\\s+(?:Research\\s+)?(?:Foundation|Fund|Council|Institute|Society|Association|Agency|Trust|Academy)\\b'
    -- oxjob #2737: in an open sentence, also an organisation word and "for" before it ("Joanna Cocozza Foundation for
    -- Children's Medical Research" is not the Children's Medical Research record)
    OR (s.source = 'pdf_sentence_open'
      AND s.before RLIKE '\\b(?:Foundation|Fund|Council|Institute|Society|Association|Agency|Trust|Academy|Centre|Center)\\s+for\\s+(?:the\\s+)?$')
),
covered_spans AS (
  SELECT s.work_id, s.all_sections, s.funder_id_numeric, s.span_start, s.span_end
  FROM alias_spans s
  JOIN alias_spans l
    ON s.work_id = l.work_id AND s.all_sections = l.all_sections
    AND s.funder_id_numeric <> l.funder_id_numeric
    AND l.span_start <= s.span_start AND l.span_end >= s.span_end
    AND l.span_end - l.span_start > s.span_end - s.span_start
  LEFT JOIN parent_child pc
    ON pc.parent_ror = REPLACE(s.ror_id, 'https://ror.org/', '')
    AND pc.child_ror = REPLACE(l.ror_id, 'https://ror.org/', '')
  GROUP BY s.work_id, s.all_sections, s.funder_id_numeric, s.span_start, s.span_end
  -- A registered child or same-ROR duplicate preserves umbrella/entity credit.
  HAVING MAX(CASE WHEN pc.parent_ror IS NOT NULL
    OR (NULLIF(REPLACE(s.ror_id, 'https://ror.org/', ''), '') =
        NULLIF(REPLACE(l.ror_id, 'https://ror.org/', ''), ''))
    THEN 1 ELSE 0 END) = 0
),
suppressed_spans AS (
  SELECT * FROM covered_spans
  UNION
  SELECT * FROM embedded_spans
),
surviving_funder_windows AS (
  SELECT DISTINCT s.work_id, s.all_sections, s.funder_id_numeric
  FROM alias_spans s
  LEFT ANTI JOIN suppressed_spans x
    ON s.work_id = x.work_id AND s.all_sections = x.all_sections
    AND s.funder_id_numeric = x.funder_id_numeric
    AND s.span_start = x.span_start AND s.span_end = x.span_end
),
suppressed_funder_windows AS (
  -- Drop only if ALL occurrences of ALL aliases are covered in this window.
  -- Overlapping/nested longer aliases cannot double-count away a standalone span.
  SELECT DISTINCT m.work_id, m.all_sections, m.funder_id_numeric
  FROM matched_aliases m
  LEFT ANTI JOIN surviving_funder_windows k
    ON m.work_id = k.work_id AND m.all_sections = k.all_sections
    AND m.funder_id_numeric = k.funder_id_numeric
)
SELECT DISTINCT
  m.work_id,
  m.all_sections,
  m.funder_name,
  m.funder_display_name,
  m.funder_id,
  m.funder_id_numeric,
  m.ror_id,
  m.doi,
  m.source
FROM matched_aliases m
LEFT ANTI JOIN suppressed_funder_windows x
  ON m.work_id = x.work_id AND m.all_sections = x.all_sections
  AND m.funder_id_numeric = x.funder_id_numeric;

-- COMMAND ----------

-- A run that finds far more than a day's strings (a re-parse let into the window; a day is ~165K, the 18 Nov surge 444K) stops
-- here, before the nightly matcher is asked to answer it: queue it as a priced backfill. The checkpoint does not advance.
SELECT CASE WHEN count(*) > 2000000
  THEN raise_error(concat('oxjob #2373: ', count(*), ' funder strings found in one run (limit 2,000,000); queue them as a ',
    'priced backfill, not through the nightly matcher'))
  END AS found_strings_check
FROM openalex.pdf.funder_matches_staging;

-- COMMAND ----------

-- This run's finds become claims (Casey's claims table, oxjob #2373): one row per (work, sentence, organisation as printed).
-- Each text is cut into sentences; for each place a keep-list string occurs, the claim holds the name as printed around it
-- (the capitalised words of the same name before it, "Swedish" Medical Research Council, "Zhejiang Provincial" Natural
-- Science Foundation of China, never across an "and" ("Oslo University Hospital and the University of Oslo" asks about the
-- university); an "of <Name>" after it, National Cancer Institute "of Canada", and an organisation word unless the string
-- already ends in one ("Oklahoma State University" stays itself before "Center for Water Research"); a
-- heading or sentence word, another organisation's name ending, or an acronym other than a country's ("ERC IUT and ERDF" asks
-- about ERDF; "EU H2020" and "US NIH" stay) cuts it), the sentence, and the grant numbers written
-- after that name up to the next name in the sentence ("NSF grant DMR-1234567 and NIH grant R01CA123": DMR-1234567 is
-- NSF's claim's, R01CA123 NIH's). The matcher answers each claim (the Funder Names job stages it as source 'fulltext', with
-- its sentence and numbers); the row keeps the list's string as its funder_name. A string no sentence holds whole stays a
-- claim of its own, with no numbers. A failed run's finds come back from the same window and are not claimed twice.
MERGE INTO openalex.pdf.funder_claims w
USING (
  WITH s AS (
    SELECT DISTINCT s.work_id, s.funder_name, s.all_sections, s.source, cp.run_cutoff,
      regexp_replace(s.funder_name, '([\\[\\](){}+*?^$.|\\\\])', '\\\\$1') AS escaped,
      s.funder_name RLIKE '(?i)\\b(?:Universit\\w*|College|Institut\\w*|Hospital|School|Centre|Center|Foundation|Fund|Council|Society|Association|Agency|Trust|Academy|Ministry|Department|Commission|Office|Laboratory|Programme|Program|Research)$' AS ends_with_body
    FROM openalex.pdf.funder_matches_staging s
    CROSS JOIN openalex.pdf.funder_award_parse_checkpoint cp
  ),
  tags AS (
    -- the finder (oxjob #2373, 4 Dec): every organisation GROBID tagged in a PDF's funding statement that holds none of the
    -- keep-list strings found in that PDF is a claim of its own (source 'pdf_tag'), so the matcher also answers names the keep
    -- list lacks ("Carlsberg Foundation", "FP7"). Its link needs the matcher's served answer and step 3c's check.
    -- name: the tag with GROBID's XML entities decoded (the matcher reads it); tag: as printed in the text, to find its sentence
    SELECT e.work_id, e.all_sections, e.tag,
      replace(replace(replace(replace(replace(e.tag, '&quot;', '"'), '&apos;', ''''), '&lt;', '<'), '&gt;', '>'), '&amp;', '&') AS name,
      cp.run_cutoff
    FROM (SELECT DISTINCT f.work_id, f.all_sections, trim(t) AS tag
          FROM openalex.pdf.funder_sections_run f LATERAL VIEW explode(f.funder_tags) x AS t WHERE f.source = 'pdf') e
    CROSS JOIN openalex.pdf.funder_award_parse_checkpoint cp
    LEFT ANTI JOIN (SELECT DISTINCT work_id, lower(funder_name) AS found FROM s) k
      ON k.work_id = e.work_id AND instr(lower(e.tag), k.found) > 0
    WHERE length(e.tag) BETWEEN 2 AND 150
  ),
  texts AS (
    SELECT DISTINCT work_id, all_sections, source FROM s
    UNION SELECT DISTINCT work_id, all_sections, 'pdf' AS source FROM tags
  ),
  sentences AS (
    SELECT t.work_id, t.all_sections, t.source, x.pos AS sentence_no, trim(x.col) AS sentence
    FROM texts t
    LATERAL VIEW posexplode(split(t.all_sections,
      '(?<=[.!?;])(?<!\\bNo\\.)(?<!\\bNos\\.)(?<!\\bno\\.)(?<!\\bnos\\.)(?<!\\bDr\\.)(?<!\\bProf\\.)(?<!\\bInc\\.)(?<!\\bLtd\\.)(?<!\\bCo\\.)(?<!\\bal\\.)(?<!\\bvs\\.)(?<!\\bSt\\.)(?<!\\b[A-Z]\\.)\\s+(?=[A-Z(])')) x AS pos, col
  ),
  places AS (
    SELECT s.work_id, s.funder_name, s.all_sections, s.source, s.run_cutoff, se.sentence_no, se.sentence, x.place
    FROM s
    JOIN sentences se ON se.work_id = s.work_id AND se.all_sections = s.all_sections AND se.source = s.source
    LATERAL VIEW explode(regexp_extract_all(se.sentence, concat(
      '((?:[A-Z][^\\s\\d,;:()\\[\\]]*\\s+(?:(?:of|for|the|de|du|des|für|&)\\s+)*){0,5}(?i:\\b', s.escaped, '\\b)',
      '(?:\\s+of(?:\\s+the)?(?:\\s+[A-Z][\\w\\x27’-]*)+',
      CASE WHEN s.ends_with_body THEN '' ELSE concat('|(?:\\s+(?:Research|Foundation|Fund|Council|Institute|Society|Association|',
        'Agency|Trust|Academy|Programme|Program|Centre|Center)\\b)+') END, ')?)'), 1)) x AS place
  ),
  named AS (
    SELECT p.*, instr(p.sentence, p.place) AS place_at,
      trim(concat(
        regexp_replace(regexp_replace(substring(p.place, 1, instr(lower(p.place), lower(p.funder_name)) - 1),
          '^.*\\b(?:Foundation|Fund|Council|Institute|Society|Association|Agency|Trust|Academy|University|Centre|Center|Funding|Funded|Funds|Acknowledg\\w*|Supported|Support|Financial|Grants?|Projects?|Programme|Program|Inc|Ltd|The|This|These|We|Our|And|By|From|In|With|Also|(?!(?:US|USA|UK|EU)\\b)[A-Z][A-Z0-9&]+)\\b\\.?\\s*', ''),
          '^(?:(?:of|for|and|the|de|du|des|für|&)\\s+)+', ''),
        substring(p.place, instr(lower(p.place), lower(p.funder_name))))) AS printed_name
    FROM places p
    WHERE instr(lower(p.place), lower(p.funder_name)) > 0
  ),
  segments AS (
    -- a claim's numbers are written after its name, up to where the next name in the sentence starts
    -- a number printed with a space inside it stays one number ("SFRH/BD/ 64470/2009", "167 621")
    SELECT n.work_id, n.funder_name, n.all_sections, n.source, n.run_cutoff, n.sentence, n.printed_name,
      regexp_replace(regexp_replace(substring(n.sentence, n.place_at + length(n.place),
        coalesce(min(o.place_at), length(n.sentence) + 1) - n.place_at - length(n.place)),
        '(?<=[/-]) (?=[0-9A-Za-z])', ''), '\\b(\\d{1,3}) (\\d{3})\\b', concat(chr(36), '1', chr(36), '2')) AS after_name
    FROM named n
    LEFT JOIN (SELECT DISTINCT work_id, all_sections, source, sentence_no, place_at FROM named) o
      ON o.work_id = n.work_id AND o.all_sections = n.all_sections AND o.source = n.source AND o.sentence_no = n.sentence_no
      AND o.place_at >= n.place_at + length(n.place)
    GROUP BY n.work_id, n.funder_name, n.all_sections, n.source, n.run_cutoff, n.sentence, n.printed_name, n.place_at, n.place
  ),
  claims AS (
    SELECT work_id, funder_name, all_sections, source, run_cutoff, left(sentence, 2000) AS sentence,
      CASE WHEN length(printed_name) <= 150 THEN printed_name ELSE funder_name END AS printed_name,
      array_distinct(flatten(collect_list(filter(regexp_extract_all(after_name, '([A-Za-z0-9][A-Za-z0-9/.-]{2,}[A-Za-z0-9])', 1),
        x -> length(regexp_replace(x, '[^0-9]', '')) >= 3 AND NOT x RLIKE '^(?:19|20)[0-9]{2}$')))) AS grant_numbers
    FROM segments
    GROUP BY work_id, funder_name, all_sections, source, run_cutoff, left(sentence, 2000),
      CASE WHEN length(printed_name) <= 150 THEN printed_name ELSE funder_name END
  ),
  unplaced AS (
    SELECT s.work_id, s.funder_name, s.all_sections, s.source, s.run_cutoff, left(s.all_sections, 2000) AS sentence,
      s.funder_name AS printed_name, CAST(array() AS ARRAY<STRING>) AS grant_numbers
    FROM s LEFT ANTI JOIN (SELECT DISTINCT work_id, funder_name, all_sections, source FROM named) n
      ON n.work_id = s.work_id AND n.funder_name = s.funder_name AND n.all_sections = s.all_sections AND n.source = s.source
  ),
  tag_claims AS (
    -- a tag's sentence: the first sentence that prints it after the tag list GROBID put at the head of the text (else that
    -- head); no numbers (step 5 matches every named funder's numbers)
    SELECT g.work_id, g.name AS funder_name, g.all_sections, 'pdf_tag' AS source, g.run_cutoff,
      left(coalesce(min_by(se.sentence, named_struct('head', se.sentence_no = 0, 'no', se.sentence_no)), g.all_sections), 2000) AS sentence,
      g.name AS printed_name, CAST(array() AS ARRAY<STRING>) AS grant_numbers
    FROM tags g
    LEFT JOIN sentences se ON se.work_id = g.work_id AND se.all_sections = g.all_sections AND se.source = 'pdf'
      AND instr(lower(se.sentence), lower(g.tag)) > 0
    GROUP BY g.work_id, g.tag, g.name, g.all_sections, g.run_cutoff
  )
  SELECT concat(work_id, ':fulltext:', sha2(concat_ws('|', source, sentence, printed_name), 256)) AS mention_id, *
  FROM (SELECT * FROM claims UNION ALL SELECT * FROM unplaced UNION ALL SELECT * FROM tag_claims)
) s
ON w.work_id = s.work_id AND w.funder_name = s.funder_name AND w.printed_name = s.printed_name AND w.sentence = s.sentence
  AND w.source = s.source AND w.all_sections = s.all_sections
WHEN NOT MATCHED THEN INSERT (mention_id, work_id, funder_name, printed_name, sentence, grant_numbers, all_sections, source,
  found_at, decision, decided_funder_id, decided_at)
  VALUES (s.mention_id, s.work_id, s.funder_name, s.printed_name, s.sentence, s.grant_numbers, s.all_sections, s.source,
  s.run_cutoff, NULL, NULL, NULL);

-- COMMAND ----------

-- Each claim's answer is the matcher's final answer from the last Funder Names run (funder_mention_resolution, the table
-- every reader reads, so one precedence decides for all of them). A pair the keep list made leaves only when the matcher
-- decides the string (the rule every reader of a list follows, matcher-legs-2 30 Nov, as epmc-leg's 3ef21004):
-- - a funder and no hold, decided by evidence about this claim: a grant number written under it in exactly one owner's own
--   records ('number owner') or the claim's own sentence (Funder Claim Verdicts, 'claim verdict'): 'link' to that funder. An
--   answer from the name alone keeps the list's pair (matcher-legs-2, 30 Nov: on a blind deck the matcher's name-level moves
--   were 28 of 34 right, the wrong ones on unique names too: "University of Oslo" to its hospital);
-- - the claim's own sentence says it names no funder (a claim verdict of 'none' or 'not_a_funder'; a name-level 'none' alone
--   keeps the pair: on 30 Nov it dropped the Israel Science Foundation with its grant), or a reviewed hold says the string
--   names different bodies by country ('country_ambiguous_alias': the list's one-country id is the wrong-country error
--   itself): 'drop';
-- - unsure, held, or still unanswered after 14 days: 'keep', the list's own pair, as today;
-- - not staged yet, or the matcher has stored no answer yet: stays queued (NULL). A claim waits only while an answer is coming
--   (no final row, or no matcher status with no hold or the matcher's own 'awaiting_matcher'); a rule hold with no status
--   (target_ror_alias_scope, reviewed_generic_ambiguity, ...) never gets one, so it is decided now instead of holding its work's
--   links for 14 days (~20 claims a day, matcher-legs-2 6 Dec).
-- A GROBID tag the keep list does not hold (source 'pdf_tag', the finder) has no list pair to keep: it links to the matcher's
-- served answer (a funder, no hold) when that funder has a name on the keep list (End 2 End serves a paper-text row only under a
-- keep-list name, nightly_grants/lib/funding_links.py), and is dropped when the matcher answers otherwise, or after 3 days unanswered: a work's
-- links land together once all its claims are decided, so an unanswered tag (the matcher's name queue is shared) holds the
-- work's list links for at most three matcher nights. Step 3c then checks the link.
-- A decision holds once made, so a run retried after the matcher's next run never links a second funder for the same string.
MERGE INTO openalex.pdf.funder_claims w
USING (
  WITH q AS (
    SELECT mention_id, funder_name, min(found_at) AS found_at, bool_or(source = 'pdf_tag') AS tag
    FROM openalex.pdf.funder_claims GROUP BY mention_id, funder_name
  ),
  a AS (
    SELECT q.mention_id, q.funder_name, q.found_at, q.tag, r.mention_id AS answered, r.funder_id, r.hold_reason, r.matcher_status,
      r.resolution_path,
      r.funder_id IS NOT NULL AND r.hold_reason IS NULL
        AND (r.resolution_path IN ('number owner', 'claim verdict') OR (q.tag AND kf.fid IS NOT NULL)) AS links,
      CAST(regexp_extract(k.id, 'F(\\d+)', 1) AS BIGINT) AS list_funder_id
    FROM q
    LEFT JOIN openalex.funders.funder_mention_resolution r ON r.mention_id = q.mention_id
    LEFT JOIN openalex.common.funder_names_keep k ON k.name = q.funder_name
    LEFT JOIN (SELECT DISTINCT CAST(regexp_extract(id, 'F(\\d+)', 1) AS BIGINT) AS fid FROM openalex.common.funder_names_keep) kf
      ON kf.fid = r.funder_id
  )
  SELECT a.mention_id, a.funder_name, cp.run_cutoff,
    CASE
      WHEN a.links THEN 'link'
      WHEN (a.resolution_path = 'claim verdict' AND a.matcher_status IN ('none', 'not_a_funder'))
        OR a.hold_reason = 'country_ambiguous_alias' OR (a.tag AND a.matcher_status IS NOT NULL) THEN 'drop'
      WHEN a.funder_id IS NOT NULL AND a.hold_reason IS NULL THEN 'keep'
      WHEN (a.answered IS NULL OR (a.matcher_status IS NULL AND (a.hold_reason IS NULL OR a.hold_reason = 'awaiting_matcher')))
        AND a.found_at >= cp.run_cutoff - CASE WHEN a.tag THEN INTERVAL 3 DAYS ELSE INTERVAL 14 DAYS END
        THEN CAST(NULL AS STRING)
      WHEN a.tag THEN 'drop'
      ELSE 'keep'
    END AS decision,
    CASE WHEN a.links THEN a.funder_id ELSE a.list_funder_id END AS funder_id
  FROM a CROSS JOIN openalex.pdf.funder_award_parse_checkpoint cp
) d
ON w.mention_id = d.mention_id AND w.funder_name = d.funder_name
WHEN MATCHED AND w.decision IS NULL THEN UPDATE SET w.decision = d.decision,
  w.decided_funder_id = CASE WHEN d.decision IN ('link', 'keep') THEN d.funder_id END, w.decided_at = d.run_cutoff;

-- COMMAND ----------

-- This run's release (oxjob #2373, 9 Dec): the works whose strings are all decided go on to steps 3b-5, oldest first, until
-- the texts of their new tag links (the finder's, checked in step 3c) reach a run's budget: 25,000 texts or $8 at list,
-- counted as step 3c's fuse counts them. The rest stay in the queue, decided, and go first on a later run. A day's finds
-- were ~8K tag texts, but a re-parse batch can bring many times that (9 Dec: 154,428 tag claims on 75,429 works, #2820's
-- theses among them), and the 3-day drop releases a whole day's works at once. Without this, a run over step 3c's fuses
-- (30,000 texts, $10) stopped before step 6c, every decided work stayed queued, and each later run carried more and stopped
-- too. Works with no new tag link always go. The fuses stay, as the alarm for this budget failing.
CREATE OR REPLACE TEMP VIEW release_settings AS SELECT 25000 AS tag_texts, 8.0 AS tag_list_dollars;

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.pdf.funder_claims_release_run AS
WITH decided AS (
  SELECT work_id, min(found_at) AS found_at
  FROM openalex.pdf.funder_claims
  GROUP BY work_id
  HAVING bool_and(decision IS NOT NULL)
),
tag_texts AS (
  SELECT DISTINCT work_id, all_sections
  FROM openalex.pdf.funder_claims
  WHERE source = 'pdf_tag' AND decision IN ('link', 'keep') AND decided_funder_id IS NOT NULL
),
works AS (
  SELECT d.work_id, d.found_at, count(t.work_id) AS tag_texts,
    coalesce(sum((length(t.all_sections) + 3000) / 3 * 0.10 / 1000000 + 400 * 0.50 / 1000000), 0) AS tag_list_dollars
  FROM decided d
  LEFT JOIN tag_texts t ON t.work_id = d.work_id
  GROUP BY d.work_id, d.found_at
),
queued AS (
  SELECT work_id, tag_texts,
    sum(tag_texts) OVER (ORDER BY found_at, work_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS texts_so_far,
    sum(tag_list_dollars) OVER (ORDER BY found_at, work_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS dollars_so_far
  FROM works
)
SELECT q.work_id
FROM queued q
CROSS JOIN release_settings st
WHERE q.tag_texts = 0 OR (q.texts_so_far <= st.tag_texts AND q.dollars_so_far <= st.tag_list_dollars);

-- COMMAND ----------

-- This run's staging: step 3's table (same columns) now holds the queued pairs the matcher answered, with its funder, of
-- this run's released works (all their strings decided): a work's strings go through steps 3c-5 together, as they were found, so "only a
-- funding sentence (or a landing page) gave this pair" (steps 3c, 4a, 4b) still compares all of them. The string stays the
-- row's funder_name (End 2 End serves a row while its string is on the keep list); the display name, ROR and DOI are the
-- answer's own.
INSERT OVERWRITE openalex.pdf.funder_matches_staging
SELECT DISTINCT w.work_id, w.all_sections, w.funder_name, fa.display_name AS funder_display_name,
  concat('https://openalex.org/F', w.decided_funder_id) AS funder_id, w.decided_funder_id AS funder_id_numeric,
  fa.ids.ror AS ror_id, fa.ids.doi AS doi, w.source
FROM openalex.pdf.funder_claims w
LEFT SEMI JOIN openalex.pdf.funder_claims_release_run r ON r.work_id = w.work_id
LEFT JOIN openalex.funders.funders_api fa ON fa.id = w.decided_funder_id
WHERE w.decision IN ('link', 'keep') AND w.decided_funder_id IS NOT NULL;

-- COMMAND ----------

-- Step 3b (oxjob #473): distrust a funder matched only by acronyms that an unrelated active ROR organisation abroad
-- also uses, when no author is from the funder's country and one is from that organisation's. Crossref rule 1's test
-- (#1890) with the twins read from ROR. Step 4 skips these pairs; step 5 still matches their award numbers. It guards the
-- matcher's links too (oxjob #2373): on a blind deck of 30 Nov, 17 of 19 matcher links it would have removed were the twin.
CREATE OR REPLACE TEMP VIEW distrusted_acronym_matches AS
WITH ror_family AS (
  SELECT ror_id AS ror, related_ror_id AS related FROM openalex.institutions.ror_relationships
  UNION
  SELECT related_ror_id, ror_id FROM openalex.institutions.ror_relationships
),
ror_acronyms AS (
  SELECT REPLACE(r.id, 'https://ror.org/', '') AS ror, UPPER(n.value) AS acronym,
    r.locations[0].geonames_details.country_code AS country
  FROM openalex.institutions.ror r LATERAL VIEW explode(r.names) x AS n
  WHERE r.status = 'active' AND array_contains(n.types, 'acronym')
),
matched_names AS (
  SELECT DISTINCT m.work_id, m.funder_id, m.funder_name, fa.country_code AS home,
    REPLACE(fa.ids.ror, 'https://ror.org/', '') AS funder_ror
  FROM openalex.pdf.funder_matches_staging m
  JOIN openalex.funders.funders_api fa ON fa.id = CAST(regexp_extract(m.funder_id, 'F(\\d+)', 1) AS BIGINT)
),
name_twins AS (
  SELECT DISTINCT n.funder_id, n.funder_name, ra.country AS twin
  FROM (SELECT DISTINCT funder_id, funder_name, home, funder_ror FROM matched_names) n
  JOIN ror_acronyms ra
    ON ra.acronym = UPPER(n.funder_name) AND ra.country <> n.home AND ra.ror <> COALESCE(n.funder_ror, '')
  LEFT ANTI JOIN ror_family f ON f.ror = n.funder_ror AND f.related = ra.ror
),
acronym_only AS (
  SELECT m.work_id, m.funder_id, FIRST(m.home) AS home
  FROM matched_names m
  LEFT JOIN (SELECT DISTINCT funder_id, funder_name FROM name_twins) t
    ON t.funder_id = m.funder_id AND t.funder_name = m.funder_name
  GROUP BY m.work_id, m.funder_id
  HAVING bool_and(t.funder_name IS NOT NULL)
),
author_countries AS (
  SELECT DISTINCT w.work_id, c.country
  FROM openalex.works.work_authorships w
  LEFT SEMI JOIN acronym_only a ON a.work_id = w.work_id
  LATERAL VIEW explode(flatten(w.authorships.countries)) c AS country
)
SELECT DISTINCT a.work_id, a.funder_id
FROM acronym_only a
JOIN matched_names m ON m.work_id = a.work_id AND m.funder_id = a.funder_id
JOIN name_twins t ON t.funder_id = m.funder_id AND t.funder_name = m.funder_name
JOIN author_countries c ON c.work_id = a.work_id AND c.country = t.twin
LEFT ANTI JOIN author_countries h ON h.work_id = a.work_id AND h.country = a.home;

-- COMMAND ----------

-- Step 3c (oxjob #2712): a model checks every new pair that only a PDF's funding sentences ('pdf_sentence') or (oxjob #2373's
-- finder, 4 Dec) only a GROBID funder tag the keep list lacks ('pdf_tag') gave, before step 4 adds it. Body text is
-- noisier than an acknowledgement: a sentence can name a host, a contractor, an abstract printed beside this work, or an
-- organisation whose name only contains a funder's alias; a tag can be a disclaimer's agency or a host. On a judged sample of
-- 371 sentence pairs the reader alone was 91.6% right; with this check 98.1% (#2712 EXPLORE). Each section text is checked on
-- its own. Oxjob #2737: open sentences ('pdf_sentence_open', whose subject is not the work) are checked on Sonnet too, with
-- their own opening and the job's written policy in their "no" list; the other texts' prompts are #2712's and #2373's,
-- unchanged. A checked row survives only when the model said yes for that pair and that text; the rest leave the staging table
-- with their awards, including rows for pairs another source or an earlier run already gave (those are not checked, so a
-- sentence or a tag never adds an unchecked award). Verdicts are kept in openalex.pdf.pdf_sentence_checks.
-- Kyle's rule (20 Nov, purge-crossref-funder-ids DIRECTION-19NOV.md Round 4): an organisation the acknowledgements name is a
-- funder of the work whether or not money changed hands (data access, facilities, in-kind help); only names from
-- competing-interest or financial-disclosure text are wrong links. help_counts is that switch: true = Kyle's rule; false = the
-- money-only check #2712 shipped. Disclaimers and competing-interest / financial disclosures are "no" either way. Off for now
-- (cos-1203, 4 Dec): the links it adds were 12 of 18 right on the finder's blind; it comes back when they meet the bar on a
-- blind of their own.
CREATE OR REPLACE TEMP VIEW step3c_settings AS SELECT false AS help_counts;

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.pdf.pdf_sentence_candidates_run AS
SELECT s.work_id, s.all_sections, s.funder_id, first(s.source) AS src,
  coalesce(first(s.funder_display_name), first(s.funder_name)) AS display_name,
  array_sort(collect_set(s.funder_name)) AS aliases
FROM openalex.pdf.funder_matches_staging s
LEFT ANTI JOIN (SELECT DISTINCT work_id, funder_id FROM openalex.pdf.funder_matches_staging
                WHERE source NOT IN ('pdf_sentence', 'pdf_tag', 'pdf_sentence_open')) p
  ON s.work_id = p.work_id AND s.funder_id = p.funder_id
LEFT ANTI JOIN openalex.works.fulltext_work_funders f
  ON s.work_id = f.work_id AND s.funder_id = f.funder_id
LEFT ANTI JOIN distrusted_acronym_matches d
  ON s.work_id = d.work_id AND s.funder_id = d.funder_id
WHERE s.source IN ('pdf_sentence', 'pdf_tag', 'pdf_sentence_open')
GROUP BY s.work_id, s.all_sections, s.funder_id;

-- COMMAND ----------

-- A run with far more texts to check than a day's PDFs give (a re-parse campaign let into the window) stops here, before
-- it spends: it needs a priced backfill instead (#2712 work/). The checkpoint does not advance. The finder's tag texts (works
-- with a new link from a GROBID tag the keep list lacks; ~8K a night expected from Fri 4 Dec's window; step 3a's release
-- paces them under 25,000 / $8 a run, so these fire only if that pacing fails) have their own fuses:
-- over 30,000 texts, or over $10 at Haiku 5.5's list price ($0.10 per million input tokens, ~3 characters a token with the
-- prompt's ~3,000; $0.50 per million output tokens, ~400 a text with its thinking). ai_query bills bulk passes several times
-- list (#2858), so $10 at list is the night's ceiling, not its bill. The open sentences (oxjob #2737) go to Opus 5.5 and
-- have their own fuse: over $60 a run at its list price ($4 per million input tokens, the same ~3 characters a token and
-- ~3,000 of prompt; $20 per million output tokens, ~100 a text), about four times a night of new PDFs.
SELECT CASE WHEN count(DISTINCT work_id, all_sections) > 200000
  THEN raise_error(concat('oxjob #2712: ', count(DISTINCT work_id, all_sections),
    ' funding-sentence texts to check in one run (limit 200,000); run them as a priced backfill'))
  WHEN count(DISTINCT CASE WHEN src = 'pdf_tag' THEN concat(work_id, all_sections) END) > 30000
  THEN raise_error(concat('oxjob #2373: ', count(DISTINCT CASE WHEN src = 'pdf_tag' THEN concat(work_id, all_sections) END),
    ' funder-tag texts to check in one run (limit 30,000); run them as a priced backfill'))
  WHEN max(t.list_dollars) > 10
  THEN raise_error(concat('oxjob #2373: the funder-tag checks would cost $', round(max(t.list_dollars), 2),
    ' at list price in one run (limit 10); run them as a priced backfill'))
  WHEN max(o.open_list_dollars) > 60
  THEN raise_error(concat('oxjob #2737: the open-sentence checks would cost $', round(max(o.open_list_dollars), 2),
    ' at list price in one run (limit 60); run them as a priced backfill'))
  END AS volume_check
FROM openalex.pdf.pdf_sentence_candidates_run
CROSS JOIN (
  SELECT coalesce(sum((length(all_sections) + 3000) / 3 * 0.10 / 1000000 + 400 * 0.50 / 1000000), 0) AS list_dollars
  FROM (SELECT DISTINCT work_id, all_sections FROM openalex.pdf.pdf_sentence_candidates_run WHERE src = 'pdf_tag')
) t
CROSS JOIN (
  SELECT coalesce(sum((length(all_sections) + 3000) / 3 * 4.0 / 1000000 + 100 * 20.0 / 1000000), 0) AS open_list_dollars
  FROM (SELECT DISTINCT work_id, all_sections FROM openalex.pdf.pdf_sentence_candidates_run WHERE src = 'pdf_sentence_open')
) o;

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.pdf.pdf_sentence_checks_run AS
WITH numbered AS (
  SELECT *, row_number() OVER (PARTITION BY work_id, all_sections ORDER BY funder_id) AS n
  FROM openalex.pdf.pdf_sentence_candidates_run
),
texts AS (
  SELECT work_id, all_sections, first(src) AS src,
    array_join(transform(array_sort(collect_list(named_struct('n', n, 'line',
      concat(n, ': ', display_name, ' [', array_join(aliases, '; '), ']')))), x -> x.line), '\n') AS orgs
  FROM numbered
  GROUP BY work_id, all_sections
),
prompts AS (
  SELECT t.work_id, t.all_sections, t.src,
    concat(
      CASE WHEN t.src = 'pdf_tag'
        THEN 'Below are the funding statement, acknowledgements and funder list of a scholarly PDF. A name matcher linked organisation records to organisations named there. '
        -- oxjob #2737: open sentences (step 1c) come with their subject, which says whose funding it is
        WHEN t.src = 'pdf_sentence_open'
        THEN 'A reader took the sentences below from the full text of a scholarly PDF because they name funding, though their subject is not plainly this work (it may be this work''s own project, mission or authors, or a programme, facility, centre or person the text describes); each runs from its start to the end of its funding clause. A name matcher then linked organisation records to words in them. '
        ELSE 'A reader took the sentences below from the full text of a scholarly PDF because they look like a funding statement; each is cut to start at its funding verb. A name matcher then linked organisation records to words in them. ' END,
      CASE WHEN st.help_counts
        THEN 'Decide for each linked organisation whether the text says it supported THIS work, or an author''s work on it: with money (a grant, award, contract, fellowship, scholarship or other funding), or, when the acknowledgements thank it, with data, access, facilities, equipment, samples or other in-kind help.\n\n'
        ELSE 'Decide for each linked organisation whether the text says it gave money (a grant, award, contract, fellowship, scholarship or other funding) for THIS work, or for an author''s work on it.\n\n' END,
      'Answer no when: the organisation is only an affiliation or address; the host or location of a funded programme, centre, lab, fellowship or project; a grant''s recipient or a contract''s contractor or partner; ',
      CASE WHEN st.help_counts
        THEN 'the sponsors of a facility, survey, cohort or data source the text names (the facility or source itself counts; its sponsors do not); '
        ELSE 'a facility or survey whose own sponsors are named; ' END,
      -- oxjob #2737's policy for open sentences (README, 17 Dec): the work's own project, programme, consortium or author
      -- funding is yes; what the text only describes (a facility, a conference, a centre's or publisher's standing funders,
      -- a biography) is no
      CASE WHEN t.src = 'pdf_sentence_open'
        THEN 'a funder of another funder ("X, which is funded by Y": Y is no, unless X is this work''s own project, study, programme, mission or consortium); the funder of a project, study, programme, centre, network, facility, data source, conference, series, journal, publisher or person the text describes, unless the text says this work comes from it, is part of it or is a result of it, or that the funder paid for an author''s work on this one ("Our project, which is funded by Y", "This paper is a result of the X project, supported by Y", "This article is based upon work from COST Action X, supported by COST" and "The first author was funded by Y" are yes; observing time, beam time, computing time, samples or data from a facility, computing centre, survey or data source, a conference''s or workshop''s sponsors, an obituary''s or annual report''s account of projects, the standing funders of a centre, series, journal or publisher, a biography and an affiliation note are no); funding notes of several different works printed together (a proceedings volume, an abstracts book, a collection); '
        ELSE 'a funder of another funder ("X, which is funded by Y": Y is no); ' END,
      CASE WHEN st.help_counts THEN '' ELSE 'a person''s or a group''s help, permission or data without money; ' END,
      'a conflict-of-interest, competing-interest or financial disclosure, or a disclosure of company ties; a disclaimer that the work is not the organisation''s view or responsibility ("does not necessarily represent the official views of the National Institutes of Health": the NIH is no there, though a grant from it named elsewhere in the text is yes); a different organisation whose name only contains the matched words ("Swedish Medical Research Council" is not the UK Medical Research Council; "Royal Society of Tropical Medicine" is not the Royal Society); or when the funding sentence belongs to a different article, chapter, case study or conference abstract printed in the same PDF (for example it ends the abstract printed before this work''s title, or the text quotes several studies'' funding). ',
      CASE WHEN st.help_counts
        THEN 'Answer yes when the text names the organisation, or a programme, fund or agency of it, as paying for this work or as thanked for supporting it.\n\n'
        ELSE 'Answer yes when the text names the organisation, or a programme, fund or agency of it, as paying for this work.\n\n' END,
      'This work''s title: ', coalesce(w.title, '(unknown)'), '\n\n',
      'Text:\n<<<', t.all_sections, '>>>\n\n',
      'Linked organisations (number: record name [the words matched]):\n', t.orgs,
      '\n\nAnswer with one line per number and nothing else, in the form "1: yes" or "1: no".'
    ) AS prompt
  FROM texts t
  CROSS JOIN step3c_settings st
  LEFT JOIN openalex.works.openalex_works w ON w.id = t.work_id
),
answered AS (
  -- the sentence texts keep #2712's model; the finder's tag texts go to Haiku (cos-1203, 4 Dec: ai_query until #2914 moves
  -- the funder jobs to per-token calls)
  SELECT work_id, all_sections, ai_query('databricks-claude-sonnet-5-5', prompt, failOnError => false) AS out
  FROM prompts WHERE src = 'pdf_sentence'
  UNION ALL
  -- oxjob #2737: open sentences go to Opus. Asked the same prompts, Sonnet passed about one pair in six against the open
  -- policy (a facility's sponsors, a programme the paper only evaluates, an erratum's copy of the original's funding) and
  -- Opus said no to most of them, keeping the right ones
  SELECT work_id, all_sections, ai_query('databricks-claude-opus-5-5', prompt, failOnError => false) AS out
  FROM prompts WHERE src = 'pdf_sentence_open'
  UNION ALL
  SELECT work_id, all_sections, ai_query('databricks-claude-haiku-5-5', prompt, failOnError => false) AS out
  FROM prompts WHERE src = 'pdf_tag'
)
SELECT c.work_id, c.funder_id, c.all_sections, a.out.result AS answer, a.out.errorMessage AS error,
  lower(regexp_extract(a.out.result, concat('(?im)^\\W*', c.n, '\\W*[:.)-]\\W*(yes|no)\\b'), 1)) AS verdict,
  now() AS checked_at
FROM numbered c JOIN answered a ON a.work_id = c.work_id AND a.all_sections = c.all_sections;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.pdf.pdf_sentence_checks (
  work_id BIGINT, funder_id STRING, all_sections STRING, answer STRING, error STRING, verdict STRING, checked_at TIMESTAMP
);

-- COMMAND ----------

INSERT INTO openalex.pdf.pdf_sentence_checks SELECT * FROM openalex.pdf.pdf_sentence_checks_run;

-- COMMAND ----------

-- An endpoint outage or a format change is not a "no": if more than 5% of the checks have no verdict, the run stops
-- here (before step 4, so the checkpoint does not advance and the next run checks them again).
SELECT CASE WHEN count_if(verdict IS NULL) > greatest(25, 0.05 * count(*))
  THEN raise_error(concat('oxjob #2712: ', count_if(verdict IS NULL), ' of ', count(*),
    ' funding-sentence checks have no verdict (first error: ', coalesce(first(error, true), 'none'), ')'))
  END AS verdict_check
FROM openalex.pdf.pdf_sentence_checks_run;

-- COMMAND ----------

-- Only checked-and-yes sentence and tag rows stay.
MERGE INTO openalex.pdf.funder_matches_staging t
USING (
  SELECT DISTINCT work_id, funder_id, all_sections, source FROM openalex.pdf.funder_matches_staging
  WHERE source IN ('pdf_sentence', 'pdf_tag', 'pdf_sentence_open')
  EXCEPT
  SELECT c.work_id, c.funder_id, c.all_sections, s.source FROM openalex.pdf.pdf_sentence_checks_run c
  JOIN (SELECT DISTINCT work_id, funder_id, all_sections, source FROM openalex.pdf.funder_matches_staging
        WHERE source IN ('pdf_sentence', 'pdf_tag', 'pdf_sentence_open')) s
    ON s.work_id = c.work_id AND s.funder_id = c.funder_id AND s.all_sections = c.all_sections
  WHERE c.verdict = 'yes'
) r
ON t.work_id = r.work_id AND t.funder_id = r.funder_id AND t.all_sections = r.all_sections AND t.source = r.source
WHEN MATCHED THEN DELETE;
-- COMMAND ----------

-- Step 4a (oxjob #2215): log the pairs step 4 is about to add that only a landing page gave (no PDF in this run
-- matched the same pair, its funding sentences included: oxjob #2712), so they can be removed by work_id + funder_id.
-- Its exclusions are step 4's: change both.
INSERT INTO openalex.pdf.landing_page_funder_rows
SELECT DISTINCT 'funder' AS kind, s.work_id, s.funder_id, CAST(NULL AS STRING) AS funder_award_id, now() AS logged_at
FROM openalex.pdf.funder_matches_staging s
LEFT ANTI JOIN (SELECT DISTINCT work_id, funder_id FROM openalex.pdf.funder_matches_staging WHERE source <> 'landing_page') p
  ON s.work_id = p.work_id AND s.funder_id = p.funder_id
LEFT ANTI JOIN openalex.works.fulltext_work_funders f
  ON s.work_id = f.work_id AND s.funder_id = f.funder_id
LEFT ANTI JOIN distrusted_acronym_matches d
  ON s.work_id = d.work_id AND s.funder_id = d.funder_id
WHERE s.source = 'landing_page';

-- COMMAND ----------

-- Step 4b (oxjob #2712): log the pairs step 4 is about to add that only a PDF's funding sentences (or, #2373's finder, only a
-- GROBID funder tag the keep list lacks) gave (no PDF section match and no landing page in this run matched the same pair),
-- so they can be removed by work_id + funder_id. Its exclusions are step 4's: change both. Oxjob #2737: a pair that only an
-- open sentence gave is logged as kind 'funder_open', so #2737's revert removes exactly those.
INSERT INTO openalex.pdf.pdf_sentence_funder_rows
SELECT CASE WHEN bool_and(s.source = 'pdf_sentence_open') THEN 'funder_open' ELSE 'funder' END AS kind, s.work_id, s.funder_id,
  CAST(NULL AS STRING) AS funder_award_id, now() AS logged_at
FROM openalex.pdf.funder_matches_staging s
LEFT ANTI JOIN (SELECT DISTINCT work_id, funder_id FROM openalex.pdf.funder_matches_staging
                WHERE source NOT IN ('pdf_sentence', 'pdf_tag', 'pdf_sentence_open')) p
  ON s.work_id = p.work_id AND s.funder_id = p.funder_id
LEFT ANTI JOIN openalex.works.fulltext_work_funders f
  ON s.work_id = f.work_id AND s.funder_id = f.funder_id
LEFT ANTI JOIN distrusted_acronym_matches d
  ON s.work_id = d.work_id AND s.funder_id = d.funder_id
WHERE s.source IN ('pdf_sentence', 'pdf_tag', 'pdf_sentence_open')
GROUP BY s.work_id, s.funder_id;

-- COMMAND ----------

-- Step 4: INSERT work-funder pairs (DISTINCT, oxjob #2215: a work's PDF and landing page can match the same alias in
-- one run; the staging rows then differ only in all_sections and source). Step 4a logs with the same exclusions.
-- A row from a GROBID tag the keep list lacks (#2373's finder) is written under its funder's own keep-list name, since End 2
-- End serves a paper-text row only while its funder_name is on the keep list (nightly_grants/lib/funding_links.py): the
-- record's display name when the list holds it, else its longest name with a lower-case letter (ties: the greatest name). Step 3a
-- links a tag only to a funder with a keep-list name; the WHERE keeps a nameless row out if the list changes during the run.
INSERT INTO openalex.works.fulltext_work_funders
WITH kn AS (
  SELECT CAST(regexp_extract(k.id, 'F(\\d+)', 1) AS BIGINT) AS fid,
    max_by(k.name, named_struct('display', coalesce(k.name = fa.display_name, false), 'lower', k.name RLIKE '[a-z]',
      'len', length(k.name), 'name', k.name)) AS name
  FROM openalex.common.funder_names_keep k
  LEFT JOIN openalex.funders.funders_api fa ON fa.id = CAST(regexp_extract(k.id, 'F(\\d+)', 1) AS BIGINT)
  GROUP BY 1
)
SELECT DISTINCT s.work_id, CASE WHEN s.source = 'pdf_tag' THEN kn.name ELSE s.funder_name END AS funder_name,
  s.funder_display_name, s.funder_id, s.ror_id, s.doi
FROM openalex.pdf.funder_matches_staging s
LEFT JOIN kn ON kn.fid = s.funder_id_numeric
LEFT ANTI JOIN openalex.works.fulltext_work_funders f
  ON s.work_id = f.work_id AND s.funder_id = f.funder_id
LEFT ANTI JOIN distrusted_acronym_matches d
  ON s.work_id = d.work_id AND s.funder_id = d.funder_id
WHERE s.source <> 'pdf_tag' OR kn.name IS NOT NULL;

-- COMMAND ----------

-- Step 5: Match awards for matched funders -> materialize as staging table (the costly match runs once;
-- step 5b reads its result several times). oxjob #2215: candidates come from a join on each award's key (see
-- keyed_awards) instead of testing every award of a matched funder against every section: on 21 Nov's run (806K
-- rows) 112 s on an X-Large instead of 134 min, the same 805,948 rows.
CREATE OR REPLACE TABLE openalex.pdf.award_matches_staging AS
WITH matched_funders AS (
  SELECT DISTINCT funder_id_numeric FROM openalex.pdf.funder_matches_staging
),
funder_alt_names AS (
  SELECT fa.id AS funder_id, fa.display_name AS alt_name
  FROM openalex.funders.funders_api fa
  JOIN matched_funders mf ON fa.id = mf.funder_id_numeric
  UNION ALL
  SELECT fa.id AS funder_id, alt_name
  FROM openalex.funders.funders_api fa
  JOIN matched_funders mf ON fa.id = mf.funder_id_numeric
  LATERAL VIEW explode(fa.alternate_titles) alt AS alt_name
),
candidate_awards AS (
  SELECT
    oa.funder_id,
    oa.funder_award_id,
    -- TRUE when any award with this number comes from a funder's own grant feed, not from paper metadata (the list
    -- is DEPOSITED in nightly_grants/lib/work_awards.py). Per number, so two awards sharing a number carry the same flag.
    bool_or(NOT COALESCE(oa.provenance IN ('crossref_work_funders','crossref_work.grants','crossref_work','europepmc_work_funders','datacite_work_funders','pubmed_work_funders'), false))
      OVER (PARTITION BY oa.funder_id, oa.funder_award_id) AS from_funder_feed,
    -- Word-boundary regex match. \b prevents short/truncated award IDs
    -- from matching inside longer alphanumeric runs in PDF text
    -- (e.g. "DE-AC0" falsely matching "DE-AC02-05CH11231", or "NIH R01"
    -- matching "NIH R01CA253329"). Escape regex metacharacters per
    -- Cell 5's funder-regex pattern.
    CONCAT('\\b',
           regexp_replace(oa.funder_award_id, '([\\[\\](){}+*?^$.|\\\\])', '\\\\$1'),
           '\\b') AS award_match_pattern
  FROM openalex.awards.openalex_awards oa
  JOIN matched_funders mf ON oa.funder_id = mf.funder_id_numeric
  WHERE openalex.common.is_usable_award_id(oa.funder_award_id)
),
usable_awards AS (
  SELECT ca.*
  FROM candidate_awards ca
  -- PDF L1b: broader than mint-time decision='suppress'; preserve salvage.
  LEFT ANTI JOIN openalex.awards.award_id_guard g
    ON ca.funder_id = g.funder_id AND ca.funder_award_id = g.funder_award_id
    AND g.verdict = 'garbage'
    AND COALESCE(g.reason, '') NOT LIKE 'salvaged:%'
  LEFT ANTI JOIN funder_alt_names fan
    ON ca.funder_award_id = fan.alt_name
),
keyed_awards AS (
  -- oxjob #2215: an award's key is its longest run of ASCII letters and digits. Its pattern is \b<number>\b with the
  -- number escaped (a case-sensitive literal), so wherever the pattern matches, every such run of the number stands in
  -- the text as a whole run of ASCII letters and digits: inside the number it ends at the number's other characters, at
  -- its ends at \b. Joining sections to awards on that run therefore finds every pair the pattern can match, and the
  -- pattern still decides; the result is the same as testing every award of the funder against every section (21 Nov
  -- run's staging re-matched: 805,948 rows both ways, 0 differ; #2215 EXPLORE section 15). Awards with no such run (none
  -- of 15.0M usable awards on 21 Nov) keep the old pairwise test.
  SELECT ua.*,
    aggregate(regexp_extract_all(ua.funder_award_id, '([A-Za-z0-9]+)', 1), '',
      (acc, x) -> CASE WHEN length(x) > length(acc) THEN x ELSE acc END) AS award_key
  FROM usable_awards ua
),
paper_funder_sections AS (
  SELECT /*+ REPARTITION(512, work_id) */
  DISTINCT fm.work_id, fm.funder_id_numeric, fm.all_sections, fm.source
  FROM openalex.pdf.funder_matches_staging fm
),
section_runs AS (
  SELECT pfs.work_id, pfs.funder_id_numeric, pfs.all_sections, pfs.source, r.run
  FROM paper_funder_sections pfs
  LATERAL VIEW explode(array_distinct(regexp_extract_all(pfs.all_sections, '([A-Za-z0-9]+)', 1))) r AS run
)
SELECT
  /*+ BROADCAST(ka) */
  sr.work_id,
  ka.funder_id,
  ka.funder_award_id,
  ka.from_funder_feed,
  ka.award_match_pattern,
  sr.all_sections,
  sr.source
FROM keyed_awards ka
JOIN section_runs sr
  ON sr.funder_id_numeric = ka.funder_id
  AND sr.run = ka.award_key
  AND sr.all_sections RLIKE ka.award_match_pattern
WHERE ka.award_key != ''
UNION ALL
SELECT
  /*+ BROADCAST(ka) */
  pfs.work_id,
  ka.funder_id,
  ka.funder_award_id,
  ka.from_funder_feed,
  ka.award_match_pattern,
  pfs.all_sections,
  pfs.source
FROM keyed_awards ka
JOIN paper_funder_sections pfs
  ON pfs.funder_id_numeric = ka.funder_id
  AND pfs.all_sections RLIKE ka.award_match_pattern
WHERE ka.award_key = '';

-- COMMAND ----------

-- Step 5s (oxjob #2952): a short number needs its funder named beside it. Step 5 links every number on file for a funder the
-- text names, wherever the number stands. A code of 6 digits or fewer, or of 5 characters or fewer, also stands in other
-- funders' grants, years, page numbers and longer codes (50006 inside UIDB/50006/2020). Such a number is filed only when one of
-- its funder's names is within 300 characters of a place where it stands as a number of its own, or the text cites the award's
-- DOI. The names are data: the display, alternate and keep-list names of the funder and of its lineage (parents and children),
-- and the award's funder_scheme; a name "X (Y)" also counts as X and as Y. A place does not count when the number sits inside a
-- longer code (UIDB/50006/2020, 10.13039/501100011033) or runs straight on into one (a record "2025/" in "2025/12345-6"); a
-- prefix or a suffix after '-', '/', '_' or '.' is fine ("CSP-503757", "203139/Z/16/Z", "134709/1"). Only the rows step 5b
-- would add are tested (its key). The rows dropped are logged with their text in openalex.pdf.award_short_code_drops (to undo: insert them
-- into grobid_award_matches). Before steps 5p and 5a, so neither the pairing nor a model is asked about them.
-- Held until Kyle has seen it: the numbers of OSTI's facility proposals (records from the osti_facility feed) keep today's match.
CREATE OR REPLACE TABLE openalex.pdf.award_short_codes_run AS
WITH short AS (
  SELECT DISTINCT m.work_id, m.funder_id, m.funder_award_id, m.all_sections
  FROM openalex.pdf.award_matches_staging m
  LEFT ANTI JOIN openalex.pdf.grobid_award_matches g
    ON m.work_id = g.paper_id AND m.funder_id = g.funder_id AND m.funder_award_id = g.funder_award_id
  LEFT ANTI JOIN (SELECT funder_id, funder_award_id FROM openalex.awards.openalex_awards WHERE provenance = 'osti_facility') o
    ON m.funder_id = o.funder_id AND m.funder_award_id = o.funder_award_id
  WHERE m.funder_award_id RLIKE '^[0-9]{1,6}$' OR length(m.funder_award_id) <= 5
),
numbers AS (
  SELECT DISTINCT funder_id, funder_award_id FROM short
),
kin AS (
  -- the funder itself and its lineage, both ways
  SELECT DISTINCT funder_id AS f0, funder_id AS f FROM numbers
  UNION SELECT l.funder_id, l.ancestor_id FROM openalex.funders.funder_resolver_lineage l
    JOIN (SELECT DISTINCT funder_id FROM numbers) n ON n.funder_id = l.funder_id
  UNION SELECT l.ancestor_id, l.funder_id FROM openalex.funders.funder_resolver_lineage l
    JOIN (SELECT DISTINCT funder_id FROM numbers) n ON n.funder_id = l.ancestor_id
),
named AS (
  -- the funder's names (funder_award_id NULL: every number of the funder) and each award record's funder_scheme
  SELECT k.f0 AS funder_id, CAST(NULL AS STRING) AS funder_award_id, x.name
  FROM kin k JOIN openalex.funders.funders_api fa ON fa.id = k.f
  LATERAL VIEW explode(concat(array(fa.display_name), coalesce(fa.alternate_titles, array()))) x AS name
  UNION ALL
  SELECT k.f0, CAST(NULL AS STRING), fnk.name
  FROM kin k JOIN openalex.common.funder_names_keep fnk ON CAST(regexp_extract(fnk.id, 'F(\\d+)', 1) AS BIGINT) = k.f
  UNION ALL
  SELECT oa.funder_id, oa.funder_award_id, oa.funder_scheme
  FROM openalex.awards.openalex_awards oa
  JOIN numbers n ON n.funder_id = oa.funder_id AND n.funder_award_id = oa.funder_award_id
),
forms AS (
  SELECT DISTINCT funder_id, funder_award_id, trim(regexp_replace(f, '\\s+', ' ')) AS name
  FROM named
  LATERAL VIEW explode(array(name, regexp_extract(name, '^(.*[^\\s(])\\s*\\(([^()]+)\\)$', 1),
    regexp_extract(name, '^(.*[^\\s(])\\s*\\(([^()]+)\\)$', 2))) e AS f
),
patterns AS (
  -- a name as the step 3 regex reads it: an acronym (capitals, digits, '.', '-', up to 10 characters) in its own case, any
  -- other name in any case; both on word bounds
  SELECT DISTINCT funder_id, funder_award_id,
    concat(CASE WHEN name RLIKE '^[A-Z0-9.\\- ]+$' AND length(name) <= 10 THEN '(?:' ELSE '(?i:' END,
      CASE WHEN name RLIKE '^[0-9A-Za-z]' THEN '\\b' ELSE '' END, '\\Q', name, '\\E',
      CASE WHEN name RLIKE '[0-9A-Za-z]$' THEN '\\b' ELSE '' END, ')') AS p
  FROM forms
  WHERE length(name) >= 3 AND NOT contains(name, '\\E')
),
names_rx AS (
  SELECT n.funder_id, n.funder_award_id, array_join(array_sort(collect_set(p.p)), '|') AS names_re
  FROM numbers n
  JOIN patterns p ON p.funder_id = n.funder_id AND (p.funder_award_id IS NULL OR p.funder_award_id = n.funder_award_id)
  GROUP BY n.funder_id, n.funder_award_id
),
dois AS (
  SELECT DISTINCT oa.funder_id, oa.funder_award_id, lower(regexp_replace(oa.doi, '^https?://(dx\\.)?doi\\.org/', '')) AS doi
  FROM openalex.awards.openalex_awards oa
  JOIN numbers n ON n.funder_id = oa.funder_id AND n.funder_award_id = oa.funder_award_id
  WHERE oa.doi IS NOT NULL
),
texts AS (
  -- the number as a place of its own: not after a letter or digit and not followed by one (a separator then one is a suffix),
  -- or, when it ends in a letter or digit, at the start of its code with a suffix after a separator
  SELECT s.*, regexp_replace(s.all_sections, '\\s+', ' ') AS t,
    concat('(?:(?:^|[^0-9A-Za-z_])\\Q', s.funder_award_id, '\\E(?:$|[^0-9A-Za-z_\\-/.]|[\\-/_.](?:$|[^0-9A-Za-z]))',
      CASE WHEN s.funder_award_id RLIKE '[0-9A-Za-z]$' THEN concat('|(?:^|[^0-9A-Za-z_\\-/.]|(?:^|[^0-9A-Za-z])[\\-/_.])\\Q',
        s.funder_award_id, '\\E[\\-/_.][0-9A-Za-z]') ELSE '' END, ')') AS at_number
  FROM short s
),
cited AS (
  -- the parser often breaks a DOI with spaces ("10.46936/ APS-183392/60011389"), so the text is read without them
  SELECT x.work_id, x.funder_id, x.funder_award_id, x.all_sections,
    bool_or(instr(regexp_replace(lower(x.all_sections), '\\s+', ''), d.doi) > 0) AS cites_doi
  FROM texts x JOIN dois d ON d.funder_id = x.funder_id AND d.funder_award_id = x.funder_award_id
  GROUP BY x.work_id, x.funder_id, x.funder_award_id, x.all_sections
),
tested AS (
  SELECT x.work_id, x.funder_id, x.funder_award_id, x.all_sections,
    coalesce(x.t RLIKE concat('(?s)(?:', r.names_re, ').{0,300}', x.at_number)
      OR x.t RLIKE concat('(?s)', x.at_number, '.{0,300}(?:', r.names_re, ')'), false) AS name_near,
    coalesce(c.cites_doi, false) AS cites_doi
  FROM texts x
  LEFT JOIN names_rx r ON r.funder_id = x.funder_id AND r.funder_award_id = x.funder_award_id
  LEFT JOIN cited c ON c.work_id = x.work_id AND c.funder_id = x.funder_id AND c.funder_award_id = x.funder_award_id
    AND c.all_sections = x.all_sections
)
SELECT *, name_near OR cites_doi AS keep FROM tested;

-- COMMAND ----------

-- A run that would drop most of its short numbers has lost the names (an empty funder table), not found bad links: it stops
-- here, before anything is dropped, and the next run tests the same window again.
SELECT CASE WHEN count_if(NOT keep) > greatest(1000, 0.5 * count(*))
  THEN raise_error(concat('oxjob #2952: step 5s would drop ', count_if(NOT keep), ' of ', count(*), ' short numbers'))
  END AS short_code_check
FROM openalex.pdf.award_short_codes_run;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.pdf.award_short_code_drops (
  work_id BIGINT, funder_id BIGINT, funder_award_id STRING, funding_sections STRING, dropped_at TIMESTAMP
);

-- COMMAND ----------

INSERT INTO openalex.pdf.award_short_code_drops
SELECT r.work_id, r.funder_id, r.funder_award_id, r.all_sections, now()
FROM openalex.pdf.award_short_codes_run r
LEFT ANTI JOIN openalex.pdf.award_short_code_drops d
  ON d.work_id = r.work_id AND d.funder_id = r.funder_id AND d.funder_award_id = r.funder_award_id
  AND d.funding_sections = r.all_sections
WHERE NOT r.keep;

-- COMMAND ----------

MERGE INTO openalex.pdf.award_matches_staging m
USING (SELECT work_id, funder_id, funder_award_id, all_sections FROM openalex.pdf.award_short_codes_run WHERE NOT keep) r
ON m.work_id = r.work_id AND m.funder_id = r.funder_id AND m.funder_award_id = r.funder_award_id
  AND m.all_sections = r.all_sections
WHEN MATCHED THEN DELETE;

-- COMMAND ----------

-- Step 5p (oxjob #2952): each grant number goes to the funder the text names with it. Step 5 offers every number on file for
-- every funder a text names and links any number printed anywhere in it, so a paper naming NIH and the American Heart
-- Association files NIH's numbers under AHA too. openalex.pdf.pair_award_numbers (PairAwardNumbersFunction, the job's first
-- task) gives each number to the organisation named nearest before it in its clause (sentence ends and newlines, not
-- semicolons; GROBID's tag list at the head of a PDF's text ends at a newline, a clause with no numbers), and lets the funders' own records (a record from the funder's own grant feed, or its
-- tested number format) settle only what the text cannot: one name pinned to several funders, a run of funders followed by a
-- run of numbers, a number with no funder in its clause. A record made only from other papers' funding notes is never the
-- reason a number attaches. The rule only keeps: every pair it does not keep is held for one model check ('judge'), with its
-- why: the text gives the number to another body ('other_*'), nothing backs a number with no funder in its clause
-- ('orphan_unbacked'), or the rules cannot place it (an organisation we don't list before the number, "X funded by Y", the
-- text against a funder's own records). It never drops by itself: blind-1212 (12 Dec) found its drops right 66% and 52% of
-- the time, and the model better on both (cos-1211's ruling, 12 Dec). The anchors are the names step 3 matched and
-- step 3c kept: a name 3c rejected is mostly not the funder there ("Environment" inside La Trobe's grant name, DiRAC in "STFC
-- DiRAC Operations grant"), and as a boundary it took right numbers from their funders (3 of 4 read, 11 Dec). One general
-- rule, no funder lists. Measured:
-- oxjob #2952 GOLD-REPLAY-1211.md (gold v1 b1-b4, PDF leg: in-text precision 81.4% -> 90.1%, recall 63.8% -> 61.0%).
CREATE OR REPLACE TABLE openalex.pdf.award_pairing_run AS
WITH c AS (
  SELECT DISTINCT work_id, funder_id, funder_award_id, all_sections FROM openalex.pdf.award_matches_staging
),
anchors AS (
  SELECT work_id, all_sections, funder_name, funder_id_numeric AS funder_id FROM openalex.pdf.funder_matches_staging
),
named AS (
  SELECT DISTINCT work_id, all_sections, funder_id FROM anchors WHERE funder_id IS NOT NULL
  UNION
  SELECT DISTINCT work_id, all_sections, funder_id FROM c
),
own_records AS (
  SELECT DISTINCT oa.funder_id, oa.funder_award_id
  FROM openalex.awards.openalex_awards oa
  LEFT SEMI JOIN (SELECT DISTINCT funder_award_id FROM c) k ON k.funder_award_id = oa.funder_award_id
  WHERE NOT coalesce(oa.provenance IN ('crossref_work_funders','crossref_work.grants','crossref_work','europepmc_work_funders','datacite_work_funders','pubmed_work_funders'), false)
),
flags AS (
  -- every named funder x every candidate number of the text: whether its own feed or its format holds the number, and whether
  -- step 5 made the pair a candidate (the others only inform the rule)
  SELECT n.work_id, n.all_sections, f.funder_id, n.funder_award_id, o.funder_id IS NOT NULL AS own,
    coalesce(openalex.awards.award_fits_format(f.funder_id, n.funder_award_id), false) AS fits, cc.funder_id IS NOT NULL AS candidate
  FROM (SELECT DISTINCT work_id, all_sections, funder_award_id FROM c) n
  JOIN named f ON f.work_id = n.work_id AND f.all_sections = n.all_sections
  LEFT JOIN own_records o ON o.funder_id = f.funder_id AND o.funder_award_id = n.funder_award_id
  LEFT JOIN c cc ON cc.work_id = n.work_id AND cc.all_sections = n.all_sections AND cc.funder_id = f.funder_id
    AND cc.funder_award_id = n.funder_award_id
),
lineage AS (
  SELECT DISTINCT a.work_id, a.all_sections, l.funder_id, l.ancestor_id
  FROM named a
  JOIN openalex.funders.funder_resolver_lineage l ON l.funder_id = a.funder_id
  JOIN named b ON b.work_id = a.work_id AND b.all_sections = a.all_sections AND b.funder_id = l.ancestor_id
),
per_text AS (
  SELECT t.work_id, t.all_sections, t.all_sections AS section_text,
    coalesce(a.anchors, CAST(array() AS ARRAY<STRUCT<funder_name: STRING, funder_id: BIGINT>>)) AS anchors, f.cands,
    coalesce(l.lineage, CAST(array() AS ARRAY<STRUCT<funder_id: BIGINT, ancestor_id: BIGINT>>)) AS lineage
  FROM (SELECT DISTINCT work_id, all_sections FROM c) t
  JOIN (SELECT work_id, all_sections, collect_list(named_struct('funder_id', funder_id, 'funder_award_id', funder_award_id,
          'own', own, 'fits', fits, 'candidate', candidate)) AS cands FROM flags GROUP BY work_id, all_sections) f
    ON f.work_id = t.work_id AND f.all_sections = t.all_sections
  LEFT JOIN (SELECT work_id, all_sections, collect_set(named_struct('funder_name', funder_name, 'funder_id', funder_id)) AS anchors
             FROM anchors WHERE funder_id IS NOT NULL GROUP BY work_id, all_sections) a
    ON a.work_id = t.work_id AND a.all_sections = t.all_sections
  LEFT JOIN (SELECT work_id, all_sections, collect_set(named_struct('funder_id', funder_id, 'ancestor_id', ancestor_id)) AS lineage
             FROM lineage GROUP BY work_id, all_sections) l
    ON l.work_id = t.work_id AND l.all_sections = t.all_sections
),
known AS (
  -- this run's pairs filed on an earlier night (step 5b files only new ones)
  SELECT DISTINCT g.paper_id, g.funder_id, g.funder_award_id FROM openalex.pdf.grobid_award_matches g
  LEFT SEMI JOIN c ON c.work_id = g.paper_id AND c.funder_id = g.funder_id AND c.funder_award_id = g.funder_award_id
),
v AS (
  SELECT work_id, all_sections, explode(openalex.pdf.pair_award_numbers(section_text, anchors, cands, lineage)) AS r FROM per_text
)
SELECT v.work_id, v.r.funder_id, v.r.funder_award_id, v.all_sections, v.r.verdict, v.r.why,
  -- only a pair step 5b would file is decided here (as step 5a): a pair filed on an earlier night is the re-derive's
  g.paper_id IS NULL AS is_new, current_timestamp() AS paired_at
FROM v
LEFT JOIN known g
  ON g.paper_id = v.work_id AND g.funder_id = v.r.funder_id AND g.funder_award_id = v.r.funder_award_id;

-- COMMAND ----------

-- Step 5p hold: the new pairs the rule cannot place wait for one model question per text (step '5p' of Answer Model Asks, the
-- per-token caller, after this notebook); ApplyPairingAnswers files the numbers the answer gives to this funder through step
-- 5b's own statement. A held pair keeps what the question and 5b need: the text, the number's match pattern and feed flag,
-- and the organisations step 3 named in the text. A pair without an answer stays held and is asked
-- again the next night. sources: step 5's sources of the pair, for steps 5c and 5d's logs. longer: the longer numbers step 5
-- offered this funder in this text, for 5b's cut-short rule when the answer comes.
CREATE TABLE IF NOT EXISTS openalex.pdf.award_pairing_held (
  work_id BIGINT, funder_id BIGINT, funder_award_id STRING, all_sections STRING, award_match_pattern STRING,
  from_funder_feed BOOLEAN, why STRING, orgs ARRAY<STRUCT<name: STRING, country: STRING, funder_id: BIGINT>>,
  first_held TIMESTAMP, sources ARRAY<STRING>, longer ARRAY<STRING>);

-- COMMAND ----------

-- Step 5p fuse: a run that would hold most of its new pairs, or hold pairs in more than 100,000 texts (about 9,200 a night on
-- 12 Dec), is not a normal night (a changed name table, a broken text join): stop before anything leaves staging. The text
-- count is set well above a backlog: the name matcher missing a night or two releases those nights' works together, the
-- backfills' queued texts with them (step 1r), and that run must pass, or each retry stops the same way; the ask below takes
-- the 25,000 longest-held texts and the rest wait, which bounds the bill. Pairs already waiting don't count: a run stopped
-- after step 5b and started again has filed its keeps and would find only those.
SELECT CASE
  WHEN count_if(verdict = 'judge' AND is_new) > greatest(5000, 0.7 * count_if(is_new))
    THEN raise_error(concat('oxjob #2952: step 5p would hold ', count_if(verdict = 'judge' AND is_new), ' of ', count_if(is_new), ' new pairs'))
  WHEN count(DISTINCT CASE WHEN verdict = 'judge' AND is_new THEN sha2(concat(work_id, ':', all_sections), 256) END) > 100000
    THEN raise_error(concat('oxjob #2952: step 5p would hold pairs in ',
      count(DISTINCT CASE WHEN verdict = 'judge' AND is_new THEN sha2(concat(work_id, ':', all_sections), 256) END), ' texts (fuse 100,000)'))
  ELSE 'ok' END AS step_5p_fuse
FROM openalex.pdf.award_pairing_run r
LEFT ANTI JOIN openalex.pdf.award_pairing_held h
  ON h.work_id = r.work_id AND h.funder_id = r.funder_id AND h.funder_award_id = r.funder_award_id AND h.all_sections = r.all_sections;

-- COMMAND ----------

MERGE INTO openalex.pdf.award_pairing_held h
USING (
  SELECT r.work_id, r.funder_id, r.funder_award_id, r.all_sections, first(m.award_match_pattern) AS award_match_pattern,
    bool_or(m.from_funder_feed) AS from_funder_feed, first(r.why) AS why, first(o.orgs) AS orgs, max(r.paired_at) AS paired_at,
    array_sort(collect_set(m.source)) AS sources,
    array_sort(filter(first(l.numbers), x -> x <> r.funder_award_id AND startswith(x, r.funder_award_id))) AS longer
  FROM openalex.pdf.award_pairing_run r
  JOIN openalex.pdf.award_matches_staging m
    ON m.work_id = r.work_id AND m.funder_id = r.funder_id AND m.funder_award_id = r.funder_award_id
    AND m.all_sections = r.all_sections
  JOIN (SELECT f.work_id, f.all_sections, array_sort(collect_set(named_struct('name', coalesce(f.funder_display_name, f.funder_name),
          'country', fa.country_code, 'funder_id', f.funder_id_numeric))) AS orgs
        FROM openalex.pdf.funder_matches_staging f
        LEFT JOIN openalex.funders.funders_api fa ON fa.id = f.funder_id_numeric
        GROUP BY f.work_id, f.all_sections) o
    ON o.work_id = r.work_id AND o.all_sections = r.all_sections
  JOIN (SELECT work_id, funder_id, all_sections, collect_set(funder_award_id) AS numbers
        FROM openalex.pdf.award_matches_staging GROUP BY work_id, funder_id, all_sections) l
    ON l.work_id = r.work_id AND l.funder_id = r.funder_id AND l.all_sections = r.all_sections
  WHERE r.verdict = 'judge' AND r.is_new
  GROUP BY r.work_id, r.funder_id, r.funder_award_id, r.all_sections
) n
ON h.work_id = n.work_id AND h.funder_id = n.funder_id AND h.funder_award_id = n.funder_award_id AND h.all_sections = n.all_sections
WHEN NOT MATCHED THEN INSERT (work_id, funder_id, funder_award_id, all_sections, award_match_pattern, from_funder_feed, why,
  orgs, first_held, sources, longer)
  VALUES (n.work_id, n.funder_id, n.funder_award_id, n.all_sections, n.award_match_pattern, n.from_funder_feed, n.why, n.orgs,
  n.paired_at, n.sources, n.longer);

-- COMMAND ----------

-- Step 5p ask: one question per held text. It lists the organisations step 3 named in the text (O1, O2, ...) and the text's
-- held numbers (1, 2, ...); the answer gives each number's issuer, several when the text says it was awarded jointly, or
-- "other" or "unclear". The issuer rules are step 5a's. award_pairing_asks_run maps each (question, line) back to its pairs.
-- At most the 25,000 longest-held texts are asked (about 2.5 nights): a backlog after a failed night, or after the name
-- matcher missed one, waits, and never raises one night's bill past the cap.
CREATE OR REPLACE TABLE openalex.pdf.award_pairing_asks_run AS
WITH t AS (
  SELECT work_id, all_sections, concat(work_id, ':', sha2(all_sections, 256)) AS key, first(orgs) AS orgs,
    array_sort(collect_set(funder_award_id)) AS numbers,
    -- where each number stands as itself (its match pattern, as step 5 found it), not inside a longer code
    array_sort(collect_set(coalesce(nullif(regexp_instr(all_sections, award_match_pattern), 0),
      nullif(locate(funder_award_id, all_sections), 0)))) AS places, min(first_held) AS since
  FROM openalex.pdf.award_pairing_held
  GROUP BY work_id, all_sections
),
asked AS (
  SELECT * FROM t QUALIFY row_number() OVER (ORDER BY since, key) <= 25000
)
SELECT t.key, h.work_id, h.funder_id, h.funder_award_id, h.all_sections, array_position(t.numbers, h.funder_award_id) AS n,
  t.numbers, t.orgs, t.places, h.why, current_timestamp() AS staged_at
FROM openalex.pdf.award_pairing_held h
JOIN asked t ON t.work_id = h.work_id AND t.all_sections = h.all_sections;

-- COMMAND ----------

DELETE FROM openalex.pdf.model_asks WHERE step = '5p';

-- COMMAND ----------

INSERT INTO openalex.pdf.model_asks
SELECT '5p' AS step, a.key, 'databricks-claude-haiku-5-5' AS endpoint,
  concat(
    'Below is the funding or acknowledgement text of a scholarly paper, the organisations a tagger found named in it, and',
    ' grant numbers found in it. For each grant number, decide which organisation issued (awarded) it, from what the text',
    ' says.\n\n',
    'Rules: an organisation issued the number when the text gives it as that organisation\'s grant, award, contract or project',
    ' number, or as the number of a programme, fund, agency, council or unit of that organisation (a programme of the European',
    ' Commission counts as the Commission, and an institute of the US National Institutes of Health counts as NIH). A ministry and',
    ' the agency it runs count as the same organisation when the text attributes the number to either. When the text says the',
    ' number was awarded jointly by several organisations, name each of them. Use the text first, and use what you know of',
    ' funders\' number formats only to support it.\n\n',
    'This work\'s title: ', coalesce(w.title, '(unknown)'), '\n\n',
    -- a long text shows 12,000 characters around its held numbers, or 4,000 around each when they lie further apart
    'Text:\n<<<', CASE WHEN length(a.all_sections) <= 12000 THEN a.all_sections
      WHEN size(a.places) = 0 THEN substring(a.all_sections, 1, 12000)
      WHEN array_max(a.places) - array_min(a.places) <= 10000
        THEN substring(a.all_sections, greatest(1, array_min(a.places) - (12000 - (array_max(a.places) - array_min(a.places))) DIV 2), 12000)
      ELSE array_join(transform(a.places, x -> substring(a.all_sections, greatest(1, x - 2000), 4000)), '\n[...]\n') END, '>>>\n\n',
    'Organisations:\n',
    array_join(transform(a.orgs, (o, i) -> concat('O', i + 1, ': ', o.name, coalesce(concat(' (', o.country, ')'), ''))), '\n'),
    '\n\nGrant numbers:\n',
    array_join(transform(a.numbers, (x, i) -> concat(i + 1, ': ', x)), '\n'),
    '\n\nEnd your reply with one line per grant number, in the form "1: O2": the organisation that issued it (several',
    ' separated by commas when the text says the number was awarded jointly, for example "1: O1, O3"); "other" if the text',
    ' gives it to an organisation not listed; "none" if the text does not present it as a grant, award, contract or project',
    ' number (a programme or fund name, a tier, a year, a call); or "unclear" if the text does not say.'
  ) AS prompt,
  -- the 5.5 models reason before they answer (Haiku used up to 928 tokens on one number, 11 Dec smoke test): room for
  -- that; tokens are billed only as used
  2000 + 32 * size(a.numbers) AS max_tokens, current_timestamp() AS staged_at
FROM (SELECT key, work_id, all_sections, first(numbers) AS numbers, first(orgs) AS orgs, first(places) AS places
      FROM openalex.pdf.award_pairing_asks_run GROUP BY key, work_id, all_sections) a
LEFT JOIN openalex.works.openalex_works w ON w.id = a.work_id;

-- COMMAND ----------

-- Step 5p: the pairs the hold took leave this run's staging (steps 5a and 5b read what is left). A judged pair the hold could
-- not take (its text has no organisation for the question) stays, and goes through steps 5a and 5b as before 5p.
MERGE INTO openalex.pdf.award_matches_staging p
USING (SELECT DISTINCT r.work_id, r.funder_id, r.funder_award_id, r.all_sections FROM openalex.pdf.award_pairing_run r
       LEFT SEMI JOIN openalex.pdf.award_pairing_held h
         ON h.work_id = r.work_id AND h.funder_id = r.funder_id AND h.funder_award_id = r.funder_award_id
         AND h.all_sections = r.all_sections
       WHERE r.verdict = 'judge' AND r.is_new) r
ON p.work_id = r.work_id AND p.funder_id = r.funder_id AND p.funder_award_id = r.funder_award_id
  AND p.all_sections = r.all_sections
WHEN MATCHED THEN DELETE;

-- COMMAND ----------

-- Step 5a (oxjob #2205): step 5 offers every number on file for every funder a paper names, so a paper naming NIH and the
-- American Heart Association files NIH's numbers under AHA too. A number leaves a funder only when a judge reading the text
-- says another organisation issued it. It is asked only about the numbers this rule flags: nothing backs this funder (its own
-- grant records, its number format, or its name the nearest before the number), and another funder the same text names holds
-- the number in its own records or fits its format (a parent or child of this funder only by format). Rules alone
-- stalled at ~90% right on four blind checks (#2205 ACCEPTANCE test 1b); the judge is step 3c's pattern.
CREATE OR REPLACE TABLE openalex.pdf.award_number_candidates_run AS
WITH c AS (
  -- only the pairs step 5b would add: a pair filed by an earlier run is not asked again (step 5b's own key)
  SELECT DISTINCT m.work_id, m.funder_id, m.funder_award_id, m.all_sections, instr(lower(m.all_sections), lower(m.funder_award_id)) AS p
  FROM (
    SELECT work_id, funder_id, funder_award_id, all_sections, from_funder_feed FROM openalex.pdf.award_matches_staging
    UNION ALL  -- a pair step 5p kept in one text of the paper and holds in another: the held text can name who it belongs to
    SELECT h.work_id, h.funder_id, h.funder_award_id, h.all_sections, h.from_funder_feed FROM openalex.pdf.award_pairing_held h
    LEFT SEMI JOIN openalex.pdf.award_matches_staging s
      ON s.work_id = h.work_id AND s.funder_id = h.funder_id AND s.funder_award_id = h.funder_award_id
  ) m
  LEFT ANTI JOIN openalex.pdf.grobid_award_matches g
    ON m.work_id = g.paper_id AND m.funder_id = g.funder_id AND m.funder_award_id = g.funder_award_id
  WHERE NOT m.from_funder_feed AND NOT coalesce(openalex.awards.award_fits_format(m.funder_id, m.funder_award_id), false)
),
named AS (
  SELECT DISTINCT work_id, all_sections, funder_name, funder_id_numeric FROM openalex.pdf.funder_matches_staging
),
nearest AS (
  -- the nearest funder name before the number's first place, within 300 characters; at a tie the longer name
  SELECT c.work_id, c.funder_id, c.funder_award_id, c.all_sections,
    min_by(n.funder_id_numeric, struct(instr(reverse(lower(substring(c.all_sections, 1, greatest(c.p - 1, 0)))),
      reverse(lower(n.funder_name))), -length(n.funder_name), n.funder_id_numeric)) AS named_id
  FROM c JOIN named n ON n.work_id = c.work_id AND n.all_sections = c.all_sections
  WHERE instr(reverse(lower(substring(c.all_sections, 1, greatest(c.p - 1, 0)))), reverse(lower(n.funder_name))) BETWEEN 1 AND 300
  GROUP BY c.work_id, c.funder_id, c.funder_award_id, c.all_sections
),
unbacked AS (
  SELECT c.* FROM c
  LEFT ANTI JOIN nearest x ON x.work_id = c.work_id AND x.funder_id = c.funder_id AND x.funder_award_id = c.funder_award_id
    AND x.all_sections = c.all_sections AND x.named_id = c.funder_id
),
others AS (
  SELECT DISTINCT u.work_id, u.funder_id, u.funder_award_id, u.all_sections, u.p, n.funder_id_numeric AS claimant,
    (l1.funder_id IS NOT NULL OR l2.funder_id IS NOT NULL) AS in_lineage
  FROM unbacked u
  JOIN (SELECT DISTINCT work_id, all_sections, funder_id_numeric FROM named) n
    ON n.work_id = u.work_id AND n.all_sections = u.all_sections AND n.funder_id_numeric <> u.funder_id
  LEFT JOIN openalex.funders.funder_resolver_lineage l1 ON l1.funder_id = u.funder_id AND l1.ancestor_id = n.funder_id_numeric
  LEFT JOIN openalex.funders.funder_resolver_lineage l2 ON l2.funder_id = n.funder_id_numeric AND l2.ancestor_id = u.funder_id
),
held AS (
  SELECT o.*, EXISTS (SELECT 1 FROM openalex.awards.openalex_awards oa
               WHERE oa.funder_id = o.claimant AND oa.funder_award_id = o.funder_award_id
                 AND NOT coalesce(oa.provenance IN ('crossref_work_funders','crossref_work.grants','crossref_work','europepmc_work_funders','datacite_work_funders','pubmed_work_funders'), false)) AS own_record
  FROM others o
),
claims AS (
  -- a claimant in the funder's lineage (its parent or child) backs the number when its own records hold it, so it is no claim
  -- against it; by format alone it still is (oxjob #2205, 3 Dec: national co-funders' numbers under ECSEL)
  SELECT h.work_id, h.funder_id, h.funder_award_id, h.all_sections, h.p, h.claimant FROM held h
  WHERE (coalesce(openalex.awards.award_fits_format(h.claimant, h.funder_award_id), false) OR h.own_record)
    AND NOT (h.in_lineage AND h.own_record)
)
SELECT work_id, funder_id, funder_award_id, all_sections, sha2(all_sections, 256) AS text_sha, first(p) AS p,
  array_sort(collect_set(claimant)) AS claimants
FROM claims
GROUP BY work_id, funder_id, funder_award_id, all_sections;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.pdf.award_number_checks (
  work_id BIGINT, funder_id BIGINT, funder_award_id STRING, text_sha STRING, claimants ARRAY<BIGINT>, answer STRING,
  error STRING, pick STRING, issuer BIGINT, removed BOOLEAN, checked_at TIMESTAMP
);

-- COMMAND ----------

-- The judge, once per flagged (paper, funder, number, text): a flag judged before keeps its stored verdict. Organisation 1 is
-- the funder the number is filed under; 2, 3, ... are the claimants. A pick of a claimant outside this funder's lineage, or
-- "other", removes the number from this funder; "1", "unclear" and a pick of its parent or child keep it.
CREATE OR REPLACE TABLE openalex.pdf.award_number_checks_run AS
WITH todo AS (
  SELECT c.* FROM openalex.pdf.award_number_candidates_run c
  LEFT ANTI JOIN openalex.pdf.award_number_checks k
    ON k.work_id = c.work_id AND k.funder_id = c.funder_id AND k.funder_award_id = c.funder_award_id AND k.text_sha = c.text_sha
    AND k.pick IS NOT NULL
),
listed AS (
  SELECT e.work_id, e.funder_id, e.funder_award_id, e.text_sha,
    array_sort(collect_list(named_struct('k', e.k, 'b', e.b, 'line',
      concat(e.k, ': ', coalesce(fa.display_name, '(unnamed record)'), coalesce(concat(' (', fa.country_code, ')'), ''))))) AS lst
  FROM (SELECT t.work_id, t.funder_id, t.funder_award_id, t.text_sha, x.pos + 2 AS k, x.b
        FROM todo t LATERAL VIEW posexplode(t.claimants) x AS pos, b) e
  LEFT JOIN openalex.funders.funders_api fa ON fa.id = e.b
  GROUP BY e.work_id, e.funder_id, e.funder_award_id, e.text_sha
),
prompts AS (
  SELECT t.work_id, t.funder_id, t.funder_award_id, t.text_sha, t.claimants, l.lst,
    concat(
      'Below is the funding or acknowledgement text of a scholarly paper. A tagger filed the grant number ', t.funder_award_id,
      ' under one organisation, and another organisation the text also names claims the same number. Decide which organisation',
      ' issued (awarded) this grant number, from what the text says.\n\n',
      'Rules: an organisation issued the number when the text gives it as that organisation''s grant, award, contract or project',
      ' number, or as the number of a programme, fund, agency, council or unit of that organisation (a programme of the European',
      ' Commission counts as the Commission, and an institute of the US National Institutes of Health counts as NIH). A ministry and',
      ' the agency it runs count as the same organisation when the text attributes the number to either. When the text says the',
      ' number was awarded jointly by two organisations, or you cannot tell from the text, answer unclear. Use the text first, and',
      ' use what you know of funders'' number formats only to support it.\n\n',
      'This work''s title: ', coalesce(w.title, '(unknown)'), '\n\n',
      'Text:\n<<<', CASE WHEN length(t.all_sections) <= 6000 THEN t.all_sections
                         ELSE substring(t.all_sections, greatest(1, t.p - 3000), 6000) END, '>>>\n\n',
      'Grant number: ', t.funder_award_id, '\n',
      'Organisations:\n1: ', coalesce(fa.display_name, '(unnamed record)'), coalesce(concat(' (', fa.country_code, ')'), ''), '\n',
      array_join(transform(l.lst, y -> y.line), '\n'),
      '\n\nAnswer with one line and nothing else: the organisation''s number (for example "2"), or "other" if the text gives the',
      ' number to a different organisation not listed, or "unclear".'
    ) AS prompt
  FROM todo t
  JOIN listed l ON l.work_id = t.work_id AND l.funder_id = t.funder_id AND l.funder_award_id = t.funder_award_id
    AND l.text_sha = t.text_sha
  LEFT JOIN openalex.funders.funders_api fa ON fa.id = t.funder_id
  LEFT JOIN openalex.works.openalex_works w ON w.id = t.work_id
),
answered AS (
  SELECT *, ai_query('databricks-claude-sonnet-5-5', prompt, failOnError => false) AS out FROM prompts
),
picked AS (
  -- the answer's only line, or the last line when the judge explained itself first
  SELECT *, coalesce(nullif(lower(regexp_extract(out.result, '(?i)^\\W*([0-9]+|other|unclear)\\b', 1)), ''),
                     nullif(lower(regexp_extract(out.result, '(?is)(?:^|\\n)\\W*([0-9]+|other|unclear)\\W*$', 1)), '')) AS pick
  FROM answered
),
issued AS (
  SELECT *, CASE WHEN pick RLIKE '^[0-9]+$' AND pick <> '1' THEN filter(lst, y -> y.k = CAST(pick AS INT))[0].b END AS issuer
  FROM picked
),
lineage AS (
  SELECT funder_id AS a, ancestor_id AS b FROM openalex.funders.funder_resolver_lineage
  UNION SELECT ancestor_id, funder_id FROM openalex.funders.funder_resolver_lineage
)
SELECT i.work_id, i.funder_id, i.funder_award_id, i.text_sha, i.claimants, i.out.result AS answer, i.out.errorMessage AS error, i.pick,
  i.issuer,
  -- a claimant that is this funder's parent or child issued it as this funder (the rubric's THIS_FUNDER): the number stays
  coalesce(i.pick = 'other' OR (i.issuer IS NOT NULL AND l.a IS NULL), false) AS removed,
  now() AS checked_at
FROM issued i
LEFT JOIN lineage l ON l.a = i.funder_id AND l.b = i.issuer;

-- COMMAND ----------

INSERT INTO openalex.pdf.award_number_checks SELECT * FROM openalex.pdf.award_number_checks_run;

-- COMMAND ----------

-- An endpoint outage or a format change is not a verdict: if more than 5% of this run's asks have no pick, the run stops
-- here (before step 5b, so the checkpoint does not advance and the next run asks them again).
SELECT CASE WHEN count_if(pick IS NULL) > greatest(25, 0.05 * count(*))
  THEN raise_error(concat('oxjob #2205: ', count_if(pick IS NULL), ' of ', count(*),
    ' grant-number checks have no verdict (first error: ', coalesce(first(error, true), 'none'), ')'))
  END AS number_check
FROM openalex.pdf.award_number_checks_run;

-- COMMAND ----------

-- A number leaves a funder when the judge's verdict names another organisation for every text of the paper it was asked
-- about. It then leaves every text of the paper: another text where the funder's name stands nearest the number is not
-- flagged by rule 3, and would otherwise file it (oxjob #2205, 3 Dec: FAPESP's 2021/06029-7 under CNPq on W7241987221).
MERGE INTO openalex.pdf.award_matches_staging t
USING (
  SELECT c.work_id, c.funder_id, c.funder_award_id
  FROM openalex.pdf.award_number_candidates_run c
  JOIN (SELECT work_id, funder_id, funder_award_id, text_sha, max_by(removed, checked_at) AS removed
        FROM openalex.pdf.award_number_checks WHERE pick IS NOT NULL
        GROUP BY work_id, funder_id, funder_award_id, text_sha) k
    ON k.work_id = c.work_id AND k.funder_id = c.funder_id AND k.funder_award_id = c.funder_award_id AND k.text_sha = c.text_sha
  GROUP BY c.work_id, c.funder_id, c.funder_award_id
  HAVING bool_and(k.removed)
) r
ON t.work_id = r.work_id AND t.funder_id = r.funder_id AND t.funder_award_id = r.funder_award_id
WHEN MATCHED THEN DELETE;

-- COMMAND ----------

-- Step 5b: drop cut-short numbers -> INSERT work-award pairs
INSERT INTO openalex.pdf.grobid_award_matches
WITH nested_awards AS (
  -- Longest number wins. \b breaks at ".", "-" and "/", so a cut-short number ("016.Veni", "DE-AC02") matches inside
  -- every full number ("016.Veni.173.076", "DE-AC02-05CH11231"). Drop a matched number when EVERY place it occurs in the
  -- text is the start of a longer matched number of the same funder; the paper keeps that longer number. Never dropped:
  -- a number from a funder's own feed, and a number whose longer form only adds a label, a word or a code ("/AEI/...",
  -- "-EUROfusion", "-Im2Pact", "-5GSMART", "/H0903") or a funder DOI: the short one is then the real number. One
  -- occurrence that is not explained keeps the number.
  SELECT s.work_id, s.funder_id, s.funder_award_id, s.all_sections, s.award_match_pattern
  FROM openalex.pdf.award_matches_staging s
  -- every number step 5 offered, as step 5p read it: the short one is as cut short when the longer one waits or was removed
  JOIN openalex.pdf.award_pairing_run l
    ON l.work_id = s.work_id AND l.funder_id = s.funder_id AND l.all_sections = s.all_sections
    AND startswith(l.funder_award_id, s.funder_award_id)
    AND substr(l.funder_award_id, LENGTH(s.funder_award_id) + 1) RLIKE '^(?!/[A-Za-z ]+(/|$))(?!/[A-Za-z]{2,}-)(?!.*10\\.13039)(?!.*/[A-Z][0-9]{4}$)(?!.*[a-z].*[a-z])(?!.*[A-Z]{4}$)[.\\-/]?(?=[0-9A-Za-z]).*[0-9]'
  GROUP BY s.work_id, s.funder_id, s.funder_award_id, s.all_sections, s.award_match_pattern
  HAVING NOT bool_or(s.from_funder_feed)
    AND NOT s.all_sections RLIKE CONCAT(s.award_match_pattern, '(?!(?:',
      array_join(collect_set(regexp_replace(substr(l.funder_award_id, LENGTH(s.funder_award_id) + 1), '([\\[\\](){}+*?^$.|\\\\])', '\\\\$1')), '|'),
      ')\\b)')
),
standalone_awards AS (
  -- A number that papers cite on its own at least as often as inside a longer number is a real number, and the longer
  -- form is that number plus a code ("81171037/H0903", "639088/ERC-2014-STG"). Counted per paper over the match table:
  -- the number's own rows and every number that starts with it, so dropping a nested row never changes the count.
  SELECT funder_id, funder_award_id
  FROM (
    SELECT /*+ BROADCAST(n) */ n.funder_id, n.funder_award_id, g.paper_id,
      bool_or(g.funder_award_id = n.funder_award_id
        AND g.funding_sections RLIKE CONCAT(n.award_match_pattern, '(?![.\\-/]?[0-9A-Za-z])')) AS alone
    FROM (SELECT DISTINCT funder_id, funder_award_id, award_match_pattern FROM nested_awards) n
    JOIN openalex.pdf.grobid_award_matches g
      ON g.funder_id = n.funder_id AND startswith(g.funder_award_id, n.funder_award_id)
    GROUP BY n.funder_id, n.funder_award_id, g.paper_id
  )
  GROUP BY funder_id, funder_award_id
  HAVING count_if(alone) >= count_if(NOT alone)
),
cut_short_awards AS (
  SELECT n.work_id, n.funder_id, n.funder_award_id, n.all_sections
  FROM nested_awards n
  LEFT ANTI JOIN standalone_awards k
    ON n.funder_id = k.funder_id AND n.funder_award_id = k.funder_award_id
)
SELECT
  m.work_id AS paper_id,
  m.funder_id,
  m.funder_award_id,
  m.all_sections AS funding_sections,
  now() AS batch_time
FROM openalex.pdf.award_matches_staging m
LEFT ANTI JOIN cut_short_awards x
  ON m.work_id = x.work_id AND m.funder_id = x.funder_id
  AND m.funder_award_id = x.funder_award_id AND m.all_sections = x.all_sections
LEFT ANTI JOIN openalex.pdf.grobid_award_matches g
  ON m.work_id = g.paper_id
  AND m.funder_id = g.funder_id
  AND m.funder_award_id = g.funder_award_id;

-- COMMAND ----------

-- The texts step 5p holds of a pair step 5a removed leave too (oxjob #2952), so a later yes cannot file it: a flagged pair no
-- longer in staging is one 5a took. After step 5b, whose cut-short rule still reads those held numbers.
MERGE INTO openalex.pdf.award_pairing_held h
USING (
  SELECT DISTINCT c.work_id, c.funder_id, c.funder_award_id FROM openalex.pdf.award_number_candidates_run c
  LEFT ANTI JOIN openalex.pdf.award_matches_staging s
    ON s.work_id = c.work_id AND s.funder_id = c.funder_id AND s.funder_award_id = c.funder_award_id
) r
ON h.work_id = r.work_id AND h.funder_id = r.funder_id AND h.funder_award_id = r.funder_award_id
WHEN MATCHED THEN DELETE;

-- COMMAND ----------

-- Step 5c (oxjob #2215): log the award rows step 5b just added that only a landing page gave (step 1 stamped run_cutoff
-- before 5b's batch_time; oxjob #2712: a PDF's funding sentence is a PDF too).
INSERT INTO openalex.pdf.landing_page_funder_rows
SELECT DISTINCT 'award' AS kind, g.paper_id, CAST(g.funder_id AS STRING), g.funder_award_id, now() AS logged_at
FROM openalex.pdf.grobid_award_matches g
JOIN (
  SELECT DISTINCT work_id, funder_id, funder_award_id, all_sections FROM openalex.pdf.award_matches_staging
  WHERE source = 'landing_page'
) m
  ON g.paper_id = m.work_id AND g.funder_id = m.funder_id AND g.funder_award_id = m.funder_award_id
  AND g.funding_sections = m.all_sections
LEFT ANTI JOIN (
  SELECT DISTINCT work_id, funder_id, funder_award_id FROM openalex.pdf.award_matches_staging WHERE source <> 'landing_page'
) p
  ON g.paper_id = p.work_id AND g.funder_id = p.funder_id AND g.funder_award_id = p.funder_award_id
WHERE g.batch_time >= (SELECT run_cutoff FROM openalex.pdf.funder_award_parse_checkpoint);

-- COMMAND ----------

-- Step 5d (oxjob #2712): log the award rows step 5b just added that only a PDF's funding sentences (or, #2373's finder, only
-- a GROBID funder tag the keep list lacks) gave. Oxjob #2737: kind 'award_open' when only an open sentence gave it.
INSERT INTO openalex.pdf.pdf_sentence_funder_rows
SELECT CASE WHEN bool_and(m.source = 'pdf_sentence_open') THEN 'award_open' ELSE 'award' END AS kind, g.paper_id,
  CAST(g.funder_id AS STRING), g.funder_award_id, now() AS logged_at
FROM openalex.pdf.grobid_award_matches g
JOIN (
  SELECT DISTINCT work_id, funder_id, funder_award_id, all_sections, source FROM openalex.pdf.award_matches_staging
  WHERE source IN ('pdf_sentence', 'pdf_tag', 'pdf_sentence_open')
) m
  ON g.paper_id = m.work_id AND g.funder_id = m.funder_id AND g.funder_award_id = m.funder_award_id
  AND g.funding_sections = m.all_sections
LEFT ANTI JOIN (
  SELECT DISTINCT work_id, funder_id, funder_award_id FROM openalex.pdf.award_matches_staging
  WHERE source NOT IN ('pdf_sentence', 'pdf_tag', 'pdf_sentence_open')
) p
  ON g.paper_id = p.work_id AND g.funder_id = p.funder_id AND g.funder_award_id = p.funder_award_id
WHERE g.batch_time >= (SELECT run_cutoff FROM openalex.pdf.funder_award_parse_checkpoint)
GROUP BY g.paper_id, g.funder_id, g.funder_award_id;

-- COMMAND ----------

-- Step 5e (oxjob #3124): a text that cites a grant's own DOI cites the grant. Step 5 offers the numbers on file for the funders a
-- text names, so "https://doi.org/10.55776/P36413" found nothing unless some record's number was that DOI. Here every DOI one of
-- our grants carries (its funder's feed or its registration, never a paper's deposit) is looked for in this run's texts. The
-- parser breaks DOIs with spaces ("10.46936/ APS-183392/60011389"), so a DOI is read with a space allowed between its
-- characters, and it must end there: "10.55776/P3" is not cited by "10.55776/P36413", "10.55776/P3-N28", "10.55776/P3- N28" or
-- "10.55776/P3 6413". Where two held DOIs read from one place the longer is meant.
-- The finds go to their own table, not to grobid_award_matches: a DOI is not a number to match, and the readers of those numbers
-- (the placeholders, the grant folds) must not act on it. NightlyGrants decides which grant a DOI is (nightly_grants/lib/
-- grant_doi.py, cited_rows), with the holds its DOI folds use, and only links the paper.
CREATE OR REPLACE TABLE openalex.pdf.grant_doi_mentions_run AS
WITH held AS (
  SELECT DISTINCT regexp_replace(lower(trim(oa.doi)), '^(doi:[ ]*|https?://(dx[.])?doi[.]org/)', '') AS doi
  FROM openalex.awards.openalex_awards oa
  -- not a record made from a paper's deposit; 'crossref_work' is the grant's own registration
  WHERE oa.doi IS NOT NULL AND (oa.provenance = 'crossref_work'
    OR NOT coalesce(oa.provenance IN ('crossref_work_funders','crossref_work.grants','crossref_work','europepmc_work_funders','datacite_work_funders','pubmed_work_funders'), false))
),
dois AS (SELECT doi FROM held WHERE doi RLIKE '^10[.][0-9]{4,9}/[0-9a-z./()_:;+-]*[0-9a-z]$'),
texts AS (
  -- a mark before each place a DOI starts: not after a digit ("2010.2166/"); a prefix inside another's suffix is part of it
  -- ("10.46936/10.25585/60008299"). chr(36) is the dollar sign, which a job run would blank (scripts/check_notebook_sql_dollar.py)
  SELECT work_id, source, all_sections, pdf_title, pdf_surnames,
    split(regexp_replace(regexp_replace(regexp_replace(lower(all_sections), '[‐‑‒–—−]', '-'), '\\s+', ' '),
      '(^|[^0-9])(1 ?0 ?[.] ?([0-9] ?){4,9}/( ?1 ?0 ?[.] ?([0-9] ?){4,9}/)?)', concat(chr(36), '1¦', chr(36), '2')), '¦') AS parts
  FROM openalex.pdf.funder_sections_run
  -- a funding sentence from a PDF's body counts only once step 3c has checked it, which answers for a funder, not a grant: left out.
  -- oxjob #2952 (one door): so is a text the backfills queued (retag). It was read here when its PDF was parsed, with the PDF's
  -- title and authors; the queue carries neither, and a PDF that names nobody passes the own-text check below. A fresh PDF
  -- with the same text is its own row and is read
  WHERE NOT retag AND source NOT IN ('pdf_sentence', 'pdf_sentence_open') AND all_sections RLIKE '1\\s*0\\s*[.]\\s*([0-9]\\s*){4,9}/'
),
places AS (
  SELECT work_id, source, all_sections, pdf_title, pdf_surnames, substring(part, 1, 160) AS place, substring(replace(part, ' ', ''), 1, 80) AS packed
  FROM texts LATERAL VIEW explode(parts) e AS part
  WHERE part RLIKE '^1 ?0 ?[.]'
),
starts AS (
  SELECT p.*, substring(p.packed, 1, n) AS doi
  FROM (SELECT p.* FROM places p
        LEFT SEMI JOIN (SELECT DISTINCT regexp_extract(doi, '^(10[.][0-9]+/)', 1) AS prefix FROM dois) x
          ON x.prefix = regexp_extract(p.packed, '^(10[.][0-9]+/)', 1)
        WHERE length(p.packed) >= 9) p
  LATERAL VIEW explode(sequence(9, length(p.packed))) e AS n
),
cited AS (
  SELECT s.work_id, s.source, s.all_sections, s.pdf_title, s.pdf_surnames, s.place, max_by(d.doi, length(d.doi)) AS doi
  FROM starts s JOIN dois d ON d.doi = s.doi
  -- the DOI, a space allowed between its characters, and its end: nothing after it, or no character a DOI goes on with. A dot may
  -- close it. A hyphen, slash or underscore may too, unless more follows after a space; nor may a digit go on after a space
  WHERE s.place RLIKE concat('^', array_join(transform(filter(split(d.doi, ''), ch -> ch <> ''),
      ch -> CASE WHEN ch RLIKE '[0-9a-z]' THEN ch ELSE concat('[', ch, ']') END), ' ?'),
    CASE WHEN d.doi RLIKE '[0-9]$' THEN '( *$| +[^0-9 ]' ELSE '( *$| ' END,
    '|[^0-9a-z./_+ -]|[.]+( *$|[^0-9a-z./_+-])|[./_-]+( *$| +[^0-9a-z ]|[^0-9a-z./_+ -]))')
  GROUP BY s.work_id, s.source, s.all_sections, s.pdf_title, s.pdf_surnames, s.place
),
words AS (
  SELECT c.*, w.type,
    array_distinct(filter(split(lower(regexp_replace(coalesce(w.title, ''), '<[^>]+>|&[a-zA-Z0-9#]+', ' ')), '[^\\p{L}\\p{N}]+'),
      x -> length(x) >= 4 AND x RLIKE '[^0-9]')) AS title_words,
    split(lower(regexp_replace(coalesce(c.pdf_title, ''), '<[^>]+>|&[a-zA-Z0-9#]+', ' ')), '[^\\p{L}\\p{N}]+') AS pdf_title_words,
    split(lower(array_join(flatten(transform(w.authorships, a -> array(a.author.display_name, a.raw_author_name))), ' ')), '[^\\p{L}\\p{N}]+') AS author_words
  FROM cited c JOIN openalex.works.openalex_works w ON w.id = c.work_id
),
own AS (
  -- the text must be the paper's own. A peer review's PDF is the article under review, a conference abstract's the whole page or
  -- book, and some papers carry another paper's file. So the PDF's title must hold half the paper's title words, or a fifth of its
  -- surnames be the paper's authors (an abstract book names dozens, one of them this paper's). A PDF that names nobody passes
  SELECT work_id, doi, all_sections, source FROM words
  WHERE coalesce(type, '') NOT IN ('peer-review', 'conference-abstract')
    AND (size(array_intersect(title_words, pdf_title_words)) * 2 >= greatest(size(title_words), 1)
      OR size(filter(pdf_surnames, s -> size(array_intersect(filter(split(lower(s), '[^\\p{L}\\p{N}]+'), x -> length(x) >= 3), author_words)) > 0)) * 5
        >= size(pdf_surnames))
)
-- one row per paper and DOI, with one text that cites it (a PDF's before a landing page's)
SELECT work_id, doi, min_by(all_sections, struct(CASE WHEN source = 'landing_page' THEN 1 ELSE 0 END, all_sections)) AS all_sections,
  min_by(source, struct(CASE WHEN source = 'landing_page' THEN 1 ELSE 0 END, all_sections)) AS source
FROM own GROUP BY work_id, doi;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.pdf.grant_doi_mentions (
  work_id BIGINT, doi STRING, funding_sections STRING, source STRING, added_at TIMESTAMP, held BOOLEAN
);

-- COMMAND ----------

-- A run finds about 400 (405 on 14 Dec 2026). One that finds over 10,000 has a re-parse in its window or a held DOI that isn't one
-- grant's: its rows go in held, NightlyGrants leaves them out, and step 6f fails the run once the checkpoint has moved.
INSERT INTO openalex.pdf.grant_doi_mentions
SELECT r.work_id, r.doi, r.all_sections, r.source, now(), (SELECT count(*) > 10000 FROM openalex.pdf.grant_doi_mentions_run)
FROM openalex.pdf.grant_doi_mentions_run r
LEFT ANTI JOIN openalex.pdf.grant_doi_mentions m ON m.work_id = r.work_id AND m.doi = r.doi;

-- COMMAND ----------

-- Step 6c (oxjob #2373): the pairs of this run's released works leave the queue (linked by step 4 or dropped; a decided work
-- held back by step 3a's release budget stays, decided, and goes first on a later run),
-- and so do strings still unanswered after 14 days (the matcher answers a string the night after it is found; step 6d
-- fails the run when strings wait past 5 days). It runs before step 6, so a run that fails earlier leaves the queue as it
-- was and the next run takes the same pairs again.
SELECT count_if(w.decision = 'link' AND r.work_id IS NOT NULL) AS linked,
  count_if(w.decision = 'keep' AND r.work_id IS NOT NULL) AS kept_the_lists,
  count_if(w.decision = 'drop' AND r.work_id IS NOT NULL) AS dropped,
  count_if(w.decision IS NOT NULL AND u.work_id IS NOT NULL) AS decided_held_with_their_work,
  count_if(w.decision IS NOT NULL AND u.work_id IS NULL AND r.work_id IS NULL) AS decided_held_for_a_later_run,
  count_if(w.decision IS NULL AND w.found_at < cp.run_cutoff - INTERVAL 14 DAYS) AS expired,
  count_if(w.decision IS NULL AND w.found_at >= cp.run_cutoff - INTERVAL 14 DAYS) AS still_waiting
FROM openalex.pdf.funder_claims w
CROSS JOIN openalex.pdf.funder_award_parse_checkpoint cp
LEFT JOIN (SELECT DISTINCT work_id FROM openalex.pdf.funder_claims WHERE decision IS NULL) u ON u.work_id = w.work_id
LEFT JOIN openalex.pdf.funder_claims_release_run r ON r.work_id = w.work_id;

-- COMMAND ----------

MERGE INTO openalex.pdf.funder_claims w
USING (
  SELECT q.work_id, bool_and(q.decision IS NOT NULL) AND bool_or(r.work_id IS NOT NULL) AS released,
    max(cp.run_cutoff) AS run_cutoff
  FROM openalex.pdf.funder_claims q
  CROSS JOIN openalex.pdf.funder_award_parse_checkpoint cp
  LEFT JOIN openalex.pdf.funder_claims_release_run r ON r.work_id = q.work_id
  GROUP BY q.work_id
) d
ON w.work_id = d.work_id AND (d.released OR (w.decision IS NULL AND w.found_at < d.run_cutoff - INTERVAL 14 DAYS))
WHEN MATCHED THEN DELETE;

-- COMMAND ----------

-- Step 5q (oxjob #2952, one door): the queued texts this run tagged leave the queue (a run that stops earlier leaves them
-- for the next run, as it leaves its window)
MERGE INTO openalex.pdf.retag_queue q
USING openalex.pdf.retag_queue_run r
ON q.work_id = r.work_id AND q.all_sections = r.all_sections AND q.queued_at = r.queued_at
WHEN MATCHED THEN DELETE;

-- COMMAND ----------

-- Step 6: Advance checkpoint — promote run_cutoff to window_start
UPDATE openalex.pdf.funder_award_parse_checkpoint
SET window_start = run_cutoff;

-- COMMAND ----------

-- Step 6b (oxjob #2215): the landing pages of this run are done
UPDATE openalex.pdf.landing_page_funder_checkpoint
SET done_through_ts = run_through_ts, done_through_id = run_through_id;

-- COMMAND ----------

-- Step 6d (oxjob #2373): the matcher answers a found string the night after it is found, or a night later when its cap is
-- reached, and a claim the Funder Claim Verdicts job judges is decided a day after that (4 Dec: 3,363 claims of 2 Dec waited
-- 3 days on that path). More than 1,000 claims unanswered for over 5 days means the Funder Names job is failing or a name is
-- stuck, and step 6c drops them unanswered at 14 days: the run fails here, after its writes, so the failure email says so.
SELECT CASE WHEN count(*) > 1000
  THEN raise_error(concat('oxjob #2373: ', count(*), ' found funder strings (', count(DISTINCT w.funder_name),
    ' distinct) unanswered by the funder name matcher for more than 5 days; check the Funder Names job'))
  END AS queue_check
FROM openalex.pdf.funder_claims w
CROSS JOIN openalex.pdf.funder_award_parse_checkpoint cp
WHERE w.decision IS NULL AND w.found_at < cp.run_cutoff - INTERVAL 5 DAYS;

-- COMMAND ----------

-- Step 6e (oxjob #2373, 9 Dec): step 3a's release holds decided works back while their tag checks are over a run's budget.
-- More than 1,000 works held for over 5 days means the finds outrun the budget night after night (queue them as a priced
-- backfill, or raise the budget): the run fails here, after its writes, so the failure email says so.
SELECT CASE WHEN count(*) > 1000
  THEN raise_error(concat('oxjob #2373: ', count(*), ' decided works held back by the release budget (step 3a) for more ',
    'than 5 days; queue them as a priced backfill or raise the budget'))
  END AS release_backlog_check
FROM (
  SELECT w.work_id
  FROM openalex.pdf.funder_claims w
  CROSS JOIN openalex.pdf.funder_award_parse_checkpoint cp
  GROUP BY w.work_id
  HAVING bool_and(w.decision IS NOT NULL) AND min(w.found_at) < max(cp.run_cutoff) - INTERVAL 5 DAYS
);

-- COMMAND ----------

-- Step 6f (oxjob #3124): step 5e put a run's grant DOIs in held because it found over 10,000. Look at them, then set held to false
-- or delete them. The run fails here, after its writes, so the failure email says so.
SELECT CASE WHEN count(*) > 10000
  THEN raise_error(concat('oxjob #3124: step 5e found ', count(*), ' grant DOIs in one run (limit 10,000); they are held in ',
    'openalex.pdf.grant_doi_mentions'))
  END AS grant_doi_check
FROM openalex.pdf.grant_doi_mentions_run;
