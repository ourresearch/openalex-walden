-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### Backfill PDF award matches for specific funders
-- MAGIC
-- MAGIC The daily `TagPdfAwardsIncremental` job only scans PDFs parsed inside its
-- MAGIC checkpoint window, so a funder registry ingested AFTER a PDF was parsed never
-- MAGIC gets matched against that PDF's funding sections. This notebook closes that gap
-- MAGIC for a chosen list of funders: it re-extracts funding/acknowledgement sections
-- MAGIC from the stored GROBID XML of works where the funder was already detected
-- MAGIC (`openalex.works.fulltext_work_funders`), regex-matches the funder's CURRENT
-- MAGIC award list, and queues the texts with new (work, funder, award) rows in
-- MAGIC `openalex.pdf.retag_queue` (one door, oxjob #2952): the next Tag Pdf Awards run tags them through every step
-- MAGIC (clause pairing, short numbers, the judge) and files what passes in `openalex.pdf.grobid_award_matches`.
-- MAGIC
-- MAGIC Extraction and matching semantics are copied verbatim from
-- MAGIC `TagPdfAwardsIncremental.sql` (steps 2 and 5). Idempotent: safe to re-run.
-- MAGIC
-- MAGIC To backfill more funders, extend the `backfill_funders` VALUES list.
-- MAGIC First run 2026-08-20: FCT (4320334779) after the SciPROJ 7.6k -> 99k upgrade.

-- COMMAND ----------

-- Funders to backfill (numeric funder_id as used in grobid_award_matches)
CREATE OR REPLACE TEMP VIEW backfill_funders AS
SELECT * FROM VALUES
  (4320320994),
  (4320322675),
  (4320326644),
  (4320320943),
  (4320322689),
  (4320320882),
  (4320323031),
  (4320321056),
  (4320327859),
  (4320321873),
  (4320331528),
  (4320306089),
  (4320308324),
  (4320308306),
  (4320319995),
  (4320320853),
  (4320309807),
  (4320321481),
  (4320321945),
  (4320309785),
  (4320310760),
  (4320325902),
  (4320321042),
  (4320309746),
  (4320322885),
  (4320316438),
  (4320306163),
  (4320320084),
  (4320320065),
  (4320320442),
  (4320314607),
  (4320326208),
  (4320334977),
  (4320306122),
  (4320306237),
  (4320306260),
  (4320309392),
  (4320309954),
  (4320310657),
  (4320315323),
  (4320320870),
  (4320320890),
  (4320320904),
  (4320321003),
  (4320321048),
  (4320322282),
  (4320322325),
  (4320322555),
  (4320323269),
  (4320323499),
  (4320323760),
  (4320325580),
  (4320325651),
  (4320331257),
  (4320334901),
  (4320335102),
  (4320335238),
  (4320337430),
  (4320306091),
  (4320306253),
  (4320306605),
  (4320308020),
  (4320308990),
  (4320309818),
  (4320310476),
  (4320310701),
  (4320311030),
  (4320311169),
  (4320314000),
  (4320320438),
  (4320321043),
  (4320322400),
  (4320323333),
  (4320323467),
  (4320323803),
  (4320325276),
  (4320331625),
  (4320333369),
  (4320334079),
  (4320334576)
AS t(funder_id_numeric);  -- 2026-10-01: step0 batch-1 (33) + batch-2 (25) + batch-3 (22) funder ids (oxjob #1451); batch-1+2 backfill run 189648512433319; previous runs 2026-09-24 AHA 4320306230, 2026-08-20 FCT 4320334779

-- COMMAND ----------

-- Step 1: target works — funder already detected in their fulltext funding sections
CREATE OR REPLACE TEMP VIEW backfill_target_works AS
SELECT DISTINCT wf.work_id, bf.funder_id_numeric
FROM openalex.works.fulltext_work_funders wf
JOIN backfill_funders bf
  ON wf.funder_id = CONCAT('https://openalex.org/F', bf.funder_id_numeric);

-- COMMAND ----------

SELECT funder_id_numeric, COUNT(DISTINCT work_id) AS target_works
FROM backfill_target_works GROUP BY 1;

-- COMMAND ----------

-- Step 2: re-extract funding sections from stored GROBID XML for those works
-- (regexes identical to TagPdfAwardsIncremental Step 2)
CREATE OR REPLACE TABLE openalex.pdf.backfill_funder_sections
USING delta
AS
WITH work_native AS (
  SELECT DISTINCT tw.work_id, lm.native_id, lm.native_id_namespace
  FROM (SELECT DISTINCT work_id FROM backfill_target_works) tw
  JOIN openalex.works.locations_mapped lm ON lm.work_id = tw.work_id
  WHERE lm.native_id IS NOT NULL
),
xmls AS (
  SELECT DISTINCT wn.work_id, g.xml_content
  FROM work_native wn
  JOIN openalex.pdf.grobid_processing_results g
    ON g.native_id = wn.native_id AND g.native_id_namespace = wn.native_id_namespace
  WHERE g.xml_content IS NOT NULL
),
raw_sections AS (
  SELECT
    work_id,
    array_join(flatten(transform(
      regexp_extract_all(xml_content, '<funder[^>]*>(.*?)</funder>', 1),
      block -> regexp_extract_all(block, '<orgName[^>]*>([^<]+)</orgName>', 1)
    )), ', ') AS funders,
    array_join(transform(
      regexp_extract_all(xml_content, '<div[^>]*type="acknowledgement"[^>]*>(.*?)</div>', 1),
      block -> regexp_replace(block, '<[^>]+>', ' ')
    ), ' ') AS acknowledgement,
    array_join(transform(
      regexp_extract_all(xml_content, '<div[^>]*type="funding"[^>]*>(.*?)</div>', 1),
      block -> regexp_replace(block, '<[^>]+>', ' ')
    ), ' ') AS funding
  FROM xmls
)
SELECT DISTINCT
  work_id, concat_ws(' ', funders, acknowledgement, funding) AS all_sections
FROM raw_sections
WHERE funders != '' OR acknowledgement != '' OR funding != '';

-- COMMAND ----------

SELECT COUNT(DISTINCT work_id) AS works_with_sections FROM openalex.pdf.backfill_funder_sections;

-- COMMAND ----------

-- Step 3: match the funders' current award lists against the re-extracted sections
-- (semantics identical to TagPdfAwardsIncremental Step 5) -> staging table, so the costly match runs once
CREATE OR REPLACE TABLE openalex.pdf.backfill_award_matches AS
WITH funder_regexes AS (
  SELECT
    fnk.name AS funder_name,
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
  SELECT DISTINCT fs.work_id, fs.all_sections, fr.*
  FROM openalex.pdf.backfill_funder_sections fs
  CROSS JOIN funder_regexes fr
  WHERE fs.all_sections RLIKE fr.match_regex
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
suppressed_spans AS (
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
surviving_funder_windows AS (
  SELECT DISTINCT s.work_id, s.all_sections, s.funder_id_numeric
  FROM alias_spans s
  LEFT ANTI JOIN suppressed_spans x
    ON s.work_id = x.work_id AND s.all_sections = x.all_sections
    AND s.funder_id_numeric = x.funder_id_numeric
    AND s.span_start = x.span_start AND s.span_end = x.span_end
),
funder_alt_names AS (
  SELECT fa.id AS funder_id, fa.display_name AS alt_name
  FROM openalex.funders.funders_api fa
  JOIN backfill_funders bf ON fa.id = bf.funder_id_numeric
  UNION ALL
  SELECT fa.id AS funder_id, alt_name
  FROM openalex.funders.funders_api fa
  JOIN backfill_funders bf ON fa.id = bf.funder_id_numeric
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
    -- Word-boundary regex match; escape regex metacharacters (verbatim from
    -- the incremental job — \b prevents short ids matching inside longer runs)
    CONCAT('\\b',
           regexp_replace(oa.funder_award_id, '([\\[\\](){}+*?^$.|\\\\])', '\\\\$1'),
           '\\b') AS award_match_pattern
  FROM openalex.awards.openalex_awards oa
  JOIN backfill_funders bf ON oa.funder_id = bf.funder_id_numeric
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
paper_funder_sections AS (
  SELECT /*+ REPARTITION(512, work_id) */
    s.work_id, tw.funder_id_numeric, s.all_sections
  FROM openalex.pdf.backfill_funder_sections s
  JOIN backfill_target_works tw ON tw.work_id = s.work_id
  -- Only where this text names the funder itself (an alias not inside a longer one), as the tagger's step 5 requires:
  -- a pair another writer added to fulltext_work_funders (a thesis's own funder tag, oxjob #2821) gets no numbers here.
  LEFT SEMI JOIN surviving_funder_windows k
    ON s.work_id = k.work_id AND s.all_sections = k.all_sections
    AND tw.funder_id_numeric = k.funder_id_numeric
)
SELECT
  /*+ BROADCAST(ua) */
  pfs.work_id,
  ua.funder_id,
  ua.funder_award_id,
  ua.from_funder_feed,
  ua.award_match_pattern,
  pfs.all_sections
FROM usable_awards ua
JOIN paper_funder_sections pfs
  ON pfs.funder_id_numeric = ua.funder_id
  AND pfs.all_sections RLIKE ua.award_match_pattern;

-- COMMAND ----------

-- Step 3b: drop cut-short numbers; queue the texts of the NEW matches for the tagger (one door, oxjob #2952)
INSERT INTO openalex.pdf.retag_queue (work_id, all_sections, queued_at, reason)
SELECT DISTINCT n.paper_id, n.funding_sections, now(), 'manual backfill' FROM (
WITH nested_awards AS (
  -- Longest number wins (verbatim from the incremental job): drop a matched number when every place it occurs in the
  -- text is the start of a longer matched number of the same funder ("016.Veni" inside "016.Veni.173.076").
  SELECT s.work_id, s.funder_id, s.funder_award_id, s.all_sections, s.award_match_pattern
  FROM openalex.pdf.backfill_award_matches s
  JOIN openalex.pdf.backfill_award_matches l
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
FROM openalex.pdf.backfill_award_matches m
LEFT ANTI JOIN cut_short_awards x
  ON m.work_id = x.work_id AND m.funder_id = x.funder_id
  AND m.funder_award_id = x.funder_award_id AND m.all_sections = x.all_sections
LEFT ANTI JOIN openalex.pdf.grobid_award_matches g
  ON m.work_id = g.paper_id
  AND m.funder_id = g.funder_id
  AND m.funder_award_id = g.funder_award_id
) n;

-- COMMAND ----------

-- Verification: texts queued for the tagger (it takes at most 2,000 works a run, oldest first, and none while the name matcher is behind)
SELECT reason, COUNT(*) AS texts, COUNT(DISTINCT work_id) AS works, MIN(queued_at) AS first_queued
FROM openalex.pdf.retag_queue
GROUP BY 1;
