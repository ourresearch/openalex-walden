-- Databricks notebook source
-- oxjob #2090 (Kyle and Jason, Vancouver summit, 27 Dec 2026): every acknowledgement or funding section we hold is
-- searchable, and its text is served only from an openly licensed copy, as with the abstracts we can't distribute.
--
-- Two tables:
--   openalex.works.acknowledgement_sections  one row per parsed file (a GROBID file or a landing page) with such a section:
--                                            the section's cleaned text. Incremental: only files parsed since the last run.
--   openalex.works.work_acknowledgements     one row per work. all_texts: every distinct text, for the search index only.
--                                            acknowledgements, {text, license}: the best copy whose own licence is in
--                                            shown_licenses() below, else NULL.
--
-- all_texts holds text we may not distribute. It is read by StageWorksForSync (for the index field acknowledgements_full,
-- which the API never returns) and by nothing else: never add it to openalex_works, the snapshot or Lakebase.
--
-- To take one work's text down, search included: INSERT INTO openalex.works.work_acknowledgements_suppressed. Its hash
-- changes, so the next night re-sends the work without it. A takedown follows its work through merges; if one record is
-- moved to another work without a merge, list that work too.
--
-- Why not TagPdfAwardsIncremental's funder_sections: its pattern stops at a section's first inner <div>, which cut 6% of
-- sections short (4,086 of 66,522 files parsed 26 Dec 2026), fine for finding funder names but not for text people read.
--
-- First run: acknowledgement_sections is empty, so the watermark is NULL and every stored file is read once (215M GROBID
-- rows, 7 TB). Run it by hand on a large warehouse before the End 2 End picks it up.
-- Revert: drop the Work_Acknowledgements task and what reads it, then the tables, work_acknowledgements_suppressed last: it
-- is the only record of what was taken down.

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.works.acknowledgement_sections (
  source STRING NOT NULL COMMENT 'pdf (GROBID) or landing_page (Parseland)',
  file_id STRING NOT NULL COMMENT 'source_pdf_id or taxicab_id',
  native_id STRING, native_id_namespace STRING,
  text STRING COMMENT 'may be text we cannot distribute: never serve it from here',
  parsed_at TIMESTAMP
) CLUSTER BY (native_id)
COMMENT 'oxjob #2090: the acknowledgement and funding text of each parsed file, newest parse. Internal';

-- COMMAND ----------

-- Files read up to here, by source; a run that finds no section still moves on.
CREATE TABLE IF NOT EXISTS openalex.works.acknowledgement_checkpoint (source STRING NOT NULL, done_through TIMESTAMP);

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.works.work_acknowledgements_suppressed (work_id BIGINT NOT NULL, reason STRING, added_at TIMESTAMP)
COMMENT 'oxjob #2090: works whose acknowledgement text is neither served nor searchable, e.g. on a privacy request';

-- COMMAND ----------

-- The licences whose text is served: cc-by, cc0 and public-domain only (decided 27 Dec 2026, RULINGS section 3). NC, ND, SA,
-- other and missing licences are searched, never served. The list is only here: to serve nothing, return an empty array.
CREATE OR REPLACE TEMPORARY FUNCTION shown_licenses() RETURNS ARRAY<STRING>
RETURN array('cc-by', 'cc0', 'public-domain');

-- COMMAND ----------

-- A section block's text: short headings dropped, inline tags removed without adding spaces, entities decoded.
CREATE OR REPLACE TEMPORARY FUNCTION block_text(block STRING) RETURNS STRING
RETURN trim(regexp_replace(
  replace(replace(replace(replace(replace(regexp_replace(regexp_replace(regexp_replace(block,
    '(?s)<head[^>]*>(?:\\s*[^\\s<]+){0,5}\\s*</head>', ' '), '</(?:s|p|div|head)>|<lb/>', ' '), '<[^>]+>', ''),
    '&lt;', '<'), '&gt;', '>'), '&quot;', '"'), '&apos;', '\''), '&amp;', '&'), '\\s+', ' '));

-- COMMAND ----------

-- GROBID files much else under acknowledgement: reference lists, index terms, page furniture (24% of the blocks parsed
-- 26 Dec 2026). A block is kept when it has a word of thanks or funding, in the languages we see most, and is not a list
-- of references. A block that only says there was nothing to thank or no funding is dropped.
CREATE OR REPLACE TEMPORARY FUNCTION is_acknowledgement(t STRING) RETURNS BOOLEAN
RETURN length(t) >= 20
  AND lower(t) RLIKE 'acknowledg|thank|grateful|gratitude|indebted|appreciat|\\bsupport|\\bfund|\\bgrants?\\b|sponsor|fellowship|scholarship|financ|have helped|agradec|gracias|agrade|obrigad|apoio|apoyo|bolsa|\\bbeca|remerci|reconnaiss|soutien|subvention|\\bdank|gefördert|förder|unterstütz|ringrazi|sostegno|finanz|tack\\b|tacka|stöd|takk|støtte|kiito|rahoit|podzięk|dzięk|dofinans|děkuj|poděkov|podpor|ďakuj|köszön|támogat|mulțum|zahval|teşekkür|destek|terima ?kasih|ucapkan|didanai|dibiayai|cảm ơn|cám ơn|tài trợ|благодар|признател|поддержк|грант|финансир|подяк|вдячн|підтрим|фінанс|ευχαριστ|χρηματοδ|感谢|感謝|致谢|致謝|謝辞|资助|資助|基金|助成|支持|감사|지원|연구비|شكر|تشکر|سپاس|قدردان|دعم|תודה|מודה|ขอบคุณ|ทุน|आभार|धन्यवाद'
  AND size(regexp_extract_all(t, '\\((?:19|20)\\d\\d[a-z]?\\)|doi\\.org/|\\bet al\\b|\\bpp?\\. ?\\d|\\bVol\\. ?\\d', 0)) < 5
  AND NOT lower(t) RLIKE '^(funding:? )?(the )?authors? (have|has) nothing to report\\.?$|^no acknowledge?ments?\\.?$';

-- COMMAND ----------

-- Each source's files parsed since its checkpoint, minus three days: rows can be saved long after their timestamp (on 27 Dec
-- 2026 3,365 GROBID rows were saved 16 hours late, behind newer ones). Reading a file again changes nothing in the merge.
CREATE OR REPLACE TABLE openalex.works.acknowledgement_sections_delta AS
WITH files AS (
  SELECT 'pdf' AS source, source_pdf_id AS file_id, native_id, native_id_namespace, created_date AS parsed_at,
    regexp_extract_all(xml_content, '(?s)<div type="(?:acknowledgement|funding)">\\s*((?:<div\\b[^>]*/>\\s*|<div\\b[^>]*>.*?</div>\\s*)+)</div>', 1) AS blocks
  FROM openalex.pdf.grobid_processing_results
  WHERE created_date > coalesce((SELECT max(done_through) - INTERVAL 3 DAYS FROM openalex.works.acknowledgement_checkpoint WHERE source = 'pdf'), TIMESTAMP'1900-01-01')
    AND xml_content IS NOT NULL AND source_pdf_id IS NOT NULL
  UNION ALL
  SELECT 'landing_page', taxicab_id, native_id, native_id_namespace, ingested_at,
    filter(array(acknowledgments, funding_statement), b -> b IS NOT NULL)
  FROM openalex.landing_page.landing_page_parsed
  WHERE ingested_at > coalesce((SELECT max(done_through) - INTERVAL 3 DAYS FROM openalex.works.acknowledgement_checkpoint WHERE source = 'landing_page'), TIMESTAMP'1900-01-01')
    AND had_error = false AND taxicab_id IS NOT NULL
),
-- the newest parse of a file speaks for it, also when it no longer finds a section (text NULL: the merge deletes the row).
-- Some parses are saved once for each of two records (about 1 file in 400): the id breaks the tie, the same way every night
newest AS (
  SELECT source, file_id, max_by(struct(native_id, native_id_namespace, blocks), struct(parsed_at, native_id, native_id_namespace, blocks)) AS f,
    max(parsed_at) AS parsed_at
  FROM files GROUP BY source, file_id
),
-- one row per block (a SQL function can't be called inside transform or filter)
cleaned AS (
  SELECT source, file_id, f.native_id, f.native_id_namespace, parsed_at, pos, IF(source = 'pdf', block_text(b), trim(b)) AS t
  FROM newest LATERAL VIEW OUTER posexplode(f.blocks) e AS pos, b
)
SELECT source, file_id, lower(native_id) AS native_id, native_id_namespace,
  nullif(left(array_join(array_distinct(transform(array_sort(collect_list(IF(is_acknowledgement(t), struct(pos, t), NULL))), p -> p.t)), ' '), 30000), '') AS text,
  parsed_at
FROM cleaned
GROUP BY source, file_id, native_id, native_id_namespace, parsed_at;

-- COMMAND ----------

MERGE INTO openalex.works.acknowledgement_sections t
USING openalex.works.acknowledgement_sections_delta s
ON t.source = s.source AND t.file_id = s.file_id
WHEN MATCHED AND s.text IS NULL THEN DELETE
WHEN MATCHED AND NOT (t.text <=> s.text AND t.native_id <=> s.native_id AND t.native_id_namespace <=> s.native_id_namespace) THEN UPDATE SET
  t.text = s.text, t.native_id = s.native_id, t.native_id_namespace = s.native_id_namespace, t.parsed_at = s.parsed_at
WHEN NOT MATCHED AND s.text IS NOT NULL THEN INSERT (source, file_id, native_id, native_id_namespace, text, parsed_at)
  VALUES (s.source, s.file_id, s.native_id, s.native_id_namespace, s.text, s.parsed_at);

-- COMMAND ----------

MERGE INTO openalex.works.acknowledgement_checkpoint t
-- a row dated in the future must not make later runs skip everything before it
USING (SELECT source, least(max(parsed_at), current_timestamp()) AS done_through FROM openalex.works.acknowledgement_sections_delta GROUP BY source) s
ON t.source = s.source
WHEN MATCHED THEN UPDATE SET t.done_through = greatest(t.done_through, s.done_through)
WHEN NOT MATCHED THEN INSERT (source, done_through) VALUES (s.source, s.done_through);

-- COMMAND ----------

-- One row per work, from tonight's locations. A text belongs to the copy its file was fetched for (its DOI or repository
-- id), and that copy's own licence decides whether it may be served: a CC BY preprint never opens the text of the closed
-- published version. When a published copy states a licence off the list, no copy's text is served, whatever a repository
-- says (W2862341302: CC BY-NC-SA at the journal, CC BY in a repository). Best copy first: published, then accepted, then the rest; a landing page's text (verbatim) before a PDF's.
CREATE OR REPLACE TABLE openalex.works.work_acknowledgements
CLUSTER BY (work_id)
COMMENT 'oxjob #2090: a work''s acknowledgement and funding text. all_texts is for the search index only and may hold text we cannot distribute; acknowledgements comes from an openly licensed copy'
AS
-- a takedown holds for the work it names and for the work that one was merged into: the map follows chains of merges up to
-- last night, the ledger adds tonight's
WITH named AS (
  SELECT work_id FROM openalex.works.work_acknowledgements_suppressed
  UNION
  SELECT m.merge_into_id FROM openalex.works.merged_work_ids_map m
  JOIN openalex.works.work_acknowledgements_suppressed x ON x.work_id = m.id
),
taken_down AS (
  SELECT work_id FROM named
  UNION
  SELECT m.winner_work_id FROM openalex.works.merged_work_ids m JOIN named x ON x.work_id = m.loser_work_id
),
copies AS (
  SELECT b.id AS work_id, lower(l.native_id) AS native_id, l.provenance, l.is_oa, l.license,
    CASE l.version WHEN 'publishedVersion' THEN 0 WHEN 'acceptedVersion' THEN 1 ELSE 2 END AS version_rank,
    transform(filter(b.locations, p -> p.version = 'publishedVersion' AND p.license IS NOT NULL), p -> p.license) AS published_licenses
  FROM (SELECT id, locations FROM openalex.works.openalex_works_base w
        LEFT ANTI JOIN taken_down x ON x.work_id = w.id) b
  LATERAL VIEW explode(b.locations) e AS l
  WHERE l.native_id IS NOT NULL
),
texts AS (
  -- anything unknown (is_oa, the licence) means not served
  SELECT c.work_id, s.source, s.text, c.license, coalesce(c.is_oa AND array_contains(shown_licenses(), c.license)
      AND size(array_except(c.published_licenses, shown_licenses())) = 0, false) AS may_serve,
    struct(c.version_rank, IF(s.source = 'landing_page', 0, 1), -length(s.text), s.file_id, c.license) AS pref
  FROM copies c
  JOIN openalex.works.acknowledgement_sections s
    ON s.native_id = c.native_id
   -- MAG and PubMed ids are bare numbers: a number matches only the kind of record it came from. A few repositories' ids are
   -- bare numbers too ('8697', about 4,500 files) and don't say which repository, so they match nothing
   AND (coalesce(s.native_id_namespace, '') LIKE 'mag-%') = (c.provenance = 'mag') AND c.provenance <> 'pubmed'
   AND (c.provenance = 'mag' OR NOT c.native_id RLIKE '^[0-9]+$')
),
-- the same section read from two copies differs in spacing and punctuation: compare letters and digits only
one_each AS (
  SELECT work_id, min_by(text, pref) AS text, min(pref) AS pref
  FROM texts
  GROUP BY work_id, xxhash64(regexp_replace(lower(text), '[^\\p{L}\\p{N}]', ''))
),
searched AS (
  SELECT work_id, transform(slice(array_sort(collect_list(struct(pref, text))), 1, 10), p -> p.text) AS all_texts
  FROM one_each GROUP BY work_id
),
served AS (
  -- a record listed twice with different licences is served only when every listing allows it
  SELECT work_id, min_by(struct(text, license), pref) AS acknowledgements
  FROM (SELECT *, bool_and(may_serve) OVER (PARTITION BY work_id, source, pref.file_id) AS all_allow FROM texts)
  WHERE all_allow GROUP BY work_id
)
SELECT work_id, a.all_texts, s.acknowledgements, xxhash64(a.all_texts, s.acknowledgements) AS acknowledgements_hash
FROM searched a
LEFT JOIN served s USING (work_id);
