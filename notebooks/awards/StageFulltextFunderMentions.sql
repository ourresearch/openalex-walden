-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### Stage the funder claims the PDF and landing-page tagger found, for the shared funder name matcher (oxjob #2373)
-- MAGIC
-- MAGIC Runs with the other stages, before `notebooks/funders/FunderResolver`. `TagPdfAwardsIncremental` (13:00 UTC) cuts PDF
-- MAGIC and landing-page funding text into claims (`openalex.pdf.funder_claims`: one row per work, sentence and organisation
-- MAGIC as printed, with the grant numbers written after that name) and keeps them until the matcher has answered them. Every
-- MAGIC undecided claim is one mention, source `fulltext`, with the id the tagger gave it: its printed name, its numbers
-- MAGIC (`funder_mention_numbers`, so the number steps can back a candidate that owns them) and its sentence
-- MAGIC (`funder_mention_context`, read by the matcher's picker). The tagger's next run reads each claim's final answer
-- MAGIC (`funder_mention_resolution`). No ROR and no Crossref funder ID is read. Every mention is `forward`.

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.funders.funder_mentions (mention_id STRING, source STRING, record_id STRING, work_id BIGINT,
 funder_name STRING, name_key STRING, leaf_key STRING, deposit_ror STRING, forward BOOLEAN) USING delta PARTITIONED BY (source)

-- COMMAND ----------

-- The tagger's queue (its step 3a creates it too): before the tagger's first run with the matcher it is empty, and this stage
-- stages nothing.
CREATE TABLE IF NOT EXISTS openalex.pdf.funder_claims (
  mention_id STRING, work_id BIGINT, funder_name STRING, printed_name STRING, sentence STRING, grant_numbers ARRAY<STRING>,
  all_sections STRING, source STRING, found_at TIMESTAMP, decision STRING, decided_funder_id BIGINT, decided_at TIMESTAMP
)

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.funders.funder_mention_numbers (mention_id STRING, source STRING, award_id STRING) USING delta PARTITIONED BY (source)

-- COMMAND ----------

-- A claim's sentence, for the matcher's picker, and the keep-list string found inside its printed name (a candidate that owns
-- it is backed) (agreed with matcher-max, 30 Nov).
CREATE TABLE IF NOT EXISTS openalex.funders.funder_mention_context (mention_id STRING, source STRING, sentence STRING, list_string STRING) USING delta PARTITIONED BY (source)

-- COMMAND ----------

INSERT INTO openalex.funders.funder_mentions REPLACE WHERE source = 'fulltext'
WITH q AS (SELECT DISTINCT mention_id, work_id, printed_name AS funder_name FROM openalex.pdf.funder_claims WHERE decision IS NULL),
k AS (SELECT funder_name, printed_name, openalex.funders.funder_name_key(printed_name) name_key, openalex.funders.funder_leaf_key(printed_name) leaf_key
      FROM (SELECT funder_name, openalex.funders.funder_printed_name(funder_name) printed_name
      FROM (SELECT DISTINCT funder_name FROM q)))
SELECT q.mention_id, 'fulltext' source, concat('W', q.work_id) record_id, q.work_id, k.printed_name funder_name, coalesce(k.name_key, '') name_key,
 k.leaf_key, CAST(NULL AS STRING) deposit_ror, true forward
FROM q JOIN k USING (funder_name)

-- COMMAND ----------

-- Unusable strings (openalex.common.is_usable_award_id) are not staged: the claim keeps its funder without them.
INSERT INTO openalex.funders.funder_mention_numbers REPLACE WHERE source = 'fulltext'
SELECT DISTINCT c.mention_id, 'fulltext' source, n award_id
FROM openalex.pdf.funder_claims c LATERAL VIEW explode(c.grant_numbers) g AS n
WHERE c.decision IS NULL AND openalex.common.is_usable_award_id(n)

-- COMMAND ----------

-- A GROBID funder tag the keep list lacks (source 'pdf_tag', the tagger's finder) has no keep-list string inside it.
INSERT INTO openalex.funders.funder_mention_context REPLACE WHERE source = 'fulltext'
SELECT mention_id, 'fulltext' source, max(sentence) sentence, max(CASE WHEN source <> 'pdf_tag' THEN funder_name END) list_string
FROM openalex.pdf.funder_claims WHERE decision IS NULL
GROUP BY mention_id

-- COMMAND ----------

SELECT assert_true(count(*) = count(DISTINCT mention_id), 'fulltext stage: a mention id is staged twice')
FROM openalex.funders.funder_mentions WHERE source = 'fulltext'

-- COMMAND ----------

SELECT count(*) mentions, count(DISTINCT work_id) works, count(DISTINCT funder_name) names, count(DISTINCT name_key) name_keys
FROM openalex.funders.funder_mentions WHERE source = 'fulltext'
