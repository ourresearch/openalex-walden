-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### Stage PubMed GrantList funder names for the shared funder name matcher (oxjob #2373, from #2544)
-- MAGIC
-- MAGIC Runs with the other stages, before `notebooks/funders/FunderResolver`. Every agency in scope on a PubMed record's own
-- MAGIC GrantList (`openalex.works.locations_mapped`, provenance `pubmed`: one `funders` entry per agency with its grant numbers, as
-- MAGIC NLM indexed them) is one mention, source `pubmed`, keyed on the record's own work id. Its grant strings are staged as
-- MAGIC numbers, split on `,` or `;` ("CA11051, CA11198" packs two). `CreatePubmedWorkFunders` reads the matcher's answer for each
-- MAGIC mention and keeps no name ladder of its own.
-- MAGIC
-- MAGIC **Scope** is set here and only here: records published before `before_year` (2000) whose agency is a US Public Health
-- MAGIC Service code (`... NIH HHS`, `... CDC HHS`, `... HHS`, `... VA`). Later records wait for Kyle's call on PubMed Central's
-- MAGIC grant assertions (oxjob #2742); lifting the cutoff is this one parameter. The whole scope is staged every night (the
-- MAGIC reader rebuilds its leg from it), so every mention is `forward`. No ROR and no Crossref funder ID is read.

-- COMMAND ----------

SELECT assert_true(try_cast(:before_year AS INT) BETWEEN 1950 AND 2100, 'before_year must be a year')

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.funders.funder_mentions (mention_id STRING, source STRING, record_id STRING, work_id BIGINT,
 funder_name STRING, name_key STRING, leaf_key STRING, deposit_ror STRING, forward BOOLEAN) USING delta PARTITIONED BY (source)

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.funders.funder_mention_numbers (mention_id STRING, source STRING, award_id STRING) USING delta PARTITIONED BY (source)

-- COMMAND ----------

-- One mention per (record, agency) in scope, with every grant string the record lists under that agency.
CREATE OR REPLACE TEMPORARY VIEW pubmed_funder_references AS
SELECT lm.work_id, lower(lm.native_id) native_id, trim(f.name) funder_name, flatten(collect_list(coalesce(f.awards, array()))) award_ids,
 concat(lm.work_id, ':', lower(lm.native_id), ':', sha2(trim(f.name), 256)) mention_id
FROM openalex.works.locations_mapped lm LATERAL VIEW explode(lm.funders) e AS f
WHERE lm.provenance = 'pubmed' AND lm.work_id IS NOT NULL AND size(lm.funders) > 0
 AND lm.published_date < make_date(CAST(:before_year AS INT), 1, 1)
 AND trim(f.name) RLIKE '(HHS| VA)$'
GROUP BY lm.work_id, lower(lm.native_id), trim(f.name)

-- COMMAND ----------

INSERT INTO openalex.funders.funder_mentions REPLACE WHERE source = 'pubmed'
WITH k AS (SELECT funder_name, printed_name, openalex.funders.funder_name_key(printed_name) name_key, openalex.funders.funder_leaf_key(printed_name) leaf_key
           FROM (SELECT funder_name, openalex.funders.funder_printed_name(funder_name) printed_name
           FROM (SELECT DISTINCT funder_name FROM pubmed_funder_references)))
SELECT r.mention_id, 'pubmed' source, r.native_id record_id, r.work_id, k.printed_name funder_name, coalesce(k.name_key, '') name_key, k.leaf_key,
 CAST(NULL AS STRING) deposit_ror, true forward
FROM pubmed_funder_references r JOIN k USING (funder_name)

-- COMMAND ----------

-- Unusable strings (openalex.common.is_usable_award_id) are not staged: the mention keeps its funder without them.
INSERT INTO openalex.funders.funder_mention_numbers REPLACE WHERE source = 'pubmed'
SELECT DISTINCT r.mention_id, 'pubmed' source, trim(a) award_id
FROM pubmed_funder_references r LATERAL VIEW explode(r.award_ids) g AS grant_id LATERAL VIEW explode(split(g.grant_id, '[,;]')) s AS a
WHERE trim(a) <> '' AND openalex.common.is_usable_award_id(trim(a))

-- COMMAND ----------

SELECT assert_true(count(*) = count(DISTINCT mention_id), 'PubMed stage: a mention id is staged twice')
FROM openalex.funders.funder_mentions WHERE source = 'pubmed'

-- COMMAND ----------

SELECT count(*) mentions, count(DISTINCT record_id) records, count(DISTINCT work_id) works, count(DISTINCT funder_name) names
FROM openalex.funders.funder_mentions WHERE source = 'pubmed'
