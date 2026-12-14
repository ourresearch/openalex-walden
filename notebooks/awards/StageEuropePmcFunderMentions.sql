-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### Stage Europe PMC grant-list funder names for the shared funder name matcher (oxjob #2373, epmc-leg)
-- MAGIC
-- MAGIC Runs with the other stages, before `notebooks/funders/FunderResolver`. Every agency Europe PMC lists on a paper's
-- MAGIC `grantsList` is one mention, source `europepmc`: one per (work, Europe PMC record, agency string as printed), keyed on the
-- MAGIC work its DOI names in `openalex.works.openalex_works` (as `CreateEuropePmcWorkFunders` has always joined). The record is
-- MAGIC `<source>:<id>` (MED:<PMID>, PMC:<PMCID>, PPR:<preprint id>). Each entry's grant string stays with the agency it is listed
-- MAGIC under and is staged as numbers, split on `,` or `;` ("3250170251, U23A20207" packs two); the resolver sees a number one
-- MAGIC record lists under several agencies (oxjob #1356: Europe PMC's own records do that). `CreateEuropePmcWorkFunders` reads the
-- MAGIC matcher's answer for each mention and keeps no name ladder of its own. HTML entities stay as printed: `funder_name_key`
-- MAGIC decodes them.
-- MAGIC
-- MAGIC **Scope** is set here and only here: June 2026's harvest (`s3://openalex-ingest/awards/europepmc/`, 41 files, publication
-- MAGIC years 1985-2025), the data served today. Fresh Europe PMC data (`awards/europepmc_grants/`, the new fetcher) waits for
-- MAGIC Kyle's condition: Europe PMC's per-link provenance (24 Nov 2026). The whole scope is staged every run and the reader
-- MAGIC rebuilds its leg from it, so every mention is `forward`, as for PubMed. If the same record is in two files, the newest
-- MAGIC file wins. No ROR and no Crossref funder ID is read (Europe PMC carries neither).

-- COMMAND ----------

SELECT assert_true(:files RLIKE '^s3://openalex-ingest/awards/europepmc/europepmc_funding_(\\*|(19|20)[0-9]{2})[.]jsonl[.]gz$',
  'files must be the June Europe PMC harvest (all years: europepmc_funding_*.jsonl.gz) or one of its year files')

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.funders.funder_mentions (mention_id STRING, source STRING, record_id STRING, work_id BIGINT,
 funder_name STRING, name_key STRING, leaf_key STRING, deposit_ror STRING, forward BOOLEAN) USING delta PARTITIONED BY (source)

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.funders.funder_mention_numbers (mention_id STRING, source STRING, award_id STRING) USING delta PARTITIONED BY (source)

-- COMMAND ----------

-- One row per grantsList entry with an agency, on the works the record's DOI names. The newest file wins for a record.
CREATE OR REPLACE TEMPORARY VIEW europepmc_funder_entries AS
WITH records AS (
  SELECT concat(source, ':', epmc_id) record_id, lower(trim(doi)) doi, grants
  FROM read_files(:files, format => 'json',
    schema => 'source STRING, epmc_id STRING, doi STRING, grants ARRAY<STRUCT<grant_id: STRING, agency: STRING, acronym: STRING, `order`: STRING>>')
  WHERE trim(coalesce(source, '')) <> '' AND trim(coalesce(epmc_id, '')) <> '' AND trim(coalesce(doi, '')) <> ''
  QUALIFY row_number() OVER (PARTITION BY source, epmc_id ORDER BY _metadata.file_modification_time DESC, _metadata.file_name DESC) = 1
),
works AS (
  SELECT id work_id, regexp_replace(lower(doi), '^https?://(dx\\.)?doi\\.org/', '') doi
  FROM openalex.works.openalex_works WHERE doi IS NOT NULL
)
SELECT w.work_id, r.record_id, trim(g.agency) funder_name, g.grant_id,
 concat(w.work_id, ':', sha2(to_json(named_struct('record_id', r.record_id, 'name', trim(g.agency))), 256)) mention_id
FROM records r JOIN works w ON w.doi = r.doi LATERAL VIEW explode(r.grants) e AS g
WHERE trim(coalesce(g.agency, '')) <> ''

-- COMMAND ----------

INSERT INTO openalex.funders.funder_mentions REPLACE WHERE source = 'europepmc'
WITH k AS (SELECT funder_name, printed_name, openalex.funders.funder_name_key(printed_name) name_key, openalex.funders.funder_leaf_key(printed_name) leaf_key
           FROM (SELECT funder_name, openalex.funders.funder_printed_name(funder_name) printed_name
           FROM (SELECT DISTINCT funder_name FROM europepmc_funder_entries)))
SELECT r.mention_id, 'europepmc' source, r.record_id, r.work_id, k.printed_name funder_name, coalesce(k.name_key, '') name_key, k.leaf_key,
 CAST(NULL AS STRING) deposit_ror, true forward
FROM (SELECT DISTINCT mention_id, record_id, work_id, funder_name FROM europepmc_funder_entries) r JOIN k USING (funder_name)

-- COMMAND ----------

-- Unusable strings (openalex.common.is_usable_award_id) are not staged: the mention keeps its funder without them.
INSERT INTO openalex.funders.funder_mention_numbers REPLACE WHERE source = 'europepmc'
SELECT DISTINCT e.mention_id, 'europepmc' source, trim(a) award_id
FROM europepmc_funder_entries e LATERAL VIEW explode(split(e.grant_id, '[,;]')) s AS a
WHERE trim(a) <> '' AND openalex.common.is_usable_award_id(trim(a))

-- COMMAND ----------

SELECT assert_true(count(*) = count(DISTINCT mention_id), 'Europe PMC stage: a mention id is staged twice')
FROM openalex.funders.funder_mentions WHERE source = 'europepmc'

-- COMMAND ----------

SELECT count(*) mentions, count(DISTINCT record_id) records, count(DISTINCT work_id) works, count(DISTINCT funder_name) names,
 (SELECT count(*) FROM openalex.funders.funder_mention_numbers WHERE source = 'europepmc') numbers
FROM openalex.funders.funder_mentions WHERE source = 'europepmc'
