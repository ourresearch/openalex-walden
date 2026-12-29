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
-- MAGIC A link we serve stays when PubMed empties the record's whole GrantList: such a record is staged with the last list it had in
-- MAGIC `openalex.pubmed.pubmed_items`, which holds every version received (oxjob #2014). Only for lists emptied since this source's
-- MAGIC first night (23 Nov 2026): 128 older ones were never served, and 61% of the grants on emptied lists began after the paper (5% on
-- MAGIC the lists that stand). A record that lists anything now is read as it stands.

-- COMMAND ----------

SELECT assert_true(try_cast(:before_year AS INT) BETWEEN 1950 AND 2100, 'before_year must be a year')

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.funders.funder_mentions (mention_id STRING, source STRING, record_id STRING, work_id BIGINT,
 funder_name STRING, name_key STRING, leaf_key STRING, deposit_ror STRING, forward BOOLEAN) USING delta PARTITIONED BY (source)

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.funders.funder_mention_numbers (mention_id STRING, source STRING, award_id STRING) USING delta PARTITIONED BY (source)

-- COMMAND ----------

-- One mention per (record, agency) in scope, with every grant string the record lists under that agency. The versions are ordered
-- as PubMed.py orders them (revision date, then arrival).
CREATE OR REPLACE TEMPORARY VIEW pubmed_funder_references AS
WITH records AS (
 SELECT lm.work_id, lower(lm.native_id) native_id, lm.funders, coalesce(size(lm.funders), 0) <= 0 emptied
 FROM openalex.works.locations_mapped lm
 WHERE lm.provenance = 'pubmed' AND lm.work_id IS NOT NULL AND lm.published_date < make_date(CAST(:before_year AS INT), 1, 1)),
versions AS (
 SELECT CAST(i.MedlineCitation.PMID._VALUE AS STRING) native_id, i.MedlineCitation.Article.GrantList.Grant grants, i.ingested_at,
  struct(make_date(CAST(i.MedlineCitation.DateRevised.Year AS INT), CAST(i.MedlineCitation.DateRevised.Month AS INT),
   CAST(i.MedlineCitation.DateRevised.Day AS INT)) AS revised, i.ingested_at AS arrived, xxhash64(to_json(i.MedlineCitation.Article.GrantList)) AS tie) place
 FROM openalex.pubmed.pubmed_items i),
last_lists AS (
 SELECT v.native_id, max_by(v.grants, v.place) grants, max(v.place) place
 FROM versions v JOIN records r ON r.native_id = v.native_id AND r.emptied
 WHERE size(v.grants) > 0 GROUP BY v.native_id),
kept_lists AS (
 SELECT l.native_id, l.grants FROM last_lists l LEFT ANTI JOIN versions v
 ON v.native_id = l.native_id AND coalesce(size(v.grants), 0) <= 0 AND v.place > l.place AND v.ingested_at < '2026-11-23'),
listed AS (
 SELECT work_id, native_id, f.name agency, f.awards FROM records LATERAL VIEW explode(funders) e AS f
 UNION ALL
 SELECT r.work_id, r.native_id, g.Agency, array(g.GrantID) FROM records r JOIN kept_lists l ON l.native_id = r.native_id
 LATERAL VIEW explode(l.grants) e AS g)
SELECT work_id, native_id, trim(agency) funder_name, flatten(collect_list(coalesce(awards, array()))) award_ids,
 concat(work_id, ':', native_id, ':', sha2(trim(agency), 256)) mention_id
FROM listed
WHERE trim(agency) RLIKE '(HHS| VA)$'
GROUP BY work_id, native_id, trim(agency)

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
