-- Databricks notebook source
-- openalex.sources.source_doi_prefixes (oxjob #2677, step 3 "C5f"): for each journal or conference source, every DOI
-- prefix of the Crossref and DataCite records on it, that prefix's share of the source's DOI'd records, and
-- is_own_prefix: the prefix the source registers its own articles under.
-- Why: a journal that registers its DOIs at DataCite (Language Development Research, 10.34842; LIPIcs/DROPS; GMS ...)
-- gets DataCite records with version NULL, so sort_score 9: the record is no "publisher copy" for #805's publisher term or
-- #1496 C5d, and a merged preprint's Crossref DOI (PsyArXiv, SSRN, Research Square) or a repository copy leads the work
-- and types it preprint (ZD 28130, W4235161313). The planned reader: CreateWorksBase's version CASE takes a DataCite
-- record on a journal/conference source whose DOI prefix is that source's own as publishedVersion (sort 3/4).
-- Own prefix: >= 50% of the source's Crossref+DataCite records, and not a generic or repository registrant whose
-- deposits name the journal as their container: Zenodo 10.5281, Figshare 10.6084, OSF 10.17605 (generic), Humanities
-- Commons 10.17613, Columbia Academic Commons 10.7916, peDOCS 10.25656, mediarep 10.25969 (repositories: they failed
-- #2677's 1 Dec host check even where they dominate a source). n_source_records is kept so a reader can ask for more
-- evidence than the share alone.
-- Built from the last published openalex_works, not inside the night: a source's own prefix changes rarely.
-- Refresh: re-run this notebook (it replaces the table; ~5 min on desk-4xl).
-- Revert: drop its reader in CreateWorksBase first (a LEFT JOIN on a missing table fails), then
-- DROP TABLE openalex.sources.source_doi_prefixes.

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.sources.source_doi_prefixes
COMMENT 'oxjob #2677: per journal/conference source, each DOI prefix of its Crossref and DataCite records, its share of the source''s DOI''d records, and is_own_prefix (share >= 0.5 and not a generic or repository registrant). Built from the last published openalex_works by notebooks/maintenance/BuildSourceDoiPrefixes.sql; re-run to refresh.'
AS
WITH not_own AS (
  SELECT * FROM VALUES
    ('10.5281', 'generic_registrant'),     -- Zenodo
    ('10.6084', 'generic_registrant'),     -- Figshare
    ('10.17605', 'generic_registrant'),    -- OSF
    ('10.17613', 'repository_registrant'), -- Humanities Commons
    ('10.7916', 'repository_registrant'),  -- Columbia Academic Commons
    ('10.25656', 'repository_registrant'), -- peDOCS
    ('10.25969', 'repository_registrant')  -- mediarep
    AS t(prefix, reason)
),
recs AS (
  SELECT
    CAST(regexp_extract(l.source.id, 'S([0-9]+)$', 1) AS BIGINT) AS source_id,
    l.source.type AS source_type,
    l.provenance,
    regexp_extract(lower(l.native_id), '^(10\\.[0-9]+)/', 1) AS prefix
  FROM openalex.works.openalex_works LATERAL VIEW explode(locations) t AS l
  WHERE l.provenance IN ('crossref', 'datacite')
    AND l.source.type IN ('journal', 'conference')
    AND l.native_id LIKE '10.%'
),
counts AS (
  SELECT
    source_id,
    first(source_type) AS source_type,
    prefix,
    count(*) AS n_records,
    count_if(provenance = 'crossref') AS n_crossref,
    count_if(provenance = 'datacite') AS n_datacite
  FROM recs
  WHERE source_id IS NOT NULL AND prefix <> ''
  GROUP BY source_id, prefix
),
shares AS (
  SELECT *,
    sum(n_records) OVER (PARTITION BY source_id) AS n_source_records,
    n_records / sum(n_records) OVER (PARTITION BY source_id) AS share
  FROM counts
)
SELECT
  s.source_id,
  s.source_type,
  s.prefix,
  s.n_records,
  s.n_crossref,
  s.n_datacite,
  s.n_source_records,
  s.share,
  (s.share >= 0.5 AND n.prefix IS NULL) AS is_own_prefix,
  CASE WHEN n.prefix IS NOT NULL THEN n.reason WHEN s.share < 0.5 THEN 'minority_prefix' END AS not_own_reason,
  current_timestamp() AS built_at,
  2677 AS oxjob
FROM shares s LEFT JOIN not_own n ON n.prefix = s.prefix
