-- Databricks notebook source
-- oxjob #3829: build openalex.repo.repo_backfill_declared_types, the dc:type list of each repository record the
-- pre-2025 backfill holds, where that list states a version (info:eu-repo/semantics/publishedVersion, a COAR version
-- URI, VoR / AM ...) or a peer-review mark (PeerReviewed / NonPeerReviewed). repo_works_backfill keeps one dc:type per
-- record, so CreateSuperLocations' repo_declared_version could not see these declarations and served the page and PDF
-- parses' submittedVersion default instead (22 Dec 2026: 3.79M copies whose record says publishedVersion).
--
-- One row per record: the copy we keep (same native_id AND same endpoint as openalex.repo.repo_works, since a platform
-- default id such as oai:ojs.pkp.sfu.ca:article/1 comes from many endpoints), its newest datestamp. Ids that Repo.py
-- re-keys (placeholder or empty hosts, oxjob #1407) and are stored under the endpoint's own host don't match and are left out.
-- The newest copy is picked before the filter, so a declaration an endpoint later dropped doesn't come back. ingested_at is
-- set older than every row of repo_parsed (first harvest there: 8 Nov 2024; the backfill's own arrival stamp, 16 Jan 2025,
-- would beat 22M of them), so any harvest that declares a version wins.
--
-- The source, openalex.repo.repo_items_backfill, is frozen (one export, January 2025), so this runs once by hand (~1 min on
-- an X-Large) and again only if many records change the endpoint repo_works keeps them under. 22 Dec 2026: 19,733,460
-- rows, one per native_id. A missing row only means the record keeps the version it has; the table itself must exist. Revert: TRUNCATE this table (never DROP it while CreateSuperLocations reads it).

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.repo.repo_backfill_declared_types
COMMENT 'oxjob #3829: dc:type list of repository records the pre-2025 backfill holds, where it states a version or a peer-review mark; one row per record. Read by CreateSuperLocations (repo_declared_version). Built by notebooks/maintenance/BuildRepoBackfillDeclaredTypes.sql. Revert: TRUNCATE, never DROP.'
AS
WITH raw AS (
  SELECT
    regexp_extract(api_raw, '<identifier>(.*?)</identifier>', 1) AS native_id,
    endpoint_id,
    regexp_extract(api_raw, '<datestamp>(.*?)</datestamp>', 1) AS datestamp,
    -- (?:>|[^>]*[^/>]>): an opening tag with or without attributes, never the empty <dc:type/>
    transform(regexp_extract_all(api_raw, '<dc:type(?:>|[^>]*[^/>]>)(.*?)</dc:type>', 1),
              x -> trim(regexp_replace(x, '\\\\[nrt]', ' '))) AS raw_native_types  -- api_raw is JSON-escaped: a line break is \n in two characters
  FROM openalex.repo.repo_items_backfill
), newest AS (
  SELECT * FROM raw WHERE native_id <> ''
  QUALIFY row_number() OVER (PARTITION BY native_id, endpoint_id ORDER BY datestamp DESC, to_json(raw_native_types)) = 1
)
SELECT
  r.native_id,
  r.endpoint_id,
  r.raw_native_types,
  timestamp'2000-01-01 00:00:00' AS ingested_at
FROM newest r
JOIN openalex.repo.repo_works w ON w.native_id = r.native_id AND w.endpoint_id = r.endpoint_id
WHERE exists(r.raw_native_types, x -> lower(x) rlike 'version|purl\\.org/coar/version/|^ *(draft|smur|ao|am|aam|vor|cvor|evor) *$|accepted (manuscript|version)|peer[ -]?reviewed')
