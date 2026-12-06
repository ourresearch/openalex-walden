-- oxjob #3033: the grant-curation inputs below, created empty so this task never depends on the Funder Curations job or
-- Nightly Grants having run with curations (their producers write the same columns).
CREATE TABLE IF NOT EXISTS openalex.awards.award_curation_audit (curation_id STRING, kind STRING, property STRING, award_id BIGINT,
  stable_id BIGINT, status STRING, reason STRING, detail STRING, release_id STRING);
CREATE TABLE IF NOT EXISTS openalex.awards.researcher_award_checks (curation_id STRING, author_id BIGINT, funder_id BIGINT, number STRING,
  raw_id BIGINT, status STRING, checked_by STRING, reason STRING, detail STRING, created TIMESTAMP);
CREATE TABLE IF NOT EXISTS openalex.awards.author_award_curations (curation_id STRING NOT NULL, author_id BIGINT, property STRING NOT NULL,
  action STRING NOT NULL, value STRING, award_id BIGINT, reported_funder_id BIGINT, reported_number STRING, reported_title STRING,
  user_id STRING, decided_by STRING, created TIMESTAMP, watch_reason STRING, updated_datetime TIMESTAMP);
CREATE TABLE IF NOT EXISTS openalex.funders.funder_curation_outcomes (curation_id STRING, kind STRING, property STRING, funder_id BIGINT,
  outcome STRING, reason STRING, detail STRING, effect_live BOOLEAN);
CREATE TABLE IF NOT EXISTS openalex.awards.funder_upload_loads (upload_id STRING, funder_id BIGINT, status STRING, reason STRING, rows BIGINT,
  readable BIGINT, unreadable BIGINT, duplicates BIGINT, dropped BIGINT, changed_at TIMESTAMP);
