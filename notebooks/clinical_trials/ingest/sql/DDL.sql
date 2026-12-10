-- Bronze for clinical-trial registries (oxjob #3257). {S} = schema plus table prefix (prod: openalex.clinical_trials.).
-- One row per registry record, keyed (registry, registration_number); LoadRaw MERGEs landed runs in, never DELETEs.
CREATE TABLE IF NOT EXISTS {S}clinical_trials_raw (
  registry STRING NOT NULL, registration_number STRING NOT NULL, raw_format STRING NOT NULL, raw STRING NOT NULL,
  registry_last_updated TIMESTAMP, registry_version STRING, rights STRING, fetched_at TIMESTAMP NOT NULL,
  content_hash STRING NOT NULL, source_object STRING, fetch_run_id STRING NOT NULL,
  first_fetched_at TIMESTAMP NOT NULL, loaded_at TIMESTAMP NOT NULL, source_removed_at TIMESTAMP)
CLUSTER BY (registry, registration_number)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', 'delta.enableDeletionVectors' = 'true');
-- One row per landed fetch run the loader read: LOADED moves the watermark; REJECTED never does.
CREATE TABLE IF NOT EXISTS {S}fetch_runs (
  registry STRING NOT NULL, run_id STRING NOT NULL, mode STRING, since DATE, path STRING, source_timestamp TIMESTAMP,
  records BIGINT, expected_records BIGINT, distinct_records BIGINT, inserted BIGINT, updated BIGINT, removed BIGINT,
  status STRING NOT NULL, reason STRING, started_at TIMESTAMP, finished_at TIMESTAMP, loaded_at TIMESTAMP,
  raw_version BIGINT, manifest STRING);
