-- oxjob #3033: written by the Funder Curations job (FunderCurations); created empty here so this notebook never
-- depends on that job having run.
CREATE TABLE IF NOT EXISTS openalex.funders.funder_curated_descriptions (funder_id BIGINT, description STRING,
  curation_id STRING, created TIMESTAMP)
