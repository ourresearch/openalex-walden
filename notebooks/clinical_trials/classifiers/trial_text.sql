-- The text our classifiers read for a clinical trial (oxjob #4249), in the shape job AwardTopics' notebooks expect of awards_api:
-- id, provenance, display_name, description, recipient_countries. Job Weekly Trial Classifiers reads this view; to change the
-- text, edit it here, run this file once, and price the re-score first (every trial whose text changes is scored again).
-- The description is facts we already serve: scientific title, conditions, interventions, primary outcomes. In the pilot it gave
-- the same topic as one of the trial's own papers for 83.5% of 1,497 trials (chance 0.5%).
CREATE OR REPLACE VIEW openalex.clinical_trials.trial_text
COMMENT 'Text our topic, keyword and SDG classifiers read for each released trial, shaped like awards_api (oxjob #4249; notebooks/clinical_trials/classifiers/trial_text.sql)' AS
SELECT id, primary_registration.source.display_name AS provenance, display_name,
  nullif(concat_ws(' ',
    CASE WHEN length(trim(scientific_title)) > 0 THEN concat(trim(scientific_title), '.') END,
    CASE WHEN size(conditions) > 0 THEN concat('Conditions: ', array_join(slice(conditions, 1, 8), ', '), '.') END,
    CASE WHEN size(filter(interventions, x -> length(x.display_name) > 0)) > 0
      THEN concat('Interventions: ', array_join(slice(transform(filter(interventions, x -> length(x.display_name) > 0), x -> x.display_name), 1, 8), ', '), '.') END,
    CASE WHEN size(filter(primary_outcomes, x -> length(x.measure) > 0)) > 0
      THEN concat('Primary outcomes: ', array_join(slice(transform(filter(primary_outcomes, x -> length(x.measure) > 0), x -> x.measure), 1, 4), '; '), '.') END
  ), '') AS description,
  transform(coalesce(countries, array()), c -> named_struct('country_code', c)) AS recipient_countries
FROM openalex.clinical_trials.clinical_trials_api_release;
