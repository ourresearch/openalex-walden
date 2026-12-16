-- openalex.common.match_work_type: the work type that matching and merging read (oxjob #3395).
-- A study's plan published as a journal paper is served as `study-registration` (CreateWorksBase's type CASE), while its
-- locations keep their own types (the journal copy stays article). The location matcher (features.sql, qwen_pairs.sql and
-- ScoreXgboost's registration hold), MergeDeclaredLinks, MergeIdenticalKeyWorks and the trial links' rules and cards
-- (TypeTrialWorkLinks) were built, trained and judged when
-- such works were article or review, and their registration holds mean "this work holds a registry record" (OSF,
-- PROSPERO, ISRCTN ...: a location typed study-registration by CreateLocationsWithTypes). So they read the plan as the
-- article or review it was: the same matches and merges as before the type moved, and a plan is still held apart from its
-- registry entry unless both share a DOI or OSF id. A work typed study-registration that holds a registry record (all
-- 227,268 of them on 16 Dec 2026 but one) reads as itself.
-- Callers pass the work's served type, its locations' location_type values and its primary location's location_type:
--   openalex.common.match_work_type(w.type, transform(w.locations, l -> l.location_type), w.primary_location.location_type)
-- Applied by hand before the first night that serves the type (and again after any change): this file is the definition
-- of record. notebooks/end2end/tests/test_study_registration_plans.py checks the callers pass those three arguments.
-- Revert: the callers read w.type again (git revert), then DROP FUNCTION openalex.common.match_work_type.
CREATE OR REPLACE FUNCTION openalex.common.match_work_type(work_type STRING, location_types ARRAY<STRING>,
                                                           primary_location_type STRING)
RETURNS STRING
COMMENT 'oxjob #3395: the work type matching and merging read: a study plan typed study-registration that holds no registry record reads as the article or review it was. Definition: notebooks/work_types/MatchWorkType.sql in openalex-walden.'
RETURN CASE
  WHEN work_type = 'study-registration' AND NOT coalesce(array_contains(location_types, 'study-registration'), FALSE)
  THEN CASE WHEN primary_location_type = 'review' THEN 'review' ELSE 'article' END
  ELSE work_type
END;
