-- openalex.common.match_work_type: the work type that matching and merging read (oxjob #3395).
-- A study's plan published as a journal paper is served as `study-registration` (CreateWorksBase's type CASE), while its
-- locations keep their own types (the journal copy stays article). The location matcher (features.sql, qwen_pairs.sql and
-- ScoreXgboost's registration hold), MergeDeclaredLinks, MergeIdenticalKeyWorks and the trial links' rules and cards
-- (TypeTrialWorkLinks) were built, trained and judged when such works were article or review, and their registration holds
-- mean "a registry record" (OSF, PROSPERO, ISRCTN ...: a location typed study-registration by CreateLocationsWithTypes, which
-- leads its work). So they read a study-registration work that its journal copy leads as the article or review it was: the
-- same matches and merges as before the type moved, and a plan is still held apart from its registry entry unless both share
-- a DOI or OSF id. Measured 16 Dec 2026 on the 88,104 works that move and the 227,268 registrations: every one reads as
-- before except 4 reviews led by an article copy (read article) and 1 registration led by a report copy (read article).
-- Callers pass the work's served type and its primary location's location_type:
--   openalex.common.match_work_type(w.type, w.primary_location.location_type)
-- Applied by hand before the first night that serves the type (and again after any change): this file is the definition
-- of record (EXECUTE comes from the catalog grant, as for is_usable_award_id). notebooks/end2end/tests/
-- test_study_registration_plans.py checks the callers. Revert: the callers read w.type again (git revert, after the type
-- rule's own revert has published), then DROP FUNCTION openalex.common.match_work_type.
CREATE OR REPLACE FUNCTION openalex.common.match_work_type(work_type STRING, primary_location_type STRING)
RETURNS STRING
COMMENT 'oxjob #3395: the work type matching and merging read: a study-registration work led by its journal copy reads as the article or review it was. Definition: notebooks/work_types/MatchWorkType.sql in openalex-walden.'
RETURN CASE
  WHEN work_type = 'study-registration' AND primary_location_type IS NOT NULL
       AND primary_location_type <> 'study-registration'
  THEN CASE WHEN primary_location_type = 'review' THEN 'review' ELSE 'article' END
  ELSE work_type
END;
