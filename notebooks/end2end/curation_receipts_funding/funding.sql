-- ---------- grant curations (oxjob #3033) ----------
-- A funder's record, a grant's facts and funder, a person on a grant, a reported grant, a grant upload. The Funder Curations job
-- decides the funder curations and checks reported grants (funder_curation_outcomes, researcher_award_checks); Nightly Grants
-- applies the grant ones and writes award_curation_audit (its last run, the one this night's works build read). Outcomes:
-- applied | served (a reported grant now public) | held_unchecked (a reported grant no check has passed yet, a merge waiting
-- for staff or held by a gate) | rejected (a value walden can't use; reason says why) | outranked | target_gone. A grants
-- upload is kind funder_upload, curation_id its upload id: applied when loaded (users-api sets it loaded), rejected when not.
fc_award AS (
  SELECT curation_id, kind,
    CASE WHEN status IN ('APPLIED', 'APPENDED', 'ALREADY_LINKED', 'REMOVED', 'MERGED', 'ALREADY_MERGED', 'CANCELLED') THEN 'applied'
         WHEN status = 'SUPERSEDED' THEN 'outranked'
         WHEN status IN ('UNRESOLVED', 'TARGET_UNRESOLVED', 'NO_DOCUMENT', 'NO_PROFILE') THEN 'target_gone'
         WHEN status = 'HELD' THEN 'held_unchecked'
         ELSE 'rejected' END AS outcome,
    CASE WHEN status = 'SUPERSEDED' THEN 'by_curation'
         WHEN status = 'UNRESOLVED' THEN 'grant_not_found'
         WHEN status = 'TARGET_UNRESOLVED' THEN 'kept_grant_not_found'
         WHEN status = 'NO_DOCUMENT' THEN 'grant_not_served'
         WHEN status = 'NO_PROFILE' THEN 'profile_not_found'
         WHEN status = 'SAME_AWARD' THEN 'same_grant'
         WHEN status IN ('APPENDED', 'ALREADY_LINKED', 'REMOVED', 'ALREADY_MERGED', 'CANCELLED') THEN LOWER(status)
         ELSE reason END AS reason,
    detail,
    status IN ('APPLIED', 'APPENDED', 'ALREADY_LINKED', 'REMOVED', 'MERGED', 'ALREADY_MERGED', 'CANCELLED') AS effect_live,
    status AS served_value
  FROM openalex.awards.award_curation_audit WHERE kind NOT IN ('reported_award', 'curated_rows')
),
fc_reported AS (
  SELECT k.curation_id, 'reported_award' AS kind,
    CASE WHEN k.status = 'checked' AND a.status = 'SERVED' THEN 'served'
         WHEN k.status IN ('checked', 'held') THEN 'held_unchecked'
         WHEN k.status = 'outranked' THEN 'outranked'
         WHEN k.status = 'removed' THEN 'applied'
         ELSE 'rejected' END AS outcome,
    CASE WHEN k.status = 'checked' AND a.status = 'SERVED' THEN k.checked_by
         WHEN k.status = 'checked' THEN 'checked_not_yet_served'
         ELSE k.reason END AS reason,
    CASE WHEN k.status = 'checked' AND a.status = 'SERVED' THEN CONCAT('https://openalex.org/G', CAST(a.stable_id AS STRING))
         ELSE k.detail END AS detail,
    (k.status = 'checked' AND COALESCE(a.status = 'SERVED', false)) OR k.status = 'removed' AS effect_live,
    k.status AS served_value
  FROM openalex.awards.researcher_award_checks k
  LEFT JOIN (SELECT curation_id, status, stable_id FROM openalex.awards.award_curation_audit WHERE kind = 'reported_award') a
    ON a.curation_id = k.curation_id
),
fc_reviews AS (
  SELECT curation_id, 'award_review' AS kind, 'applied' AS outcome, 'recorded' AS reason, CAST(NULL AS STRING) AS detail,
    true AS effect_live, CAST(NULL AS STRING) AS served_value
  FROM openalex.awards.author_award_curations WHERE property = 'award_reviews'
),
fc_funder AS (
  SELECT curation_id, kind, outcome, reason, detail, effect_live, property AS served_value FROM openalex.funders.funder_curation_outcomes
),
fc_uploads AS (
  -- loaded only once Nightly Grants read the funder_upload rows (its curations.new_records step); until then it waits
  SELECT l.upload_id AS curation_id, 'funder_upload' AS kind,
    CASE WHEN l.status = 'loaded' AND j.curation_id IS NOT NULL THEN 'applied' WHEN l.status = 'loaded' THEN 'held_unchecked'
         ELSE 'rejected' END AS outcome,
    CASE WHEN l.status = 'loaded' AND j.curation_id IS NULL THEN 'loaded_not_yet_served' ELSE COALESCE(l.reason, l.status) END AS reason,
    CONCAT('rows ', CAST(rows AS STRING), ', readable ', CAST(readable AS STRING), ', unreadable ', CAST(unreadable AS STRING),
           ', duplicates ', CAST(duplicates AS STRING), ', loaded grants it would remove ', CAST(COALESCE(dropped, 0) AS STRING)) AS detail,
    l.status = 'loaded' AND j.curation_id IS NOT NULL AS effect_live, CAST(l.funder_id AS STRING) AS served_value
  FROM openalex.awards.funder_upload_loads l
  LEFT JOIN (SELECT curation_id FROM openalex.awards.award_curation_audit WHERE curation_id = 'curated_raw:funder_upload') j ON true
),
funding AS (
  SELECT * FROM fc_award UNION ALL SELECT * FROM fc_reported UNION ALL SELECT * FROM fc_reviews
  UNION ALL SELECT * FROM fc_funder UNION ALL SELECT * FROM fc_uploads
),
