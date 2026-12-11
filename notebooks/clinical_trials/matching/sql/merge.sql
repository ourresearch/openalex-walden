-- Clinical trials matching (oxjob #3260): every check, then one MERGE per served table (the only writes to them), then
-- the run's bookkeeping. Written by oxjobs working/clinical-trials-entity-matching/work/gen_merge.py: edit that, not this.
-- The run's scope is __P__regs: a full run, every registration in silver; an incremental run, those whose inputs
-- changed. Rows of a registration in scope that this run no longer serves are deleted (a delete marker in the source);
-- in a full run so are rows of registrations gone from silver. An unchanged row (same row_hash) is not rewritten.
-- All checks run before the first MERGE, so a check that fails leaves every served table as it was. The MERGEs are not
-- one transaction: a run that dies between them leaves some tables new and some old until the next run (gold runs
-- after this task succeeds, and a failed run writes no run-log row, so the next nightly covers its registrations).
--   keys    (always) a served table holding a null or repeated key; a registration id twice in the run; an upstream table
--           (institutions, matcher answers, authors, work authors, awards, funders) under half its usual size
--   shrink  served objects would fall under 90% of what is served now (full runs: all; incremental runs: the
--           registrations in scope, when at least 500 are served there): an input went missing
--   churn   (full runs) more than max_change of the served rows would be added, removed or changed
-- max_change 1.0 (a first run or an intended change: switches flipped) turns shrink and churn off; keys stay on.
WITH s AS (
  SELECT 'institutions' AS t,
    (SELECT count(*) - count(DISTINCT registry, registration_number, role, position) FROM __P__serve_institutions) AS bad_keys,
    (SELECT count_if(institution IS NOT NULL) FROM __P__serve_institutions) AS m_new,
    (SELECT count_if(institution IS NOT NULL) FROM __OUT__institutions x WHERE NOT __INCREMENTAL__ OR (x.registry, x.registration_number) IN (SELECT registry, registration_number FROM __P__regs)) AS m_now,
    (SELECT count(*) FROM __OUT__institutions) AS n_now,
    (SELECT count(*) FROM __P__serve_institutions s FULL OUTER JOIN __OUT__institutions t ON t.registry = s.registry AND t.registration_number = s.registration_number AND t.role = s.role AND t.position = s.position
     WHERE s.row_hash IS NULL OR t.row_hash IS NULL OR s.row_hash <> t.row_hash) AS n_changed
UNION ALL
  SELECT 'authorships' AS t,
    (SELECT count(*) - count(DISTINCT registry, registration_number, position) FROM __P__serve_authorships) AS bad_keys,
    (SELECT count_if(author IS NOT NULL) FROM __P__serve_authorships) AS m_new,
    (SELECT count_if(author IS NOT NULL) FROM __OUT__authorships x WHERE NOT __INCREMENTAL__ OR (x.registry, x.registration_number) IN (SELECT registry, registration_number FROM __P__regs)) AS m_now,
    (SELECT count(*) FROM __OUT__authorships) AS n_now,
    (SELECT count(*) FROM __P__serve_authorships s FULL OUTER JOIN __OUT__authorships t ON t.registry = s.registry AND t.registration_number = s.registration_number AND t.position = s.position
     WHERE s.row_hash IS NULL OR t.row_hash IS NULL OR s.row_hash <> t.row_hash) AS n_changed
UNION ALL
  SELECT 'awards' AS t,
    (SELECT count(*) - count(DISTINCT registry, registration_number) FROM __P__serve_awards) AS bad_keys,
    (SELECT count_if(size(awards) > 0) FROM __P__serve_awards) AS m_new,
    (SELECT count_if(size(awards) > 0) FROM __OUT__awards x WHERE NOT __INCREMENTAL__ OR (x.registry, x.registration_number) IN (SELECT registry, registration_number FROM __P__regs)) AS m_now,
    (SELECT count(*) FROM __OUT__awards) AS n_now,
    (SELECT count(*) FROM __P__serve_awards s FULL OUTER JOIN __OUT__awards t ON t.registry = s.registry AND t.registration_number = s.registration_number
     WHERE s.row_hash IS NULL OR t.row_hash IS NULL OR s.row_hash <> t.row_hash) AS n_changed
UNION ALL
  SELECT 'funders' AS t,
    (SELECT count(*) - count(DISTINCT registry, registration_number) FROM __P__serve_funders) AS bad_keys,
    (SELECT count_if(size(funders) > 0) FROM __P__serve_funders) AS m_new,
    (SELECT count_if(size(funders) > 0) FROM __OUT__funders x WHERE NOT __INCREMENTAL__ OR (x.registry, x.registration_number) IN (SELECT registry, registration_number FROM __P__regs)) AS m_now,
    (SELECT count(*) FROM __OUT__funders) AS n_now,
    (SELECT count(*) FROM __P__serve_funders s FULL OUTER JOIN __OUT__funders t ON t.registry = s.registry AND t.registration_number = s.registration_number
     WHERE s.row_hash IS NULL OR t.row_hash IS NULL OR s.row_hash <> t.row_hash) AS n_changed
UNION ALL
  SELECT 'matches' AS t,
    (SELECT count(*) - count(DISTINCT match_key) FROM __P__serve_matches) AS bad_keys,
    (SELECT count_if(id IS NOT NULL) FROM __P__serve_matches) AS m_new,
    (SELECT count_if(id IS NOT NULL) FROM __OUT__matches x WHERE NOT __INCREMENTAL__ OR x.registration_id IN (SELECT registration_id FROM __P__regs)) AS m_now,
    (SELECT count(*) FROM __OUT__matches) AS n_now,
    (SELECT count(*) FROM __P__serve_matches s FULL OUTER JOIN __OUT__matches t ON t.match_key = s.match_key
     WHERE s.row_hash IS NULL OR t.row_hash IS NULL OR s.row_hash <> t.row_hash) AS n_changed
UNION ALL
  SELECT 'affiliations' AS t, CAST(0 AS BIGINT) AS bad_keys,
    (SELECT count_if(size(institutions) > 0) FROM __P__serve_authorships) AS m_new,
    (SELECT count_if(size(institutions) > 0) FROM __OUT__authorships x WHERE NOT __INCREMENTAL__ OR (x.registry, x.registration_number) IN (SELECT registry, registration_number FROM __P__regs)) AS m_now,
    CAST(0 AS BIGINT) AS n_now, CAST(0 AS BIGINT) AS n_changed
UNION ALL
  SELECT 'regs' AS t, (SELECT count(*) - count(DISTINCT registration_id) FROM __P__regs) AS bad_keys,
    CAST(0 AS BIGINT) AS m_new, CAST(0 AS BIGINT) AS m_now, CAST(0 AS BIGINT) AS n_now, CAST(0 AS BIGINT) AS n_changed
),
up AS (
  SELECT 'openalex.institutions.institutions_api' AS t, (SELECT count(*) FROM openalex.institutions.institutions_api) AS n, 75000 AS floor
UNION ALL
  SELECT 'openalex.institutions.raw_affiliation_strings_institutions_mv' AS t, (SELECT count(*) FROM openalex.institutions.raw_affiliation_strings_institutions_mv) AS n, 130000000 AS floor
UNION ALL
  SELECT 'openalex.authors.openalex_authors' AS t, (SELECT count(*) FROM openalex.authors.openalex_authors) AS n, 50000000 AS floor
UNION ALL
  SELECT 'openalex.authors.authors_api' AS t, (SELECT count(*) FROM openalex.authors.authors_api) AS n, 50000000 AS floor
UNION ALL
  SELECT 'openalex.works.work_authors' AS t, (SELECT count(*) FROM openalex.works.work_authors) AS n, 700000000 AS floor
UNION ALL
  SELECT 'openalex.awards.awards_api' AS t, (SELECT count(*) FROM openalex.awards.awards_api) AS n, 7000000 AS floor
UNION ALL
  SELECT 'openalex.funders.funders_api' AS t, (SELECT count(*) FROM openalex.funders.funders_api) AS n, 20000 AS floor
UNION ALL
  SELECT 'openalex.funders.funders' AS t, (SELECT count(*) FROM openalex.funders.funders) AS n, 20000 AS floor
),
us AS (SELECT to_json(collect_list(t)) AS upstream_short, count(*) AS n_short FROM up WHERE n < floor),
v AS (
  SELECT s.*, us.upstream_short, bad_keys > 0 OR (s.t = 'regs' AND us.n_short > 0) AS keys_bad,
    __MAXCHG__ < 1 AND m_now >= CASE WHEN __INCREMENTAL__ THEN 500 ELSE 1 END AND m_new < 0.9 * m_now AS shrinks,
    __MAXCHG__ < 1 AND NOT __INCREMENTAL__ AND n_now > 0 AND n_changed > __MAXCHG__ * n_now AS churns
  FROM s CROSS JOIN us
)
SELECT CASE WHEN max(keys_bad OR shrinks OR churns) THEN raise_error(concat('trials matching tripwire: ',
    to_json(collect_list(CASE WHEN keys_bad OR shrinks OR churns THEN named_struct('table', t, 'bad_keys', bad_keys,
      'upstream_short', upstream_short,
      'shrinks', shrinks, 'churns', churns, 'matched_new', m_new, 'matched_now', m_now, 'rows_now', n_now,
      'changed', n_changed) END)))) END AS tripped,
  to_json(collect_list(named_struct('table', t, 'matched_new', m_new, 'matched_now', m_now, 'rows_now', n_now,
    'changed', n_changed))) AS checks
FROM v
;
MERGE INTO __OUT__institutions t
USING (
  SELECT registry, registration_number, role, position, raw_institution_name, city, country_code, institution, status, method, row_hash, run_date, match_key, false AS _delete FROM __P__serve_institutions
  UNION ALL
  SELECT x.registry, x.registration_number, x.role, x.position, x.raw_institution_name, x.city, x.country_code, x.institution, x.status, x.method, x.row_hash, x.run_date, x.match_key, true AS _delete FROM __OUT__institutions x
  LEFT ANTI JOIN __P__serve_institutions s ON x.registry = s.registry AND x.registration_number = s.registration_number AND x.role = s.role AND x.position = s.position
  WHERE NOT __INCREMENTAL__ OR (x.registry, x.registration_number) IN (SELECT registry, registration_number FROM __P__regs)
) s
ON t.registry = s.registry AND t.registration_number = s.registration_number AND t.role = s.role AND t.position = s.position
WHEN MATCHED AND s._delete THEN DELETE
WHEN MATCHED AND NOT s._delete AND t.row_hash <> s.row_hash THEN UPDATE SET raw_institution_name = s.raw_institution_name, city = s.city, country_code = s.country_code, institution = s.institution, status = s.status, method = s.method, row_hash = s.row_hash, run_date = s.run_date, match_key = s.match_key
WHEN NOT MATCHED AND NOT s._delete THEN INSERT (registry, registration_number, role, position, raw_institution_name, city, country_code, institution, status, method, row_hash, run_date, match_key) VALUES (s.registry, s.registration_number, s.role, s.position, s.raw_institution_name, s.city, s.country_code, s.institution, s.status, s.method, s.row_hash, s.run_date, s.match_key)
;
MERGE INTO __OUT__authorships t
USING (
  SELECT registry, registration_number, position, raw_author_name, author, institutions, countries, affiliations, status, affiliation_status, method, row_hash, run_date, match_key, false AS _delete FROM __P__serve_authorships
  UNION ALL
  SELECT x.registry, x.registration_number, x.position, x.raw_author_name, x.author, x.institutions, x.countries, x.affiliations, x.status, x.affiliation_status, x.method, x.row_hash, x.run_date, x.match_key, true AS _delete FROM __OUT__authorships x
  LEFT ANTI JOIN __P__serve_authorships s ON x.registry = s.registry AND x.registration_number = s.registration_number AND x.position = s.position
  WHERE NOT __INCREMENTAL__ OR (x.registry, x.registration_number) IN (SELECT registry, registration_number FROM __P__regs)
) s
ON t.registry = s.registry AND t.registration_number = s.registration_number AND t.position = s.position
WHEN MATCHED AND s._delete THEN DELETE
WHEN MATCHED AND NOT s._delete AND t.row_hash <> s.row_hash THEN UPDATE SET raw_author_name = s.raw_author_name, author = s.author, institutions = s.institutions, countries = s.countries, affiliations = s.affiliations, status = s.status, affiliation_status = s.affiliation_status, method = s.method, row_hash = s.row_hash, run_date = s.run_date, match_key = s.match_key
WHEN NOT MATCHED AND NOT s._delete THEN INSERT (registry, registration_number, position, raw_author_name, author, institutions, countries, affiliations, status, affiliation_status, method, row_hash, run_date, match_key) VALUES (s.registry, s.registration_number, s.position, s.raw_author_name, s.author, s.institutions, s.countries, s.affiliations, s.status, s.affiliation_status, s.method, s.row_hash, s.run_date, s.match_key)
;
MERGE INTO __OUT__awards t
USING (
  SELECT registry, registration_number, awards, grant_ids_listed, grant_ids_matched, row_hash, run_date, false AS _delete FROM __P__serve_awards
  UNION ALL
  SELECT x.registry, x.registration_number, x.awards, x.grant_ids_listed, x.grant_ids_matched, x.row_hash, x.run_date, true AS _delete FROM __OUT__awards x
  LEFT ANTI JOIN __P__serve_awards s ON x.registry = s.registry AND x.registration_number = s.registration_number
  WHERE NOT __INCREMENTAL__ OR (x.registry, x.registration_number) IN (SELECT registry, registration_number FROM __P__regs)
) s
ON t.registry = s.registry AND t.registration_number = s.registration_number
WHEN MATCHED AND s._delete THEN DELETE
WHEN MATCHED AND NOT s._delete AND t.row_hash <> s.row_hash THEN UPDATE SET awards = s.awards, grant_ids_listed = s.grant_ids_listed, grant_ids_matched = s.grant_ids_matched, row_hash = s.row_hash, run_date = s.run_date
WHEN NOT MATCHED AND NOT s._delete THEN INSERT (registry, registration_number, awards, grant_ids_listed, grant_ids_matched, row_hash, run_date) VALUES (s.registry, s.registration_number, s.awards, s.grant_ids_listed, s.grant_ids_matched, s.row_hash, s.run_date)
;
MERGE INTO __OUT__funders t
USING (
  SELECT registry, registration_number, funders, row_hash, run_date, false AS _delete FROM __P__serve_funders
  UNION ALL
  SELECT x.registry, x.registration_number, x.funders, x.row_hash, x.run_date, true AS _delete FROM __OUT__funders x
  LEFT ANTI JOIN __P__serve_funders s ON x.registry = s.registry AND x.registration_number = s.registration_number
  WHERE NOT __INCREMENTAL__ OR (x.registry, x.registration_number) IN (SELECT registry, registration_number FROM __P__regs)
) s
ON t.registry = s.registry AND t.registration_number = s.registration_number
WHEN MATCHED AND s._delete THEN DELETE
WHEN MATCHED AND NOT s._delete AND t.row_hash <> s.row_hash THEN UPDATE SET funders = s.funders, row_hash = s.row_hash, run_date = s.run_date
WHEN NOT MATCHED AND NOT s._delete THEN INSERT (registry, registration_number, funders, row_hash, run_date) VALUES (s.registry, s.registration_number, s.funders, s.row_hash, s.run_date)
;
MERGE INTO __OUT__matches t
USING (
  SELECT match_key, kind, registration_id, raw_name, context, id, score, method, status, institution_ids, row_hash, matched_at, false AS _delete FROM __P__serve_matches
  UNION ALL
  SELECT x.match_key, x.kind, x.registration_id, x.raw_name, x.context, x.id, x.score, x.method, x.status, x.institution_ids, x.row_hash, x.matched_at, true AS _delete FROM __OUT__matches x
  LEFT ANTI JOIN __P__serve_matches s ON x.match_key = s.match_key
  WHERE NOT __INCREMENTAL__ OR x.registration_id IN (SELECT registration_id FROM __P__regs)
) s
ON t.match_key = s.match_key
WHEN MATCHED AND s._delete THEN DELETE
WHEN MATCHED AND NOT s._delete AND t.row_hash <> s.row_hash THEN UPDATE SET kind = s.kind, registration_id = s.registration_id, raw_name = s.raw_name, context = s.context, id = s.id, score = s.score, method = s.method, status = s.status, institution_ids = s.institution_ids, row_hash = s.row_hash, matched_at = s.matched_at
WHEN NOT MATCHED AND NOT s._delete THEN INSERT (match_key, kind, registration_id, raw_name, context, id, score, method, status, institution_ids, row_hash, matched_at) VALUES (s.match_key, s.kind, s.registration_id, s.raw_name, s.context, s.id, s.score, s.method, s.status, s.institution_ids, s.row_hash, s.matched_at)
;
SELECT (SELECT count_if(institution IS NOT NULL) FROM __OUT__institutions) AS institutions_served,
  (SELECT count_if(author IS NOT NULL) FROM __OUT__authorships) AS authors_served,
  (SELECT count_if(size(institutions) > 0) FROM __OUT__authorships) AS officials_with_institutions,
  (SELECT count_if(size(awards) > 0) FROM __OUT__awards) AS registrations_with_awards,
  (SELECT count_if(size(funders) > 0) FROM __OUT__funders) AS registrations_with_funders,
  (SELECT count_if(id IS NOT NULL) FROM __OUT__matches) AS keys_matched, (SELECT count(*) FROM __OUT__matches) AS keys
;
-- What this run saw of each registration's inputs (inputs.sql scopes the next incremental run by it)
MERGE INTO __P__inputs_seen t
USING (SELECT registry, registration_number, input_hash FROM __P__regs) s
ON t.registry = s.registry AND t.registration_number = s.registration_number
WHEN MATCHED AND t.input_hash <> s.input_hash THEN UPDATE SET input_hash = s.input_hash, run_date = DATE'__RUN__'
WHEN NOT MATCHED THEN INSERT (registry, registration_number, input_hash, run_date)
  VALUES (s.registry, s.registration_number, s.input_hash, DATE'__RUN__')
WHEN NOT MATCHED BY SOURCE AND NOT __INCREMENTAL__ THEN DELETE
;
-- The run log (since_date "auto" reads it): one row per finished run; since_date empty = a full run; types_on sorted
CREATE TABLE IF NOT EXISTS __P__runs (run_date DATE, since_date STRING, registrations BIGINT, finished_at TIMESTAMP, types_on STRING)
;
INSERT INTO __P__runs (run_date, since_date, registrations, finished_at, types_on)
SELECT DATE'__RUN__', CASE WHEN __INCREMENTAL__ THEN '__SINCE__' ELSE '' END, (SELECT count(*) FROM __P__regs), current_timestamp(),
  '__TYPES_ON__'
