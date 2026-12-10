-- Clinical trials matching (oxjob #3260): tripwires, then one MERGE per served table (the only writes to them).
-- The run's scope is __P__regs: a full run, every registration in silver; an incremental run, those updated since
-- since_date. Rows of a registration in scope that this run no longer serves are deleted (a delete marker in the
-- source); in a full run so are rows of registrations gone from silver. An unchanged row (same row_hash) is not rewritten.
--   shrink  (full runs) the matched objects served would fall under 90% of what is served now: an input went missing
--   churn   (full runs) more than max_change of the served rows would be added, removed or changed
-- max_change 1.0 (a first run or an intended change: switches flipped) turns both off.

SELECT CASE WHEN NOT __INCREMENTAL__ AND n_now > 0 AND ((__MAXCHG__ < 1 AND m_new < 0.9 * m_now) OR n_changed > __MAXCHG__ * n_now)
  THEN raise_error(concat('trials matching tripwire (institutions): ', to_json(named_struct('matched_new', m_new, 'matched_now', m_now,
    'rows_now', n_now, 'changed', n_changed)))) END AS tripped, m_new, m_now, n_now, n_changed
FROM (SELECT (SELECT count_if(institution IS NOT NULL) FROM __P__serve_institutions) AS m_new, (SELECT count_if(institution IS NOT NULL) FROM __OUT__institutions) AS m_now,
  (SELECT count(*) FROM __OUT__institutions) AS n_now,
  (SELECT count(*) FROM __P__serve_institutions s FULL OUTER JOIN __OUT__institutions t ON t.registry = s.registry AND t.registration_number = s.registration_number AND t.role = s.role AND t.position = s.position
   WHERE s.row_hash IS NULL OR t.row_hash IS NULL OR s.row_hash <> t.row_hash) AS n_changed)
;
MERGE INTO __OUT__institutions t
USING (
  SELECT *, false AS _delete FROM __P__serve_institutions
  UNION ALL
  SELECT x.*, true AS _delete FROM __OUT__institutions x
  LEFT ANTI JOIN __P__serve_institutions s ON x.registry = s.registry AND x.registration_number = s.registration_number AND x.role = s.role AND x.position = s.position
  WHERE NOT __INCREMENTAL__ OR EXISTS (SELECT 1 FROM __P__regs r WHERE r.registry = x.registry AND r.registration_number = x.registration_number)
) s
ON t.registry = s.registry AND t.registration_number = s.registration_number AND t.role = s.role AND t.position = s.position
WHEN MATCHED AND s._delete THEN DELETE
WHEN MATCHED AND NOT s._delete AND t.row_hash <> s.row_hash THEN UPDATE SET raw_institution_name = s.raw_institution_name, city = s.city, country_code = s.country_code, institution = s.institution, status = s.status, method = s.method, row_hash = s.row_hash, run_date = s.run_date, match_key = s.match_key
WHEN NOT MATCHED AND NOT s._delete THEN INSERT (registry, registration_number, role, position, raw_institution_name, city, country_code, institution, status, method, row_hash, run_date, match_key) VALUES (s.registry, s.registration_number, s.role, s.position, s.raw_institution_name, s.city, s.country_code, s.institution, s.status, s.method, s.row_hash, s.run_date, s.match_key)
;
SELECT CASE WHEN NOT __INCREMENTAL__ AND n_now > 0 AND ((__MAXCHG__ < 1 AND m_new < 0.9 * m_now) OR n_changed > __MAXCHG__ * n_now)
  THEN raise_error(concat('trials matching tripwire (authorships): ', to_json(named_struct('matched_new', m_new, 'matched_now', m_now,
    'rows_now', n_now, 'changed', n_changed)))) END AS tripped, m_new, m_now, n_now, n_changed
FROM (SELECT (SELECT count_if(author IS NOT NULL) FROM __P__serve_authorships) AS m_new, (SELECT count_if(author IS NOT NULL) FROM __OUT__authorships) AS m_now,
  (SELECT count(*) FROM __OUT__authorships) AS n_now,
  (SELECT count(*) FROM __P__serve_authorships s FULL OUTER JOIN __OUT__authorships t ON t.registry = s.registry AND t.registration_number = s.registration_number AND t.position = s.position
   WHERE s.row_hash IS NULL OR t.row_hash IS NULL OR s.row_hash <> t.row_hash) AS n_changed)
;
MERGE INTO __OUT__authorships t
USING (
  SELECT *, false AS _delete FROM __P__serve_authorships
  UNION ALL
  SELECT x.*, true AS _delete FROM __OUT__authorships x
  LEFT ANTI JOIN __P__serve_authorships s ON x.registry = s.registry AND x.registration_number = s.registration_number AND x.position = s.position
  WHERE NOT __INCREMENTAL__ OR EXISTS (SELECT 1 FROM __P__regs r WHERE r.registry = x.registry AND r.registration_number = x.registration_number)
) s
ON t.registry = s.registry AND t.registration_number = s.registration_number AND t.position = s.position
WHEN MATCHED AND s._delete THEN DELETE
WHEN MATCHED AND NOT s._delete AND t.row_hash <> s.row_hash THEN UPDATE SET raw_author_name = s.raw_author_name, author = s.author, institutions = s.institutions, countries = s.countries, affiliations = s.affiliations, status = s.status, affiliation_status = s.affiliation_status, method = s.method, row_hash = s.row_hash, run_date = s.run_date, match_key = s.match_key
WHEN NOT MATCHED AND NOT s._delete THEN INSERT (registry, registration_number, position, raw_author_name, author, institutions, countries, affiliations, status, affiliation_status, method, row_hash, run_date, match_key) VALUES (s.registry, s.registration_number, s.position, s.raw_author_name, s.author, s.institutions, s.countries, s.affiliations, s.status, s.affiliation_status, s.method, s.row_hash, s.run_date, s.match_key)
;
SELECT CASE WHEN NOT __INCREMENTAL__ AND n_now > 0 AND ((__MAXCHG__ < 1 AND m_new < 0.9 * m_now) OR n_changed > __MAXCHG__ * n_now)
  THEN raise_error(concat('trials matching tripwire (awards): ', to_json(named_struct('matched_new', m_new, 'matched_now', m_now,
    'rows_now', n_now, 'changed', n_changed)))) END AS tripped, m_new, m_now, n_now, n_changed
FROM (SELECT (SELECT count_if(size(awards) > 0) FROM __P__serve_awards) AS m_new, (SELECT count_if(size(awards) > 0) FROM __OUT__awards) AS m_now,
  (SELECT count(*) FROM __OUT__awards) AS n_now,
  (SELECT count(*) FROM __P__serve_awards s FULL OUTER JOIN __OUT__awards t ON t.registry = s.registry AND t.registration_number = s.registration_number
   WHERE s.row_hash IS NULL OR t.row_hash IS NULL OR s.row_hash <> t.row_hash) AS n_changed)
;
MERGE INTO __OUT__awards t
USING (
  SELECT *, false AS _delete FROM __P__serve_awards
  UNION ALL
  SELECT x.*, true AS _delete FROM __OUT__awards x
  LEFT ANTI JOIN __P__serve_awards s ON x.registry = s.registry AND x.registration_number = s.registration_number
  WHERE NOT __INCREMENTAL__ OR EXISTS (SELECT 1 FROM __P__regs r WHERE r.registry = x.registry AND r.registration_number = x.registration_number)
) s
ON t.registry = s.registry AND t.registration_number = s.registration_number
WHEN MATCHED AND s._delete THEN DELETE
WHEN MATCHED AND NOT s._delete AND t.row_hash <> s.row_hash THEN UPDATE SET awards = s.awards, grant_ids_listed = s.grant_ids_listed, grant_ids_matched = s.grant_ids_matched, row_hash = s.row_hash, run_date = s.run_date
WHEN NOT MATCHED AND NOT s._delete THEN INSERT (registry, registration_number, awards, grant_ids_listed, grant_ids_matched, row_hash, run_date) VALUES (s.registry, s.registration_number, s.awards, s.grant_ids_listed, s.grant_ids_matched, s.row_hash, s.run_date)
;
SELECT CASE WHEN NOT __INCREMENTAL__ AND n_now > 0 AND ((__MAXCHG__ < 1 AND m_new < 0.9 * m_now) OR n_changed > __MAXCHG__ * n_now)
  THEN raise_error(concat('trials matching tripwire (funders): ', to_json(named_struct('matched_new', m_new, 'matched_now', m_now,
    'rows_now', n_now, 'changed', n_changed)))) END AS tripped, m_new, m_now, n_now, n_changed
FROM (SELECT (SELECT count_if(size(funders) > 0) FROM __P__serve_funders) AS m_new, (SELECT count_if(size(funders) > 0) FROM __OUT__funders) AS m_now,
  (SELECT count(*) FROM __OUT__funders) AS n_now,
  (SELECT count(*) FROM __P__serve_funders s FULL OUTER JOIN __OUT__funders t ON t.registry = s.registry AND t.registration_number = s.registration_number
   WHERE s.row_hash IS NULL OR t.row_hash IS NULL OR s.row_hash <> t.row_hash) AS n_changed)
;
MERGE INTO __OUT__funders t
USING (
  SELECT *, false AS _delete FROM __P__serve_funders
  UNION ALL
  SELECT x.*, true AS _delete FROM __OUT__funders x
  LEFT ANTI JOIN __P__serve_funders s ON x.registry = s.registry AND x.registration_number = s.registration_number
  WHERE NOT __INCREMENTAL__ OR EXISTS (SELECT 1 FROM __P__regs r WHERE r.registry = x.registry AND r.registration_number = x.registration_number)
) s
ON t.registry = s.registry AND t.registration_number = s.registration_number
WHEN MATCHED AND s._delete THEN DELETE
WHEN MATCHED AND NOT s._delete AND t.row_hash <> s.row_hash THEN UPDATE SET funders = s.funders, row_hash = s.row_hash, run_date = s.run_date
WHEN NOT MATCHED AND NOT s._delete THEN INSERT (registry, registration_number, funders, row_hash, run_date) VALUES (s.registry, s.registration_number, s.funders, s.row_hash, s.run_date)
;
SELECT CASE WHEN NOT __INCREMENTAL__ AND n_now > 0 AND ((__MAXCHG__ < 1 AND m_new < 0.9 * m_now) OR n_changed > __MAXCHG__ * n_now)
  THEN raise_error(concat('trials matching tripwire (matches): ', to_json(named_struct('matched_new', m_new, 'matched_now', m_now,
    'rows_now', n_now, 'changed', n_changed)))) END AS tripped, m_new, m_now, n_now, n_changed
FROM (SELECT (SELECT count_if(id IS NOT NULL) FROM __P__serve_matches) AS m_new, (SELECT count_if(id IS NOT NULL) FROM __OUT__matches) AS m_now,
  (SELECT count(*) FROM __OUT__matches) AS n_now,
  (SELECT count(*) FROM __P__serve_matches s FULL OUTER JOIN __OUT__matches t ON t.match_key = s.match_key
   WHERE s.row_hash IS NULL OR t.row_hash IS NULL OR s.row_hash <> t.row_hash) AS n_changed)
;
MERGE INTO __OUT__matches t
USING (
  SELECT *, false AS _delete FROM __P__serve_matches
  UNION ALL
  SELECT x.*, true AS _delete FROM __OUT__matches x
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
-- The run log (since_date "auto" reads it): one row per finished run; since_date empty = a full run
CREATE TABLE IF NOT EXISTS __P__runs (run_date DATE, since_date STRING, registrations BIGINT, finished_at TIMESTAMP)
;
INSERT INTO __P__runs SELECT DATE'__RUN__', CASE WHEN __INCREMENTAL__ THEN '__SINCE__' ELSE '' END, (SELECT count(*) FROM __P__regs), current_timestamp()
