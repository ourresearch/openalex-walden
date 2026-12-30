-- Clinical trials matching (oxjob #3260): sponsors, collaborators, sites and officials' affiliations -> institutions.
-- Copied from Nightly Grants' recipient matcher (lib/award_recipient_orgs.py): reuse the affiliation matcher's stored
-- answers (raw_affiliation_strings_institutions_mv, curations included), take a string's answer only when it names
-- exactly one institution (a multi-institution answer is ambiguous for one organisation: the printed name stays),
-- guard on country, and drop reviewed wrong pairs (institution_exclusions.csv, the pin __EXCLUSIONS__).
-- Before any of that, a sponsor or collaborator whose name is on the reviewed list (sponsor_institutions.csv: names a strong
-- model read one by one, where its reading differs from the matcher's answer) takes the institution the list gives, or none.
-- Sites and officials' affiliations never read the list: it was reviewed as sponsor names.
-- Strings the matcher has never answered are queued (__P__matcher_queue) for the matcher's queue_table mode; its
-- answers land in __P__matcher_answers and are read here on the next run, served only while the trial_matcher switch is
-- on (types_on; the bars were measured on stored answers).
--
-- The strings asked, per slot (the matcher reads affiliation strings, so a site is asked with its place):
--   sponsor, collaborator: the name as printed
--   site: "facility, city, country" first, then "facility, city", then the facility alone (only with a city guard)
--   official: the affiliation as printed
-- __P__matcher_answers: the affiliation matcher's answers for trial strings no stored answer covered (queue_table mode)
CREATE TABLE IF NOT EXISTS __P__matcher_answers LIKE openalex.institutions.affiliation_matcher_answers
;
CREATE OR REPLACE TABLE __P__org_forms CLUSTER BY (s) AS
WITH o AS (SELECT * FROM __P__org_slots WHERE coalesce(class, '') <> 'INDIV' AND coalesce(raw_name, '') <> ''
  AND NOT (role = 'site' AND raw_name RLIKE '__CODED_SITE_RE__')),   -- coded sites are never matched: not asked
f AS (
  SELECT registry, registration_number, role, position, 1 AS rank, 'name' AS form, raw_name AS s FROM o WHERE role <> 'site'
  UNION ALL
  SELECT registry, registration_number, role, position, 1, 'facility_city_country', concat_ws(', ', raw_name, city, country)
  FROM o WHERE role = 'site' AND city IS NOT NULL AND country IS NOT NULL
  UNION ALL
  SELECT registry, registration_number, role, position, 2, 'facility_city', concat_ws(', ', raw_name, city)
  FROM o WHERE role = 'site' AND city IS NOT NULL
  UNION ALL
  SELECT registry, registration_number, role, position, 3, 'facility', raw_name FROM o WHERE role = 'site'
  UNION ALL
  SELECT registry, registration_number, 'investigator', position, 1, 'affiliation', affiliation
  FROM __P__official_slots WHERE affiliation IS NOT NULL
)
SELECT * FROM f WHERE length(s) BETWEEN 2 AND 1000
;
-- Each distinct string's answer: the stored final answer, else this job's own matcher answer when the matcher's student
-- decided it, else unanswered. Jev-decided answers (the strings the student was unsure of) judged 69-82% right on every
-- trial matcher bar sample, student-decided ones 96-98% (PREREG_bars.md, trial matcher full queue): a string whose latest
-- answer the student did not decide stays unanswered and is not re-queued. Whether a slot may take a trial_matcher
-- answer depends on its registry and the form it asks (the switch, __TM_ON_SLOT__), so the decisions below gate it per slot.
CREATE OR REPLACE TABLE __P__string_answers CLUSTER BY (s) AS
WITH s AS (SELECT DISTINCT s FROM __P__org_forms),
mv AS (SELECT raw_affiliation_string AS s, institution_ids FROM openalex.institutions.raw_affiliation_strings_institutions_mv
       WHERE raw_affiliation_string IN (SELECT s FROM s)),
own AS (SELECT s, a.institution_ids FROM (
  SELECT raw_affiliation_string AS s, max_by(named_struct('institution_ids', institution_ids, 'decider', decider), run_at) AS a
  FROM __P__matcher_answers GROUP BY 1) WHERE a.decider = 'student')
SELECT s.s, coalesce(mv.institution_ids, own.institution_ids) AS institution_ids,
  CASE WHEN mv.s IS NOT NULL THEN 'stored' WHEN own.s IS NOT NULL THEN 'trial_matcher' END AS answered_by
FROM s LEFT JOIN mv ON mv.s = s.s LEFT JOIN own ON own.s = s.s
;
-- Strings nobody has answered, for the matcher's queue_table mode (sites asked only in their fullest form). A full run
-- rebuilds the queue; an incremental run adds its new strings to it. A string the matcher has answered leaves it.
CREATE TABLE IF NOT EXISTS __P__matcher_queue (raw_affiliation_string STRING)
;
INSERT OVERWRITE __P__matcher_queue
SELECT DISTINCT q.raw_affiliation_string FROM (
  SELECT f.s AS raw_affiliation_string FROM __P__org_forms f JOIN __P__string_answers a ON a.s = f.s
  WHERE a.answered_by IS NULL AND f.rank = 1 AND f.form <> 'facility'
  UNION ALL
  SELECT raw_affiliation_string FROM __P__matcher_queue WHERE __INCREMENTAL__
) q LEFT ANTI JOIN __P__matcher_answers m ON m.raw_affiliation_string = q.raw_affiliation_string
;
-- One decision per slot. Coded or generic site names (an industry sponsor's site code, "Research Site", "Local
-- Institution") are never matched: the printed name stays (SCHEMA § 3.4). A form's answer counts when it names exactly one live institution, in the slot's country
-- (sites; sovereign equivalents allowed); the facility alone counts only when the institution is in the site's city;
-- a site's answer counts only within __SITE_MAX_KM__ km of the site (the registry's coordinates vs the institution's;
-- a site printed without coordinates stands at its city's, inputs.sql; one that has neither counts nothing): a
-- same-named hospital in another city is the commonest wrong site match.
-- A sponsor or collaborator no string answer decides takes the institution of the ROR id the registry prints beside it
-- (ISRCTN) when a second signal agrees: the trial matcher's own answer to the string (off by itself for names), or the
-- printed name, less a closing "(UK)", being one of the institution's. The id alone judged 84.5% (PREREG_bars.md, draw J:
-- predecessors, subsidiaries, "Washington State University" as the National Institutes of Health). It fills, never
-- overrules: a reviewed wrong pair never counts here either, nor does any name on the reviewed list.
-- The slot takes the answer of its most specific counting form. When counting forms name different institutions, a
-- "facility, city, country" answer wins (the form whose bar was measured with this rule, PREREG_bars.md sites v2);
-- otherwise the slot is 'conflict' (held, printed name stays). A reviewed wrong pair (institution_exclusions.csv)
-- never counts, whether listed by the string asked or by the printed name.
CREATE OR REPLACE TABLE __P__org_decisions CLUSTER BY (registration_number) AS
WITH ins AS (SELECT id, ror, transform(concat(array(display_name), coalesce(display_name_alternatives, array())),
    x -> regexp_replace(lower(x), '[^\\p{L}0-9]+', '')) AS names, country_code, lower(trim(geo.city)) AS city, try_cast(geo.latitude AS DOUBLE) AS lat,
  try_cast(geo.longitude AS DOUBLE) AS lon FROM openalex.institutions.institutions_api),
sovereign AS (SELECT * FROM VALUES   -- territories and their states, as Nightly Grants' api_payload.sql guards recipients
  ('PR', 'US'), ('VI', 'US'), ('GU', 'US'), ('AS', 'US'), ('MP', 'US'), ('UM', 'US'), ('PW', 'US'), ('FM', 'US'), ('MH', 'US'),
  ('GF', 'FR'), ('GP', 'FR'), ('MQ', 'FR'), ('RE', 'FR'), ('YT', 'FR'), ('NC', 'FR'), ('PF', 'FR'), ('PM', 'FR'), ('BL', 'FR'),
  ('MF', 'FR'), ('WF', 'FR'), ('TF', 'FR'),
  ('GI', 'GB'), ('BM', 'GB'), ('KY', 'GB'), ('VG', 'GB'), ('TC', 'GB'), ('MS', 'GB'), ('AI', 'GB'), ('FK', 'GB'), ('SH', 'GB'),
  ('PN', 'GB'), ('IO', 'GB'), ('GS', 'GB'), ('JE', 'GB'), ('GG', 'GB'), ('IM', 'GB'),
  ('AW', 'NL'), ('CW', 'NL'), ('SX', 'NL'), ('BQ', 'NL'),
  ('GL', 'DK'), ('FO', 'DK'), ('SJ', 'NO'), ('BV', 'NO'), ('AX', 'FI'),
  ('NF', 'AU'), ('CX', 'AU'), ('CC', 'AU'), ('HM', 'AU'), ('CK', 'NZ'), ('NU', 'NZ'), ('TK', 'NZ'),
  ('HK', 'CN'), ('MO', 'CN')
  AS sovereign(territory, state)),
ex AS (__EXCLUSIONS__),
coded_sites AS (
  SELECT DISTINCT registry, registration_number, position FROM __P__org_slots
  WHERE role = 'site' AND (raw_name IS NULL OR raw_name RLIKE '__CODED_SITE_RE__')),
a AS (   -- a trial matcher answer counts only for the forms its switch names (the slot's own form, not the string's)
  SELECT *, size(coalesce(institution_ids, array())) AS n_ids, CASE WHEN size(institution_ids) = 1 THEN institution_ids[0] END AS iid
  FROM (
    SELECT f.*, CASE WHEN rv.name_key IS NULL THEN x.answered_by ELSE 'reviewed' END AS answered_by,
      CASE WHEN rv.name_key IS NULL THEN x.institution_ids ELSE array_compact(array(rv.institution_id)) END AS institution_ids
    FROM __P__org_forms f LEFT JOIN __P__string_answers x
      ON x.s = f.s AND (x.answered_by IS DISTINCT FROM 'trial_matcher' OR __TM_ON_SLOT__)
    LEFT JOIN __P__reviewed_institutions rv ON f.form = 'name' AND rv.name_key = regexp_replace(lower(f.s), '[^\\p{L}0-9]+', ''))
),
g AS (
  SELECT a.*, sl.country_code AS slot_cc, lower(trim(sl.city)) AS slot_city, i.id IS NOT NULL AS live, i.country_code AS inst_cc, i.city AS inst_city,
    lower(trim(coalesce(sl.raw_name, ''))) AS slot_name,
    least(   -- from the site as printed, or from its reviewed city where the registry puts that city elsewhere; nulls are skipped
      2 * 6371 * asin(sqrt(pow(sin(radians(i.lat - sl.lat) / 2), 2)
        + cos(radians(sl.lat)) * cos(radians(i.lat)) * pow(sin(radians(i.lon - sl.lon) / 2), 2))),
      2 * 6371 * asin(sqrt(pow(sin(radians(i.lat - sl.city_lat) / 2), 2)
        + cos(radians(sl.city_lat)) * cos(radians(i.lat)) * pow(sin(radians(i.lon - sl.city_lon) / 2), 2)))) AS km
  FROM a LEFT JOIN __P__org_slots sl ON a.role <> 'investigator' AND sl.registry = a.registry
    AND sl.registration_number = a.registration_number AND sl.role = a.role AND sl.position = a.position
  LEFT JOIN ins i ON i.id = a.iid
),
c AS (
  SELECT g.*, coalesce(
    g.iid IS NOT NULL AND g.live
    AND (g.slot_cc IS NULL OR g.inst_cc IS NULL OR coalesce(si.state, g.inst_cc) = coalesce(ss.state, g.slot_cc))
    AND (g.form <> 'facility' OR (g.slot_city IS NOT NULL AND g.inst_city = g.slot_city))
    AND (g.role <> 'site' OR g.km <= __SITE_MAX_KM__)   -- no coordinates on either side: not counted (unmeasured)
    AND ex.name IS NULL, false) AS counts
  FROM g LEFT JOIN sovereign si ON si.territory = g.inst_cc LEFT JOIN sovereign ss ON ss.territory = g.slot_cc
  LEFT JOIN ex ON ex.institution_id = g.iid AND ex.name IN (lower(trim(g.s)), g.slot_name)   -- a doubled row changes no decision
),
d AS (
  SELECT registry, registration_number, role, position,
    min_by(iid, CASE WHEN counts THEN rank END) AS best_iid,
    min_by(form, CASE WHEN counts THEN rank END) AS best_form,
    min_by(answered_by, CASE WHEN counts THEN rank END) AS best_by,
    count(DISTINCT CASE WHEN counts THEN iid END) AS n_distinct,
    max(n_ids > 1) AS any_multi, max(answered_by IS NULL) AS any_unanswered, max(n_ids = 1 AND NOT counts) AS any_guarded
  FROM c GROUP BY 1, 2, 3, 4
),
by_ror AS (
  SELECT s.registry, s.registration_number, s.role, s.position, min(i.id) AS id
  FROM __P__org_slots s JOIN ins i ON i.ror = s.ror
  LEFT JOIN __P__string_answers x ON x.s = s.raw_name
  LEFT ANTI JOIN ex ON ex.institution_id = i.id AND ex.name = lower(trim(s.raw_name))
  LEFT ANTI JOIN __P__reviewed_institutions rv ON rv.name_key = regexp_replace(lower(s.raw_name), '[^\\p{L}0-9]+', '')
  WHERE s.role <> 'site' AND coalesce(s.class, '') <> 'INDIV'
    AND (x.institution_ids = array(i.id)
      OR array_contains(i.names, regexp_replace(lower(regexp_replace(s.raw_name, ' *[(][^()]*[)] *$', '')), '[^\\p{L}0-9]+', '')))
  GROUP BY 1, 2, 3, 4
)
SELECT * EXCEPT (best_iid), CASE WHEN status = 'matched' THEN best_iid END AS institution_id FROM (
SELECT s.registry, s.registration_number, s.role, s.position, s.raw_name AS raw_institution_name, s.city, s.country_code, s.class,
  coalesce(d.best_iid, ror.id) AS best_iid,
  CASE WHEN s.role = 'site' AND cs.position IS NOT NULL THEN 'coded_site'
       WHEN coalesce(s.class, '') = 'INDIV' THEN 'person'
       WHEN d.n_distinct = 1 THEN 'matched'
       WHEN d.n_distinct > 1 AND d.best_form = 'facility_city_country' THEN 'matched'
       WHEN d.n_distinct > 1 THEN 'conflict'
       WHEN ror.id IS NOT NULL THEN 'matched'
       WHEN d.any_multi THEN 'ambiguous'
       WHEN d.any_guarded THEN 'guarded'
       WHEN d.any_unanswered THEN 'unanswered'
       ELSE 'no_match' END AS status,
  CASE WHEN d.n_distinct >= 1 THEN concat('matcher:', d.best_form, ':', d.best_by) WHEN ror.id IS NOT NULL THEN 'registry:ror' END AS method
FROM (SELECT * FROM __P__org_slots WHERE coalesce(raw_name, '') <> '') s
LEFT JOIN d USING (registry, registration_number, role, position)
LEFT JOIN by_ror ror USING (registry, registration_number, role, position)
LEFT JOIN coded_sites cs ON cs.registry = s.registry AND cs.registration_number = s.registration_number
  AND cs.position = s.position AND s.role = 'site'
)
;
-- Officials' affiliations (an affiliation string may name several institutions, as on works: every live one is kept,
-- except a reviewed wrong pair)
CREATE OR REPLACE TABLE __P__affiliation_decisions CLUSTER BY (registration_number) AS
WITH ex AS (__EXCLUSIONS__),
live AS (
  SELECT e.s, array_sort(collect_set(i.id)) AS ids
  FROM (SELECT x.s, iid FROM __P__string_answers x LATERAL VIEW explode(x.institution_ids) t AS iid
        WHERE x.s IN (SELECT affiliation FROM __P__official_slots)) e
  JOIN openalex.institutions.institutions_api i ON i.id = e.iid
  LEFT ANTI JOIN ex ON ex.name = lower(trim(e.s)) AND ex.institution_id = e.iid
  GROUP BY 1
)
SELECT o.registry, o.registration_number, o.position, o.affiliation, coalesce(live.ids, array()) AS institution_ids,
  CASE WHEN o.affiliation IS NULL THEN 'none_printed' WHEN x.answered_by IS NULL THEN 'unanswered'
       WHEN size(coalesce(live.ids, array())) = 0 THEN 'no_match' ELSE 'matched' END AS status
FROM __P__official_slots o
LEFT JOIN __P__string_answers x ON x.s = o.affiliation   -- a trial matcher answer counts only where its switch names affiliations
  AND (x.answered_by IS DISTINCT FROM 'trial_matcher' OR __TM_ON_AFFILIATION__)
LEFT JOIN live ON live.s = x.s
;
SELECT role, status, count(*) AS n FROM __P__org_decisions GROUP BY 1, 2 ORDER BY 1, 3 DESC
