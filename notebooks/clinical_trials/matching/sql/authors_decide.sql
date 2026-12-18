-- Clinical trials matching (oxjob #3260): one decision per official slot, with a named status. Runs after authors.sql
-- (routes linked_paper and name_institution), authors_works.sql and works_cascade.sql (the works author matcher on the
-- trial's seats: works_orcid when it bound by the printed ORCID; by name, works_name_institution when the profile it
-- picked shares an institution with the seat (its own has_inst signal, recomputed here because a name unique in its
-- block binds before the tiers that ask for it), else works_name_no_institution).
-- Only the routes the switch names count (__AUTHOR_METHODS__: types_on authorships:<methods>, every route without a list).
-- Order, as the works matcher orders its own evidence (ORCID first):
--   1. works_orcid        the registry's ORCID names a profile
--   2. linked_paper, name_institution  as before: one author between them binds; two different authors = route_conflict
--   3. works_name_*       (_trial_institution: the official has no printed affiliation, the institution shared is the
--      trial's sponsor's or site's) the works matcher's name cascade, only where 1 and 2 named nobody: it fills, never overrides,
--      and a fill never takes a decision of 1-2 away: one that names an author already bound on the trial to a person
--      whose name contradicts it is held itself. Without a shared institution it judged 83% on trials (PREREG_bars.md): a trial
--      has no coauthors, and its papers' journals and topics are shared by namesakes. Where it disagrees with 2 it mostly
--      picks a splinter of the same person.
--      works_name_main_profile  the cascade binds nobody, but one profile fits: same first and last name, a middle name that does not
--      contradict the seat's (none or an initial agrees), a shared institution. The only such profile, or the one with at
--      least 5 times the works of the next (Stefano Zaffagnini, 1,258 works, beside his own 8-work splinter); never when
--      two of them carry different middle names. Judged 96.4-98.0%; at 2 to 5 times 79.9%, below 60.9% (PREREG_bars.md).
--   4. works_contact      the trial lists the official among its contacts, and the contact details it prints for them sit on
--      works' bylines whose profiles include exactly one with a name that agrees with the official's (same-person rule
--      2, as linked_paper). Only where 1-3 named nobody: it fills, never overrides. An official read as an organisation
--      (printed as the sponsor, or a word like Director or Hospital in the name) that it binds is a person after all.
--      Off unless the switch names it (__CONTACT_ON__): then no contact detail is read.
-- One author named for two officials of a trial whose names contradict each other ("John A Smith", "John B Smith"):
-- the one decided by the weaker route is held (1-2, then 3, then 4), both when their routes are of one rank. A trial often prints one person twice, as official and as responsible party ("Hamit Tunç", "Hamit
-- Tunc, PhD"; "Liu Zhishun", "Zhishun Liu"; "Dr. J. House", "James House"): names agree when every word of one is in the
-- other (accents folded, an initial stands for its word), or their letters are the same ("ElMelhat", "El Melhat").
CREATE OR REPLACE TABLE __P__works_main CLUSTER BY (work_id) AS
WITH seat AS (   -- a name with no middle has '' there, not null
  SELECT p.work_id, p.author_sequence, n.parsed_name.first AS first, nullif(n.parsed_name.middle, '') AS middle, n.parsed_name.last AS last, p.institution_ids,
    xxhash64(n.parsed_name.first, n.parsed_name.middle, n.parsed_name.last, p.institution_ids) AS k
  FROM __P__works_pending p JOIN openalex.authors.author_names n ON n.raw_author_name = trim(p.raw_author_name)
  WHERE p.existing_author_id IS NULL AND size(p.institution_ids) > 0 AND length(n.parsed_name.first) > 1 AND n.parsed_name.last <> ''
),
fits AS (   -- no middle agrees with every one, an initial with every name it starts
  SELECT s.k, a.author_id, a.works_count, nullif(a.middle, '') AS middle
  FROM (SELECT DISTINCT k, first, middle, last, institution_ids FROM seat) s
  JOIN openalex.authors.authors_for_matching a ON a.block_key = concat(left(s.first, 1), ' ', s.last) AND a.first = s.first AND a.last = s.last
    AND arrays_overlap(a.institution_ids, s.institution_ids)
    AND (s.middle IS NULL OR nullif(a.middle, '') IS NULL OR s.middle = a.middle
      OR (least(length(s.middle), length(a.middle)) = 1 AND left(s.middle, 1) = left(a.middle, 1)))
),
main AS (
  SELECT k, max_by(author_id, struct(works_count, -author_id)) AS author_id, count(*) AS n_profiles,
    max(works_count) AS works, coalesce(get(sort_array(collect_list(works_count), false), 1), 0) AS next_works
  FROM fits GROUP BY k
  HAVING works > 0 AND works >= 5 * next_works
    AND count(DISTINCT left(middle, 1)) < 2 AND count(DISTINCT CASE WHEN length(middle) > 1 THEN middle END) < 2
)
SELECT s.work_id, s.author_sequence, m.author_id, m.n_profiles, m.works, m.next_works FROM seat s JOIN main m ON m.k = s.k
;
-- Route works_contact. Contact details are internal (openalex_restricted, never served): this table keeps the seat, the
-- profile and a count, never an address. The do-not-collect list (seat_emails_suppress) applies. A contact is the
-- official when the printed names are the same, or the same words in another order or case.
CREATE OR REPLACE TABLE __P__contact_route CLUSTER BY (registration_number) AS
WITH p AS (
  SELECT registry, registration_number, position, fam_keys, given_key, lower(trim(raw_author_name)) AS nm,
    array_join(array_sort(openalex.awards.award_investigator_name_tokens(raw_author_name)), ' ') AS wk
  FROM __P__people WHERE size(fam_keys) > 0 AND given_key IS NOT NULL AND __CONTACT_ON__
),
ce AS (
  SELECT DISTINCT c.registry, c.registration_number, lower(trim(c.person_name)) AS nm,
    array_join(array_sort(openalex.awards.award_investigator_name_tokens(c.person_name)), ' ') AS wk, c.email
  FROM openalex_restricted.author_emails.clinical_trial_contact_emails c
  JOIN (SELECT DISTINCT registry, registration_number FROM p) t USING (registry, registration_number)
  LEFT ANTI JOIN openalex_restricted.author_emails.seat_emails_suppress s ON s.email_sha256 = sha2(lower(trim(c.email)), 256)
  WHERE c.email LIKE '%@%' AND c.person_name IS NOT NULL
),
pe AS (
  SELECT DISTINCT p.registry, p.registration_number, p.position, k, p.given_key, ce.email
  FROM p JOIN ce ON ce.registry = p.registry AND ce.registration_number = p.registration_number
    AND (ce.nm = p.nm OR (ce.wk = p.wk AND p.wk <> ''))
  LATERAL VIEW explode(p.fam_keys) t AS k
),
ea AS (   -- each address's profiles on works' bylines
  SELECT DISTINCT se.email, wa.author_id
  FROM openalex_restricted.author_emails.seat_emails se
  JOIN openalex.works.work_authors wa ON wa.work_id = se.work_id AND wa.author_sequence = se.author_sequence
  WHERE wa.author_id IS NOT NULL AND se.email IN (SELECT email FROM pe)
),
named AS (
  SELECT DISTINCT pe.registry, pe.registration_number, pe.position, ea.author_id
  FROM pe JOIN ea ON ea.email = pe.email
  JOIN openalex.awards.award_investigator_profile_names pn ON pn.author_id = ea.author_id AND pn.last_key = pe.k
  WHERE openalex.awards.award_investigator_names_agree(array(pe.k), pe.given_key, array(pn.last_key), pn.first_key)
)
SELECT registry, registration_number, position, min(author_id) AS author_id, 'works_contact' AS method, '{}' AS evidence
FROM named GROUP BY 1, 2, 3 HAVING count(DISTINCT author_id) = 1
;
CREATE OR REPLACE TABLE __P__official_decisions CLUSTER BY (registration_number) AS
WITH wk AS (
  SELECT s.registry, s.registration_number, s.position, p.existing_author_id AS author_id,
    CASE WHEN p.match_method = 'orcid' THEN 'works_orcid'
         WHEN arrays_overlap(p.institution_ids, m.institution_ids)
           THEN CASE WHEN s.affiliation IS NULL THEN 'works_name_trial_institution' ELSE 'works_name_institution' END
         ELSE 'works_name_no_institution' END AS method,
    to_json(named_struct('tier', coalesce(p.name_match_tier, p.match_method), 'outcome', p.match_outcome)) AS evidence
  FROM __P__works_pending p
  JOIN __P__people_keyed s ON xxhash64(s.registry, s.registration_number) = p.work_id AND s.position = p.author_sequence
  LEFT JOIN openalex.authors.authors_for_matching m ON m.author_id = p.existing_author_id
  WHERE p.existing_author_id IS NOT NULL
  UNION ALL
  SELECT s.registry, s.registration_number, s.position, t.author_id, 'works_name_main_profile',
    to_json(named_struct('profiles', t.n_profiles, 'works', t.works, 'next_works', t.next_works))
  FROM __P__works_main t JOIN __P__people_keyed s ON xxhash64(s.registry, s.registration_number) = t.work_id AND s.position = t.author_sequence
),
named AS (   -- a name printed twice on a trial with one affiliation is one person (ISRCTN lists each contact by role, the
             -- ORCID on one of them): every copy has every copy's routes, so they get one answer
  SELECT DISTINCT b.registry, b.registration_number, b.position, n.author_id, n.method, n.evidence
  FROM (SELECT registry, registration_number, position, author_id, method, evidence FROM __P__routes
        UNION ALL SELECT registry, registration_number, position, author_id, method, evidence FROM wk
        UNION ALL SELECT registry, registration_number, position, author_id, method, evidence FROM __P__contact_route) n
  JOIN __P__people a USING (registry, registration_number, position)
  JOIN __P__people b ON b.registry = a.registry AND b.registration_number = a.registration_number
    AND b.raw_author_name = a.raw_author_name AND b.affiliation <=> a.affiliation
),
r AS (
  SELECT registry, registration_number, position,
    collect_list(named_struct('method', method, 'author_id', author_id, 'evidence', evidence)) AS named,
    max(CASE WHEN method = 'works_orcid' THEN author_id END) AS orcid_author,
    collect_set(CASE WHEN method IN ('linked_paper', 'name_institution') THEN author_id END) AS old_authors,
    max(CASE WHEN startswith(method, 'works_name_') THEN author_id END) AS name_author,
    max(CASE WHEN method = 'works_contact' THEN author_id END) AS contact_author
  FROM named
  WHERE method IN (__AUTHOR_METHODS__)
  GROUP BY 1, 2, 3
),
pick AS (
  SELECT r.*, coalesce(orcid_author, CASE WHEN size(old_authors) = 1 THEN old_authors[0] END) AS strong,
    orcid_author IS NULL AND size(old_authors) > 1 AS conflict,
    CASE WHEN NOT (orcid_author IS NULL AND size(old_authors) > 1) THEN coalesce(strong, name_author, contact_author) END AS pick
  FROM r
),
b AS (
  SELECT p.registry, p.registration_number, p.position, p.raw_author_name, p.not_a_person, p.given_key, p.fam_keys,
    openalex.awards.award_investigator_name_tokens(p.printed_name) AS words, pick.conflict, pick.pick AS bound,
    CASE WHEN pick.strong IS NOT NULL THEN 2 WHEN pick.name_author IS NOT NULL THEN 1 ELSE 0 END AS route_rank,   -- of the pick
    -- the routes that name the pick (a slot with no pick keeps every route it had). The works matcher's name routes count
    -- only where they filled the slot: naming them beside 1-2 would re-stamp ~97K served rows whose link stays the same
    -- (their agreement is in evidence)
    array_sort(array_distinct(transform(filter(pick.named, z -> (pick.pick IS NULL OR z.author_id = pick.pick)
      AND (NOT startswith(z.method, 'works_name_') OR (pick.strong IS NULL AND NOT pick.conflict))
      AND (z.method <> 'works_contact' OR (pick.strong IS NULL AND NOT pick.conflict AND pick.name_author IS NULL))), z -> z.method))) AS methods,
    coalesce(pick.contact_author IS NOT NULL AND pick.pick IS NOT NULL, false) AS by_contact,
    to_json(pick.named) AS evidence
  FROM __P__people p LEFT JOIN pick USING (registry, registration_number, position)
),
x AS (
  SELECT b.*, collect_set(CASE WHEN bound IS NOT NULL
      THEN named_struct('author_id', bound, 'words', words, 'route_rank', route_rank) END)
    OVER (PARTITION BY registry, registration_number) AS binds
  FROM b
),
s AS (
  SELECT x.*,
    CASE WHEN not_a_person AND NOT by_contact THEN 'not_a_person'
         WHEN size(fam_keys) = 0 OR given_key IS NULL THEN 'no_name_key'
         WHEN conflict THEN 'route_conflict'
         WHEN bound IS NULL THEN 'no_match'
         -- the author is also bound to an official whose name contradicts this one by a route of the same rank or higher
         WHEN exists(binds, z -> z.author_id = bound AND z.route_rank >= route_rank
             AND array_join(z.words, '') <> array_join(words, '')
             AND NOT forall(z.words, i -> exists(words, j -> i = j OR (length(i) = 1 AND startswith(j, i)) OR (length(j) = 1 AND startswith(i, j))))
             AND NOT forall(words, i -> exists(z.words, j -> i = j OR (length(i) = 1 AND startswith(j, i)) OR (length(j) = 1 AND startswith(i, j)))))
           THEN 'guard_shared_author'
         ELSE 'matched' END AS status
  FROM x
)
SELECT registry, registration_number, position, raw_author_name, CASE WHEN status = 'matched' THEN bound END AS author_id,
  CASE WHEN status = 'matched' THEN methods ELSE filter(methods, m -> m <> 'works_contact') END AS methods, evidence, status
FROM s
;
SELECT status, array_join(methods, '+') AS methods, count(*) AS n FROM __P__official_decisions GROUP BY 1, 2 ORDER BY 3 DESC
