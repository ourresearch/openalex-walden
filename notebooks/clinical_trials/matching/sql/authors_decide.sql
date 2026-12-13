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
--      picks a splinter of the same person, since big profiles' canonical names can be corrupt (#3318).
-- One author named by 1-2 for two officials of a trial whose names contradict each other ("John A Smith", "John B
-- Smith"): both held. A trial often prints one person twice, as official and as responsible party ("Hamit Tunç", "Hamit
-- Tunc, PhD"; "Liu Zhishun", "Zhishun Liu"; "Dr. J. House", "James House"): names agree when every word of one is in the
-- other (accents folded, an initial stands for its word), or their letters are the same ("ElMelhat", "El Melhat").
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
),
named AS (   -- a name printed twice on a trial with one affiliation is one person (ISRCTN lists each contact by role, the
             -- ORCID on one of them): every copy has every copy's routes, so they get one answer
  SELECT DISTINCT b.registry, b.registration_number, b.position, n.author_id, n.method, n.evidence
  FROM (SELECT registry, registration_number, position, author_id, method, evidence FROM __P__routes
        UNION ALL SELECT registry, registration_number, position, author_id, method, evidence FROM wk) n
  JOIN __P__people a USING (registry, registration_number, position)
  JOIN __P__people b ON b.registry = a.registry AND b.registration_number = a.registration_number
    AND b.raw_author_name = a.raw_author_name AND b.affiliation <=> a.affiliation
),
r AS (
  SELECT registry, registration_number, position,
    collect_list(named_struct('method', method, 'author_id', author_id, 'evidence', evidence)) AS named,
    max(CASE WHEN method = 'works_orcid' THEN author_id END) AS orcid_author,
    collect_set(CASE WHEN method IN ('linked_paper', 'name_institution') THEN author_id END) AS old_authors,
    max(CASE WHEN startswith(method, 'works_name_') THEN author_id END) AS name_author
  FROM named
  WHERE method IN (__AUTHOR_METHODS__)
  GROUP BY 1, 2, 3
),
pick AS (
  SELECT r.*, coalesce(orcid_author, CASE WHEN size(old_authors) = 1 THEN old_authors[0] END) AS strong,
    orcid_author IS NULL AND size(old_authors) > 1 AS conflict,
    CASE WHEN NOT (orcid_author IS NULL AND size(old_authors) > 1) THEN coalesce(strong, name_author) END AS pick
  FROM r
),
b AS (
  SELECT p.registry, p.registration_number, p.position, p.raw_author_name, p.not_a_person, p.given_key, p.fam_keys,
    openalex.awards.award_investigator_name_tokens(p.printed_name) AS words, pick.conflict, pick.strong IS NOT NULL AS is_strong, pick.pick AS bound,
    -- the routes that name the pick (a slot with no pick keeps every route it had). The works matcher's name routes count
    -- only where they filled the slot: naming them beside 1-2 would re-stamp ~97K served rows whose link stays the same
    -- (their agreement is in evidence)
    array_sort(array_distinct(transform(filter(pick.named, z -> (pick.pick IS NULL OR z.author_id = pick.pick)
      AND (NOT startswith(z.method, 'works_name_') OR (pick.strong IS NULL AND NOT pick.conflict))), z -> z.method))) AS methods,
    to_json(pick.named) AS evidence
  FROM __P__people p LEFT JOIN pick USING (registry, registration_number, position)
),
x AS (
  SELECT b.*, collect_set(CASE WHEN bound IS NOT NULL
      THEN named_struct('author_id', bound, 'words', words, 'is_strong', is_strong) END)
    OVER (PARTITION BY registry, registration_number) AS binds
  FROM b
),
s AS (
  SELECT x.*,
    CASE WHEN not_a_person THEN 'not_a_person'
         WHEN size(fam_keys) = 0 OR given_key IS NULL THEN 'no_name_key'
         WHEN conflict THEN 'route_conflict'
         WHEN bound IS NULL THEN 'no_match'
         -- the author is also bound to an official whose name contradicts this one; a fill never counts against 1-2
         WHEN exists(binds, z -> z.author_id = bound AND (z.is_strong OR NOT is_strong)
             AND array_join(z.words, '') <> array_join(words, '')
             AND NOT forall(z.words, i -> exists(words, j -> i = j OR (length(i) = 1 AND startswith(j, i)) OR (length(j) = 1 AND startswith(i, j))))
             AND NOT forall(words, i -> exists(z.words, j -> i = j OR (length(i) = 1 AND startswith(j, i)) OR (length(j) = 1 AND startswith(i, j)))))
           THEN 'guard_shared_author'
         ELSE 'matched' END AS status
  FROM x
)
SELECT registry, registration_number, position, raw_author_name, CASE WHEN status = 'matched' THEN bound END AS author_id,
  methods, evidence, status
FROM s
;
SELECT status, array_join(methods, '+') AS methods, count(*) AS n FROM __P__official_decisions GROUP BY 1, 2 ORDER BY 3 DESC
