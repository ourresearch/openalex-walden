-- Clinical trials matching (oxjob #3260): the inputs of the works author matcher (works_cascade.sql, generated from
-- End 2 End's MatchAuthors), so an investigator is matched to an author as a byline seat is: the same algorithm as works'
-- authorships, changed only where a trial differs. A trial is one "work": its seats
-- are its officials with a name key (authors.sql's people_keyed, whom its own routes read too), keyed by a synthetic work
-- id, xxhash64(registry, registration_number), that no works table is ever joined on (gen_works_cascade.py checks the
-- matcher reads only profile-side tables).
--   name         the first spelling End 2 End's name parser has parsed (openalex.authors.author_names): the name authors.sql
--                cleaned (given + family, middle initials kept), as bylines spell it (initials with dots, capitals only at
--                the start of a word), else as printed. A name with no parse has no block key, so the matcher finds no
--                candidate for it. Trial names are never added to author_names: works' rebind counts tokens over all of it.
--   institutions the official's affiliation as matched (affiliation_decisions), with every ancestor, as works' seats. A
--                registry that prints no affiliation (ISRCTN) says where the trial is run: its lead sponsor's institution
--                and, when it prints three sites at most, theirs. Weaker evidence, so without their ancestors: half of
--                the UK's investigators would share the NHS. Never served as the person's affiliation
--   orcid        the registry's ORCID (ISRCTN), as silver normalises it
--   topics       the topics of the trial's own papers (inputs.sql's papers); a trial with none has no topic signal, as a work with no topic
--   sources      the journals of those papers: a trial has no journal of its own
CREATE OR REPLACE TABLE __P__works_batch CLUSTER BY (work_id) AS
WITH places AS (
  SELECT registry, registration_number, collect_set(CASE WHEN role = 'lead-sponsor' THEN institution_id END) AS sponsor,
    collect_set(CASE WHEN role = 'site' THEN institution_id END) AS sites, count_if(role = 'site') AS n_sites
  FROM __P__org_decisions GROUP BY 1, 2
),
s AS (
  SELECT p.registry, p.registration_number, p.position, p.affiliation IS NOT NULL AS own_insts,
    CASE WHEN p.affiliation IS NOT NULL THEN p.insts
         ELSE array_union(coalesce(t.sponsor, array()), CASE WHEN t.n_sites <= 3 THEN t.sites ELSE array() END) END AS insts, trim(p.raw_author_name) AS printed,
    trim(concat_ws(' ', p.given_name, p.family_name)) AS cleaned, o.raw_orcid
  FROM __P__people_keyed p JOIN __P__official_slots o USING (registry, registration_number, position)
  LEFT JOIN places t USING (registry, registration_number)
),
variants AS (   -- bylines print "Wolfram H. Jager" and "Jonathan Favre" where a registry has "Wolfram H Jager" and "Jonathan FAVRE"
  SELECT s.registry, s.registration_number, s.position, v.pri, v.name
  FROM s LATERAL VIEW posexplode(array(cleaned, regexp_replace(initcap(cleaned), '(?<=^|[ -])(\\p{Lu})(?=[ ]|$)', concat(chr(36), '1.')), regexp_replace(cleaned, '(?<=^|[ -])(\\p{Lu})(?=[ ]|$)', concat(chr(36), '1.')),
    initcap(cleaned), printed)) v AS pri, name
),
parsed AS (
  SELECT v.registry, v.registration_number, v.position, min_by(v.name, v.pri) AS name
  FROM variants v JOIN openalex.authors.author_names a ON a.raw_author_name = v.name
  GROUP BY 1, 2, 3
),
insts AS (   -- the affiliation's institutions and their ancestors (MatchAuthors' batch expands lineage the same way)
  SELECT x.registry, x.registration_number, x.position,
    array_distinct(flatten(collect_list(concat(array(x.i), coalesce(anc.lineage_ids, array()))))) AS ids
  FROM (SELECT registry, registration_number, position, own_insts, i FROM s LATERAL VIEW explode(insts) t AS i) x
  LEFT JOIN openalex.institutions.institution_ancestors anc ON x.own_insts AND anc.institution_id = x.i
  GROUP BY 1, 2, 3
)
SELECT xxhash64(s.registry, s.registration_number) AS work_id, s.position AS author_sequence,
  coalesce(i.ids, array()) AS all_institution_ids, named_struct('raw_orcid', s.raw_orcid) AS authorship_struct,
  coalesce(p.name, s.printed) AS raw_author_name
FROM s LEFT JOIN parsed p USING (registry, registration_number, position)
LEFT JOIN insts i USING (registry, registration_number, position)
;
CREATE OR REPLACE TABLE __P__works_topics CLUSTER BY (work_id) AS
SELECT xxhash64(p.registry, p.registration_number) AS work_id,
  array_distinct(flatten(collect_list(transform(t.topics, x -> named_struct('id', x.id))))) AS topics
FROM __P__papers p JOIN openalex.works.work_topics_v2 t ON t.work_id = p.work_id
GROUP BY 1
;
CREATE OR REPLACE TABLE __P__works_sources CLUSTER BY (id) AS
SELECT xxhash64(p.registry, p.registration_number) AS id,
  transform(array_distinct(flatten(collect_list(filter(w.locations.source.id, x -> x IS NOT NULL)))),
    x -> named_struct('source', named_struct('id', x))) AS locations
FROM __P__papers p JOIN openalex.works.openalex_works_base w ON w.id = p.work_id
GROUP BY 1
;
SELECT (SELECT count(*) FROM __P__works_batch) AS seats,
  (SELECT count(a.raw_author_name) FROM __P__works_batch b LEFT JOIN openalex.authors.author_names a
     ON a.raw_author_name = b.raw_author_name) AS parsed,
  (SELECT count_if(size(all_institution_ids) > 0) FROM __P__works_batch) AS with_institution,
  (SELECT count(*) FROM __P__works_topics) AS trials_with_topics, (SELECT count(*) FROM __P__works_sources) AS trials_with_sources
