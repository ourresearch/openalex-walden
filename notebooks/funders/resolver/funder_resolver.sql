-- The shared funder name matcher (prototype, oxjob #2373). One resolver for every reader: Crossref, DataCite, Europe PMC,
-- PDF and landing-page text, funders' own lists. No Crossref funder ID is read anywhere in this file.
--
-- A reader stages its mentions and reads the answer back. It keeps no ladder of its own.
--   funder_mentions(mention_id, source, record_id, work_id, funder_name, name_key, leaf_key, deposit_ror)
--        one row per written funder name on one record. name_key = openalex.funders.funder_name_key(funder_name);
--        leaf_key = openalex.funders.funder_leaf_key(funder_name); deposit_ror = the 9-character ROR id the record carries for
--        this funder, if any (it is used only for the sources this file trusts, below).
--   funder_mention_numbers(mention_id, award_id)       the usable grant numbers written under that name, one row each
-- The catalogue side, built once a day by FunderResolver from the funders table, ROR and the reviewed lists:
--   funder_resolver_catalogue(funder_id, display_key, country_code, ror_key, family_id)    served, unmerged funders
--   funder_resolver_names(name_key, raw_key, funder_id, is_display)   every listed name of each funder: in key form, and as
--        written (raw_key = lower(trim(name))), one row per funder and written form
--   funder_resolver_ror_names(name_key, raw_key, ror_key, country_code)   every name of every ROR organisation, likewise
--   funder_resolver_holds(name_key, reason)             reviewed holds (name_match_holds.csv), in key form, one row per key
--   funder_resolver_lookup(rule, raw_key, name_key, funder_id)   today's signed lookup (exact, reviewed, twin and programme
--        names; raw_key is its own key, name_key the same name in key form)
--   funder_grant_doi_prefixes(prefix, funder_id)        a funder's own grant-DOI prefix (10.55776 is FWF's)
--   funder_registry_keys(funder_id, award_key)          numbers in the funder's own records, keyed by award_norm_key(..., 'registry')
--   funder_number_shapes(funder_id, kind, shape, n, rk)  what a funder's own numbers look like: n of its numbers have this shape,
--        rk its rank among the funder's shapes of that kind (kind 'L': every digit written 9, letters kept; kind 'G': letters
--        written A too); kind 'T' row: n = all its numbers. Built from deposits that list a number under that funder alone, and
--        from the funder's own records.
--   work_author_countries(work_id, country_code)        the countries of the paper's authors' institutions
--   openalex.awards.award_norm_key(funder_id, award_id, side), openalex.awards.award_fits_format(funder_id, award_id)
-- It answers with two relations:
--   funder_mention_resolution          one row per mention: the funder, how it was found, and why it is held when it is
--   funder_mention_number_resolution   one row per number of a resolved mention: kept or held, and why
--
-- Order of the rules (each fills only what the ones above leave open):
--   1. the written name: exact, piped leaf, reviewed alias, twin, programme (today's lookup), then name variants
--      (the same name in key form; the funder's own acronym before or after its name);
--   2. the funder's own grant DOI in the numbers;
--   3. a name that starts with one funder's name, or with an acronym several funders share, when the paper's authors are in
--      that funder's country; or that ends with one funder's name after "of" when the words before it name a funder in another
--      country ("Medical Research Council of the Academy of Finland": a body named under its parent).
-- A name the holds call ambiguous makes no link unless the funder's own grant DOI, or the tie-breaker (authors' countries,
-- then the number, then whose own name it is), names the same funder. The tie-breaker only confirms: it never puts another
-- funder in the name's place, and it never answers for a name that has no answer of its own.
-- A ROR in a deposit: ignored for Crossref. Trusted for DataCite, except that a ROR and a clean name that point to
-- different funders are held for review.
-- Numbers: a matched name keeps its numbers. A number is held when another funder named on the record owns it, unless this
-- funder's own registry lists it or it is exactly this funder's tested format. A number the record lists under two or more
-- funders is kept only for the one whose own numbers look like it (fr_number_shape_owner), and held for the rest.
--
-- Plain SQL on purpose: the same text runs on Databricks and in the DuckDB tests (which add three one-line shims).

-- Switch (Kyle's open call, 23 Nov): the shared-acronym start rule ("acronym and country": "FWF Cluster of Excellence" on an
-- Austrian paper). Measured on the frozen-cut re-read's blind check, 3 of its 5 new links were wrong (a deposit that uses the
-- acronym for something else: "PIC, Port d'Informació Científica"). false turns it off; every other rule is unchanged.
CREATE OR REPLACE TEMP VIEW fr_settings AS SELECT false acronym_and_country;

CREATE OR REPLACE TEMP VIEW fr_name_owners AS
-- every key some funder goes by: how many funders own it, and how many have it as their display name
SELECT name_key, count(DISTINCT funder_id) owners, max(funder_id) funder_id,
 count(DISTINCT CASE WHEN is_display THEN funder_id END) display_owners
FROM funder_resolver_names WHERE name_key <> '' GROUP BY name_key;

CREATE OR REPLACE TEMP VIEW fr_raw_owners AS
-- the same count on names exactly as written, which is what today's holds test for an exact-name match
SELECT raw_key, count(DISTINCT funder_id) owners FROM funder_resolver_names WHERE raw_key <> '' GROUP BY raw_key;

CREATE OR REPLACE TEMP VIEW fr_exact_keys AS
-- today's exact names in key form, where the key still names one funder
SELECT name_key, max(funder_id) funder_id FROM funder_resolver_lookup WHERE rule = 'exact' AND name_key <> ''
GROUP BY name_key HAVING count(DISTINCT funder_id) = 1;

CREATE OR REPLACE TEMP VIEW fr_ror_owners AS
SELECT ror_key, count(DISTINCT funder_id) owners, max(funder_id) funder_id
FROM funder_resolver_catalogue WHERE ror_key IS NOT NULL AND ror_key <> '' GROUP BY ror_key;

CREATE OR REPLACE TEMP VIEW fr_keys AS
-- one row per distinct written name
SELECT k, max(nk) nk, max(lk) lk,
 length(max(nk)) - length(replace(max(nk), ' ', '')) + 1 ntok,
 split_part(max(nk), ' ', 1) first_tok,
 reverse(split_part(reverse(max(nk)), ' ', 1)) last_tok
FROM (SELECT lower(trim(funder_name)) k, name_key nk, leaf_key lk FROM funder_mentions
      WHERE funder_name IS NOT NULL AND name_key IS NOT NULL AND name_key <> '') m
GROUP BY k;

CREATE OR REPLACE TEMP VIEW fr_name_answers AS
-- Rule 1, per written name: today's lookup first, then the variants.
SELECT x.k, x.nk, x.lk, x.ntok, x.first_tok, x.last_tok, y.funder_id, y.name_rule
FROM fr_keys x
JOIN (
 SELECT x.k,
  coalesce(e.funder_id, h.funder_id, hk.funder_id, a.funder_id, t.funder_id, p.funder_id, v.funder_id,
   CASE WHEN afn.funder_id IS NOT NULL THEN af.funder_id END, CASE WHEN aln.funder_id IS NOT NULL THEN al.funder_id END) funder_id,
  CASE WHEN e.funder_id IS NOT NULL THEN 'exact' WHEN coalesce(h.funder_id, hk.funder_id) IS NOT NULL THEN 'hierarchy'
       WHEN a.funder_id IS NOT NULL THEN 'reviewed' WHEN t.funder_id IS NOT NULL THEN 'twin' WHEN p.funder_id IS NOT NULL THEN 'programme'
       WHEN v.funder_id IS NOT NULL OR afn.funder_id IS NOT NULL OR aln.funder_id IS NOT NULL THEN 'variant' END name_rule
 FROM fr_keys x
 LEFT JOIN funder_resolver_lookup e ON e.rule = 'exact' AND e.raw_key = x.k
 -- a piped name resolves by its last part: the one funder that goes by it, else today's exact answer for it
 LEFT JOIN fr_name_owners h ON x.lk IS NOT NULL AND h.name_key = x.lk AND h.owners = 1
 LEFT JOIN fr_exact_keys hk ON x.lk IS NOT NULL AND hk.name_key = x.lk
 LEFT JOIN funder_resolver_lookup a ON a.rule = 'reviewed' AND a.raw_key = x.k
 LEFT JOIN funder_resolver_lookup t ON t.rule = 'twin' AND t.raw_key = x.k
 LEFT JOIN funder_resolver_lookup p ON p.rule = 'programme' AND p.raw_key = x.k
 -- the same name in key form: escapes decoded, accents, punctuation and "the" dropped
 LEFT JOIN fr_name_owners v ON v.name_key = x.nk AND v.owners = 1
 -- the funder's own acronym before its name ("FWF Austrian Science Fund") or after it ("Austrian Science Fund (FWF)")
 LEFT JOIN fr_name_owners af ON x.ntok >= 3 AND length(x.first_tok) BETWEEN 2 AND 8 AND af.owners = 1
   AND af.name_key = substring(x.nk, length(x.first_tok) + 2)
 LEFT JOIN (SELECT DISTINCT funder_id, name_key FROM funder_resolver_names) afn ON afn.funder_id = af.funder_id AND afn.name_key = x.first_tok
 LEFT JOIN fr_name_owners al ON x.ntok >= 3 AND length(x.last_tok) BETWEEN 2 AND 8 AND al.owners = 1
   AND al.name_key = substring(x.nk, 1, length(x.nk) - length(x.last_tok) - 1)
 LEFT JOIN (SELECT DISTINCT funder_id, name_key FROM funder_resolver_names) aln ON aln.funder_id = al.funder_id AND aln.name_key = x.last_tok
) y ON y.k = x.k;

CREATE OR REPLACE TEMP VIEW fr_name_holds AS
-- Names the rules above answer but must not link alone. The reviewed holds also hold the name written another way.
-- An exact name is tested as written, as today; a variant is tested in key form.
SELECT a.k, a.funder_id,
 CASE WHEN hd.reason IS NOT NULL THEN hd.reason
  WHEN a.name_rule IN ('exact', 'variant') AND regexp_like(a.nk, '^(research|development|technology|science|innovation|basic|applied|and|for|of|fund|funding|support|program|programme|project|projects)( (research|development|technology|science|innovation|basic|applied|and|for|of|fund|funding|support|program|programme|project|projects))*$') THEN 'generic_activity_name'
  WHEN (a.name_rule = 'exact' AND grr.owners > 1) OR (a.name_rule = 'variant' AND gr.owners > 1) THEN 'global_name_ambiguity'
  WHEN a.name_rule IN ('exact', 'variant') AND (c.ror_key IS NULL OR c.ror_key = '') AND a.ntok = 1 THEN 'undocumented_short_name'
  WHEN a.name_rule IN ('exact', 'variant') AND a.nk <> c.display_key AND ro.owners > 1 THEN 'target_ror_alias_scope'
  WHEN (a.name_rule <> 'variant' AND orr.owners > 1) OR (a.name_rule = 'variant' AND o.owners > 1) OR d.display_owners > 1 THEN 'duplicate_name_identity' END hold_reason
FROM fr_name_answers a
JOIN funder_resolver_catalogue c ON c.funder_id = a.funder_id
LEFT JOIN funder_resolver_holds hd ON hd.name_key = a.nk
LEFT JOIN (SELECT name_key, count(DISTINCT ror_key) owners FROM funder_resolver_ror_names GROUP BY name_key) gr ON gr.name_key = a.nk
LEFT JOIN (SELECT raw_key, count(DISTINCT ror_key) owners FROM funder_resolver_ror_names GROUP BY raw_key) grr ON grr.raw_key = a.k
LEFT JOIN fr_ror_owners ro ON ro.ror_key = c.ror_key
LEFT JOIN fr_name_owners o ON o.name_key = a.nk
LEFT JOIN fr_raw_owners orr ON orr.raw_key = a.k
LEFT JOIN fr_name_owners d ON d.name_key = c.display_key;

CREATE OR REPLACE TEMP VIEW fr_start_hits AS
-- Rule 3, per written name that rule 1 leaves open: every start of 3 to 12 words (2 or more of them 3+ letters long) that one
-- funder owns, read from the first word ...
SELECT x.k, x.nk, o.funder_id, o.name_key prefix, n.n stop, 0 acronym, substring(x.nk, length(o.name_key) + 2) rest
FROM fr_name_answers x
JOIN (SELECT 3 n UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9
      UNION ALL SELECT 10 UNION ALL SELECT 11 UNION ALL SELECT 12) n ON n.n <= x.ntok - 1
JOIN fr_name_owners o ON o.owners = 1 AND o.name_key = substring_index(x.nk, ' ', n.n)
WHERE x.funder_id IS NULL AND x.ntok BETWEEN 4 AND 40 AND regexp_count(o.name_key, '[^ ]{3,}') >= 2
UNION ALL
-- ... or from the second word, when the first is that funder's own acronym ("FWF Austrian Science Fund doc.funds ...")
SELECT x.k, x.nk, o.funder_id, o.name_key, n.n + 1, 0, substring(x.nk, length(x.first_tok) + length(o.name_key) + 3)
FROM fr_name_answers x
JOIN (SELECT 3 n UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9
      UNION ALL SELECT 10 UNION ALL SELECT 11 UNION ALL SELECT 12) n ON n.n <= x.ntok - 2
JOIN fr_name_owners o ON o.owners = 1 AND o.name_key = substring_index(substring(x.nk, length(x.first_tok) + 2), ' ', n.n)
JOIN funder_resolver_names a ON a.funder_id = o.funder_id AND a.name_key = x.first_tok
WHERE x.funder_id IS NULL AND x.ntok BETWEEN 5 AND 40 AND regexp_count(o.name_key, '[^ ]{3,}') >= 2
UNION ALL
-- ... and a first word of 3 to 8 letters that two or more funders share as a name, every one of them with a country
-- ("FWF": Austria's and Australia's). The paper's countries choose between them below. Two letters are not enough: on the
-- gold set "UK ..." went to the University of Kentucky and "AU Optronics" to Asia University (1 of 6 right, 19 Nov 2026).
SELECT x.k, x.nk, a.funder_id, x.first_tok, 1, 1, substring(x.nk, length(x.first_tok) + 2)
FROM fr_name_answers x
JOIN fr_name_owners ao ON ao.name_key = x.first_tok AND ao.owners >= 2
JOIN funder_resolver_names a ON a.name_key = x.first_tok
WHERE x.funder_id IS NULL AND x.ntok >= 2 AND regexp_like(x.first_tok, '^[a-z][a-z0-9]{2,7}$')
 AND NOT EXISTS (SELECT 1 FROM funder_resolver_names b JOIN funder_resolver_catalogue c ON c.funder_id = b.funder_id
                 WHERE b.name_key = x.first_tok AND (c.country_code IS NULL OR trim(c.country_code) = ''));

CREATE OR REPLACE TEMP VIEW fr_starts AS
-- The longest start only; a longest start that fails a test never falls back to a shorter one. It fails when the words after
-- it begin with a connector ("... of China", "... and ERC"), or the start is held or generic, or the words after it are
-- the name of a funder in the same country (two funders in one string). When they are the name of a funder in another
-- country, the string is a body named under its parent ("Academy of Finland Medical Research Council": Finland's academy,
-- not the UK council), and the start's owner stands, in the authors' country as always.
SELECT x.k, x.funder_id, x.acronym
FROM (SELECT h.*, dense_rank() OVER (PARTITION BY h.k ORDER BY h.stop DESC, length(h.prefix) DESC) r FROM fr_start_hits h) x
JOIN funder_resolver_catalogue xc ON xc.funder_id = x.funder_id
WHERE x.r = 1
 AND split_part(x.rest, ' ', 1) NOT IN ('of', 'for', 'and', 'und', 'et', 'y', 'e', 'or', 'de', 'del', 'des', 'der', 'di', 'do', 'da', 'du', 'van',
   'von', 'in', 'at', 'to', 'from', 'with', 'on', 'by', 'fur', 'pour', 'para', 'per', 'zur', 'zum', 'al', 'la', 'le', 'el')
 AND NOT EXISTS (SELECT 1 FROM funder_resolver_names f JOIN funder_resolver_catalogue fc ON fc.funder_id = f.funder_id
                 WHERE f.name_key = x.rest AND (fc.country_code IS NULL OR xc.country_code IS NULL OR fc.country_code = xc.country_code))
 AND NOT EXISTS (SELECT 1 FROM funder_resolver_holds hp WHERE hp.name_key = x.prefix)
 AND NOT EXISTS (SELECT 1 FROM funder_resolver_holds hn WHERE hn.name_key = x.nk)
 AND NOT regexp_like(x.prefix, '^(research|development|technology|science|innovation|basic|applied|and|for|of|fund|funding|support|program|programme|project|projects|foundation|council|ministry|national|university|institute|agency|government|department)( (research|development|technology|science|innovation|basic|applied|and|for|of|fund|funding|support|program|programme|project|projects|foundation|council|ministry|national|university|institute|agency|government|department))*$');

CREATE OR REPLACE TEMP VIEW fr_ends AS
-- A body named before its parent ("Medical Research Council of the Academy of Finland", oxjob #2367): the string ends with one
-- funder's name (2 or more words of 3+ letters), after "of", "at", "in", "from", "within" or "under", and the words before that
-- are the name of a funder in another country and of none in the parent's (or with no country). The parent stands, in the
-- authors' country as always (fr_start_refs); the namesake abroad never does. Only the namesake case is read this way:
-- "Key Programme of the Academy of Finland" is left open. The longest end only.
WITH e AS (
 SELECT x.k, x.nk, o.funder_id, o.name_key tail, n.n, substring(x.nk, 1, length(x.nk) - length(o.name_key) - 1) head
 FROM fr_name_answers x
 JOIN (SELECT 2 n UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8
       UNION ALL SELECT 9 UNION ALL SELECT 10 UNION ALL SELECT 11 UNION ALL SELECT 12) n ON n.n <= x.ntok - 2
 JOIN fr_name_owners o ON o.owners = 1 AND o.name_key = reverse(substring_index(reverse(x.nk), ' ', n.n))
 WHERE x.funder_id IS NULL AND x.ntok BETWEEN 4 AND 40 AND regexp_count(o.name_key, '[^ ]{3,}') >= 2),
l AS (SELECT e.*, dense_rank() OVER (PARTITION BY e.k ORDER BY e.n DESC) r FROM e),
s AS (
 SELECT l.k, l.nk, l.funder_id, l.tail, reverse(split_part(reverse(l.head), ' ', 1)) conn,
  substring(l.head, 1, length(l.head) - length(reverse(split_part(reverse(l.head), ' ', 1))) - 1) body
 FROM l WHERE l.r = 1)
SELECT s.k, s.funder_id, 2 acronym
FROM s JOIN funder_resolver_catalogue sc ON sc.funder_id = s.funder_id
WHERE s.conn IN ('of', 'at', 'in', 'from', 'within', 'under')
 AND sc.country_code IS NOT NULL AND trim(sc.country_code) <> ''
 AND EXISTS (SELECT 1 FROM funder_resolver_names f JOIN funder_resolver_catalogue fc ON fc.funder_id = f.funder_id
             WHERE f.name_key = s.body AND fc.country_code IS NOT NULL AND trim(fc.country_code) <> '' AND fc.country_code <> sc.country_code)
 AND NOT EXISTS (SELECT 1 FROM funder_resolver_names f JOIN funder_resolver_catalogue fc ON fc.funder_id = f.funder_id
                 WHERE f.name_key = s.body AND (fc.country_code IS NULL OR trim(fc.country_code) = '' OR fc.country_code = sc.country_code))
 AND NOT EXISTS (SELECT 1 FROM funder_resolver_holds hp WHERE hp.name_key = s.tail)
 AND NOT EXISTS (SELECT 1 FROM funder_resolver_holds hn WHERE hn.name_key = s.nk);

CREATE OR REPLACE TEMP VIEW fr_start_refs AS
-- The paper's authors must include the funder's country (a funder with no country never resolves this way). A shared
-- acronym must be written in capitals, and exactly one of its owners may be in the paper's countries. acronym: 0 a start,
-- 1 a shared acronym, 2 a parent named after its body (fr_ends).
SELECT m.mention_id, max(s.funder_id) funder_id, max(s.acronym) acronym
FROM funder_mentions m
JOIN (SELECT k, funder_id, acronym FROM fr_starts UNION ALL SELECT k, funder_id, acronym FROM fr_ends) s ON s.k = lower(trim(m.funder_name))
JOIN funder_resolver_catalogue c ON c.funder_id = s.funder_id
JOIN (SELECT DISTINCT work_id, country_code FROM work_author_countries) w ON w.work_id = m.work_id AND w.country_code = c.country_code
CROSS JOIN fr_settings st
WHERE s.acronym <> 1 OR (st.acronym_and_country AND regexp_like(trim(m.funder_name), '^[A-Z][A-Z0-9]{2,7}([^A-Za-z0-9]|$)'))
GROUP BY m.mention_id
HAVING count(DISTINCT s.funder_id) = 1;

CREATE OR REPLACE TEMP VIEW fr_grant_doi AS
-- Rule 2: the numbers under the name include grant DOIs of exactly one funder.
SELECT n.mention_id, count(DISTINCT g.funder_id) owners, max(g.funder_id) funder_id
FROM funder_mention_numbers n
JOIN funder_grant_doi_prefixes g ON g.prefix = regexp_extract(lower(n.award_id), '(^|[^0-9.])(10[.][0-9]{4,9})/[a-z0-9]', 2)
GROUP BY n.mention_id;

-- ---------------------------------------------------------------------------------------------------------------------
-- The tie-breaker, for names that are held (kyle-q4-tiebreak, 19 Nov 2026). Candidates are every owner of the name:
-- funder records that carry it, the funder attached to a ROR organisation that carries it, and ROR organisations with no
-- funder record (rivals: they can block a pick, never be picked).

CREATE OR REPLACE TEMP VIEW funder_name_candidates AS
WITH held AS (SELECT a.k, a.nk, a.funder_id FROM fr_name_answers a JOIN fr_name_holds h ON h.k = a.k WHERE h.hold_reason IS NOT NULL),
carriers AS (
 SELECT k, funder_id, bool_or(is_display) owns_name
 FROM (SELECT h.k, n.funder_id, n.is_display FROM held h JOIN funder_resolver_names n ON n.name_key = h.nk
       UNION ALL SELECT k, funder_id, false FROM held) u
 GROUP BY k, funder_id),
ror_side AS (
 SELECT h.k, r.ror_key, max(r.country_code) country_code
 FROM held h JOIN funder_resolver_ror_names r ON r.name_key = h.nk GROUP BY h.k, r.ror_key),
ror_funders AS (
 SELECT s.k, s.ror_key, s.country_code, c.funder_id, cr.funder_id IS NOT NULL carries
 FROM ror_side s
 LEFT JOIN funder_resolver_catalogue c ON c.ror_key = s.ror_key
 LEFT JOIN carriers cr ON cr.k = s.k AND cr.funder_id = c.funder_id),
ror_flag AS (SELECT k, ror_key, bool_or(carries) any_carrier, bool_or(funder_id IS NOT NULL) any_funder FROM ror_funders GROUP BY k, ror_key),
cand AS (
 SELECT cr.k, cr.funder_id, cr.owns_name, CAST(NULL AS STRING) rival, CAST(NULL AS STRING) rival_country FROM carriers cr
 UNION ALL
 -- a funder that shares its ROR record with others counts only if it carries the name itself, unless none of them does
 SELECT f.k, f.funder_id, false, CAST(NULL AS STRING), CAST(NULL AS STRING)
 FROM ror_funders f JOIN ror_flag g ON g.k = f.k AND g.ror_key = f.ror_key
 WHERE f.funder_id IS NOT NULL AND NOT f.carries AND NOT g.any_carrier
 UNION ALL
 SELECT f.k, CAST(NULL AS BIGINT), false, f.ror_key, f.country_code
 FROM ror_funders f JOIN ror_flag g ON g.k = f.k AND g.ror_key = f.ror_key WHERE NOT g.any_funder)
SELECT x.k name_key, coalesce(concat('F', CAST(x.funder_id AS STRING)), concat('R', x.rival)) cand_id, x.funder_id,
 coalesce(max(c.family_id), concat('R', x.rival)) family_id, coalesce(max(c.country_code), max(x.rival_country)) country_code,
 bool_or(x.owns_name) owns_name
FROM cand x LEFT JOIN funder_resolver_catalogue c ON c.funder_id = x.funder_id
WHERE x.funder_id IS NULL OR c.funder_id IS NOT NULL
GROUP BY x.k, x.funder_id, x.rival;

CREATE OR REPLACE TEMP VIEW tiebreak_references AS
SELECT m.mention_id reference_key, m.work_id, lower(trim(m.funder_name)) name_key
FROM funder_mentions m JOIN fr_name_holds h ON h.k = lower(trim(m.funder_name)) WHERE h.hold_reason IS NOT NULL;

CREATE OR REPLACE TEMP VIEW tiebreak_reference_numbers AS
SELECT n.mention_id reference_key, r.work_id, n.award_id
FROM funder_mention_numbers n JOIN tiebreak_references r ON r.reference_key = n.mention_id;

CREATE OR REPLACE TEMP VIEW funder_tiebreak_number_evidence AS
-- Per reference and funder candidate: does the candidate's own registry list one of the reference's numbers, and does one fit its format?
-- (The number functions are called in a plain SELECT first: Databricks refuses a SQL function inside a join condition.)
SELECT x.reference_key, x.work_id, x.cand_id, bool_or(k.funder_id IS NOT NULL) in_registry, bool_or(x.fits_format) fits_format
FROM (SELECT r.reference_key, r.work_id, c.cand_id, c.funder_id,
       openalex.awards.award_norm_key(c.funder_id, n.award_id, 'paper') award_key,
       coalesce(openalex.awards.award_fits_format(c.funder_id, n.award_id), false) fits_format
      FROM tiebreak_references r
      JOIN funder_name_candidates c ON c.name_key = r.name_key AND c.funder_id IS NOT NULL
      JOIN tiebreak_reference_numbers n ON n.reference_key = r.reference_key AND n.work_id = r.work_id) x
LEFT JOIN (SELECT DISTINCT funder_id, award_key FROM funder_registry_keys) k ON k.funder_id = x.funder_id AND k.award_key = x.award_key
GROUP BY x.reference_key, x.work_id, x.cand_id;

CREATE OR REPLACE TEMP VIEW funder_tiebreak AS
WITH wc AS (SELECT DISTINCT work_id, country_code FROM work_author_countries WHERE country_code IS NOT NULL),
has_wc AS (SELECT DISTINCT work_id FROM wc),
rc AS (
 -- one row per reference and candidate
 SELECT r.reference_key, r.work_id, c.cand_id, c.funder_id, c.family_id, coalesce(c.owns_name, false) owns_name,
  (c.country_code IS NULL OR trim(c.country_code) = '') no_country,
  w.work_id IS NOT NULL in_country,
  coalesce(e.in_registry, false) in_registry, coalesce(e.fits_format, false) fits_format
 FROM tiebreak_references r
 JOIN funder_name_candidates c ON c.name_key = r.name_key
 LEFT JOIN wc w ON w.work_id = r.work_id AND w.country_code = c.country_code
 LEFT JOIN funder_tiebreak_number_evidence e ON e.reference_key = r.reference_key AND e.work_id = r.work_id AND e.cand_id = c.cand_id
),
fam AS (
 -- one row per reference and candidate family. A family is "in the paper" when one of its records is in an author country.
 -- A family with no country at all (EU bodies) can't be tested: it blocks a country pick and can only win on a number.
 SELECT reference_key, work_id, family_id,
  bool_and(funder_id IS NULL) rival, count(*) members,
  bool_or(in_country) in_paper, bool_and(no_country) no_country,
  bool_or(in_registry) in_registry, bool_or(fits_format) fits_format, bool_or(owns_name) owns_name,
  count_if(owns_name) n_own, max(CASE WHEN owns_name THEN funder_id END) f_own,
  count_if(in_registry) n_reg, max(CASE WHEN in_registry THEN funder_id END) f_reg,
  count_if(fits_format) n_fmt, max(CASE WHEN fits_format THEN funder_id END) f_fmt,
  count_if(in_country) n_in, max(CASE WHEN in_country THEN funder_id END) f_in,
  max(funder_id) f_any
 FROM rc GROUP BY reference_key, work_id, family_id
),
ref AS (
 SELECT reference_key, work_id,
  count_if(in_paper OR no_country) n_live, count_if(in_paper) n_in, bool_or(owns_name) any_owner,
  max(CASE WHEN in_paper THEN family_id END) p_in, bool_or(in_paper AND owns_name) in_owns,
  count_if((in_paper OR no_country) AND in_registry) t_reg, max(CASE WHEN (in_paper OR no_country) AND in_registry THEN family_id END) p_t_reg,
  count_if((in_paper OR no_country) AND fits_format) t_fmt, max(CASE WHEN (in_paper OR no_country) AND fits_format THEN family_id END) p_t_fmt,
  count_if(in_paper AND owns_name) t_own, max(CASE WHEN in_paper AND owns_name THEN family_id END) p_t_own,
  count_if(in_registry) a_reg, max(CASE WHEN in_registry THEN family_id END) p_a_reg,
  count_if(fits_format) a_fmt, max(CASE WHEN fits_format THEN family_id END) p_a_fmt
 FROM fam GROUP BY reference_key, work_id
),
pick AS (
 SELECT ref.*,
  CASE
   -- 1. exactly one candidate family is in the authors' countries and nothing else could be; when some candidate has the written
   --    name as its own name, a candidate that only lists it as another name does not win
   WHEN n_live = 1 AND n_in = 1 AND (in_owns OR NOT any_owner) THEN p_in
   -- 2-4. several could be: the one whose registry lists the number, else whose format it fits, else whose own name it is
   WHEN n_live > 1 AND t_reg = 1 THEN p_t_reg
   WHEN n_live > 1 AND t_reg = 0 AND t_fmt = 1 THEN p_t_fmt
   WHEN n_live > 1 AND t_reg = 0 AND t_fmt = 0 AND t_own = 1 THEN p_t_own
  END family_id,
  CASE
   WHEN n_live = 1 AND n_in = 1 AND (in_owns OR NOT any_owner) THEN 'country'
   WHEN n_live > 1 AND t_reg = 1 THEN 'country_tie_registry'
   WHEN n_live > 1 AND t_reg = 0 AND t_fmt = 1 THEN 'country_tie_format'
   WHEN n_live > 1 AND t_reg = 0 AND t_fmt = 0 AND t_own = 1 THEN 'country_tie_own_name'
  END path
 FROM ref
)
SELECT p.reference_key, p.work_id,
 CASE WHEN p.family_id IS NULL OR f.rival
        OR (p.a_reg = 1 AND p.p_a_reg <> p.family_id) OR (p.a_reg = 0 AND p.a_fmt = 1 AND p.p_a_fmt <> p.family_id) THEN NULL
      -- the record inside the family: the one whose own name it is, else the one the number points to, else the only one in the paper
      WHEN f.members = 1 THEN f.f_any WHEN f.n_own = 1 THEN f.f_own WHEN f.n_reg = 1 THEN f.f_reg WHEN f.n_fmt = 1 THEN f.f_fmt WHEN f.n_in = 1 THEN f.f_in END funder_id,
 p.path resolution_path,
 CASE WHEN p.family_id IS NOT NULL AND ((p.a_reg = 1 AND p.p_a_reg <> p.family_id) OR (p.a_reg = 0 AND p.a_fmt = 1 AND p.p_a_fmt <> p.family_id)) THEN 'number_points_to_another_candidate'
      WHEN p.family_id IS NOT NULL AND f.rival THEN 'match_has_no_funder_record'
      WHEN p.family_id IS NOT NULL AND NOT (f.members = 1 OR f.n_own = 1 OR f.n_reg = 1 OR f.n_fmt = 1 OR f.n_in = 1) THEN 'several_records_of_one_family'
      WHEN p.family_id IS NOT NULL THEN NULL
      WHEN h.work_id IS NULL THEN 'paper_has_no_author_country'
      WHEN p.n_live = 0 THEN 'no_candidate_in_author_countries'
      WHEN p.n_live = 1 AND p.n_in = 1 THEN 'name_is_another_funders_own_name'
      WHEN p.n_live = 1 THEN 'only_candidate_has_no_country'
      ELSE 'several_candidates_in_author_countries' END hold_reason
FROM pick p
LEFT JOIN fam f ON f.reference_key = p.reference_key AND f.work_id = p.work_id AND f.family_id = p.family_id
LEFT JOIN has_wc h ON h.work_id = p.work_id;

-- ---------------------------------------------------------------------------------------------------------------------
-- The answer.

CREATE OR REPLACE TEMP VIEW funder_mention_resolution AS
WITH base AS (
 SELECT m.mention_id, m.source, m.record_id, m.work_id,
  a.funder_id name_funder_id, a.name_rule, h.hold_reason name_hold,
  g.funder_id grant_prefix_funder_id, t.funder_id tiebreak_funder_id, t.resolution_path tiebreak_path,
  s.funder_id starts_funder_id, s.acronym starts_acronym,
  -- a deposit's ROR is read only from the sources trusted here: DataCite (never Crossref), and only when one funder owns it
  CASE WHEN m.source = 'datacite' THEN r.funder_id END ror_funder_id
 FROM funder_mentions m
 LEFT JOIN (SELECT a.* FROM fr_name_answers a JOIN funder_resolver_catalogue c ON c.funder_id = a.funder_id) a ON a.k = lower(trim(m.funder_name))
 LEFT JOIN fr_name_holds h ON h.k = a.k
 LEFT JOIN fr_grant_doi g ON g.mention_id = m.mention_id AND g.owners = 1
 LEFT JOIN funder_tiebreak t ON t.reference_key = m.mention_id
 LEFT JOIN fr_start_refs s ON s.mention_id = m.mention_id
 LEFT JOIN fr_ror_owners r ON r.ror_key = m.deposit_ror AND r.owners = 1
),
named AS (
 SELECT b.*,
  coalesce(name_funder_id, grant_prefix_funder_id, starts_funder_id) nf,
  CASE WHEN name_funder_id IS NOT NULL THEN name_rule WHEN grant_prefix_funder_id IS NOT NULL THEN 'grant DOI'
       WHEN starts_funder_id IS NOT NULL AND starts_acronym = 1 THEN 'acronym and country'
       WHEN starts_funder_id IS NOT NULL AND starts_acronym = 2 THEN 'ends with its parent'
       WHEN starts_funder_id IS NOT NULL THEN 'starts with' END np,
  -- what confirms a held name: the funder's own grant DOI, or the tie-breaker naming the same funder. The reviewed holds
  -- and generic names are decisions, not ambiguity, so the tie-breaker does not lift them.
  CASE WHEN name_funder_id IS NULL OR name_hold IS NULL THEN NULL
       WHEN grant_prefix_funder_id = name_funder_id THEN 'grant DOI'
       WHEN tiebreak_funder_id = name_funder_id AND name_hold IN ('global_name_ambiguity', 'duplicate_name_identity', 'target_ror_alias_scope', 'undocumented_short_name') THEN tiebreak_path
  END confirmed_by
 FROM base b
)
SELECT mention_id, source, record_id, work_id,
 CASE WHEN ror_funder_id IS NOT NULL AND NOT (nf IS NOT NULL AND (name_hold IS NULL OR confirmed_by IS NOT NULL OR name_funder_id IS NULL) AND nf <> ror_funder_id) THEN ror_funder_id ELSE nf END funder_id,
 CASE WHEN ror_funder_id IS NOT NULL AND NOT (nf IS NOT NULL AND (name_hold IS NULL OR confirmed_by IS NOT NULL OR name_funder_id IS NULL) AND nf <> ror_funder_id) THEN 'ROR' ELSE np END resolution_path,
 CASE WHEN ror_funder_id IS NOT NULL AND nf IS NOT NULL AND (name_hold IS NULL OR confirmed_by IS NOT NULL OR name_funder_id IS NULL) AND nf <> ror_funder_id THEN 'ror_and_name_disagree'
      WHEN ror_funder_id IS NOT NULL THEN NULL
      WHEN name_funder_id IS NOT NULL AND name_hold IS NOT NULL AND confirmed_by IS NULL THEN name_hold END hold_reason,
 confirmed_by, name_funder_id, name_rule, name_hold, grant_prefix_funder_id, tiebreak_funder_id, starts_funder_id, ror_funder_id
FROM named;

CREATE OR REPLACE TEMP VIEW fr_record_funders AS
-- every funder a record names (held or not), with its family; and for every other mention, the written name
SELECT r.mention_id, r.source, r.record_id, r.funder_id, r.hold_reason, coalesce(c.family_id, concat('name:', m.name_key)) lister
FROM funder_mention_resolution r
JOIN funder_mentions m ON m.mention_id = r.mention_id
LEFT JOIN funder_resolver_catalogue c ON c.funder_id = r.funder_id;

CREATE OR REPLACE TEMP VIEW fr_number_evidence AS
-- For every number on a record and every funder the record names: does that funder's own registry list it, and is it
-- exactly that funder's tested format? "Exactly": the format's key is the whole number, not a run of digits inside a longer
-- string (NSFC's eight digits sit inside other funders' numbers).
-- (The number functions are called in a plain SELECT first: Databricks refuses a SQL function inside a join condition.)
SELECT x.source, x.record_id, x.num, x.funder_id, x.lister, bool_or(k.funder_id IS NOT NULL) in_registry, bool_or(x.exact_format) exact_format
FROM (SELECT f.source, f.record_id, f.funder_id, f.lister, n.num,
       openalex.awards.award_norm_key(f.funder_id, n.award_id, 'paper') award_key,
       coalesce(openalex.awards.award_fits_format(f.funder_id, n.award_id), false)
         AND translate(lower(openalex.awards.award_norm_key(f.funder_id, n.award_id, 'paper')), ' -_/.:', '') = translate(n.num, ' -_/.:', '') exact_format
      FROM (SELECT DISTINCT source, record_id, funder_id, lister FROM fr_record_funders WHERE funder_id IS NOT NULL) f
      JOIN (SELECT DISTINCT r.source, r.record_id, n.award_id, lower(trim(n.award_id)) num
            FROM fr_record_funders r JOIN funder_mention_numbers n ON n.mention_id = r.mention_id) n
        ON n.source = f.source AND n.record_id = f.record_id) x
LEFT JOIN (SELECT DISTINCT funder_id, award_key FROM funder_registry_keys) k ON k.funder_id = x.funder_id AND k.award_key = x.award_key
GROUP BY x.source, x.record_id, x.num, x.funder_id, x.lister;

CREATE OR REPLACE TEMP VIEW fr_number_shape_owner AS
-- A number the record lists under two or more funders, that no funder on the record owns by its registry or its exact format,
-- goes to the one funder whose own numbers look like it, if there is one (blind check, 19 Nov 2026: 17 to 18 of 40 numbers held
-- as cross-listed were right). "Look like": the number with every digit written 9 and its letters kept ("ZR2023MB140" ->
-- "ZR9999MB999"), or, when no funder on the record has 3 numbers of that shape, with every letter written A as well. The
-- shape must be one of the funder's three commonest (a funder's rare shapes are mostly other funders' numbers typed under its
-- name: Guangdong's S&T-plan numbers under its NSF), with 5 of its numbers and 0.1% of all of them (30 and 5% in the other
-- shape), and 20 times the share of every funder of another family on the record. The number goes to that funder only, not to
-- its family (blind draw, 19 Nov: kept for the family, 37 of 50 were right). A name on the record that resolves to no
-- funder, or a funder with no numbers on file, can't be tested: it blocks, unless the shape keeps letters.
WITH l AS (
 SELECT DISTINCT r.source, r.record_id, r.lister, r.funder_id, lower(trim(n.award_id)) num,
  translate(upper(trim(n.award_id)), '0123456789', '9999999999') lshape
 FROM fr_record_funders r JOIN funder_mention_numbers n ON n.mention_id = r.mention_id),
g AS (SELECT l.*, translate(l.lshape, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'AAAAAAAAAAAAAAAAAAAAAAAAAA') gshape FROM l),
s AS (
 SELECT g.source, g.record_id, g.lister, g.funder_id, g.num, g.lshape, coalesce(sl.n, 0) nl, coalesce(sg.n, 0) ng, t.n total,
  sl.rk rkl, sg.rk rkg
 FROM g
 LEFT JOIN funder_number_shapes sl ON sl.funder_id = g.funder_id AND sl.kind = 'L' AND sl.shape = g.lshape
 LEFT JOIN funder_number_shapes sg ON sg.funder_id = g.funder_id AND sg.kind = 'G' AND sg.shape = g.gshape
 LEFT JOIN funder_number_shapes t ON t.funder_id = g.funder_id AND t.kind = 'T'),
rec AS (
 SELECT source, record_id, num, max(lshape) lshape, max(nl) >= 3 use_l, bool_or(funder_id IS NULL OR coalesce(total, 0) = 0) untested
 FROM s GROUP BY source, record_id, num),
lst AS (
 SELECT DISTINCT s.source, s.record_id, s.num, s.lister, s.funder_id,
  CAST(CASE WHEN r.use_l THEN s.nl ELSE s.ng END AS DOUBLE) / s.total sh, CASE WHEN r.use_l THEN s.nl ELSE s.ng END n,
  CASE WHEN r.use_l THEN s.rkl ELSE s.rkg END shape_rank
 FROM s JOIN rec r ON r.source = s.source AND r.record_id = s.record_id AND r.num = s.num
 WHERE s.funder_id IS NOT NULL AND s.total > 0),
rk AS (SELECT lst.*, row_number() OVER (PARTITION BY source, record_id, num ORDER BY sh DESC, funder_id) k FROM lst)
SELECT a.source, a.record_id, a.num, a.funder_id
FROM rk a
JOIN rec r ON r.source = a.source AND r.record_id = a.record_id AND r.num = a.num
LEFT JOIN (SELECT x.source, x.record_id, x.num, x.lister, max(y.sh) sh FROM rk x JOIN rk y ON y.source = x.source AND y.record_id = x.record_id
           AND y.num = x.num AND y.lister <> x.lister WHERE x.k = 1 GROUP BY x.source, x.record_id, x.num, x.lister) b
 ON b.source = a.source AND b.record_id = a.record_id AND b.num = a.num
WHERE a.k = 1
 AND a.shape_rank <= 3
 AND a.n >= CASE WHEN r.use_l THEN 5 ELSE 30 END
 AND a.sh >= CASE WHEN r.use_l THEN 0.001 ELSE 0.05 END
 AND coalesce(b.sh, 0) * 20 <= a.sh
 AND (NOT r.untested OR (r.use_l AND regexp_like(r.lshape, '[A-Z]')));

CREATE OR REPLACE TEMP VIEW funder_mention_number_resolution AS
-- A matched name keeps its numbers, with two holds. A number is kept when the funder's own registry lists it or it is exactly
-- the funder's tested format. Failing that it is held when another funder named on the same record owns it that way (the
-- depositor typed it under the wrong name), or when the record lists it under two or more funders, unless it looks like this
-- funder's own numbers and no other's (fr_number_shape_owner).
WITH listed AS (
 SELECT r.source, r.record_id, lower(trim(n.award_id)) num, count(DISTINCT r.lister) listers
 FROM fr_record_funders r JOIN funder_mention_numbers n ON n.mention_id = r.mention_id
 GROUP BY r.source, r.record_id, lower(trim(n.award_id))),
owned AS (
 SELECT source, record_id, num, count(DISTINCT lister) owners
 FROM fr_number_evidence WHERE in_registry OR exact_format GROUP BY source, record_id, num)
SELECT w.mention_id, n.award_id, w.funder_id, l.listers,
 CASE WHEN coalesce(e.in_registry, false) OR coalesce(e.exact_format, false) THEN true
      WHEN o.owners >= 1 THEN false WHEN l.listers = 1 THEN true ELSE coalesce(so.funder_id = w.funder_id, false) END kept,
 CASE WHEN coalesce(e.in_registry, false) THEN 'in the registry' WHEN coalesce(e.exact_format, false) THEN 'fits the format'
      WHEN o.owners >= 1 THEN 'held: another funder on the record owns it'
      WHEN l.listers = 1 THEN 'one funder' WHEN so.funder_id = w.funder_id THEN 'cross-listed, shaped like its numbers'
      ELSE 'held: cross-listed' END reason
FROM fr_record_funders w
JOIN funder_mention_numbers n ON n.mention_id = w.mention_id
JOIN listed l ON l.source = w.source AND l.record_id = w.record_id AND l.num = lower(trim(n.award_id))
LEFT JOIN fr_number_evidence e ON e.source = w.source AND e.record_id = w.record_id AND e.num = lower(trim(n.award_id)) AND e.funder_id = w.funder_id
LEFT JOIN owned o ON o.source = w.source AND o.record_id = w.record_id AND o.num = lower(trim(n.award_id))
LEFT JOIN fr_number_shape_owner so ON so.source = w.source AND so.record_id = w.record_id AND so.num = lower(trim(n.award_id))
WHERE w.funder_id IS NOT NULL AND w.hold_reason IS NULL;
