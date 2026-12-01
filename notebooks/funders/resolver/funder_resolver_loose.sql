-- v0.1 second pass of the shared funder name matcher (prototype, oxjob #2373; name-matcher-mm, 21 Nov 2026).
-- Runs after funder_resolver.sql and only answers mentions it left with no answer at all (no funder and no hold): it never
-- overrides a held name or a resolved one. No Crossref funder ID is read. Built from the error classes of gold set v1
-- (~/name-matcher-mm-20261120/STATUS.md section 4); measured on the holdout gold set v1b, which no rule here was built from.
-- Inputs: funder_mentions, funder_mention_resolution (funder_resolver.sql), funder_resolver_names, funder_resolver_catalogue,
--   funder_resolver_holds, work_author_countries, and two catalogue tables in loose-key form:
--   funder_resolver_loose_names(loose_key, funder_id)   every name of every funder through funder_loose_key()
--   funder_resolver_ror_loose(loose_key, ror_key)        every name of every ROR organisation, likewise
--   funder_resolver_lineage(funder_id, ancestor_id)      v0.5: ROR lineage (funder_resolver_lineage.sql)
--   funder_resolver_name_table(raw_key, country, funder_id)   v0.4: reviewed names (raw_key = lower(trim(name)), spaces
--        collapsed); country '*' when the name means one funder everywhere, else one row per author country that decides it
-- funder_loose_key(name) is in funder_name_key.py: the name key, connector words dropped, plurals singular, country
-- adjectives as countries.
-- Rules, in order (each fills only what the ones above leave open):
--   L0 reviewed name table (v0.4): the name as written is in the table; a country-dependent row applies only when exactly one
--      of the table's funders for that name is in the paper's authors' countries.
--   L1 agency code (MEDLINE's GrantList agencies: "NIDDK NIH HHS", "NCIPC CDC HHS", "NHLBI HHS", "BLRD VA"): the first word is a
--      unit of the US agency the middle word names or of the department the last names (HHS, VA). Its one US owner that is
--      that agency or department, or their lineage descendant; else the agency named (an office with no record of its own,
--      "DRS NIH HHS", is NIH's); else, for "... VA", Veterans Affairs. A US owner outside that lineage is never taken ("CLC
--      NIH HHS" is NIH's Clinical Center, not the Cancer League of Colorado). It decides alone (final.py KEEP_PATHS).
--   L2 loose name: the loose key of the name is one funder's, and no ROR organisation outside that funder carries it.
--   L2b word order (round 5): the loose key's words in any order are one funder's, with L2's tests ("Inner Mongolia Autonomous
--      Region Natural Science Foundation" = "Natural Science Foundation of Inner Mongolia Autonomous Region").
--   L2c encoding damage (round 5): a name whose accented letters were lost ("Funda??o", "Ã§") matches one funder's name
--      letter for letter once both drop what isn't an ASCII letter (funder_skeleton_key), on 12+ letters.
--   L3 bracketed acronym: "Conselho Nacional de Pesquisa e Desenvolvimento Tecnológico (CNPq)": one funder in the authors'
--      countries owns the acronym, and the words before it share at least half their loose words with that funder's name.
--   L4 a small typo on a long name: edit distance 1 on loose keys of 15+ letters (2 on 25+), same first and last word, no Chinese
--      province or city changed (v0.5), one funder in
--      reach, in the authors' countries, and its key passes L2's tests.
--   L5 a funder named inside a longer string ("... Program through the National Research Foundation of Korea (NRF) funded
--      by ..."): the longest funder names (3+ words, 2 of them 3+ letters, one owner, not generic or held) found whole
--      inside the name; one family among them in the authors' countries (or with no country); the longest one's owner.
--      Not for piped names, and not when the word before the found name is a sub-national one ("Provincial", "City", ...):
--      the two wrong answers on the holdout (21 Nov), fixed after it was scored, so the holdout no longer measures them.
--      v0.2 guards, from the first blind 200 on this rule: not after "to" or a Chinese province or city name, not a generic
--      unit name (Department / Institute / Faculty ... of X), not a name that runs on "et de ..."; v0.3: nor "of <not a
--      country>", and a child record of the found body's family wins when its own words are in the string. Measured on a
--      fresh 200.
--      v0.5 (name-matcher-1123, 23 Nov, from the second blind 200's 37 answers that were not plainly right): lineage is ROR's,
--      not the family. funder_resolver_lineage(funder_id, ancestor_id) lists a funder's ancestors by ROR parent links (ROR's
--      parent rows and mirrored child rows, up to 4 steps), a programme filed under its body's ROR, and a programme with no
--      ROR under its body's (no-ror-funders' programme list, 19 Nov). The family table it replaces here was built from an
--      ancestor table that files NSFC under 37 ancestors, US DOE among them. (a) When one found body is a lineage descendant of
--      another found body, the descendant is the answer ("National Cancer Institute of the National Institutes of Health" ->
--      NCI). (b) A child replaces the found body only when it is the body's lineage descendant and the string carries every
--      word of one of its names that is not the body's (all, two at least; or all but one of three or more), more of them than
--      any other child carries, or its own one-word acronym ("..., FONCyT"). v0.3 took any record of the family on two shared
--      words of 4+ letters: 6 of the 8 wrong answers in the second blind 200. (c) An alias of a unit record that is
--      its host's name ("University of Texas" on "Department of Mechanical Engineering, University of Texas at Austin") is
--      not searched for.
--      Switch fl_settings.inside_parent_ok (Kyle's open question: does the parent count when the programme has its own
--      record?): true answers the body named; false withholds it when a programme or unit word is left over anywhere in the
--      string and no child record was found.

CREATE OR REPLACE TEMP VIEW fl_settings AS SELECT true inside_parent_ok;

CREATE OR REPLACE TEMP VIEW fl_open AS
SELECT m.mention_id, m.work_id, m.funder_name, m.name_key nk, funder_loose_key(m.funder_name) lk
FROM funder_mentions m JOIN funder_mention_resolution r ON r.mention_id = m.mention_id
WHERE r.funder_id IS NULL AND r.hold_reason IS NULL AND m.name_key IS NOT NULL AND m.name_key <> '';

CREATE OR REPLACE TEMP VIEW fl_loose_owners AS
SELECT loose_key, count(DISTINCT funder_id) owners, max(funder_id) funder_id FROM funder_resolver_loose_names
WHERE loose_key IS NOT NULL AND loose_key <> '' GROUP BY loose_key;

CREATE OR REPLACE TEMP VIEW fl_name_owners AS
SELECT name_key, count(DISTINCT funder_id) owners, max(funder_id) funder_id,
 length(name_key) - length(replace(name_key, ' ', '')) + 1 ntok, split_part(name_key, ' ', 1) first_tok
FROM funder_resolver_names WHERE name_key <> '' GROUP BY name_key;

CREATE OR REPLACE TEMP VIEW fl_clean_loose AS
-- loose keys that may link alone: one funder owns it, no other ROR organisation carries it, 2+ words, not generic
SELECT lo.loose_key, lo.funder_id
FROM fl_loose_owners lo JOIN funder_resolver_catalogue c ON c.funder_id = lo.funder_id
WHERE lo.owners = 1 AND instr(lo.loose_key, ' ') > 0
 AND NOT EXISTS (SELECT 1 FROM funder_resolver_ror_loose r WHERE r.loose_key = lo.loose_key AND (c.ror_key IS NULL OR r.ror_key <> c.ror_key))
 AND NOT regexp_like(lo.loose_key, '^(research|development|technology|science|innovation|basic|applied|fund|funding|support|program|programme|project|foundation|council|ministry|national|university|institute|agency|government|department|grant|state|key|natural)( (research|development|technology|science|innovation|basic|applied|fund|funding|support|program|programme|project|foundation|council|ministry|national|university|institute|agency|government|department|grant|state|key|natural))*$');

CREATE OR REPLACE TEMP VIEW fl_table AS
WITH k AS (SELECT o.mention_id, o.work_id, lower(regexp_replace(trim(o.funder_name), ' +', ' ')) rk FROM fl_open o),
g AS (SELECT k.mention_id, max(t.funder_id) funder_id FROM k JOIN funder_resolver_name_table t ON t.raw_key = k.rk AND t.country = '*'
      GROUP BY k.mention_id HAVING count(DISTINCT t.funder_id) = 1),
c AS (SELECT k.mention_id, max(t.funder_id) funder_id FROM k JOIN funder_resolver_name_table t ON t.raw_key = k.rk AND t.country <> '*'
      JOIN work_author_countries w ON w.work_id = k.work_id AND w.country_code = t.country
      GROUP BY k.mention_id HAVING count(DISTINCT t.funder_id) = 1)
SELECT coalesce(g.mention_id, c.mention_id) mention_id, coalesce(g.funder_id, c.funder_id) funder_id
FROM g FULL OUTER JOIN c ON c.mention_id = g.mention_id
JOIN funder_resolver_catalogue cat ON cat.funder_id = coalesce(g.funder_id, c.funder_id);

CREATE OR REPLACE TEMP VIEW fl_agency_codes AS
SELECT o.mention_id, regexp_extract(o.nk, '^([a-z][a-z0-9]{1,9})( (nih|cdc|fda|hrsa|samhsa|ahrq|acf|acl|cms|ihs|aspr|oash|ophs))? (hhs|va)$', 1) unit,
 nullif(regexp_extract(o.nk, '^([a-z][a-z0-9]{1,9})( (nih|cdc|fda|hrsa|samhsa|ahrq|acf|acl|cms|ihs|aspr|oash|ophs))? (hhs|va)$', 3), '') agency, regexp_extract(o.nk, '^([a-z][a-z0-9]{1,9})( (nih|cdc|fda|hrsa|samhsa|ahrq|acf|acl|cms|ihs|aspr|oash|ophs))? (hhs|va)$', 4) dept
FROM fl_open o WHERE regexp_like(o.nk, '^([a-z][a-z0-9]{1,9})( (nih|cdc|fda|hrsa|samhsa|ahrq|acf|acl|cms|ihs|aspr|oash|ophs))? (hhs|va)$');

CREATE OR REPLACE TEMP VIEW fl_us_owners AS
SELECT DISTINCT n.name_key, n.funder_id FROM funder_resolver_names n
JOIN funder_resolver_catalogue c ON c.funder_id = n.funder_id AND c.country_code = 'US';

-- what the unit must sit under: the agency's one US owner, and every US owner of the department's code
CREATE OR REPLACE TEMP VIEW fl_agency_anchors AS
SELECT a.mention_id, o.funder_id anchor, true is_agency FROM fl_agency_codes a
JOIN (SELECT name_key, max(funder_id) funder_id FROM fl_us_owners GROUP BY name_key HAVING count(*) = 1) o ON o.name_key = a.agency
UNION ALL
SELECT a.mention_id, o.funder_id, false FROM fl_agency_codes a JOIN fl_us_owners o ON o.name_key = a.dept;

CREATE OR REPLACE TEMP VIEW fl_agency AS
WITH unit AS (
 SELECT mention_id, max(funder_id) funder_id FROM (
  SELECT DISTINCT a.mention_id, o.funder_id FROM fl_agency_codes a JOIN fl_us_owners o ON o.name_key = a.unit
  JOIN fl_agency_anchors x ON x.mention_id = a.mention_id
  LEFT JOIN funder_resolver_lineage l ON l.funder_id = o.funder_id AND l.ancestor_id = x.anchor
  WHERE x.anchor = o.funder_id OR l.funder_id IS NOT NULL) u
 GROUP BY mention_id HAVING count(*) = 1),
agency AS (SELECT mention_id, max(anchor) funder_id FROM fl_agency_anchors WHERE is_agency GROUP BY mention_id),
va AS (SELECT max(funder_id) funder_id FROM fl_us_owners WHERE name_key = 'va' HAVING count(*) = 1)
SELECT a.mention_id, coalesce(u.funder_id, g.funder_id, v.funder_id) funder_id
FROM fl_agency_codes a LEFT JOIN unit u ON u.mention_id = a.mention_id LEFT JOIN agency g ON g.mention_id = a.mention_id
LEFT JOIN va v ON a.dept = 'va'
WHERE coalesce(u.funder_id, g.funder_id, v.funder_id) IS NOT NULL;

CREATE OR REPLACE TEMP VIEW fl_loose AS
SELECT o.mention_id, l.funder_id
FROM fl_open o JOIN fl_clean_loose l ON l.loose_key = o.lk
WHERE NOT EXISTS (SELECT 1 FROM funder_resolver_holds h WHERE h.name_key = o.nk);

CREATE OR REPLACE TEMP VIEW fl_order AS
WITH o AS (SELECT mention_id, nk, array_join(array_sort(array_distinct(split(lk, ' '))), ' ') ok FROM fl_open WHERE instr(lk, ' ') > 0),
n AS (SELECT array_join(array_sort(array_distinct(split(loose_key, ' '))), ' ') ok, count(DISTINCT funder_id) owners, max(funder_id) funder_id
      FROM funder_resolver_loose_names WHERE instr(loose_key, ' ') > 0 GROUP BY 1),
r AS (SELECT DISTINCT array_join(array_sort(array_distinct(split(loose_key, ' '))), ' ') ok, ror_key FROM funder_resolver_ror_loose
      WHERE instr(loose_key, ' ') > 0)
SELECT o.mention_id, n.funder_id FROM o JOIN n ON n.ok = o.ok AND n.owners = 1
JOIN funder_resolver_catalogue c ON c.funder_id = n.funder_id
WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.ok = o.ok AND (c.ror_key IS NULL OR r.ror_key <> c.ror_key))
 AND NOT EXISTS (SELECT 1 FROM funder_resolver_holds h WHERE h.name_key = o.nk)
 AND NOT regexp_like(o.ok, '^(research|development|technology|science|innovation|basic|applied|fund|funding|support|program|programme|project|foundation|council|ministry|national|university|institute|agency|government|department|grant|state|key|natural)( (research|development|technology|science|innovation|basic|applied|fund|funding|support|program|programme|project|foundation|council|ministry|national|university|institute|agency|government|department|grant|state|key|natural))*$');

CREATE OR REPLACE TEMP VIEW fl_skeleton AS
WITH o AS (SELECT mention_id, nk, funder_skeleton_key(funder_name) sk FROM fl_open
           WHERE regexp_like(funder_name, '[A-Za-z][?]+[A-Za-z]|[?][?]|Ã.|Â|â€')),
s AS (SELECT sk, count(DISTINCT funder_id) owners, max(funder_id) funder_id
      FROM (SELECT funder_skeleton_key(raw_key) sk, funder_id FROM funder_resolver_names) x GROUP BY sk)
SELECT o.mention_id, s.funder_id FROM o JOIN s ON s.sk = o.sk AND s.owners = 1
WHERE length(o.sk) >= 12 AND NOT EXISTS (SELECT 1 FROM funder_resolver_holds h WHERE h.name_key = o.nk);

CREATE OR REPLACE TEMP VIEW fl_bracket AS
WITH b AS (
 SELECT o.mention_id, o.work_id, lower(regexp_extract(o.funder_name, '[(]([A-Za-z][A-Za-z0-9&-]{1,9})[)][^A-Za-z0-9]*$', 1)) acr,
  funder_loose_key(regexp_replace(o.funder_name, '[(]([A-Za-z][A-Za-z0-9&-]{1,9})[)][^A-Za-z0-9]*$', '')) rest
 FROM fl_open o WHERE regexp_like(o.funder_name, '[(][A-Za-z][A-Za-z0-9&-]{1,9}[)][^A-Za-z0-9]*$')),
c AS (
 SELECT DISTINCT b.mention_id, b.rest, n.funder_id FROM b
 JOIN funder_resolver_names n ON n.name_key = b.acr
 JOIN funder_resolver_catalogue fc ON fc.funder_id = n.funder_id
 JOIN work_author_countries w ON w.work_id = b.work_id AND w.country_code = fc.country_code),
u AS (SELECT mention_id, max(funder_id) funder_id, max(rest) rest FROM c GROUP BY mention_id HAVING count(DISTINCT funder_id) = 1),
ov AS (
 SELECT u.mention_id, u.funder_id, max(size(array_intersect(split(u.rest, ' '), split(l.loose_key, ' '))) / greatest(size(split(u.rest, ' ')), 1)) share
 FROM u JOIN funder_resolver_loose_names l ON l.funder_id = u.funder_id GROUP BY u.mention_id, u.funder_id)
SELECT mention_id, funder_id FROM ov WHERE share >= 0.5;

CREATE OR REPLACE TEMP VIEW fl_typo AS
WITH c AS (
 SELECT o.mention_id, o.work_id, o.lk, l.funder_id, l.loose_key, levenshtein(o.lk, l.loose_key) d, length(o.lk) n
 FROM fl_open o JOIN fl_clean_loose l ON split_part(l.loose_key, ' ', 1) = split_part(o.lk, ' ', 1)
  -- v0.5: the last word must match too, so the edit-distance join runs at scale (1% sample: 73K candidate pairs, not
  -- 2.76M; it ran past the 420-second cap on dev in round 1). It keeps 1,274 of the 1,838 typo answers.
  AND regexp_extract(l.loose_key, '([^ ]+)$', 1) = regexp_extract(o.lk, '([^ ]+)$', 1)
  AND abs(length(l.loose_key) - length(o.lk)) <= 2
 WHERE length(o.lk) >= 15),
k0 AS (SELECT * FROM c WHERE d = 1 OR (d = 2 AND n >= 25)),
-- v0.5: a typo never changes a place. A word of the string that the funder's name lacks and that names a Chinese province or
-- city makes it another body: "Jiangxi" is not a typo for "Jiangsu", nor "Henan" for "Hainan", nor "Hubei" for "Hebei" (12% of
-- typo answers on the 1% sample, 20% on the frozen cut; 3 of the 11 typo links in the cut's blind 200, all wrong). A broader
-- "no real word" test was tried and dropped: nearly every word is in some ROR name ("Labor", "Agricultural").
kw AS (SELECT DISTINCT mention_id, funder_id, w FROM (SELECT mention_id, funder_id, explode(array_except(split(lk, ' '), split(loose_key, ' '))) w FROM k0) x),
k AS (SELECT k0.* FROM k0 WHERE NOT EXISTS (SELECT 1 FROM kw WHERE kw.mention_id = k0.mention_id AND kw.funder_id = k0.funder_id
  AND kw.w IN ('anhui', 'fujian', 'gansu', 'guangdong', 'guangxi', 'guizhou', 'hainan', 'hebei', 'heilongjiang', 'henan', 'hubei', 'hunan',
   'jiangsu', 'jiangxi', 'jilin', 'liaoning', 'ningxia', 'qinghai', 'shaanxi', 'shandong', 'shanxi', 'sichuan', 'yunnan', 'zhejiang',
   'xinjiang', 'tibet', 'xizang', 'mongolia', 'beijing', 'tianjin', 'shanghai', 'chongqing', 'shenzhen', 'guangzhou', 'wuhan', 'chengdu',
   'hangzhou', 'nanjing', 'xian', 'yangzhou', 'suzhou', 'wuxi', 'changzhou', 'xiamen', 'qingdao', 'dalian', 'shenyang', 'harbin',
   'changsha', 'zhengzhou', 'jinan', 'hefei', 'nanchang', 'fuzhou', 'kunming', 'guiyang', 'lanzhou', 'nanning', 'haikou', 'taiyuan',
   'ningbo', 'wenzhou', 'foshan', 'zhuhai', 'yantai', 'weifang', 'luoyang', 'xuzhou', 'nantong', 'taizhou', 'jiaxing', 'shaoxing'))),
u AS (SELECT mention_id, max(work_id) work_id, max(funder_id) funder_id FROM k GROUP BY mention_id HAVING count(DISTINCT funder_id) = 1)
SELECT u.mention_id, u.funder_id FROM u JOIN funder_resolver_catalogue c ON c.funder_id = u.funder_id
WHERE EXISTS (SELECT 1 FROM work_author_countries w WHERE w.work_id = u.work_id AND w.country_code = c.country_code);

CREATE OR REPLACE TEMP VIEW fl_inside AS
WITH t AS (
 -- a piped name ("HHS | NIH | National Cancer Institute") is the hierarchy rule's to read, by its last part: never searched inside
 SELECT mention_id, work_id, nk, lk, explode(array_distinct(split(nk, ' '))) tok FROM fl_open
 WHERE size(split(nk, ' ')) >= 4 AND NOT regexp_like(funder_name, '[|∣¦｜]')),
h0 AS (
 SELECT DISTINCT t.mention_id, t.work_id, t.nk, t.lk, ow.name_key, ow.funder_id,
  -- v0.3: "Moscow State University of Civil Engineering" is not Moscow State University: a found name that runs on with "of"
  -- names a longer body, unless what follows is a country ("... Central Universities of China"); v0.5: see h
  regexp_like(substring(concat(' ', t.nk, ' '), instr(concat(' ', t.nk, ' '), concat(' ', ow.name_key, ' ')) + length(ow.name_key) + 1), '^ (of|de|del|della|des|du|di|der) ')
   AND NOT regexp_like(substring(concat(' ', t.nk, ' '), instr(concat(' ', t.nk, ' '), concat(' ', ow.name_key, ' ')) + length(ow.name_key) + 1), '^ (of|de|del|della|des|du|di|der) (china|peoples|republic|korea|japan|india|iran|taiwan|brazil|russia|russian|canada|australia|germany|france|italy|spain|poland|turkey|thailand|vietnam|malaysia|indonesia|pakistan|egypt|mexico|chile|argentina|colombia|portugal|greece|sweden|norway|finland|denmark|netherlands|belgium|switzerland|austria|czech|hungary|romania|ukraine|israel|singapore|saudi|nigeria|south|united|usa|uk|us|america|europe|european) ') of_runon,
  regexp_extract(substring(concat(' ', t.nk, ' '), instr(concat(' ', t.nk, ' '), concat(' ', ow.name_key, ' ')) + length(ow.name_key) + 1), '^ (?:of|de|del|della|des|du|di|der) (.*)$', 1) after_of
 FROM t JOIN fl_name_owners ow ON ow.first_tok = t.tok AND ow.owners = 1 AND ow.ntok >= 3
 WHERE regexp_count(ow.name_key, '[^ ]{3,}') >= 2 AND ow.name_key <> t.nk
  AND instr(concat(' ', t.nk, ' '), concat(' ', ow.name_key, ' ')) > 0
  -- a sub-national word right before the name makes it another body: "Liaoning Provincial Natural Science Foundation of China"
  -- is Liaoning's foundation, not NSFC
  AND regexp_extract(trim(substring(concat(' ', t.nk, ' '), 1, instr(concat(' ', t.nk, ' '), concat(' ', ow.name_key, ' ')))), '([^ ]+)$', 1)
      NOT IN ('provincial', 'province', 'municipal', 'municipality', 'city', 'county', 'regional', 'prefectural', 'prefecture',
              'district', 'state', 'local', 'autonomous', 'to',
              'anhui', 'fujian', 'gansu', 'guangdong', 'guangxi', 'guizhou', 'hainan', 'hebei', 'heilongjiang', 'henan', 'hubei',
              'hunan', 'jiangsu', 'jiangxi', 'jilin', 'liaoning', 'ningxia', 'qinghai', 'shaanxi', 'shandong', 'shanxi', 'sichuan',
              'yunnan', 'zhejiang', 'xinjiang', 'tibet', 'xizang', 'mongolia', 'beijing', 'tianjin', 'shanghai', 'chongqing',
              'shenzhen', 'guangzhou', 'wuhan', 'chengdu', 'hangzhou', 'nanjing', 'xian')
  -- v0.2 (after the first blind 200, 21 Nov): a generic unit name ("Department of Emergency Medicine", "Institute of
  -- Pharmacy") names a unit of some institution, whichever one record happens to carry it; and a found name that runs on
  -- into a longer French name ("Agence Nationale de la Recherche et de la Technologie" is ANRT, not ANR) is another body
  AND split_part(ow.name_key, ' ', 1) NOT IN ('department', 'institute', 'faculty', 'school', 'college', 'center', 'centre', 'division',
              'laboratory', 'office')
  AND NOT regexp_like(substring(concat(' ', t.nk, ' '), instr(concat(' ', t.nk, ' '), concat(' ', ow.name_key, ' ')) + length(ow.name_key) + 1),
              '^ et (de|du|des|la) ')
  AND NOT EXISTS (SELECT 1 FROM funder_resolver_holds hd WHERE hd.name_key = ow.name_key)
  -- v0.5 (c): a unit record's alias that is its host's name names the host: the alias sits inside the unit's own name after
  -- its first word, and starts as an institution's name does
  AND NOT EXISTS (SELECT 1 FROM funder_resolver_catalogue hc WHERE hc.funder_id = ow.funder_id AND instr(hc.display_key, ow.name_key) > 1
              AND split_part(hc.display_key, ' ', 1) IN ('department', 'institute', 'faculty', 'school', 'college', 'center', 'centre',
                  'division', 'laboratory', 'office', 'unit', 'program', 'programme')
              AND split_part(ow.name_key, ' ', 1) IN ('university', 'universidad', 'universidade', 'universite', 'universita', 'universitat',
                  'universiteit', 'college', 'academy', 'hospital', 'school'))
  AND NOT regexp_like(ow.name_key, '^(research|development|technology|science|innovation|basic|applied|and|for|of|fund|funding|support|program|programme|project|projects|foundation|council|ministry|national|university|institute|agency|government|department|the|key|state|natural|grant)( (research|development|technology|science|innovation|basic|applied|and|for|of|fund|funding|support|program|programme|project|projects|foundation|council|ministry|national|university|institute|agency|government|department|the|key|state|natural|grant))*$')),
-- v0.5: the "of" guard yields when what follows "of" is the found name of the body's own lineage parent ("National Cancer
-- Institute of the National Institutes of Health" names NCI, a unit of the NIH)
ofp AS (SELECT DISTINCT m.mention_id, m.funder_id, m.name_key FROM h0 m JOIN h0 a ON a.mention_id = m.mention_id
  JOIN funder_resolver_lineage l ON l.funder_id = m.funder_id AND l.ancestor_id = a.funder_id
  WHERE m.of_runon AND instr(concat(m.after_of, ' '), concat(a.name_key, ' ')) = 1),
h AS (SELECT h0.* FROM h0 WHERE NOT h0.of_runon
  OR EXISTS (SELECT 1 FROM ofp WHERE ofp.mention_id = h0.mention_id AND ofp.funder_id = h0.funder_id AND ofp.name_key = h0.name_key)),
mx AS (SELECT h.* FROM h WHERE NOT EXISTS (SELECT 1 FROM h h2 WHERE h2.mention_id = h.mention_id AND h2.name_key <> h.name_key
        AND instr(concat(' ', h2.name_key, ' '), concat(' ', h.name_key, ' ')) > 0)),
ok AS (
 SELECT mx.*, c.family_id FROM mx JOIN funder_resolver_catalogue c ON c.funder_id = mx.funder_id
 WHERE c.country_code IS NULL OR trim(c.country_code) = ''
  OR EXISTS (SELECT 1 FROM work_author_countries w WHERE w.work_id = mx.work_id AND w.country_code = c.country_code)),
cand AS (SELECT * FROM ok),
-- v0.5 (a): the most specific body named. A found body gives way to a found lineage descendant of it (not when each is
-- filed as the other's ancestor).
gw AS (SELECT DISTINCT c.mention_id, c.funder_id FROM cand c JOIN cand d ON d.mention_id = c.mention_id
  JOIN funder_resolver_lineage l ON l.funder_id = d.funder_id AND l.ancestor_id = c.funder_id
  LEFT JOIN funder_resolver_lineage r ON r.funder_id = c.funder_id AND r.ancestor_id = d.funder_id
  WHERE r.funder_id IS NULL),
spec0 AS (SELECT c.* FROM cand c WHERE NOT EXISTS (SELECT 1 FROM gw WHERE gw.mention_id = c.mention_id AND gw.funder_id = c.funder_id)),
-- one family among the bodies left once each has given way to a found descendant (a parent and its child in two families
-- leave the child alone)
fam AS (SELECT mention_id FROM spec0 GROUP BY mention_id HAVING count(DISTINCT family_id) = 1),
spec AS (SELECT s.* FROM spec0 s JOIN fam ON fam.mention_id = s.mention_id),
-- the longest name found; on a tie the lower funder id, so the funder and its name come from one row on every engine
pick AS (SELECT mention_id, work_id, nk, lk, funder_id, name_key FROM (
  SELECT spec.*, row_number() OVER (PARTITION BY mention_id ORDER BY length(name_key) DESC, funder_id, name_key) rn FROM spec) x
 WHERE rn = 1),
-- v0.5 (b): a child of the picked body named in the string. The child's own words are the words (3+ letters) of one of its
-- names that are not the picked body's: not in its display name, not in the name found, not one of its one-word names
-- (acronyms). The string must carry all of them, two at least, or all but one when it carries three or more; and the child
-- must carry more of the string's words than any other child does. Or its own one-word name (an acronym of 4+ letters no other
-- funder has) is a word of the string ("..., FONCyT").
pw AS (SELECT DISTINCT mention_id, w FROM (
  SELECT p.mention_id, explode(split(concat_ws(' ', funder_loose_key(p.name_key), funder_loose_key(c.display_key)), ' ')) w
  FROM pick p JOIN funder_resolver_catalogue c ON c.funder_id = p.funder_id
  UNION ALL
  SELECT p.mention_id, n.loose_key FROM pick p JOIN funder_resolver_loose_names n ON n.funder_id = p.funder_id WHERE instr(n.loose_key, ' ') = 0) x),
cn AS (SELECT p.mention_id, p.lk, l.funder_id child_id, n.loose_key ck
 FROM pick p JOIN funder_resolver_lineage l ON l.ancestor_id = p.funder_id
 JOIN funder_resolver_catalogue c ON c.funder_id = l.funder_id
 JOIN funder_resolver_loose_names n ON n.funder_id = l.funder_id
 WHERE c.country_code IS NULL OR trim(c.country_code) = ''
  OR EXISTS (SELECT 1 FROM work_author_countries w WHERE w.work_id = p.work_id AND w.country_code = c.country_code)),
cwd AS (SELECT DISTINCT mention_id, lk, child_id, ck, w FROM (SELECT mention_id, lk, child_id, ck, explode(split(ck, ' ')) w FROM cn) x
 WHERE length(w) >= 3 AND NOT EXISTS (SELECT 1 FROM pw WHERE pw.mention_id = x.mention_id AND pw.w = x.w)),
cov AS (SELECT mention_id, child_id, ck, count(*) k, sum(CASE WHEN instr(concat(' ', lk, ' '), concat(' ', w, ' ')) > 0 THEN 1 ELSE 0 END) hit
 FROM cwd GROUP BY mention_id, child_id, ck),
acr AS (SELECT p.mention_id, l.funder_id child_id FROM pick p JOIN funder_resolver_lineage l ON l.ancestor_id = p.funder_id
 JOIN fl_name_owners o ON o.funder_id = l.funder_id AND o.owners = 1 AND o.ntok = 1 AND length(o.name_key) >= 4
 JOIN funder_resolver_catalogue c ON c.funder_id = l.funder_id
 WHERE instr(concat(' ', p.nk, ' '), concat(' ', o.name_key, ' ')) > 0
  AND (c.country_code IS NULL OR trim(c.country_code) = ''
   OR EXISTS (SELECT 1 FROM work_author_countries w WHERE w.work_id = p.work_id AND w.country_code = c.country_code))),
named AS (SELECT mention_id, child_id, hit k FROM cov WHERE (k >= 2 AND hit = k) OR (hit >= 3 AND hit = k - 1)
 UNION ALL SELECT mention_id, child_id, 1 k FROM acr),
best AS (SELECT mention_id, max(k) k FROM named GROUP BY mention_id),
child AS (SELECT n.mention_id, max(n.child_id) child_id FROM named n JOIN best b ON b.mention_id = n.mention_id AND n.k = b.k
          WHERE NOT EXISTS (SELECT 1 FROM cov o WHERE o.mention_id = n.mention_id AND o.child_id <> n.child_id AND o.hit >= n.k)
          GROUP BY n.mention_id HAVING count(DISTINCT n.child_id) = 1),
-- the switch: with inside_parent_ok false, a programme or unit word anywhere in the string that is not in the picked body's
-- names withholds the body unless a child was found (it then gets no answer and no hold reason). Measured 23 Nov: it does not
-- lift strict precision (84 of a blind 200 kept, 88.1% right); ship review O2 narrows it to child answers only.
lw AS (SELECT DISTINCT mention_id FROM (SELECT p.mention_id, explode(split(p.lk, ' ')) w FROM pick p) x
 WHERE w IN ('program', 'programme', 'project', 'plan', 'scheme', 'talent', 'team', 'group', 'laboratory', 'lab', 'center', 'centre',
      'institute', 'faculty', 'department', 'school', 'college', 'office', 'division', 'initiative', 'fellowship', 'scholar',
      'scholarship', 'fund', 'foundation', 'committee', 'hospital', 'unit', 'station', 'platform', 'joint', 'special')
  AND NOT EXISTS (SELECT 1 FROM pw WHERE pw.mention_id = x.mention_id AND pw.w = x.w))
SELECT p.mention_id, coalesce(ch.child_id, p.funder_id) funder_id, ch.child_id IS NOT NULL by_child, lw.mention_id IS NOT NULL leftover
FROM pick p LEFT JOIN child ch ON ch.mention_id = p.mention_id LEFT JOIN lw ON lw.mention_id = p.mention_id
CROSS JOIN fl_settings s
WHERE s.inside_parent_ok OR ch.child_id IS NOT NULL OR lw.mention_id IS NULL;

CREATE OR REPLACE TEMP VIEW funder_mention_resolution_loose AS
SELECT r.mention_id, r.source, r.record_id, r.work_id,
 coalesce(r.funder_id, nt.funder_id, a.funder_id, l.funder_id, wo.funder_id, sk.funder_id, b.funder_id, t.funder_id, i.funder_id) funder_id,
 CASE WHEN r.funder_id IS NOT NULL THEN r.resolution_path WHEN nt.funder_id IS NOT NULL THEN 'name table' WHEN a.funder_id IS NOT NULL THEN 'agency code'
      WHEN l.funder_id IS NOT NULL THEN 'loose name' WHEN wo.funder_id IS NOT NULL THEN 'word order'
      WHEN sk.funder_id IS NOT NULL THEN 'encoding damage' WHEN b.funder_id IS NOT NULL THEN 'bracketed acronym'
      WHEN t.funder_id IS NOT NULL THEN 'typo' WHEN i.funder_id IS NOT NULL THEN 'named inside' END resolution_path,
 r.hold_reason, r.confirmed_by,
 -- the first pass's evidence, unchanged, for the readers that read it (the DataCite reader reads the name and ROR answers)
 r.name_funder_id, r.name_rule, r.name_hold, r.grant_prefix_funder_id, r.tiebreak_funder_id, r.starts_funder_id, r.ror_funder_id
FROM funder_mention_resolution r
LEFT JOIN fl_table nt ON nt.mention_id = r.mention_id
LEFT JOIN fl_agency a ON a.mention_id = r.mention_id
LEFT JOIN fl_loose l ON l.mention_id = r.mention_id
LEFT JOIN fl_order wo ON wo.mention_id = r.mention_id
LEFT JOIN fl_skeleton sk ON sk.mention_id = r.mention_id
LEFT JOIN fl_bracket b ON b.mention_id = r.mention_id
LEFT JOIN fl_typo t ON t.mention_id = r.mention_id
LEFT JOIN fl_inside i ON i.mention_id = r.mention_id;
