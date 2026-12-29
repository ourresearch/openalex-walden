-- Map_Work_Ids 2/3, the location matcher: same-page twins (oxjob #2026, Casey 2026-11-14). A repository record whose landing page
-- already sits on exactly one work at __V__, through that work's repository or MAG copy, and whose title is the work's title, is
-- that copy again under a new record id: a renamed OAI feed (oai:repositorio.itesm.mx:11285/623579 -> oai:repositorio.tec.mx:11285/623579,
-- one handle), a second feed of the same repository, or the repository's own record of a page MAG crawled (Persée, Banco de la
-- República, ORA). decisions.sql binds the record to that work where the model would mint (layer page_bind). Scope = what #2026
-- measured on the live nights 11-03..11-14 (Casey: "limit it to the scope we have seen, such as repos"): 5,363 records the matcher
-- minted, 22 of 22 read the same repository object; the type veto and Qwen's doubt kept them apart. The page is folded the way
-- keys.sql folds it; doi.org pages are identifiers (keys.sql 'd:'), not pages.
-- Same handle (oxjob #954, ZD 29250, 2026-12-20): a page is one form of the record's address; its handle is the address itself.
-- A record whose page is no work's page but carries a handle (hdl.handle.net/X/N, or .../handle/X/N on any host) that sits on
-- exactly one work, through that work's repository or MAG copy page, under the same title, is that copy again: the repository
-- moved host (dspace.uib.es/xmlui/handle/11201/N -> hdl.handle.net/11201/N) or its feed names the handle resolver while MAG
-- kept the repository's own page (publicatt.unicatt.it/handle/10807/N). Replay of the live nights 11-15..12-20 (handles read
-- from locations_mapped on 20 Dec): 32,982 records the model minted had such a copy (19,805 of them on 12-06, UniCatt's
-- first harvest); 65 of 65 sampled were the same object (40 at random, 25 Qwen had declined). Where the model bound such a
-- record, it chose that copy for 364,297 of 375,307; the rest went to another copy of the same item. A model bind is never
-- overridden. Placeholder prefixes are no address: one shorter than 4 characters, or one of the six numbers found on 6 to
-- 2,354 unrelated hosts (123456789 is DSpace's default), never binds. A record the page rule binds is not looked at again,
-- so a record has at most one row here. Dry run on night 12-20's inputs: the page rows unchanged (408), 4 handle rows, 3 of
-- them the model's own binds. Revert: drop the sh / shh / kh / oneh / heldh CTEs and the UNION ALL.
-- Same handle, related title (oxjob #954, ZD 29250, 2026-12-22): the handle names the object; the title only guards
-- against a reused handle. So the handle arm also binds when the work's title is one half of the record's bilingual
-- 'English title [Título en español]' (Scopus records re-deposited by ITM: 31 of its 41 held copies whose title
-- differs), or when one title is the other plus more words, the shorter at least 25 characters ('Approach to M-learning
-- acceptance among university students' + ': An integrated model of TPB and TAM'). Replay of the live nights
-- 11-15..12-22 (records the model minted whose page handle sits on exactly one older work through its repo / MAG page):
-- 21,276 equal titles (the rule above), 404 more with this one (200 work title a prefix, 174 record title a prefix,
-- 30 bracket halves; ~40 hosts), 15,813 other titles left to the model. Revert: drop nta / ntb and the four ORs below.
CREATE OR REPLACE TABLE openalex.works.location_work_match_pages AS
WITH s AS (
  SELECT s.seed_id, f.nt, regexp_replace(regexp_replace(lower(r.landing_page_url), '^https?://(www\\.)?', ''), '/+$', '') AS page,
    r.title
  FROM openalex.works.location_work_match_seeds s
  JOIN openalex.works.location_work_match_records r
    ON r.provenance = s.provenance AND r.native_id_namespace = s.native_id_namespace AND r.native_id = s.native_id
  JOIN openalex.works.location_work_match_seed_feat f ON f.seed_id = s.seed_id
  WHERE s.provenance = 'repo' AND f.nt IS NOT NULL AND NOT lower(r.landing_page_url) RLIKE '^https?://(dx\\.)?doi\\.org/'
),
sp AS (SELECT * FROM s WHERE page RLIKE '^[^/]+/.+'),
k AS (
  SELECT f.id, substr(t.k, 3) AS page
  FROM openalex.works.location_work_match_keys f LATERAL VIEW explode(f.keys) t AS k
  WHERE t.k IN (SELECT concat('u:', page) FROM sp)
),
one AS (SELECT page, min(id) AS work_id FROM k GROUP BY page HAVING count(DISTINCT id) = 1),
held AS (
  SELECT o.page, o.work_id
  FROM one o
  JOIN (SELECT id, locations FROM openalex.works.openalex_works VERSION AS OF __V__ WHERE id IN (SELECT work_id FROM one)) w
    ON w.id = o.work_id
  WHERE exists(w.locations, l -> l.provenance IN ('repo', 'mag')
    AND regexp_replace(regexp_replace(lower(l.landing_page_url), '^https?://(www\\.)?', ''), '/+$', '') = o.page)
),
pg AS (
  SELECT sp.seed_id, h.work_id, sp.page
  FROM sp
  JOIN held h ON h.page = sp.page
  JOIN openalex.works.location_work_match_keys f ON f.id = h.work_id AND f.nt = sp.nt
),
-- oxjob #954: the handle a folded page names (none: ''); the same expression reads records, keys and the works' copies
sh AS (
  SELECT seed_id, nt, regexp_extract(page, '(?:^hdl\\.handle\\.net|/handle)/([0-9]+(?:\\.[0-9]+)*/[0-9]+)(?:[/?#]|$)', 1) AS hdl,
    -- the two halves of a bilingual 'title [title]', folded as keys.sql folds nt (none: NULL)
    nullif(trim(regexp_replace(lower(translate(regexp_replace(coalesce(regexp_extract(title, '^(.+?)\\s*\\[(.+)\\]\\s*$', 1), ''), '<[^>]+>', ' '),
      'ÁÀÂÄÃÅÇÉÈÊËÍÌÎÏÑÓÒÔÖÕØÚÙÛÜÝáàâäãåçéèêëíìîïñóòôöõøúùûüýÿ',
      'AAAAAACEEEEIIIINOOOOOOUUUUYaaaaaaceeeeiiiinoooooouuuuyy')), '[^\\p{L}\\p{N}]+', ' ')), '') AS nta,
    nullif(trim(regexp_replace(lower(translate(regexp_replace(coalesce(regexp_extract(title, '^(.+?)\\s*\\[(.+)\\]\\s*$', 2), ''), '<[^>]+>', ' '),
      'ÁÀÂÄÃÅÇÉÈÊËÍÌÎÏÑÓÒÔÖÕØÚÙÛÜÝáàâäãåçéèêëíìîïñóòôöõøúùûüýÿ',
      'AAAAAACEEEEIIIINOOOOOOUUUUYaaaaaaceeeeiiiinoooooouuuuyy')), '[^\\p{L}\\p{N}]+', ' ')), '') AS ntb
  FROM s
  WHERE seed_id NOT IN (SELECT seed_id FROM pg)
),
shh AS (
  SELECT * FROM sh
  WHERE length(split_part(hdl, '/', 1)) >= 4
    AND split_part(hdl, '/', 1) NOT IN ('123456789', '987654321', '12345', '1234', '2010', '1001')
),
kh AS (
  SELECT DISTINCT f.id, regexp_extract(substr(t.k, 3), '(?:^hdl\\.handle\\.net|/handle)/([0-9]+(?:\\.[0-9]+)*/[0-9]+)(?:[/?#]|$)', 1) AS hdl
  FROM openalex.works.location_work_match_keys f LATERAL VIEW explode(f.keys) t AS k
  WHERE t.k LIKE 'u:hdl.handle.net/%' OR t.k LIKE 'u:%/handle/%'
),
oneh AS (
  SELECT hdl, min(id) AS work_id FROM kh WHERE hdl IN (SELECT hdl FROM shh) GROUP BY hdl HAVING count(DISTINCT id) = 1
),
heldh AS (
  SELECT o.hdl, o.work_id
  FROM oneh o
  JOIN (SELECT id, locations FROM openalex.works.openalex_works VERSION AS OF __V__ WHERE id IN (SELECT work_id FROM oneh)) w
    ON w.id = o.work_id
  WHERE exists(w.locations, l -> l.provenance IN ('repo', 'mag')
    AND regexp_extract(regexp_replace(regexp_replace(lower(l.landing_page_url), '^https?://(www\\.)?', ''), '/+$', ''),
          '(?:^hdl\\.handle\\.net|/handle)/([0-9]+(?:\\.[0-9]+)*/[0-9]+)(?:[/?#]|$)', 1) = o.hdl)
)
SELECT seed_id, work_id, page FROM pg
UNION ALL
SELECT shh.seed_id, h.work_id, concat('hdl:', shh.hdl) AS page
FROM shh
JOIN heldh h ON h.hdl = shh.hdl
JOIN openalex.works.location_work_match_keys f ON f.id = h.work_id
  AND (f.nt = shh.nt OR f.nt = shh.nta OR f.nt = shh.ntb
       OR (length(f.nt) >= 25 AND startswith(shh.nt, concat(f.nt, ' ')))
       OR (length(shh.nt) >= 25 AND startswith(f.nt, concat(shh.nt, ' '))))
;
SELECT count_if(page NOT LIKE 'hdl:%') AS same_page_seeds, count_if(page LIKE 'hdl:%') AS same_handle_seeds, count(DISTINCT work_id) AS works
FROM openalex.works.location_work_match_pages
