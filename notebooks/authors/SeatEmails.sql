-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### Author emails per seat, nightly inside Walden End 2 End (oxjob #3157)
-- MAGIC
-- MAGIC `openalex_restricted.author_emails.seat_emails`: one row per (seat, address), a seat being (`work_id`, `author_sequence`). Plain text and
-- MAGIC **internal only** (oxjob #3157): never add it, or any email field, to anything End 2 End syncs
-- MAGIC (ES, PostgreSQL, S3, snapshot). Seven sources, each rule blind-checked at 95/100 or better (oxjob #3157 EXPLORE) or, for
-- MAGIC source 7, measured against the other sources (oxjob #3620):
-- MAGIC 1. raw affiliation strings in `work_authors` (`seat_emails_s1`, rules own_named, shared_named, own_unnamed);
-- MAGIC 2. GROBID TEI header `<author>`/`<email>` (`seat_emails_s2`, rules tei_person with a name match, email_named); the store
-- MAGIC    `oxjob3157_tei_emails` was filled once from R2 (9 Dec, 100.4M TEIs); each night adds the TEIs parsed since from
-- MAGIC    `openalex.pdf.grobid_processing_results.xml_content`;
-- MAGIC 3. PDF correspondence lines (#736 / #3094, closed) and first pages (#3094 / #3027, `oxjob3094_byline_read`)
-- MAGIC    (`seat_emails_s3`, rules email_named, reader_named);
-- MAGIC 4. landing-page `citation_author_email` meta tags (`seat_emails_s4`, rule lp_author); the store `oxjob3157_lp_emails` was
-- MAGIC    filled once from `openalex.landing_page.meta_tags` (11 Dec) and each night adds the pages harvested since;
-- MAGIC 5. PMC JATS author `<email>` (`seat_emails_s5`, rules jats_direct, jats_corresp); store `oxjob3157_jats_emails`, filled by
-- MAGIC    `SeatEmailsJats.py` (first full read 11 Dec; blind draw 99/100);
-- MAGIC 6. addresses printed beside the authors on stored ScienceDirect, Atypon and Silverchair landing pages, and in the
-- MAGIC    correspondence line (Frontiers) or author list (MDPI) of those publishers' pages (`seat_emails_s6`);
-- MAGIC    store `oxjob3157_page_emails`, filled by `SeatEmailsPages.py` from the queue this notebook's last cell writes;
-- MAGIC 7. author emails in the LaTeX front matter of arXiv papers (`seat_emails_s7`, rules A_segment, A_single_author,
-- MAGIC    A_last_interleaved, B_block, C_thanks, L_local_part); store `oxjob3581_arxiv_latex`, filled monthly by the job
-- MAGIC    arXiv LaTeX (`ArxivLatex.py`).
-- MAGIC
-- MAGIC An address leaves once the newest stored copy of its page (sources 4 and 6) or article (sources 5 and 7) no longer shows it.
-- MAGIC Sources 4, 5, 6 and 7 are a second tier: they never move a pair a first-tier source ties (`z_seat_emails.sql` v2).
-- MAGIC Every table lives in catalog `openalex_restricted` (schema `author_emails`), whose grants are narrow: the catalog
-- MAGIC `openalex` grants reach too many principals for personal data. Reading is incremental (new TEIs, new pages); tying is
-- MAGIC rebuilt from current tables each night (a few minutes), so seats follow work merges. The delete list
-- MAGIC `seat_emails_suppress` (sha256 of the lowercased address) is obeyed at every store write and every tie, again at
-- MAGIC publish, and listed addresses are removed from evidence text. It is provisioned once, never created here: if it is
-- MAGIC missing, the run fails rather than run without it.
-- MAGIC The new table replaces the old one only if it didn't shrink more than 3% (`allow_large_change` = true passes a planned
-- MAGIC drop: `databricks jobs run-now --json '{"job_id": 616701029470182, "only": ["Seat_Emails"], "job_parameters":
-- MAGIC {"reason": "<oxjob>: <why>, <who>", "seat_emails_allow_large_change": "true"}}'`; End 2 End's max_concurrent_runs keeps it
-- MAGIC apart from the nightly). A leaf of End 2 End: nothing waits for it. Revert: `RESTORE TABLE
-- MAGIC openalex_restricted.author_emails.seat_emails TO VERSION AS OF <n>`, then at once re-apply the delete list to addresses
-- MAGIC and evidence (oxjob #3157 `work/access/suppress_add.py --reapply`); drop the task from `jobs/walden_end2end.yaml`.

-- COMMAND ----------

SELECT assert_true(CAST(:tei_lookback_days AS INT) BETWEEN 1 AND 120, 'TEI_LOOKBACK_DAYS_OUT_OF_RANGE')

-- COMMAND ----------

-- oxjob 3157 source 4: the landing-page email store (created once). Revert: DROP TABLE openalex_restricted.author_emails.oxjob3157_lp_emails.
CREATE TABLE IF NOT EXISTS openalex_restricted.author_emails.oxjob3157_lp_emails (
  file_key STRING, native_id STRING, native_id_namespace STRING, fetched_at TIMESTAMP, pos INT, author_idx BIGINT,
  author_name STRING, email STRING, n_page_authors BIGINT, n_page_email_tags BIGINT, reader_version STRING, read_at TIMESTAMP)
COMMENT 'oxjob #3157 source 4: citation_author_email meta tags of stored landing pages with the preceding citation_author (internal only, never served)'

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex_restricted.author_emails.oxjob3157_jats_emails (key string, etag string, pmcid string, version int,
  doi string, pmid string, n_authors int,
  authors array<struct<idx:int, given:string, family:string, emails:array<string>, how:string>>,
  n_corresp_emails int, error string, reader_version string, read_at timestamp)
COMMENT 'oxjob #3157 source 5: author emails in PMC JATS fronts (contrib <email>, or a one-address <corresp> the author points to); internal only, never served'

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex_restricted.author_emails.oxjob3157_page_emails (file_key string, work_id bigint, doi string,
  platform string, n_cands int, ties array<struct<seq:bigint, name:string, email:string, how:string>>, nbytes int, error string,
  reader_version string, read_at timestamp)
COMMENT 'oxjob #3157 source 6: author emails printed on stored landing pages, tied to seats; internal only, never served'

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex_restricted.author_emails.seat_emails_runs (run_at timestamp, n_rows bigint, n_works bigint,
  n_addresses bigint, rows_by_source map<string, bigint>, tei_store bigint, lp_store bigint, jats_store bigint)
COMMENT 'oxjob #3157: one row per seat_emails rebuild (counts only, no addresses)'

-- COMMAND ----------

-- #3157 source 2 step a: every PDF record with a stored GROBID TEI (R2 openalex-grobid-xml, key = docs.parsed-pdf id).
-- One row per TEI key; bucket = checkpoint unit of the reader (work/tei/dbx_read_tei.py).
-- Revert: DROP TABLE openalex_restricted.author_emails.oxjob3157_tei_candidates.
CREATE OR REPLACE TABLE openalex_restricted.author_emails.oxjob3157_tei_candidates AS
SELECT native_id, native_id_namespace,
  get(filter(ids, x -> x.namespace = 'docs.parsed-pdf').id, 0) AS tei_key,
  lower(get(filter(ids, x -> x.namespace = 'doi').id, 0)) AS doi,
  get(filter(ids, x -> x.namespace = 'pmh').id, 0) AS pmh,
  size(authors) AS n_authors,
  pmod(xxhash64(get(filter(ids, x -> x.namespace = 'docs.parsed-pdf').id, 0), 3157), 100) AS bucket
FROM openalex.works.locations_parsed
WHERE provenance = 'pdf' AND exists(ids, x -> x.namespace = 'docs.parsed-pdf')
QUALIFY row_number() OVER (PARTITION BY get(filter(ids, x -> x.namespace = 'docs.parsed-pdf').id, 0) ORDER BY native_id) = 1

-- COMMAND ----------

-- #3157 nightly refresh, step 1: read the author emails in the headers of GROBID TEIs parsed in the last CAST(:tei_lookback_days AS INT) days
-- that the store (openalex_restricted.author_emails.oxjob3157_tei_emails) doesn't hold yet. The TEI text comes from
-- openalex.pdf.grobid_processing_results.xml_content (no R2 fetch). Same output as work/tei/dbx_read_tei.py: on 38,168 TEIs
-- of 25 Nov both readers produced identical rows (names, emails, corresp, author index); loose_emails is left empty.
-- Revert: DELETE FROM openalex_restricted.author_emails.oxjob3157_tei_emails WHERE reader_version = 'tei-sql-v1'.
INSERT INTO openalex_restricted.author_emails.oxjob3157_tei_emails
  (native_id, tei_key, bucket, reader_version, n_header_authors, n_header_emails, authors, loose_emails, full_fetch, n_bytes, secs, error)
WITH src AS (
  SELECT concat(g.id, '.xml.gz') AS tei_key, g.native_id,
    CASE WHEN instr(g.xml_content, '<teiHeader') > 0 AND instr(g.xml_content, '</teiHeader>') > instr(g.xml_content, '<teiHeader')
      THEN substr(g.xml_content, instr(g.xml_content, '<teiHeader'), instr(g.xml_content, '</teiHeader>') - instr(g.xml_content, '<teiHeader')) END AS h
  FROM openalex.pdf.grobid_processing_results g
  WHERE g.created_date >= current_date() - make_dt_interval(CAST(:tei_lookback_days AS INT)) AND g.status LIKE 'success%'
    AND g.xml_content IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM openalex_restricted.author_emails.oxjob3157_tei_emails s WHERE s.tei_key = concat(g.id, '.xml.gz'))
),
au AS (
  SELECT tei_key, native_id, h, regexp_extract_all(h, '(?s)<author\\b[^>]*>.*?</author>', 0) AS auths FROM src
),
pa AS (
  SELECT tei_key, native_id, h, size(auths) AS n_header_authors,
    filter(transform(auths, (m, i) -> named_struct(
      'idx', i,
      'given', nullif(trim(replace(replace(replace(replace(replace(regexp_replace(
         regexp_extract(m, '(?s)<forename type="first">(.*?)</forename>', 1), '<[^>]+>', ''),
         '&lt;', '<'), '&gt;', '>'), '&quot;', '"'), '&apos;', ''''), '&amp;', '&')), ''),
      'middle', nullif(trim(replace(replace(replace(replace(replace(regexp_replace(
         regexp_extract(m, '(?s)<forename type="middle">(.*?)</forename>', 1), '<[^>]+>', ''),
         '&lt;', '<'), '&gt;', '>'), '&quot;', '"'), '&apos;', ''''), '&amp;', '&')), ''),
      'family', nullif(trim(replace(replace(replace(replace(replace(regexp_replace(
         regexp_extract(m, '(?s)<surname>(.*?)</surname>', 1), '<[^>]+>', ''),
         '&lt;', '<'), '&gt;', '>'), '&quot;', '"'), '&apos;', ''''), '&amp;', '&')), ''),
      'corresp', instr(regexp_extract(m, '<author\\b([^>]*)>', 1), 'role="corresp"') > 0,
      'emails', transform(regexp_extract_all(m, '(?s)<email>(.*?)</email>', 1), e -> lower(regexp_replace(
         replace(replace(replace(replace(replace(e, '&lt;', '<'), '&gt;', '>'), '&quot;', '"'), '&apos;', ''''), '&amp;', '&'),
         '^\\s+|\\s+$', '')))
    )), a -> size(a.emails) > 0) AS authors0,
    size(regexp_extract_all(h, '(?s)<email>(.*?)</email>', 1)) AS n_header_emails
  FROM au
), zl AS (SELECT coalesce(collect_set(email_sha256), array()) AS zs FROM openalex_restricted.author_emails.seat_emails_suppress),
pz AS (   -- the delete list: a listed address is never stored
  SELECT pa.*, filter(transform(authors0, a -> named_struct('idx', a.idx, 'given', a.given, 'middle', a.middle, 'family',
      a.family, 'corresp', a.corresp, 'emails', filter(a.emails, e -> NOT (size(zl.zs) > 0 AND (array_contains(zl.zs, sha2(regexp_replace(lower(e), '[._-]+$', ''), 256)) OR exists(regexp_extract_all(lower(e), '[a-z0-9._%+-]+@[a-z0-9-]+(\\.[a-z0-9-]+)*\\.[a-z]{2,}', 0), x -> exists(concat(array(x), regexp_extract_all(x, '(?=[._%+-]([a-z0-9][^@]*@.+))', 1)), c -> array_contains(zl.zs, sha2(regexp_replace(c, '[._-]+$', ''), 256))))))))),
    a -> size(a.emails) > 0) AS authors
  FROM pa CROSS JOIN zl
)
SELECT native_id, tei_key, CAST(pmod(xxhash64(tei_key, 3157), 100) AS INT) AS bucket, 'tei-sql-v1' AS reader_version,
  n_header_authors, n_header_emails, authors, CAST(array() AS ARRAY<STRING>) AS loose_emails, false AS full_fetch,
  CAST(length(h) AS BIGINT) AS n_bytes, CAST(NULL AS DOUBLE) AS secs, CASE WHEN h IS NULL THEN 'no_header' END AS error
FROM pz

-- COMMAND ----------

-- oxjob 3157 source 4 step a: citation_author_email meta tags of stored landing pages (openalex.landing_page.meta_tags,
-- every page's raw meta tags, harvested daily by notebooks/meta_tags/harvest_meta_tags.py), each with
-- the nearest preceding citation_author (Highwire convention; #3280 EXPLORE 1b: blind 99/100). Pages with no such tag
-- are not stored, nor are addresses on the delete list (seat_emails_suppress). Store = openalex_restricted.author_emails.oxjob3157_lp_emails, appended: a page already there is never read again.
-- AND m.fetched_at > (SELECT coalesce(max(fetched_at), TIMESTAMP'1900-01-01') - INTERVAL 14 DAYS FROM openalex_restricted.author_emails.oxjob3157_lp_emails WHERE fetched_at <= current_timestamp()) = '' reads every page (the full run); nightly it is
--   AND m.fetched_at > (SELECT coalesce(max(fetched_at), TIMESTAMP'1900-01-01') - INTERVAL 14 DAYS FROM openalex_restricted.author_emails.oxjob3157_lp_emails WHERE fetched_at <= current_timestamp())
-- (meta_tags is append-only by file_key, a new key per fetch; the 14-day overlap covers a harvest that lags or fails
-- for up to two weeks; the anti-join on file_key makes the overlap free of duplicates. shortcut: a historical meta_tags
-- backfill with old fetched_at needs one full read (SINCE = ''), ~2 min on X-Large).
-- Revert: DROP TABLE openalex_restricted.author_emails.oxjob3157_lp_emails (or DELETE ... WHERE read_at >= <run start>).
INSERT INTO openalex_restricted.author_emails.oxjob3157_lp_emails
WITH pg AS (
  SELECT m.file_key, m.native_id, m.native_id_namespace, m.fetched_at, m.meta_tags
  FROM openalex.landing_page.meta_tags m
  WHERE m.status = 'ok' AND exists(m.meta_tags, t -> lower(t) LIKE '%citation_author_email%') AND m.fetched_at > (SELECT coalesce(max(fetched_at), TIMESTAMP'1900-01-01') - INTERVAL 14 DAYS FROM openalex_restricted.author_emails.oxjob3157_lp_emails WHERE fetched_at <= current_timestamp())
    AND NOT EXISTS (SELECT 1 FROM openalex_restricted.author_emails.oxjob3157_lp_emails s WHERE s.file_key = m.file_key)
), t AS (
  SELECT file_key, native_id, native_id_namespace, fetched_at, pos,
         lower(regexp_extract(tag, '(?i)name\\s*=\\s*["\']([^"\']+)["\']', 1)) AS nm,
         coalesce(nullif(regexp_extract(tag, '(?i)content\\s*=\\s*"([^"]*)"', 1), ''),
                  regexp_extract(tag, '(?i)content\\s*=\\s*\'([^\']*)\'', 1)) AS content
  FROM pg LATERAL VIEW posexplode(meta_tags) e AS pos, tag
  WHERE tag RLIKE '(?i)name\\s*=\\s*["\'](citation_author|citation_author_email)["\']'
), a AS (
  SELECT *, sum(CASE WHEN nm = 'citation_author' THEN 1 ELSE 0 END) OVER (PARTITION BY file_key ORDER BY pos) AS author_idx,
         count_if(nm = 'citation_author') OVER (PARTITION BY file_key) AS n_page_authors,
         count_if(nm = 'citation_author_email') OVER (PARTITION BY file_key) AS n_page_email_tags
  FROM t
), au AS (
  SELECT file_key, author_idx, first(content) AS author_name FROM a WHERE nm = 'citation_author' GROUP BY 1, 2
), o AS (
SELECT e.file_key, e.native_id, e.native_id_namespace, e.fetched_at, e.pos, e.author_idx, au.author_name,
  regexp_replace(lower(regexp_replace(regexp_replace(e.content, '^\\s*(?i:mailto:)?\\s*', ''), '\\s+$', '')), '[._-]+$', '') AS email,
  e.n_page_authors, e.n_page_email_tags, 'lp-meta-v1' AS reader_version, current_timestamp() AS read_at
FROM a e LEFT JOIN au ON au.file_key = e.file_key AND au.author_idx = e.author_idx
WHERE e.nm = 'citation_author_email'
), zl AS (SELECT coalesce(collect_set(email_sha256), array()) AS zs FROM openalex_restricted.author_emails.seat_emails_suppress)
SELECT o.* FROM o CROSS JOIN zl   -- the delete list: a listed address is never stored, in the tag or the author name
WHERE NOT (size(zl.zs) > 0 AND (array_contains(zl.zs, sha2(regexp_replace(lower(o.email), '[._-]+$', ''), 256)) OR exists(regexp_extract_all(lower(o.email), '[a-z0-9._%+-]+@[a-z0-9-]+(\\.[a-z0-9-]+)*\\.[a-z]{2,}', 0), x -> exists(concat(array(x), regexp_extract_all(x, '(?=[._%+-]([a-z0-9][^@]*@.+))', 1)), c -> array_contains(zl.zs, sha2(regexp_replace(c, '[._-]+$', ''), 256)))))) AND NOT (size(zl.zs) > 0 AND (array_contains(zl.zs, sha2(regexp_replace(lower(coalesce(o.author_name, '')), '[._-]+$', ''), 256)) OR exists(regexp_extract_all(lower(coalesce(o.author_name, '')), '[a-z0-9._%+-]+@[a-z0-9-]+(\\.[a-z0-9-]+)*\\.[a-z]{2,}', 0), x -> exists(concat(array(x), regexp_extract_all(x, '(?=[._%+-]([a-z0-9][^@]*@.+))', 1)), c -> array_contains(zl.zs, sha2(regexp_replace(c, '[._-]+$', ''), 256))))))

-- COMMAND ----------

-- oxjob 3157 source 4 step c: an address goes once our newest stored copy of the page no longer shows it. For every
-- record (native_id, namespace) with a newer stored page that prints its authors (citation_author; a block page or an
-- empty one proves nothing), the older pages' rows leave the store, whether or not the newer page prints an address.
-- Nightly it looks at the pages of the last 30 days (placeholder SINCE); the one-off of 12 Dec 2026 compared every page
-- (SINCE empty), as any full re-read of step a must be followed by.
-- Revert: RESTORE TABLE openalex_restricted.author_emails.oxjob3157_lp_emails to the version before, then
-- work/access/suppress_add.py --reapply (meta_tags still holds every page, so a full re-read by step a rebuilds it too).
MERGE INTO openalex_restricted.author_emails.oxjob3157_lp_emails l
USING (
  SELECT lower(m.native_id) AS nid, m.native_id_namespace AS ns, max(m.fetched_at) AS newest
  FROM openalex.landing_page.meta_tags m
  WHERE m.status = 'ok' AND m.native_id IS NOT NULL AND m.fetched_at > current_timestamp() - INTERVAL 30 DAYS
    AND exists(m.meta_tags, t -> t RLIKE '(?i)name\\s*=\\s*["\']citation_author["\']')
  GROUP BY 1, 2
) n ON n.nid = lower(l.native_id) AND n.ns = l.native_id_namespace
WHEN MATCHED AND l.fetched_at < n.newest THEN DELETE

-- COMMAND ----------

-- oxjob 3157 source 6: an address goes once our newest stored copy of the page no longer shows it: rows of a DOI's older pages
-- leave the store when a newer page of it was read on a platform the reader knows (the queue only holds newer pages).
-- Revert: RESTORE TABLE openalex_restricted.author_emails.oxjob3157_page_emails, then work/access/suppress_add.py --reapply.
MERGE INTO openalex_restricted.author_emails.oxjob3157_page_emails p
USING (
  SELECT doi, max_by(file_key, read_at) AS file_key FROM openalex_restricted.author_emails.oxjob3157_page_emails
  WHERE error IS NULL AND platform <> 'other' GROUP BY 1 HAVING count(DISTINCT file_key) > 1
) n ON n.doi = p.doi
WHEN MATCHED AND p.file_key <> n.file_key AND p.error IS NULL THEN DELETE

-- COMMAND ----------

-- #3157 source 2 step b: tie GROBID TEI header emails (openalex_restricted.author_emails.oxjob3157_tei_emails = reader output, e.g. openalex_restricted.author_emails.oxjob3157_tei_emails_slice)
-- to seats. PDF record -> work: its DOI via location_work_ids (crossref, datacite), else its PMH id (repo, repo_backfill),
-- as #736 build_candidates.sql. Rules (column `how`), first that applies:
--   tei_person   the TEI author carrying the address (given + family) matches exactly one seat (family name + first
--                initial, either name order) and no OTHER seat matches the address strongly
--   email_named  the TEI author matches no seat; exactly one seat matches the address strongly and no other at all
-- Revert: DROP TABLE openalex_restricted.author_emails.seat_emails_s2.
CREATE OR REPLACE TABLE openalex_restricted.author_emails.seat_emails_s2
COMMENT 'oxjob #3157 source 2: GROBID TEI header author emails tied to seats (internal only)'
AS
WITH te AS (
  SELECT k.native_id, r.tei_key, a.idx, a.given, a.middle, a.family, a.corresp, size(r.authors) AS n_auth_with_email,
    r.n_header_authors, regexp_replace(lower(trim(em)), '[._-]+$', '') AS email
  FROM openalex_restricted.author_emails.oxjob3157_tei_emails r
  JOIN openalex_restricted.author_emails.oxjob3157_tei_candidates k ON k.tei_key = r.tei_key   -- the TEI each PDF record points to now
  LATERAL VIEW explode(r.authors) x AS a LATERAL VIEW explode(a.emails) y AS em
  WHERE r.error IS NULL AND em RLIKE '^[a-zA-Z0-9][a-zA-Z0-9._%+-]*@[a-zA-Z0-9-]+(\\.[a-zA-Z0-9-]+)*\\.[a-zA-Z]{2,}$'
),
c AS (SELECT native_id, doi, pmh FROM openalex_restricted.author_emails.oxjob3157_tei_candidates WHERE native_id IN (SELECT native_id FROM te)),
w AS (
  SELECT c.native_id, coalesce(d.work_id, p.work_id) AS work_id
  FROM c
  LEFT JOIN (SELECT lower(native_id) AS k, min(work_id) AS work_id FROM openalex.works.location_work_ids
             WHERE provenance IN ('crossref', 'datacite') GROUP BY 1) d ON d.k = c.doi
  LEFT JOIN (SELECT native_id AS k, min(work_id) AS work_id FROM openalex.works.location_work_ids
             WHERE provenance IN ('repo', 'repo_backfill') GROUP BY 1) p ON p.k = c.pmh
),
pairs AS (
  SELECT w.work_id, te.email, first(te.native_id) AS native_id, first(te.tei_key) AS tei_key,
    first(concat_ws(' ', te.given, te.middle, te.family)) AS tei_name, count(DISTINCT te.idx) AS n_tei_authors_for_email,
    first(te.corresp) AS corresp
  FROM te JOIN w ON w.native_id = te.native_id WHERE w.work_id IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM openalex_restricted.author_emails.seat_emails_suppress z WHERE z.email_sha256 = sha2(lower(trim(te.email)), 256))  -- the delete list
  GROUP BY w.work_id, te.email
),
byline AS (
  SELECT wa.work_id, wa.author_sequence, wa.author_id, wa.raw_author_name,
    filter(split(lower(translate(coalesce(wa.raw_author_name, ''),
      'ÀÁÂÃÄÅàáâãäåÈÉÊËèéêëÌÍÎÏìíîïÒÓÔÕÖØòóôõöøÙÚÛÜùúûüÝýÿÑñÇçŠšŽžŁłŚśŹźŻżĆćŃńŘřČčĚěŮůĞğŞşİıŐőŰűß',
      'AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOOooooooUUUUuuuuYyyNnCcSsZzLlSsZzZzCcNnRrCcEeUuGgSsIiOoUus')), '[^a-z]+'),
      t -> t <> '') AS toks
  FROM openalex.works.work_authors wa WHERE wa.work_id IN (SELECT work_id FROM pairs)
),
j AS (
  SELECT p.*, b.author_sequence, b.author_id, b.raw_author_name, b.toks,
    regexp_replace(split(p.email, '@')[0], '[^a-z]', '') AS l,
    get(b.toks, size(b.toks) - 1) AS fam_l, get(b.toks, 0) AS fam_f,
    array_join(transform(slice(b.toks, 1, greatest(size(b.toks) - 1, 1)), t -> substr(t, 1, 1)), '') AS ini_l,
    array_join(transform(slice(b.toks, 2, greatest(size(b.toks) - 1, 1)), t -> substr(t, 1, 1)), '') AS ini_f,
    filter(split(lower(translate(coalesce(p.tei_name, ''),
      'ÀÁÂÃÄÅàáâãäåÈÉÊËèéêëÌÍÎÏìíîïÒÓÔÕÖØòóôõöøÙÚÛÜùúûüÝýÿÑñÇçŠšŽžŁłŚśŹźŻżĆćŃńŘřČčĚěŮůĞğŞşİıŐőŰűß',
      'AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOOooooooUUUUuuuuYyyNnCcSsZzLlSsZzZzCcNnRrCcEeUuGgSsIiOoUus')), '[^a-z]+'),
      t -> t <> '') AS ptoks
  FROM pairs p JOIN byline b ON b.work_id = p.work_id
),
m AS (
  SELECT *,
    exists(toks, t -> (length(t) >= 3 AND instr(l, t) > 0) OR (length(t) >= 4 AND instr(l, substr(t, 1, 4)) > 0))
      OR (length(l) BETWEEN 2 AND 4 AND l = array_join(transform(toks, t -> substr(t, 1, 1)), '')) AS weak_match,
    exists(toks, t -> length(t) >= 4 AND instr(l, t) > 0)
      OR (size(toks) >= 2 AND length(l) >= 3 AND (
           startswith(l, concat(ini_l, fam_l)) OR startswith(l, concat(fam_l, ini_l))
        OR startswith(l, concat(ini_f, fam_f)) OR startswith(l, concat(fam_f, ini_f)))) AS strong_match,
    size(ptoks) >= 2 AND size(toks) >= 2 AND (
         (get(ptoks, size(ptoks) - 1) = fam_l AND substr(get(ptoks, 0), 1, 1) = substr(fam_f, 1, 1))
      OR (get(ptoks, 0) = fam_f AND substr(get(ptoks, 1), 1, 1) = substr(get(toks, 1), 1, 1))
      OR (get(ptoks, size(ptoks) - 1) = fam_f AND substr(get(ptoks, 0), 1, 1) = substr(fam_l, 1, 1))) AS person_match
  FROM j
),
g AS (
  SELECT *,
    count_if(strong_match) OVER w AS n_strong, count_if(weak_match OR strong_match) OVER w AS n_any,
    count_if(person_match) OVER w AS n_person, count_if(strong_match AND NOT person_match) OVER w AS n_strong_not_person
  FROM m WINDOW w AS (PARTITION BY work_id, email)
)
SELECT work_id, author_sequence, author_id AS author_id_at_collect, raw_author_name, email,
  'grobid_tei' AS source, tei_key AS source_id, concat('TEI author: ', tei_name) AS evidence,
  CASE WHEN person_match AND n_person = 1 AND n_strong_not_person = 0 THEN 'tei_person' ELSE 'email_named' END AS how,
  (weak_match OR strong_match) AS name_match, strong_match, corresp, n_tei_authors_for_email, current_timestamp() AS collected_at
FROM g
WHERE (person_match AND n_person = 1 AND n_strong_not_person = 0)
   OR (n_person = 0 AND strong_match AND n_strong = 1 AND n_any = 1)

-- COMMAND ----------

-- #3157 source 1 step a (v2, 9 Dec): every (work, address) printed in a seat's raw affiliation strings, with every seat
-- of the work and how well its name matches the address.  = '' for the full run.
-- L = the address's local part, letters only. Name tokens are the seat name's letter runs (accents folded).
-- weak_match:   L contains a 3+ letter token, or the first 4 letters of a 4+ letter token, or equals the initials.
-- strong_match: L contains a 4+ letter token, or L starts with initials + family / family + initials, with the family
--               name taken as the last token or as the first (both name orders), e.g. 'gcwu' for Guo-Chang Wu.
-- v1 -> v2: v1 had only weak_match; its 'other_named' rule scored 71/82 on the first blind draw (EXPLORE).
-- Revert: DROP TABLE openalex_restricted.author_emails.seat_emails_s1_found.
CREATE OR REPLACE TABLE openalex_restricted.author_emails.seat_emails_s1_found AS
WITH carriers AS (
  SELECT work_id, author_sequence, aff
  FROM openalex.works.work_authors LATERAL VIEW explode(raw_affiliation_strings) t AS aff
  WHERE exists(raw_affiliation_strings, s -> s LIKE '%@%') AND aff LIKE '%@%' 
),
found AS (
  SELECT work_id, email, collect_set(author_sequence) AS carriers, first(aff) AS evidence
  FROM (
    SELECT work_id, author_sequence, aff, regexp_replace(em, '[._-]+$', '') AS email
    FROM carriers LATERAL VIEW explode(
      regexp_extract_all(lower(aff), '([a-z0-9][a-z0-9._%+-]*@[a-z0-9-]+(?:\\.[a-z0-9-]+)*\\.[a-z]{2,})', 1)) e AS em
  )
  GROUP BY work_id, email
),
byline AS (
  SELECT wa.work_id, wa.author_sequence, wa.author_id, wa.raw_author_name,
    filter(split(lower(translate(coalesce(wa.raw_author_name, ''),
      'ÀÁÂÃÄÅàáâãäåÈÉÊËèéêëÌÍÎÏìíîïÒÓÔÕÖØòóôõöøÙÚÛÜùúûüÝýÿÑñÇçŠšŽžŁłŚśŹźŻżĆćŃńŘřČčĚěŮůĞğŞşİıŐőŰűß',
      'AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOOooooooUUUUuuuuYyyNnCcSsZzLlSsZzZzCcNnRrCcEeUuGgSsIiOoUus')), '[^a-z]+'),
      t -> t <> '') AS toks
  FROM openalex.works.work_authors wa
  WHERE wa.work_id IN (SELECT work_id FROM found)
),
j AS (
  SELECT f.work_id, f.email, f.evidence, f.carriers, b.author_sequence, b.author_id, b.raw_author_name, b.toks,
    regexp_replace(split(f.email, '@')[0], '[^a-z]', '') AS l,
    get(b.toks, size(b.toks) - 1) AS fam_l, get(b.toks, 0) AS fam_f,
    array_join(transform(slice(b.toks, 1, greatest(size(b.toks) - 1, 1)), t -> substr(t, 1, 1)), '') AS ini_l,
    array_join(transform(slice(b.toks, 2, greatest(size(b.toks) - 1, 1)), t -> substr(t, 1, 1)), '') AS ini_f
  FROM found f JOIN byline b ON b.work_id = f.work_id
)
SELECT work_id, email, IF(size(zl.zs) = 0, evidence, aggregate(regexp_extract_all(coalesce(evidence, ''), '[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(\\.[A-Za-z0-9-]+)*\\.[A-Za-z]{2,}', 0), evidence, (acc, x) -> IF(exists(concat(array(lower(x)), regexp_extract_all(lower(x), '(?=[._%+-]([a-z0-9][^@]*@.+))', 1)), c -> array_contains(zl.zs, sha2(regexp_replace(c, '[._-]+$', ''), 256))), replace(acc, x, '[removed]'), acc))) AS evidence, carriers, size(carriers) AS n_carriers, author_sequence, author_id, raw_author_name,
  array_contains(carriers, author_sequence) AS is_carrier,
  exists(toks, t -> (length(t) >= 3 AND instr(l, t) > 0) OR (length(t) >= 4 AND instr(l, substr(t, 1, 4)) > 0))
    OR (length(l) BETWEEN 2 AND 4 AND l = array_join(transform(toks, t -> substr(t, 1, 1)), '')) AS weak_match,
  exists(toks, t -> length(t) >= 4 AND instr(l, t) > 0)
    OR (size(toks) >= 2 AND length(l) >= 3 AND (
         startswith(l, concat(ini_l, fam_l)) OR startswith(l, concat(fam_l, ini_l))
      OR startswith(l, concat(ini_f, fam_f)) OR startswith(l, concat(fam_f, ini_f)))) AS strong_match
FROM j CROSS JOIN (SELECT coalesce(collect_set(email_sha256), array()) AS zs FROM openalex_restricted.author_emails.seat_emails_suppress) zl  -- evidence: listed addresses removed
WHERE NOT EXISTS (SELECT 1 FROM openalex_restricted.author_emails.seat_emails_suppress z WHERE z.email_sha256 = sha2(lower(trim(j.email)), 256))  -- the delete list (oxjob 3157 step 4)

-- COMMAND ----------

-- #3157 source 1 step b (v2, 9 Dec): tie each (work, address) to one seat. match = weak_match OR strong_match.
-- Rules (column `how`), first that applies:
--   own_named     the one carrier (seat whose strings print it) matches the address by name
--   shared_named  2+ carriers, exactly one of them matches by name
--   other_named   no carrier matches, no seat matches weakly except exactly one non-carrier that matches strongly
--   own_unnamed   one carrier, no seat on the work matches by name
-- Not tied (left to step c): role mailboxes (local part names a role, not a person: editor, journal, office, info ...)
-- and addresses whose top-level domain is rare (< 30 addresses in the whole set: a glued word, e.g. '.eduusa').
-- Revert: DROP TABLE openalex_restricted.author_emails.seat_emails_s1.
CREATE OR REPLACE TABLE openalex_restricted.author_emails.seat_emails_s1
COMMENT 'oxjob #3157 source 1: author emails printed in raw affiliation strings, tied to seats (internal only, never served)'
AS
WITH tld AS (
  SELECT tld FROM (SELECT DISTINCT email, regexp_extract(email, '\\.([a-z]+)$', 1) AS tld FROM openalex_restricted.author_emails.seat_emails_s1_found)
  GROUP BY tld HAVING count(*) >= 30
),
g AS (
  SELECT f.*, (weak_match OR strong_match) AS name_match,
    count_if(is_carrier AND (weak_match OR strong_match)) OVER w AS n_carrier_named,
    count_if(NOT is_carrier AND (weak_match OR strong_match)) OVER w AS n_other_named,
    count_if(NOT is_carrier AND strong_match) OVER w AS n_other_strong
  FROM openalex_restricted.author_emails.seat_emails_s1_found f
  WHERE regexp_extract(email, '\\.([a-z]+)$', 1) IN (SELECT tld FROM tld)
    AND NOT regexp_extract(email, '^([^@]+)@', 1) RLIKE
      '^(info|editor|editors|editorial|editorialoffice|editorial[._-]?office|journal|journals|office|admin|contact|press|secretary|secretariat|support|enquiries|inquiries|mail|email|webmaster|director|dean|library|submissions?|publications?|publisher|redaccion|redaction|revista|rédaction|secretaria|general|hello|help|service|marketing|sales|communications?|media|news|post|postmaster|noreply|no-reply)([0-9]*)$'
    AND NOT regexp_extract(email, '^([^@]+)@', 1) RLIKE '(journal|editor|redac|revista|secretar|permissions|subscriptions)'
  WINDOW w AS (PARTITION BY f.work_id, f.email)
)
SELECT work_id, author_sequence, author_id AS author_id_at_collect, raw_author_name, email,
  'raw_affiliation' AS source, CAST(NULL AS STRING) AS source_id, evidence,
  CASE WHEN n_carriers = 1 AND is_carrier AND name_match THEN 'own_named'
       WHEN n_carriers >= 2 AND n_carrier_named = 1 AND is_carrier AND name_match THEN 'shared_named'
       WHEN n_carrier_named = 0 AND n_other_named = 1 AND n_other_strong = 1 AND NOT is_carrier AND strong_match THEN 'other_named'
       ELSE 'own_unnamed' END AS how,
  name_match, strong_match, n_carriers, current_timestamp() AS collected_at
FROM g
WHERE (n_carriers = 1 AND is_carrier AND name_match)
   OR (n_carriers >= 2 AND n_carrier_named = 1 AND is_carrier AND name_match)
   OR (n_carrier_named = 0 AND n_other_named = 1 AND n_other_strong = 1 AND NOT is_carrier AND strong_match)
   OR (n_carriers = 1 AND is_carrier AND n_carrier_named = 0 AND n_other_named = 0)

-- COMMAND ----------

-- #3157 source 1 step c (v2): addresses on a work that step b ties to no seat, with why.
-- reason: role_or_bad_tld (step b's filters), several_named (2+ seats match), no_strong_other (no carrier matches and the
-- other seats match only weakly or several match), other.
-- Revert: DROP TABLE openalex_restricted.author_emails.seat_emails_s1_unassigned.
CREATE OR REPLACE TABLE openalex_restricted.author_emails.seat_emails_s1_unassigned
COMMENT 'oxjob #3157 source 1: affiliation-string emails on a work that no single seat claims (internal only)'
AS
WITH f AS (
  SELECT f.*, (weak_match OR strong_match) AS name_match FROM openalex_restricted.author_emails.seat_emails_s1_found f
  LEFT ANTI JOIN openalex_restricted.author_emails.seat_emails_s1 a ON a.work_id = f.work_id AND a.email = f.email
),
tied_elsewhere AS (SELECT DISTINCT email FROM openalex_restricted.author_emails.seat_emails_s1)
SELECT work_id, email, first(evidence) AS evidence, first(carriers) AS carriers,
  collect_list(CASE WHEN name_match THEN author_sequence END) AS name_matched_seats,
  collect_list(CASE WHEN strong_match THEN author_sequence END) AS strong_matched_seats,
  CASE WHEN count_if(name_match) >= 2 THEN 'several_named'
       WHEN count_if(is_carrier AND name_match) = 0 AND count_if(NOT is_carrier AND name_match) >= 1 THEN 'no_strong_other'
       ELSE 'role_or_bad_tld_or_other' END AS reason,
  current_timestamp() AS collected_at
FROM f
GROUP BY work_id, email

-- COMMAND ----------

-- #3157 source 3: emails on PDF correspondence lines and first pages, tied to seats of the work the PDF was matched to at
-- read time. Two kinds (column `source`): pdf_corresp_line = read by #736 (pdf_corresponding_reads, reader 0f908f5b) and #3094
-- (pdf_corresponding_reads_v3), both closed; pdf_first_pages = pages 1-2, #3094's byline reader (oxjob3094_byline_read;
-- shared-domain lists like {a,b}@x and role mailboxes are left out). An address both kinds hold is the first's.
-- Rules (column `how`), first that applies:
--   email_named  exactly one seat of the work matches the address strongly and no other seat matches it at all
--                (strong / weak as in s1a_found.sql v2)
--   line_person  the line names one person and prints one address, no seat matches the address at all, and exactly one
--                seat has that person's family name and first initial
--   reader_named other seats match weakly, but one alone matches strongly and the byline reader, with its stricter name rule,
--                fitted the address to that seat in every copy, on the same author names (fp); source pdf_first_pages
-- A pdf_first_pages address on 3+ papers is dropped when fewer than half of them tie it: an editor's, a journal's or another
-- non-author's address that now and then resembles an author.
-- Anything else is not tied (not stored here). Revert: DROP TABLE openalex_restricted.author_emails.seat_emails_s3.
CREATE OR REPLACE TABLE openalex_restricted.author_emails.seat_emails_s3
COMMENT 'oxjob #3157 source 3: emails from PDF correspondence lines and first pages (#736/#3094 reads), tied to seats (internal only)'
AS
WITH reads AS (
  SELECT work_id, pdf_key, tier, who, evidence, 'pdf_corresp_line' AS src, size(emails) AS n_em, CAST(NULL AS INT) AS seat, CAST(NULL AS STRING) AS fp, em
  FROM openalex_restricted.author_emails.pdf_corresponding_reads LATERAL VIEW explode(emails) e AS em
  WHERE error IS NULL AND size(emails) > 0
  UNION ALL
  SELECT work_id, pdf_key, tier, who, evidence, 'pdf_corresp_line' AS src, size(emails) AS n_em, CAST(NULL AS INT) AS seat, CAST(NULL AS STRING) AS fp, em
  FROM openalex_restricted.author_emails.pdf_corresponding_reads_v3 LATERAL VIEW explode(emails) e AS em
  WHERE error IS NULL AND size(emails) > 0
  UNION ALL
  SELECT work_id, pdf_key, tier, CAST(NULL AS ARRAY<STRING>) AS who, 'first pages of the PDF' AS evidence, 'pdf_first_pages' AS src,
    size(b.em) AS n_em, z.em_seat AS seat, fp, z.em AS em
  FROM openalex_restricted.author_emails.oxjob3094_byline_read b LATERAL VIEW explode(arrays_zip(b.em, b.em_seat)) e AS z
  WHERE err IS NULL AND NOT coalesce(em_shared, false) AND size(b.em) > 0 AND size(b.em) = size(b.em_seat)
    AND NOT regexp_extract(lower(z.em), '^([^@]+)@', 1) RLIKE
      '^(info|editor|editors|editorial|editorialoffice|editorial[._-]?office|journal|journals|office|admin|contact|press|secretary|secretariat|support|enquiries|inquiries|mail|email|webmaster|director|dean|library|submissions?|publications?|publisher|redaccion|redaction|revista|rédaction|secretaria|general|hello|help|service|marketing|sales|communications?|media|news|post|postmaster|noreply|no-reply)([0-9]*)$'
    AND NOT regexp_extract(lower(z.em), '^([^@]+)@', 1) RLIKE '(journal|editor|redac|revista|secretar|permissions|subscriptions)'
),
pairs AS (
  SELECT work_id, regexp_replace(lower(trim(em)), '[._-]+$', '') AS email, min(src) AS src,   -- 'pdf_corresp_line' sorts first
    min_by(tier, struct(src, pdf_key)) AS tier, min(CASE WHEN size(who) = 1 AND n_em = 1 THEN who[0] END) AS sole_person,
    min(struct(src, pdf_key)).pdf_key AS pdf_key, min_by(substr(evidence, 1, 1000), struct(src, pdf_key)) AS evidence,
    CASE WHEN count(seat) = count_if(src = 'pdf_first_pages') AND count(fp) = count(seat) AND min(seat) = max(seat) AND min(fp) = max(fp)
      THEN min(seat) END AS r_seat,
    min(fp) AS r_fp, min(CASE WHEN src = 'pdf_first_pages' THEN pdf_key END) AS r_pdf_key
  FROM reads
  WHERE em RLIKE '^[a-zA-Z0-9][a-zA-Z0-9._%+-]*@[a-zA-Z0-9-]+(\\.[a-zA-Z0-9-]+)*\\.[a-zA-Z]{2,}$'
    AND NOT EXISTS (SELECT 1 FROM openalex_restricted.author_emails.seat_emails_suppress z WHERE z.email_sha256 = sha2(regexp_replace(lower(trim(em)), '[._-]+$', ''), 256))  -- the delete list
  GROUP BY work_id, regexp_replace(lower(trim(em)), '[._-]+$', '')
),
byline AS (
  SELECT wa.work_id, wa.author_sequence, wa.author_id, wa.raw_author_name,
    filter(split(lower(translate(coalesce(wa.raw_author_name, ''),
      'ÀÁÂÃÄÅàáâãäåÈÉÊËèéêëÌÍÎÏìíîïÒÓÔÕÖØòóôõöøÙÚÛÜùúûüÝýÿÑñÇçŠšŽžŁłŚśŹźŻżĆćŃńŘřČčĚěŮůĞğŞşİıŐőŰűß',
      'AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOOooooooUUUUuuuuYyyNnCcSsZzLlSsZzZzCcNnRrCcEeUuGgSsIiOoUus')), '[^a-z]+'),
      t -> t <> '') AS toks
  FROM openalex.works.work_authors wa WHERE wa.work_id IN (SELECT work_id FROM pairs)
),
now_fp AS (   -- the author list as it stands, for the ties the byline reader made
  SELECT work_id, md5(array_join(array_sort(collect_list(raw_author_name)), '|')) AS fp_now FROM byline
  WHERE work_id IN (SELECT work_id FROM pairs WHERE r_seat IS NOT NULL) GROUP BY work_id
),
j AS (
  SELECT p.*, b.author_sequence, b.author_id, b.raw_author_name, b.toks,
    coalesce(p.r_seat = b.author_sequence AND p.r_fp = f.fp_now, false) AS reader_match,
    regexp_replace(split(p.email, '@')[0], '[^a-z]', '') AS l,
    get(b.toks, size(b.toks) - 1) AS fam_l, get(b.toks, 0) AS fam_f,
    array_join(transform(slice(b.toks, 1, greatest(size(b.toks) - 1, 1)), t -> substr(t, 1, 1)), '') AS ini_l,
    array_join(transform(slice(b.toks, 2, greatest(size(b.toks) - 1, 1)), t -> substr(t, 1, 1)), '') AS ini_f,
    filter(split(lower(translate(coalesce(p.sole_person, ''),
      'ÀÁÂÃÄÅàáâãäåÈÉÊËèéêëÌÍÎÏìíîïÒÓÔÕÖØòóôõöøÙÚÛÜùúûüÝýÿÑñÇçŠšŽžŁłŚśŹźŻżĆćŃńŘřČčĚěŮůĞğŞşİıŐőŰűß',
      'AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOOooooooUUUUuuuuYyyNnCcSsZzLlSsZzZzCcNnRrCcEeUuGgSsIiOoUus')), '[^a-z]+'),
      t -> t <> '') AS ptoks
  FROM pairs p JOIN byline b ON b.work_id = p.work_id LEFT JOIN now_fp f ON f.work_id = p.work_id
),
m AS (
  SELECT *,
    exists(toks, t -> (length(t) >= 3 AND instr(l, t) > 0) OR (length(t) >= 4 AND instr(l, substr(t, 1, 4)) > 0))
      OR (length(l) BETWEEN 2 AND 4 AND l = array_join(transform(toks, t -> substr(t, 1, 1)), '')) AS weak_match,
    exists(toks, t -> length(t) >= 4 AND instr(l, t) > 0)
      OR (size(toks) >= 2 AND length(l) >= 3 AND (
           startswith(l, concat(ini_l, fam_l)) OR startswith(l, concat(fam_l, ini_l))
        OR startswith(l, concat(ini_f, fam_f)) OR startswith(l, concat(fam_f, ini_f)))) AS strong_match,
    size(ptoks) >= 2 AND size(toks) >= 2 AND (
         (get(ptoks, size(ptoks) - 1) = fam_l AND substr(get(ptoks, 0), 1, 1) = substr(fam_f, 1, 1))
      OR (get(ptoks, 0) = fam_f AND substr(get(ptoks, 1), 1, 1) = substr(get(toks, 1), 1, 1))
      OR (get(ptoks, size(ptoks) - 1) = fam_f AND substr(get(ptoks, 0), 1, 1) = substr(fam_l, 1, 1))) AS person_match
  FROM j
),
g AS (
  SELECT *,
    count_if(strong_match) OVER w AS n_strong, count_if(weak_match OR strong_match) OVER w AS n_any,
    count_if(person_match) OVER w AS n_person
  FROM m WINDOW w AS (PARTITION BY work_id, email)
),
t AS (
  SELECT work_id, author_sequence, author_id AS author_id_at_collect, raw_author_name, email,
    IF(h.by_reader, 'pdf_first_pages', src) AS source, IF(h.by_reader, r_pdf_key, pdf_key) AS source_id,
    IF(h.by_reader, 'first pages of the PDF', evidence) AS evidence, h.how,
    (weak_match OR strong_match) AS name_match, strong_match, tier
  FROM (SELECT *, named_struct('by_reader', n_any > 1 AND n_strong = 1 AND strong_match AND reader_match,
      'how', CASE WHEN n_any = 1 AND n_strong = 1 AND strong_match THEN 'email_named'
                  WHEN n_any > 1 AND n_strong = 1 AND strong_match AND reader_match THEN 'reader_named'
                  WHEN sole_person IS NOT NULL AND n_any = 0 AND person_match AND n_person = 1 THEN 'line_person' END) AS h FROM g)
  WHERE h.how IS NOT NULL
)
SELECT work_id, author_sequence, author_id_at_collect, raw_author_name, email, source, source_id, IF(size(zl.zs) = 0, evidence, aggregate(regexp_extract_all(coalesce(evidence, ''), '[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(\\.[A-Za-z0-9-]+)*\\.[A-Za-z]{2,}', 0), evidence, (acc, x) -> IF(exists(concat(array(lower(x)), regexp_extract_all(lower(x), '(?=[._%+-]([a-z0-9][^@]*@.+))', 1)), c -> array_contains(zl.zs, sha2(regexp_replace(c, '[._-]+$', ''), 256))), replace(acc, x, '[removed]'), acc))) AS evidence,
  how, name_match, strong_match, tier, current_timestamp() AS collected_at
FROM t JOIN (SELECT email AS e, count(DISTINCT work_id) AS n_papers FROM j GROUP BY email) n ON n.e = t.email
CROSS JOIN (SELECT coalesce(collect_set(email_sha256), array()) AS zs FROM openalex_restricted.author_emails.seat_emails_suppress) zl
QUALIFY source = 'pdf_corresp_line' OR n_papers < 3 OR count(*) OVER (PARTITION BY email) >= 0.5 * n_papers   -- t holds one row per (work, address)

-- COMMAND ----------

-- oxjob 3157 source 4 step b: tie landing-page citation_author_email tags (openalex_restricted.author_emails.oxjob3157_lp_emails) to
-- seats. Page -> work: (native_id, namespace) in location_work_ids. The tag's preceding citation_author -> the seat on
-- that work with the same family name + first initial (accents kept, letters only; "Family, Given" or "Given Family"),
-- when exactly one seat has it. Rule lp_author (#3280 EXPLORE 1b: blind draw of 100 new ties, 99 right). A (work, address)
-- that two pages tie to different seats is left out. Role mailboxes (local part names a role) are left out, as in s1b.
-- Revert: DROP TABLE openalex_restricted.author_emails.seat_emails_s4.
CREATE OR REPLACE TABLE openalex_restricted.author_emails.seat_emails_s4
COMMENT 'oxjob #3157 source 4: landing-page citation_author_email tags tied to seats (internal only, never served)'
AS
WITH em AS (
  SELECT file_key, native_id, native_id_namespace, author_idx, author_name, email,
    CASE WHEN author_name LIKE '%,%'
         THEN concat(lower(regexp_replace(split(author_name, ',')[0], '[^\\p{L}]', '')), '|', lower(substr(trim(split(author_name, ',')[1]), 1, 1)))
         ELSE concat(lower(regexp_replace(element_at(split(trim(author_name), '\\s+'), -1), '[^\\p{L}]', '')), '|', lower(substr(trim(author_name), 1, 1)))
    END AS nkey
  FROM openalex_restricted.author_emails.oxjob3157_lp_emails l
  WHERE author_idx > 0 AND NOT EXISTS (SELECT 1 FROM openalex_restricted.author_emails.seat_emails_suppress z WHERE z.email_sha256 = sha2(lower(trim(l.email)), 256))  -- the delete list
    AND author_name IS NOT NULL
    AND email RLIKE '^[a-z0-9][a-z0-9._%+-]*@[a-z0-9-]+(\\.[a-z0-9-]+)*\\.[a-z]{2,}$'
    AND NOT regexp_extract(email, '^([^@]+)@', 1) RLIKE
      '^(info|editor|editors|editorial|editorialoffice|editorial[._-]?office|journal|journals|office|admin|contact|press|secretary|secretariat|support|enquiries|inquiries|mail|email|webmaster|director|dean|library|submissions?|publications?|publisher|redaccion|redaction|revista|rédaction|secretaria|general|hello|help|service|marketing|sales|communications?|media|news|post|postmaster|noreply|no-reply)([0-9]*)$'
    AND NOT regexp_extract(email, '^([^@]+)@', 1) RLIKE '(journal|editor|redac|revista|secretar|permissions|subscriptions)'
), pw AS (
  SELECT DISTINCT p.file_key, l.work_id
  FROM (SELECT DISTINCT file_key, lower(native_id) AS nid, native_id_namespace FROM em) p
  JOIN openalex.works.location_work_ids l ON lower(l.native_id) = p.nid AND l.native_id_namespace = p.native_id_namespace
  WHERE l.work_id IS NOT NULL
), seats AS (
  SELECT w.work_id, w.author_sequence, w.author_id, w.raw_author_name,
    CASE WHEN w.raw_author_name LIKE '%,%'
         THEN concat(lower(regexp_replace(split(w.raw_author_name, ',')[0], '[^\\p{L}]', '')), '|', lower(substr(trim(split(w.raw_author_name, ',')[1]), 1, 1)))
         ELSE concat(lower(regexp_replace(element_at(split(trim(w.raw_author_name), '\\s+'), -1), '[^\\p{L}]', '')), '|', lower(substr(trim(w.raw_author_name), 1, 1)))
    END AS nkey
  FROM openalex.works.work_authors w WHERE w.work_id IN (SELECT work_id FROM pw)
), m AS (   -- one row per (page tag, work): the seats whose name key matches the tag's author
  SELECT em.file_key, em.email, em.author_name, pw.work_id, count(s.author_sequence) AS n_match,
    min(s.author_sequence) AS author_sequence, min(s.author_id) AS author_id, min(s.raw_author_name) AS raw_author_name
  FROM em JOIN pw ON pw.file_key = em.file_key
  LEFT JOIN seats s ON s.work_id = pw.work_id AND s.nkey = em.nkey AND length(em.nkey) > 3
  GROUP BY em.file_key, em.email, em.author_name, em.author_idx, pw.work_id
), t AS (
  SELECT *, size(collect_set(author_sequence) OVER (PARTITION BY work_id, email)) AS n_seats
  FROM m WHERE n_match = 1
)
SELECT work_id, author_sequence, author_id AS author_id_at_collect, raw_author_name, email,
  'landing_page' AS source, first(file_key) AS source_id, concat('citation_author: ', first(author_name)) AS evidence,
  'lp_author' AS how, count(DISTINCT file_key) AS n_pages, current_timestamp() AS collected_at
FROM t WHERE n_seats = 1
GROUP BY work_id, author_sequence, author_id, raw_author_name, email

-- COMMAND ----------

-- oxjob 3157 source 5: PMC JATS author emails (openalex_restricted.author_emails.oxjob3157_jats_emails, read by walden
-- notebooks/authors/SeatEmailsJats.py) tied to seats. Article -> work: its DOI (any doi namespace in
-- location_work_ids), else its PMID (pubmed), else its PMC OAI id (repo pmh oai:pubmedcentral.nih.gov:N).
-- The JATS author (structured surname + given names) -> the seat on that work with the same family name + first initial
-- (accents folded, letters only), when exactly one seat has it. Rules (column how): jats_direct (an <email> inside the
-- author's own <contrib>), jats_corresp (the author's corresp xref points to a <corresp> with exactly one address).
-- A (work, address) tied to different seats by two articles is left out; role mailboxes left out as in s1b.
-- Revert: DROP TABLE openalex_restricted.author_emails.seat_emails_s5.
CREATE OR REPLACE TABLE openalex_restricted.author_emails.seat_emails_s5
COMMENT 'oxjob #3157 source 5: PMC JATS author emails tied to seats (internal only, never served)'
AS
WITH art0 AS (   -- newest successful read of each article, with or without emails
  SELECT pmcid, doi, pmid, authors FROM openalex_restricted.author_emails.oxjob3157_jats_emails
  WHERE error IS NULL
  QUALIFY row_number() OVER (PARTITION BY pmcid ORDER BY version DESC, read_at DESC) = 1
), art AS (SELECT * FROM art0 WHERE size(authors) > 0), em AS (
  SELECT a.pmcid, lower(a.doi) AS doi, a.pmid, x.idx, x.given, x.family, x.how,
    regexp_replace(lower(trim(e)), '[._-]+$', '') AS email,
    concat(regexp_replace(lower(translate(coalesce(x.family, ''),
      'ÀÁÂÃÄÅàáâãäåÈÉÊËèéêëÌÍÎÏìíîïÒÓÔÕÖØòóôõöøÙÚÛÜùúûüÝýÿÑñÇçŠšŽžŁłŚśŹźŻżĆćŃńŘřČčĚěŮůĞğŞşİıŐőŰűß',
      'AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOOooooooUUUUuuuuYyyNnCcSsZzLlSsZzZzCcNnRrCcEeUuGgSsIiOoUus')), '[^\\p{L}]', ''), '|',
      lower(substr(regexp_replace(translate(coalesce(x.given, ''),
      'ÀÁÂÃÄÅàáâãäåÈÉÊËèéêëÌÍÎÏìíîïÒÓÔÕÖØòóôõöøÙÚÛÜùúûüÝýÿÑñÇçŠšŽžŁłŚśŹźŻżĆćŃńŘřČčĚěŮůĞğŞşİıŐőŰűß',
      'AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOOooooooUUUUuuuuYyyNnCcSsZzLlSsZzZzCcNnRrCcEeUuGgSsIiOoUus'), '[^\\p{L}]', ''), 1, 1))) AS nkey
  FROM art a LATERAL VIEW explode(a.authors) t AS x LATERAL VIEW explode(x.emails) u AS e
  WHERE x.family IS NOT NULL
), em2 AS (
  SELECT * FROM em
  WHERE email RLIKE '^[a-z0-9][a-z0-9._%+-]*@[a-z0-9-]+(\\.[a-z0-9-]+)*\\.[a-z]{2,}$'
    AND NOT regexp_extract(email, '^([^@]+)@', 1) RLIKE
      '^(info|editor|editors|editorial|editorialoffice|editorial[._-]?office|journal|journals|office|admin|contact|press|secretary|secretariat|support|enquiries|inquiries|mail|email|webmaster|director|dean|library|submissions?|publications?|publisher|redaccion|redaction|revista|rédaction|secretaria|general|hello|help|service|marketing|sales|communications?|media|news|post|postmaster|noreply|no-reply)([0-9]*)$'
    AND NOT regexp_extract(email, '^([^@]+)@', 1) RLIKE '(journal|editor|redac|revista|secretar|permissions|subscriptions)'
    AND NOT EXISTS (SELECT 1 FROM openalex_restricted.author_emails.seat_emails_suppress z WHERE z.email_sha256 = sha2(lower(trim(em.email)), 256))
), ids AS (SELECT DISTINCT pmcid, doi, pmid FROM em2),
pw AS (
  SELECT i.pmcid, coalesce(d.work_id, p.work_id, o.work_id) AS work_id
  FROM ids i
  LEFT JOIN (SELECT lower(native_id) AS k, min(work_id) AS work_id FROM openalex.works.location_work_ids
             WHERE native_id_namespace = 'doi' AND work_id IS NOT NULL
               AND lower(native_id) IN (SELECT doi FROM ids) GROUP BY 1) d ON d.k = i.doi
  LEFT JOIN (SELECT native_id AS k, min(work_id) AS work_id FROM openalex.works.location_work_ids
             WHERE provenance = 'pubmed' AND native_id_namespace = 'pmid' AND work_id IS NOT NULL
               AND native_id IN (SELECT pmid FROM ids) GROUP BY 1) p ON p.k = i.pmid
  LEFT JOIN (SELECT native_id AS k, min(work_id) AS work_id FROM openalex.works.location_work_ids
             WHERE native_id LIKE 'oai:pubmedcentral.nih.gov:%' AND work_id IS NOT NULL
               AND native_id IN (SELECT concat('oai:pubmedcentral.nih.gov:', substr(pmcid, 4)) FROM ids) GROUP BY 1) o
    ON o.k = concat('oai:pubmedcentral.nih.gov:', substr(i.pmcid, 4))
), seats AS (
  SELECT w.work_id, w.author_sequence, w.author_id, w.raw_author_name,
    CASE WHEN w.raw_author_name LIKE '%,%'
      THEN concat(regexp_replace(lower(translate(split(w.raw_author_name, ',')[0],
        'ÀÁÂÃÄÅàáâãäåÈÉÊËèéêëÌÍÎÏìíîïÒÓÔÕÖØòóôõöøÙÚÛÜùúûüÝýÿÑñÇçŠšŽžŁłŚśŹźŻżĆćŃńŘřČčĚěŮůĞğŞşİıŐőŰűß',
        'AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOOooooooUUUUuuuuYyyNnCcSsZzLlSsZzZzCcNnRrCcEeUuGgSsIiOoUus')), '[^\\p{L}]', ''), '|',
        lower(substr(regexp_replace(translate(trim(split(w.raw_author_name, ',')[1]),
        'ÀÁÂÃÄÅàáâãäåÈÉÊËèéêëÌÍÎÏìíîïÒÓÔÕÖØòóôõöøÙÚÛÜùúûüÝýÿÑñÇçŠšŽžŁłŚśŹźŻżĆćŃńŘřČčĚěŮůĞğŞşİıŐőŰűß',
        'AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOOooooooUUUUuuuuYyyNnCcSsZzLlSsZzZzCcNnRrCcEeUuGgSsIiOoUus'), '[^\\p{L}]', ''), 1, 1)))
      ELSE concat(regexp_replace(lower(translate(element_at(split(trim(w.raw_author_name), '\\s+'), -1),
        'ÀÁÂÃÄÅàáâãäåÈÉÊËèéêëÌÍÎÏìíîïÒÓÔÕÖØòóôõöøÙÚÛÜùúûüÝýÿÑñÇçŠšŽžŁłŚśŹźŻżĆćŃńŘřČčĚěŮůĞğŞşİıŐőŰűß',
        'AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOOooooooUUUUuuuuYyyNnCcSsZzLlSsZzZzCcNnRrCcEeUuGgSsIiOoUus')), '[^\\p{L}]', ''), '|',
        lower(substr(regexp_replace(translate(trim(w.raw_author_name),
        'ÀÁÂÃÄÅàáâãäåÈÉÊËèéêëÌÍÎÏìíîïÒÓÔÕÖØòóôõöøÙÚÛÜùúûüÝýÿÑñÇçŠšŽžŁłŚśŹźŻżĆćŃńŘřČčĚěŮůĞğŞşİıŐőŰűß',
        'AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOOooooooUUUUuuuuYyyNnCcSsZzLlSsZzZzCcNnRrCcEeUuGgSsIiOoUus'), '[^\\p{L}]', ''), 1, 1)))
    END AS nkey
  FROM openalex.works.work_authors w WHERE w.work_id IN (SELECT work_id FROM pw WHERE work_id IS NOT NULL)
), m AS (
  SELECT em2.pmcid, em2.email, em2.how, em2.given, em2.family, pw.work_id, count(s.author_sequence) AS n_match,
    min(s.author_sequence) AS author_sequence, min(s.author_id) AS author_id, min(s.raw_author_name) AS raw_author_name
  FROM em2 JOIN pw ON pw.pmcid = em2.pmcid AND pw.work_id IS NOT NULL
  LEFT JOIN seats s ON s.work_id = pw.work_id AND s.nkey = em2.nkey AND length(em2.nkey) > 3
  GROUP BY em2.pmcid, em2.email, em2.how, em2.given, em2.family, em2.idx, pw.work_id
), t AS (
  SELECT *, size(collect_set(author_sequence) OVER (PARTITION BY work_id, email)) AS n_seats FROM m WHERE n_match = 1
)
SELECT work_id, author_sequence, author_id AS author_id_at_collect, raw_author_name, email,
  'pmc_jats' AS source, first(pmcid) AS source_id, concat('JATS author: ', first(concat_ws(' ', given, family))) AS evidence,
  concat('jats_', min(how)) AS how, current_timestamp() AS collected_at
FROM t WHERE n_seats = 1
GROUP BY work_id, author_sequence, author_id, raw_author_name, email

-- COMMAND ----------

-- oxjob 3157 source 6: author emails printed on stored ScienceDirect, Atypon, Silverchair, Frontiers and MDPI landing pages
-- (openalex_restricted.author_emails.oxjob3157_page_emails, one row per page, each address already tied by the reader to one name of the
-- work's byline), re-tied to today's seats. Page -> work: its DOI in location_work_ids. Name -> seat: the same raw name at
-- the same place, else the one seat of the work with that raw name. Left out: a (work, address) tied to two seats, an
-- address tied to 3 or more different family names (a shared mailbox), role mailboxes (as in s1b), the delete list. Where
-- one family name, accents folded, stands on 90% or more of such an address's papers (marin, marín, marın), it is one
-- person's address: that name keeps its ties and the stray ones go (12 Dec 2026).
-- Revert: DROP TABLE openalex_restricted.author_emails.seat_emails_s6.
CREATE OR REPLACE TABLE openalex_restricted.author_emails.seat_emails_s6
COMMENT 'oxjob #3157 source 6: author emails printed on stored landing pages, tied to seats (internal only, never served)'
AS
WITH em AS (
  SELECT p.file_key, p.doi, p.platform, t.seq, t.name, t.email, t.how
  FROM openalex_restricted.author_emails.oxjob3157_page_emails p LATERAL VIEW explode(p.ties) e AS t
  WHERE p.error IS NULL AND size(p.ties) > 0
    AND t.email RLIKE '^[a-z0-9][a-z0-9._%+-]*@[a-z0-9-]+(\\.[a-z0-9-]+)*\\.[a-z]{2,}$'
    AND NOT regexp_extract(t.email, '^([^@]+)@', 1) RLIKE
      '^(info|editor|editors|editorial|editorialoffice|editorial[._-]?office|journal|journals|office|admin|contact|press|secretary|secretariat|support|enquiries|inquiries|mail|email|webmaster|director|dean|library|submissions?|publications?|publisher|redaccion|redaction|revista|rédaction|secretaria|general|hello|help|service|marketing|sales|communications?|media|news|post|postmaster|noreply|no-reply)([0-9]*)$'
    AND NOT regexp_extract(t.email, '^([^@]+)@', 1) RLIKE '(journal|editor|redac|revista|secretar|permissions|subscriptions)'
    AND NOT EXISTS (SELECT 1 FROM openalex_restricted.author_emails.seat_emails_suppress z WHERE lower(z.email_sha256) = sha2(lower(trim(t.email)), 256))  -- the delete list
), fam AS (   -- the family name, letters only, without "MD", "Jr." and the like; family also with accents folded
  SELECT *, regexp_replace(translate(family_raw,
    'àáâãäåèéêëìíîïòóôõöøùúûüýÿñçšžłśźżćńřčěůğşıőűąęāēīōūďťţľĺŕėįųģķļņǎǐǒǔẽĩũțșăđðơư', 'aaaaaaeeeeiiiioooooouuuuyyncszlszzcnrceugsiouaeaeioudttllreiugklnaioueiutsaddou'), '[^\\p{L}]', '') AS family
  FROM (SELECT * EXCEPT (n), regexp_replace(lower(CASE WHEN n LIKE '%,%' THEN split(n, ',')[0] ELSE element_at(split(n, '\\s+'), -1) END), '[^\\p{L}\\p{M}]', '') AS family_raw
  FROM (SELECT *, trim(regexp_replace(name, '(?i)([,\\s]+(jr|sr|ii|iii|iv|m\\.?d|ph\\.?d|mph|m\\.?sc|rn|dds|d\\.?o|mbbs|frcp|frcs|facs)\\.?)+\\s*$', '')) AS n FROM em))
), shared AS (   -- addresses tied to 3 or more family names, with the one on 90% or more of their papers, if any
  SELECT r.email AS shared_email, IF(max(m.k) >= 0.9 * sum(m.k), max_by(m.family, m.k), NULL) AS main_family
  FROM (SELECT email FROM fam WHERE family <> '' GROUP BY email HAVING count(DISTINCT family_raw) >= 3) r
  JOIN (SELECT email, family, count(DISTINCT doi) AS k FROM fam WHERE family <> '' GROUP BY email, family) m ON m.email = r.email
  GROUP BY r.email
), pw AS (
  SELECT DISTINCT p.file_key, l.work_id
  FROM (SELECT DISTINCT file_key, doi FROM em) p
  JOIN openalex.works.location_work_ids l ON lower(l.native_id) = p.doi AND l.native_id_namespace = 'doi'
  WHERE l.work_id IS NOT NULL
), seats AS (
  SELECT work_id, author_sequence, author_id, raw_author_name,
         count(*) OVER (PARTITION BY work_id, raw_author_name) AS n_same
  FROM openalex.works.work_authors WHERE work_id IN (SELECT work_id FROM pw)
), t AS (
  SELECT em.*, s.work_id, s.author_sequence, s.author_id, s.raw_author_name,
         size(collect_set(s.author_sequence) OVER (PARTITION BY s.work_id, em.email)) AS n_seats
  FROM fam em JOIN pw ON pw.file_key = em.file_key
  JOIN seats s ON s.work_id = pw.work_id AND s.raw_author_name = em.name AND (s.n_same = 1 OR s.author_sequence = em.seq)
)
SELECT work_id, author_sequence, author_id AS author_id_at_collect, raw_author_name, email,
  'landing_page_body' AS source, min(file_key) AS source_id, concat('page author: ', raw_author_name) AS evidence,
  concat('page_', min_by(how, file_key)) AS how, count(DISTINCT file_key) AS n_pages, current_timestamp() AS collected_at
FROM t LEFT JOIN shared h ON h.shared_email = t.email
WHERE t.n_seats = 1 AND (h.shared_email IS NULL OR h.main_family = t.family)
GROUP BY work_id, author_sequence, author_id, raw_author_name, email

-- COMMAND ----------

-- oxjob 3620 source 7: author emails in the LaTeX front matter of arXiv papers (openalex_restricted.author_emails.oxjob3581_arxiv_latex:
-- per paper, the front-matter commands \author, \email, \affiliation, \thanks ... in document order and the addresses in them; newest
-- read of each paper, papers with 1 to 50 addresses), tied to seats. Paper -> work: the one work holding the paper's arXiv DOI or
-- arXiv OAI record (a paper on two works is left out). Rules (column `how`, joined by + when several tie the same seat):
--   A_segment          an author command naming one person, with the commands after it up to the next author command, holds
--                      exactly this address, found in no other segment of the file; A_single_author when the file has one author
--                      command; A_last_interleaved for the last author of a file where 2+ segments hold an address (the last
--                      author alone holding one is not used: 80% agreement with the local part, oxjob #3620)
--   B_block            one block of an author command split at \and holds this one address and one name
--   C_thanks           a \thanks or \footnote holding only this address follows a name in an author command naming several people
--   L_local_part       the address's local part holds the family name (3+ letters) of exactly one seat
-- LaTeX name -> seat: same last word and first initial, accents folded, or the two words swapped, exactly one seat. Left out:
-- A/B/C ties whose text names another seat's family name; a (work, address) the rules tie to two seats; a seat given two
-- addresses; seats whose printed name is one word (they still count against a tie); role mailboxes (as in s1b); the delete list.
-- Revert: DROP TABLE openalex_restricted.author_emails.seat_emails_s7, and drop source 7 from the seat_emails union.
CREATE OR REPLACE TABLE openalex_restricted.author_emails.seat_emails_s7
COMMENT 'oxjob #3620 source 7: author emails in arXiv LaTeX front matter tied to seats (internal only, never served)'
AS
WITH latex AS (
  SELECT arxiv_id, commands, emails FROM (
    SELECT arxiv_id, commands, emails FROM openalex_restricted.author_emails.oxjob3581_arxiv_latex
    WHERE item_name NOT IN ('__done__', '__failed__')
    QUALIFY row_number() OVER (PARTITION BY arxiv_id ORDER BY read_at DESC, item_name) = 1)
  WHERE size(emails) BETWEEN 1 AND 50
), arxiv_works AS (
  SELECT lower(CASE WHEN native_id_namespace = 'doi' THEN substr(native_id, 16) ELSE substr(native_id, 15) END) AS ax,
    min(work_id) AS work_id
  FROM openalex.works.location_work_ids
  WHERE work_id IS NOT NULL AND ((native_id_namespace = 'doi' AND lower(native_id) LIKE '10.48550/arxiv.%')
     OR (native_id_namespace = 'pmh' AND native_id LIKE 'oai:arXiv.org:%'))
  GROUP BY 1 HAVING count(DISTINCT work_id) = 1
), papers AS (
  SELECT l.*, w.work_id FROM latex l JOIN arxiv_works w ON w.ax = lower(l.arxiv_id)
), c1 AS (
  SELECT *, a_cmd AND NOT nests AS is_auth, a_cmd AND nests AS is_container FROM (
    SELECT p.arxiv_id, p.work_id, p.emails, i, c.file, c.pos, c.cmd, c.arg,
      filter(p.emails, e -> instr(lower(replace(replace(replace(replace(c.arg, '\\_', '_'), '\\-', ''), '{\\tt', ' '), '\\' || chr(64), chr(64))), e) > 0) AS ems,
      c.cmd IN ('author', 'authors', 'name', 'icmlauthor', 'IEEEauthorblockN') AS a_cmd,
      coalesce(c.arg RLIKE '\\\\(IEEEauthorblockN|author|authors|name|icmlauthor)(?![A-Za-z])', false) AS nests
    FROM papers p LATERAL VIEW posexplode(p.commands) t AS i, c)
), c2 AS (
  SELECT *, last_value(CASE WHEN is_auth THEN i END, true) OVER (PARTITION BY arxiv_id, file ORDER BY pos, i ROWS UNBOUNDED PRECEDING) AS seg
  FROM c1
), segs AS (   -- rule A: an author command and the commands after it, up to the next author command
  SELECT arxiv_id, work_id, file, seg, array_distinct(flatten(collect_list(CASE WHEN NOT is_container THEN ems END))) AS sems,
    max(CASE WHEN i = seg THEN arg END) AS aarg, concat_ws(' ', collect_list(CASE WHEN NOT is_container THEN arg END)) AS stext
  FROM c2 WHERE seg IS NOT NULL GROUP BY 1, 2, 3, 4
), segf AS (
  SELECT *, count(*) OVER (PARTITION BY arxiv_id, file) AS nseg, count_if(size(sems) > 0) OVER (PARTITION BY arxiv_id, file) AS nseg_e,
    row_number() OVER (PARTITION BY arxiv_id, file ORDER BY seg DESC) AS from_last
  FROM segs
), segx AS (
  SELECT s.*, e FROM segf s LATERAL VIEW explode(sems) t AS e
), seg_e AS (
  SELECT arxiv_id, file, e, count(DISTINCT seg) AS nsegs FROM segx GROUP BY 1, 2, 3
), tA AS (
  SELECT x.arxiv_id, x.work_id, x.file, x.e,
    regexp_extract(x.aarg, '^(.*?)(\\\\\\\\|\\\\thanks|\\\\footnote|\\\\inst(?![a-z])|\\\\textsuperscript|\\\\IEEEauthorrefmark|\\\\affil|\\\\email|\\\\texttt|\\\\orcid|\\$|\\^|\\(|$)', 1) AS raw_name,
    CASE WHEN x.nseg = 1 THEN 'A_single_author' WHEN x.from_last > 1 THEN 'A_segment' ELSE 'A_last_interleaved' END AS rule, x.stext AS etext
  FROM segx x JOIN seg_e g ON g.arxiv_id = x.arxiv_id AND g.file = x.file AND g.e = x.e
  WHERE size(x.sems) = 1 AND g.nsegs = 1 AND NOT (x.aarg RLIKE '\\\\(and|And|AND)(?![A-Za-z])')
    AND (x.nseg = 1 OR x.from_last > 1 OR x.nseg_e >= 2)
), blk AS (   -- rule B: the blocks of one author command split at \and, \And or \AND
  SELECT arxiv_id, work_id, file, i, b, count(*) OVER (PARTITION BY arxiv_id, file, i) AS nb,
    filter(emails, e -> instr(lower(replace(replace(replace(replace(b, '\\_', '_'), '\\-', ''), '{\\tt', ' '), '\\' || chr(64), chr(64))), e) > 0) AS bems
  FROM c1 LATERAL VIEW posexplode(split(arg, '\\\\(and|And|AND)(?![A-Za-z])')) t AS bi, b WHERE is_auth AND size(ems) > 0
), tB AS (
  SELECT arxiv_id, work_id, file, get(bems, 0) AS e,
    regexp_extract(b, '^(.*?)(\\\\\\\\|\\\\thanks|\\\\footnote|\\\\inst(?![a-z])|\\\\textsuperscript|\\\\IEEEauthorrefmark|\\\\affil|\\\\email|\\\\texttt|\\\\orcid|\\$|\\^|\\(|$)', 1) AS raw_name,
    'B_block' AS rule, b AS etext
  FROM blk WHERE nb >= 2 AND size(bems) = 1
    AND (arxiv_id, file, i, get(bems, 0)) IN (SELECT arxiv_id, file, i, e FROM blk LATERAL VIEW explode(bems) t AS e GROUP BY 1, 2, 3, 4 HAVING count(*) = 1)
), thk AS (   -- rule C: a \thanks or \footnote after a name, inside an author command naming several people
  SELECT arxiv_id, work_id, file, i, k, p, lag(p) OVER (PARTITION BY arxiv_id, file, i ORDER BY k) AS prevp,
    filter(emails, e -> instr(lower(replace(replace(replace(replace(p, '\\_', '_'), '\\-', ''), '{\\tt', ' '), '\\' || chr(64), chr(64))), e) > 0) AS pems
  FROM c1 LATERAL VIEW posexplode(split(arg, '\\\\(thanks|footnote)\\s*\\{')) t AS k, p WHERE is_auth AND size(ems) > 0
), tC AS (
  SELECT arxiv_id, work_id, file, get(pems, 0) AS e,
    element_at(split(CASE WHEN k = 1 THEN prevp ELSE regexp_extract(prevp, '\\}([^}]*)$', 1) END,
      ',|\\x3b|(?i)\\band\\b|\\\\(and|And|AND)(?![A-Za-z])|\\\\\\\\|&'), -1) AS raw_name,
    'C_thanks' AS rule, p AS etext
  FROM thk WHERE k >= 1 AND size(pems) = 1
    AND (arxiv_id, file, i, get(pems, 0)) IN (SELECT arxiv_id, file, i, e FROM thk LATERAL VIEW explode(pems) t AS e WHERE k >= 1 GROUP BY 1, 2, 3, 4 HAVING count(*) = 1)
), named AS (   -- the LaTeX name as plain text: commands and their arguments, math, accents and marks taken out
  SELECT arxiv_id, work_id, file, e, rule, etext, trim(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(
    regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(raw_name,
      '\\\\(thanks|footnote|inst|textsuperscript|IEEEauthorrefmark|orcidlink|orcidID|orcidicon|orcid|fnmark|corref|cormark|affilmark|emailAdd|email|ead|affiliation|affil|address|footnotemark|IEEEmembership|href|url|texttt|altaffiliation|icmlaffiliation|thanksref|tnoteref|fnref|ref|label|cite|mark|sup|textsuperscript)\\*?\\s*(\\[[^\\]]*\\])?\\s*\\{[^{}]*(\\{[^{}]*(\\{[^{}]*\\}[^{}]*)*\\}[^{}]*)*\\}', ' '),
      '\\$[^$]*\\$', ' '), '\\^\\{[^{}]*\\}|\\^\\S', ' '), '\\\\[\\x27\\x22^`~=.]\\s*', ''), '\\\\[uvHckrbdt](?![A-Za-z])\\s*', ''),
      '\\\\(?=(i|j|l|L|o|O|ss|ae|AE|oe|OE|aa|AA)(?![A-Za-z]))', ''), '\\\\[ ,\\x3b:!]|~', ' '), '\\\\[A-Za-z]+\\*?', ' '), '\\[[^\\]]*\\]', ' '),
      '[{}\\\\*#0-9_^|†‡§¶]', ' '), '\\s+', ' ')) AS lname
  FROM (SELECT * FROM tA UNION ALL SELECT * FROM tB UNION ALL SELECT * FROM tC)
), cand AS (   -- one person's name: 2 to 6 words, no list
  SELECT * FROM (
    SELECT *, split(trim(regexp_replace(regexp_replace(translate(lower(lname), 'áàâäãåāăąçćčďéèêëēėęěğíìîïīįıłñńňóòôöõøōőŕřśšşșťţțúùûüūůűųýÿžźżđðñ',
      'aaaaaaaaacccdeeeeeeeegiiiiiiilnnnoooooooorrsssstttuuuuuuuuyyzzzddn'), '[^a-z ]', ''), '\\s+', ' ')), ' ') AS name_words
    FROM named WHERE NOT (lname RLIKE '[,\\x3b&]|(?i)\\b(and|und|et|with)\\b') AND length(lname) BETWEEN 3 AND 60)
  WHERE size(name_words) BETWEEN 2 AND 6
), seats AS (   -- byline names as words, 'Family, Given' turned round, accents folded
  SELECT * FROM (
    SELECT work_id, author_sequence AS seq, author_id, raw_author_name,
      split(trim(regexp_replace(regexp_replace(translate(lower(CASE WHEN size(split(raw_author_name, ',')) = 2
        THEN concat(trim(split(raw_author_name, ',')[1]), ' ', trim(split(raw_author_name, ',')[0])) ELSE raw_author_name END),
        'áàâäãåāăąçćčďéèêëēėęěğíìîïīįıłñńňóòôöõøōőŕřśšşșťţțúùûüūůűųýÿžźżđðñ', 'aaaaaaaaacccdeeeeeeeegiiiiiiilnnnoooooooorrsssstttuuuuuuuuyyzzzddn'),
        '[^a-z ]', ''), '\\s+', ' ')), ' ') AS bw
    FROM openalex.works.work_authors WHERE work_id IN (SELECT work_id FROM papers))
  WHERE get(bw, 0) <> ''
), hit AS (
  SELECT c.arxiv_id, c.work_id, c.file, c.e, c.rule, c.lname, s.seq, element_at(s.bw, -1) AS fam,
    concat(' ', trim(regexp_replace(regexp_replace(translate(lower(regexp_replace(regexp_replace(regexp_replace(regexp_replace(c.etext,
      '\\\\[\\x27\\x22^`~=.]\\s*', ''), '\\\\[uvHckrbdt](?![A-Za-z])\\s*', ''), '\\\\(?=(i|j|l|L|o|O|ss|ae|AE|oe|OE|aa|AA)(?![A-Za-z]))', ''),
      '\\\\[A-Za-z]+\\*?|~|[{}]', ' ')), 'áàâäãåāăąçćčďéèêëēėęěğíìîïīįıłñńňóòôöõøōőŕřśšşșťţțúùûüūůűųýÿžźżđðñ',
      'aaaaaaaaacccdeeeeeeeegiiiiiiilnnnoooooooorrsssstttuuuuuuuuyyzzzddn'), '[^a-z ]', ''), '\\s+', ' ')), ' ') AS etf
  FROM cand c JOIN seats s ON s.work_id = c.work_id
    AND ((element_at(s.bw, -1) = element_at(c.name_words, -1) AND substr(get(s.bw, 0), 1, 1) = substr(get(c.name_words, 0), 1, 1))
      OR (size(c.name_words) = 2 AND size(s.bw) = 2 AND get(s.bw, 0) = get(c.name_words, 1) AND get(s.bw, 1) = get(c.name_words, 0)))
), hit1 AS (   -- the name fits exactly one seat
  SELECT h.* FROM hit h JOIN (SELECT arxiv_id, file, e, rule FROM hit GROUP BY 1, 2, 3, 4 HAVING count(DISTINCT seq) = 1) u
    USING (arxiv_id, file, e, rule)
), names_other AS (   -- the text holding the address names another seat's family name
  SELECT DISTINCT h.arxiv_id, h.file, h.e, h.rule FROM hit1 h JOIN seats s ON s.work_id = h.work_id AND s.seq <> h.seq
    AND length(element_at(s.bw, -1)) >= 3 AND element_at(s.bw, -1) <> h.fam AND instr(h.etf, concat(' ', element_at(s.bw, -1), ' ')) > 0
), local_part AS (   -- rule L
  SELECT p.arxiv_id, p.work_id, p.e, min(s.seq) AS seq
  FROM (SELECT arxiv_id, work_id, e, regexp_replace(get(split(e, chr(64)), 0), '[^a-z]', '') AS loc
        FROM papers LATERAL VIEW explode(array_distinct(emails)) t AS e WHERE instr(e, chr(64)) > 1) p
  JOIN seats s ON s.work_id = p.work_id AND length(element_at(s.bw, -1)) >= 3 AND instr(p.loc, element_at(s.bw, -1)) > 0
  GROUP BY 1, 2, 3 HAVING count(DISTINCT s.seq) = 1
), ties AS (
  SELECT arxiv_id, work_id, e, rule, seq, lname FROM hit1 h LEFT ANTI JOIN names_other USING (arxiv_id, file, e, rule)
  UNION ALL
  SELECT arxiv_id, work_id, e, 'L_local_part' AS rule, seq, CAST(NULL AS STRING) AS lname FROM local_part
), pairs AS (
  SELECT work_id, e AS email, min(arxiv_id) AS arxiv_id, min(seq) AS seq, count(DISTINCT seq) AS n_seats,
    array_join(array_sort(collect_set(rule)), '+') AS how, min(lname) AS lname
  FROM ties t
  WHERE e RLIKE '^[a-z0-9][a-z0-9._%+-]*@[a-z0-9-]+(\\.[a-z0-9-]+)*\\.[a-z]{2,}$'
    AND NOT regexp_extract(e, '^([^@]+)@', 1) RLIKE
      '^(info|editor|editors|editorial|editorialoffice|editorial[._-]?office|journal|journals|office|admin|contact|press|secretary|secretariat|support|enquiries|inquiries|mail|email|webmaster|director|dean|library|submissions?|publications?|publisher|redaccion|redaction|revista|rédaction|secretaria|general|hello|help|service|marketing|sales|communications?|media|news|post|postmaster|noreply|no-reply)([0-9]*)$'
    AND NOT regexp_extract(e, '^([^@]+)@', 1) RLIKE '(journal|editor|redac|revista|secretar|permissions|subscriptions)'
    AND NOT EXISTS (SELECT 1 FROM openalex_restricted.author_emails.seat_emails_suppress z WHERE z.email_sha256 = sha2(lower(trim(t.e)), 256))  -- the delete list
  GROUP BY work_id, e
), one AS (   -- one seat per address and one address per seat
  SELECT * FROM pairs WHERE n_seats = 1 QUALIFY count(*) OVER (PARTITION BY work_id, seq) = 1
)
SELECT o.work_id, o.seq AS author_sequence, s.author_id AS author_id_at_collect, s.raw_author_name, o.email,
  'arxiv_latex' AS source, o.arxiv_id AS source_id, coalesce(concat('LaTeX author: ', o.lname), 'LaTeX: the address names the seat') AS evidence,
  o.how, current_timestamp() AS collected_at
FROM one o JOIN seats s ON s.work_id = o.work_id AND s.seq = o.seq
WHERE size(s.bw) >= 2   -- a one-word printed name never takes an address

-- COMMAND ----------

-- #3157: the one table. One row per (seat, address) from every source and rule that passed its blind draw (EXPLORE).
-- v2 (11 Dec 2026): sources 4 (landing-page citation_author_email) and 5 (PMC JATS) join, as a second tier: where a
-- first-tier source (raw affiliation strings, GROBID TEI, PDF correspondence lines) ties the (work, address), its seat
-- stands and a second-tier row only adds its source when it agrees; a second-tier source ties a pair alone only when no
-- first-tier source speaks. Source 3's pdf_first_pages ties (14 Dec 2026) and source 7, arXiv LaTeX (oxjob #3620), are second
-- tier too. A pair that two sources of the same deciding tier tie to different seats is left out (kept
-- in the source tables), as in v1. Addresses on the delete list (seat_emails_suppress) never enter.
-- Revert: DROP TABLE openalex_restricted.author_emails.seat_emails (or RESTORE it to the version before the run).
CREATE OR REPLACE TABLE openalex_restricted.author_emails.seat_emails_next
COMMENT 'oxjob #3157: author email addresses per seat (work_id + author_sequence), plain text, INTERNAL ONLY: never served in the API, ES, PostgreSQL, S3 or the snapshot (policy P2 option B, oxjob #3157)'
AS
WITH src AS (
  SELECT work_id, author_sequence, author_id_at_collect, raw_author_name, email, source, source_id, evidence, how, collected_at, 1 AS tier
  FROM openalex_restricted.author_emails.seat_emails_s1 WHERE how IN ('own_named', 'shared_named', 'own_unnamed')
  UNION ALL
  SELECT work_id, author_sequence, author_id_at_collect, raw_author_name, email, source, source_id, evidence, how, collected_at,
    IF(source = 'pdf_corresp_line', 1, 2) AS tier
  FROM openalex_restricted.author_emails.seat_emails_s3 WHERE how IN ('email_named', 'reader_named')
  UNION ALL
  SELECT work_id, author_sequence, author_id_at_collect, raw_author_name, email, source, source_id, evidence, how, collected_at, 1 AS tier
  FROM openalex_restricted.author_emails.seat_emails_s2 WHERE (how = 'tei_person' AND name_match) OR how = 'email_named'
  UNION ALL
  SELECT work_id, author_sequence, author_id_at_collect, raw_author_name, email, source, source_id, evidence, how, collected_at, 2 AS tier
  FROM openalex_restricted.author_emails.seat_emails_s4 WHERE how IN ('lp_author')
  UNION ALL
  SELECT work_id, author_sequence, author_id_at_collect, raw_author_name, email, source, source_id, evidence, how, collected_at, 2 AS tier
  FROM openalex_restricted.author_emails.seat_emails_s5 WHERE how IN ('jats_direct', 'jats_corresp')
  UNION ALL
  SELECT work_id, author_sequence, author_id_at_collect, raw_author_name, email, source, source_id, evidence, how, collected_at, 2 AS tier
  FROM openalex_restricted.author_emails.seat_emails_s6 WHERE how IN ('page_sd', 'page_cf_own', 'page_mailto_own', 'page_text_own', 'page_cf_local', 'page_mailto_local', 'page_text_local', 'page_cf_named', 'page_mailto_named', 'page_text_named', 'page_frontiers', 'page_mdpi')
  UNION ALL
  SELECT work_id, author_sequence, author_id_at_collect, raw_author_name, email, source, source_id, evidence, how, collected_at, 2 AS tier
  FROM openalex_restricted.author_emails.seat_emails_s7
),
decide AS (   -- the seat each (work, address) goes to, or none
  SELECT work_id, email,
    CASE WHEN size(collect_set(CASE WHEN tier = 1 THEN author_sequence END)) = 1
           THEN get(collect_set(CASE WHEN tier = 1 THEN author_sequence END), 0)
         WHEN size(collect_set(CASE WHEN tier = 1 THEN author_sequence END)) = 0
          AND size(collect_set(author_sequence)) = 1 THEN get(collect_set(author_sequence), 0)
    END AS seat
  FROM src GROUP BY work_id, email
)
SELECT s.work_id, first(s.author_sequence) AS author_sequence, first(s.author_id_at_collect) AS author_id_at_collect,
  first(s.raw_author_name) AS raw_author_name, s.email,
  array_sort(collect_set(s.source)) AS sources, array_sort(collect_set(concat(s.source, ':', s.how))) AS rules,
  min_by(named_struct('evidence', s.evidence, 'source_id', s.source_id),
         named_struct('tier', s.tier, 'no_source_id', s.source_id IS NULL, 'source', s.source, 'how', s.how)).evidence AS evidence,
  min_by(named_struct('evidence', s.evidence, 'source_id', s.source_id),
         named_struct('tier', s.tier, 'no_source_id', s.source_id IS NULL, 'source', s.source, 'how', s.how)).source_id AS source_id,
  max(s.collected_at) AS collected_at
FROM src s JOIN decide d ON d.work_id = s.work_id AND d.email = s.email AND d.seat = s.author_sequence
WHERE NOT EXISTS (SELECT 1 FROM openalex_restricted.author_emails.seat_emails_suppress z WHERE z.email_sha256 = sha2(lower(trim(s.email)), 256))
GROUP BY s.work_id, s.email

-- COMMAND ----------

SELECT assert_true(
  (SELECT count(*) FROM openalex_restricted.author_emails.seat_emails_next)
    >= 0.97 * (SELECT count(*) FROM openalex_restricted.author_emails.seat_emails) OR :allow_large_change = 'true',
  'SEAT_EMAILS_SHRANK_OVER_3_PERCENT')

-- COMMAND ----------

SELECT assert_true(count(*) = 0, 'SEAT_EMAILS_DUPLICATE_SEAT_EMAIL')
FROM (SELECT work_id, email FROM openalex_restricted.author_emails.seat_emails_next GROUP BY 1, 2 HAVING count(*) > 1)

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex_restricted.author_emails.seat_emails
COMMENT 'oxjob #3157: author email addresses per seat (work_id + author_sequence), plain text, INTERNAL ONLY: never served in the API, ES, PostgreSQL, S3 or the snapshot (policy P2 option B, oxjob #3157). Rebuilt nightly by Walden End 2 End task Seat_Emails'
AS SELECT n.work_id, n.author_sequence, n.author_id_at_collect, n.raw_author_name, n.email, n.sources, n.rules,
  IF(size(zl.zs) = 0, n.evidence, aggregate(regexp_extract_all(coalesce(n.evidence, ''), '[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(\\.[A-Za-z0-9-]+)*\\.[A-Za-z]{2,}', 0), n.evidence,
    (acc, x) -> IF(exists(concat(array(lower(x)), regexp_extract_all(lower(x), '(?=[._%+-]([a-z0-9][^@]*@.+))', 1)), c -> array_contains(zl.zs, sha2(regexp_replace(c, '[._-]+$', ''), 256))), replace(acc, x, '[removed]'), acc))) AS evidence,
  n.source_id, n.collected_at
FROM openalex_restricted.author_emails.seat_emails_next n
CROSS JOIN (SELECT coalesce(collect_set(email_sha256), array()) AS zs FROM openalex_restricted.author_emails.seat_emails_suppress) zl
WHERE NOT (size(zl.zs) > 0 AND (array_contains(zl.zs, sha2(regexp_replace(lower(n.email), '[._-]+$', ''), 256)) OR exists(regexp_extract_all(lower(n.email), '[a-z0-9._%+-]+@[a-z0-9-]+(\\.[a-z0-9-]+)*\\.[a-z]{2,}', 0), x -> exists(concat(array(x), regexp_extract_all(x, '(?=[._%+-]([a-z0-9][^@]*@.+))', 1)), c -> array_contains(zl.zs, sha2(regexp_replace(c, '[._-]+$', ''), 256))))))

-- COMMAND ----------

INSERT INTO openalex_restricted.author_emails.seat_emails_runs
SELECT current_timestamp(), count(*), count(DISTINCT work_id), count(DISTINCT email),
  (SELECT map_from_entries(collect_list(struct(src, n))) FROM (SELECT src, count(*) AS n
     FROM openalex_restricted.author_emails.seat_emails LATERAL VIEW explode(sources) e AS src GROUP BY src)),
  (SELECT count(*) FROM openalex_restricted.author_emails.oxjob3157_tei_emails), (SELECT count(*) FROM openalex_restricted.author_emails.oxjob3157_lp_emails),
  (SELECT count(*) FROM openalex_restricted.author_emails.oxjob3157_jats_emails)
FROM openalex_restricted.author_emails.seat_emails

-- COMMAND ----------

DROP TABLE openalex_restricted.author_emails.seat_emails_next

-- COMMAND ----------

-- oxjob 3157 source 6: the stored landing pages SeatEmailsPages.py reads at the start of the next night: the newest good page per
-- DOI fetched in the last 30 days and not read yet, on the DOI prefixes where 10% or more of the pages are ScienceDirect, Atypon
-- or Silverchair (#2214's template census), and Frontiers' and MDPI's own (10.3389, 10.3390; oxjob #3620; the reader confirms
-- the platform from the page), when the work has a byline and no
-- address in seat_emails, or when an older copy of the page gave one (so an address goes once the page stops showing it).
-- A DOI whose page was read on one of the platforms and gave nothing is not read again. Holds no address.
-- Revert: DROP TABLE openalex_restricted.author_emails.oxjob3157_page_queue.
CREATE OR REPLACE TABLE openalex_restricted.author_emails.oxjob3157_page_queue
COMMENT 'oxjob #3157 source 6: stored landing pages to read for author emails next night; internal only'
AS
WITH seen AS (   -- pages read without error, or failed 3 times
  SELECT file_key FROM openalex_restricted.author_emails.oxjob3157_page_emails GROUP BY 1 HAVING count_if(error IS NULL) > 0 OR count(*) >= 3
), seen_doi AS (
  SELECT doi, bool_or(size(ties) > 0) AS has_tie FROM openalex_restricted.author_emails.oxjob3157_page_emails
  WHERE error IS NULL AND platform <> 'other' GROUP BY 1
), newest AS (
  SELECT m.file_key, lower(m.native_id) AS doi, m.nbytes
  FROM openalex.landing_page.meta_tags m
  WHERE m.status = 'ok' AND m.native_id_namespace = 'doi' AND m.nbytes >= 3000 AND m.fetched_at > current_timestamp() - INTERVAL 30 DAYS
    AND split(m.native_id, '/')[0] IN ('10.1001','10.1002','10.1006','10.1016','10.1021','10.1024','10.1026','10.1029','10.1034','10.1042','10.1044','10.1046','10.1049','10.1053','10.1054','10.1056','10.1061','10.1063','10.1067','10.1068','10.1071','10.1073','10.1074','10.1076','10.1078','10.1079','10.1080','10.1081','10.1083','10.1084','10.1086','10.1089','10.1091','10.1093','10.1094','10.1096','10.1098','10.1104','10.1108','10.1110','10.1111','10.1112','10.1113','10.1115','10.1116','10.1118','10.1119','10.1121','10.1123','10.1126','10.1128','10.1130','10.1137','10.1139','10.1142','10.1144','10.1145','10.1146','10.1148','10.1152','10.1155','10.1158','10.1159','10.1161','10.1162','10.1163','10.1164','10.1167','10.1174','10.1175','10.1176','10.1177','10.1179','10.1182','10.1189','10.1190','10.1191','10.1194','10.1196','10.1197','10.1198','10.1200','10.1207','10.1210','10.1211','10.1212','10.1215','10.1242','10.1243','10.1246','10.1258','10.1259','10.1260','10.1271','10.1287','10.1288','10.12968','10.12987','10.1300','10.1301','10.1302','10.13051','10.1308','10.1309','10.1310','10.13109','10.13182','10.1331','10.1332','10.1345','10.1354','10.1373','10.1377','10.1378','10.14219','10.14220','10.14325','10.14503','10.14778','10.1484','10.1504','10.1509','10.1510','10.1513','10.1517','10.1521','10.1525','10.15288','10.1529','10.1530','10.1533','10.1534','10.1542','10.1556','10.1559','10.1577','10.1580','10.1586','10.1597','10.1603','10.1606','10.1634','10.1641','10.1657','10.1677','10.1680','10.17491','10.17723','10.17730','10.17763','10.1785','10.17953','10.18111','10.18261','10.18474','10.1889','10.1890','10.1897','10.1899','10.1902','10.20964','10.2105','10.2113','10.2118','10.21273','10.21313','10.2134','10.2135','10.2136','10.2138','10.2143','10.2144','10.2146','10.2164','10.2166','10.2175','10.2190','10.2202','10.2214','10.2217','10.2304','10.2308','10.2310','10.2337','10.2350','10.2351','10.23943','10.2460','10.2466','10.2469','10.2484','10.2500','10.2511','10.2514','10.2519','10.2527','10.26434','10.2747','10.2749','10.2752','10.2753','10.2903','10.2980','10.2989','10.30965','10.3109','10.31124','10.3137','10.3138','10.3139','10.3141','10.3167','10.3168','10.3171','10.3181','10.3182','10.3184','10.3188','10.31920','10.3208','10.3233','10.32731','10.3366','10.3382','10.3389','10.3390','10.3402','10.34133','10.35808','10.3763','10.3828','10.3920','10.3928','10.3945','10.3997','10.4037','10.4043','10.4049','10.4081','10.4085','10.4135','10.4137','10.4141','10.4155','10.4158','10.4161','10.4269','10.4315','10.4319','10.4337','10.4997','10.5004','10.5006','10.5014','10.5149','10.5195','10.51952','10.5197','10.5235','10.5254','10.5301','10.5325','10.5326','10.5382','10.5406','10.5408','10.5422','10.54272','10.5465','10.5558','10.5665','10.5694','10.56952','10.5810','10.5840','10.5871','10.5942','10.5951','10.6061','10.65109','10.7208','10.7227','10.7228','10.7326','10.7547','10.7551','10.7566','10.7589','10.7591','10.7765','10.7767','10.7788','10.7863')
  QUALIFY row_number() OVER (PARTITION BY lower(m.native_id) ORDER BY m.nbytes >= 8000 DESC, m.fetched_at DESC, m.nbytes DESC, m.file_key) = 1
), pg AS (
  SELECT n.*, coalesce(d.has_tie, false) AS has_tie
  FROM newest n LEFT JOIN seen_doi d ON d.doi = n.doi
  WHERE (d.doi IS NULL OR d.has_tie) AND NOT EXISTS (SELECT 1 FROM seen s WHERE s.file_key = n.file_key)
), pw AS (
  SELECT pg.*, l.work_id
  FROM pg JOIN (SELECT lower(native_id) AS doi, min(work_id) AS work_id FROM openalex.works.location_work_ids
                WHERE native_id_namespace = 'doi' AND work_id IS NOT NULL AND lower(native_id) IN (SELECT doi FROM pg)
                GROUP BY 1) l ON l.doi = pg.doi
  WHERE pg.has_tie OR NOT EXISTS (SELECT 1 FROM openalex_restricted.author_emails.seat_emails s WHERE s.work_id = l.work_id)
), b AS (
  SELECT work_id, array_sort(collect_list(struct(author_sequence AS seq, raw_author_name AS name))) AS seats
  FROM openalex.works.work_authors WHERE raw_author_name IS NOT NULL AND work_id IN (SELECT work_id FROM pw)
  GROUP BY 1 HAVING count(*) <= 1000
)
SELECT pw.file_key, pw.doi, pw.work_id, pw.nbytes, b.seats, pmod(xxhash64(pw.file_key, 3157), 10000) AS h
FROM pw JOIN b ON b.work_id = pw.work_id
