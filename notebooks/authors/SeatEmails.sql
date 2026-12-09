-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### Author emails per seat, weekly refresh (oxjob #3157)
-- MAGIC
-- MAGIC `openalex.authors.seat_emails`: one row per (seat, address), a seat being (`work_id`, `author_sequence`). Plain text and
-- MAGIC **internal only** (policy P2 option B, Nick 9 Dec 2026): never add it, or any email field, to anything End 2 End syncs
-- MAGIC (ES, PostgreSQL, S3, snapshot). Three sources, each rule blind-checked at 95/100 or better (oxjob #3157 EXPLORE):
-- MAGIC 1. raw affiliation strings in `work_authors` (`seat_emails_s1`, rules own_named, shared_named, own_unnamed);
-- MAGIC 2. GROBID TEI header `<author>`/`<email>` (`seat_emails_s2`, rules tei_person with a name match, email_named); the store
-- MAGIC    `oxjob3157_tei_emails` was filled once from R2 (9 Dec, 100.4M TEIs) and this notebook adds the TEIs parsed since
-- MAGIC    from `openalex.pdf.grobid_processing_results.xml_content`;
-- MAGIC 3. PDF correspondence lines read by #736 / #3027 / #3094 (`seat_emails_s3`, rule email_named).
-- MAGIC
-- MAGIC Every step but the TEI read rebuilds from current tables, so seats follow work merges each week. The new table is built
-- MAGIC beside the old one and replaces it only if it didn't shrink more than 3% (`allow_large_change` = true to pass a planned
-- MAGIC drop). Revert: `RESTORE TABLE openalex.authors.seat_emails TO VERSION AS OF <n>` and pause the job (`jobs/seat_emails_weekly.yaml`).

-- COMMAND ----------

SELECT assert_true(CAST(:tei_lookback_days AS INT) BETWEEN 1 AND 120, 'TEI_LOOKBACK_DAYS_OUT_OF_RANGE')

-- COMMAND ----------

-- #3157 source 2 step a: every PDF record with a stored GROBID TEI (R2 openalex-grobid-xml, key = docs.parsed-pdf id).
-- One row per TEI key; bucket = checkpoint unit of the reader (work/tei/dbx_read_tei.py).
-- Revert: DROP TABLE openalex.authors.oxjob3157_tei_candidates.
CREATE OR REPLACE TABLE openalex.authors.oxjob3157_tei_candidates AS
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

-- #3157 weekly refresh, step 1: read the author emails in the headers of GROBID TEIs parsed in the last CAST(:tei_lookback_days AS INT) days
-- that the store (openalex.authors.oxjob3157_tei_emails) doesn't hold yet. The TEI text comes from
-- openalex.pdf.grobid_processing_results.xml_content (no R2 fetch). Same output as work/tei/dbx_read_tei.py: on 38,168 TEIs
-- of 25 Nov both readers produced identical rows (names, emails, corresp, author index); loose_emails is left empty.
-- Revert: DELETE FROM openalex.authors.oxjob3157_tei_emails WHERE reader_version = 'tei-sql-v1'.
INSERT INTO openalex.authors.oxjob3157_tei_emails
  (native_id, tei_key, bucket, reader_version, n_header_authors, n_header_emails, authors, loose_emails, full_fetch, n_bytes, secs, error)
WITH src AS (
  SELECT concat(g.id, '.xml.gz') AS tei_key, g.native_id,
    CASE WHEN instr(g.xml_content, '<teiHeader') > 0 AND instr(g.xml_content, '</teiHeader>') > instr(g.xml_content, '<teiHeader')
      THEN substr(g.xml_content, instr(g.xml_content, '<teiHeader'), instr(g.xml_content, '</teiHeader>') - instr(g.xml_content, '<teiHeader')) END AS h
  FROM openalex.pdf.grobid_processing_results g
  WHERE g.created_date >= current_date() - make_dt_interval(CAST(:tei_lookback_days AS INT)) AND g.status LIKE 'success%'
    AND g.xml_content IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM openalex.authors.oxjob3157_tei_emails s WHERE s.tei_key = concat(g.id, '.xml.gz'))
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
      'emails', transform(regexp_extract_all(m, '(?s)<email>(.*?)</email>', 1), e -> lower(trim(
         replace(replace(replace(replace(replace(e, '&lt;', '<'), '&gt;', '>'), '&quot;', '"'), '&apos;', ''''), '&amp;', '&'))))
    )), a -> size(a.emails) > 0) AS authors,
    size(regexp_extract_all(h, '(?s)<email>(.*?)</email>', 1)) AS n_header_emails
  FROM au
)
SELECT native_id, tei_key, CAST(pmod(xxhash64(tei_key, 3157), 100) AS INT) AS bucket, 'tei-sql-v1' AS reader_version,
  n_header_authors, n_header_emails, authors, CAST(array() AS ARRAY<STRING>) AS loose_emails, false AS full_fetch,
  CAST(length(h) AS BIGINT) AS n_bytes, CAST(NULL AS DOUBLE) AS secs, CASE WHEN h IS NULL THEN 'no_header' END AS error
FROM pa

-- COMMAND ----------

-- #3157 source 2 step b: tie GROBID TEI header emails (openalex.authors.oxjob3157_tei_emails = reader output, e.g. openalex.authors.oxjob3157_tei_emails_slice)
-- to seats. PDF record -> work: its DOI via location_work_ids (crossref, datacite), else its PMH id (repo, repo_backfill),
-- as #736 build_candidates.sql. Rules (column `how`), first that applies:
--   tei_person   the TEI author carrying the address (given + family) matches exactly one seat (family name + first
--                initial, either name order) and no OTHER seat matches the address strongly
--   email_named  the TEI author matches no seat; exactly one seat matches the address strongly and no other at all
-- Revert: DROP TABLE openalex.authors.seat_emails_s2.
CREATE OR REPLACE TABLE openalex.authors.seat_emails_s2
COMMENT 'oxjob #3157 source 2: GROBID TEI header author emails tied to seats (internal only)'
AS
WITH te AS (
  SELECT k.native_id, r.tei_key, a.idx, a.given, a.middle, a.family, a.corresp, size(r.authors) AS n_auth_with_email,
    r.n_header_authors, regexp_replace(lower(trim(em)), '[._-]+$', '') AS email
  FROM openalex.authors.oxjob3157_tei_emails r
  JOIN openalex.authors.oxjob3157_tei_candidates k ON k.tei_key = r.tei_key   -- the TEI each PDF record points to now
  LATERAL VIEW explode(r.authors) x AS a LATERAL VIEW explode(a.emails) y AS em
  WHERE r.error IS NULL AND em RLIKE '^[a-zA-Z0-9][a-zA-Z0-9._%+-]*@[a-zA-Z0-9-]+(\\.[a-zA-Z0-9-]+)*\\.[a-zA-Z]{2,}$'
),
c AS (SELECT native_id, doi, pmh FROM openalex.authors.oxjob3157_tei_candidates WHERE native_id IN (SELECT native_id FROM te)),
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
-- Revert: DROP TABLE openalex.authors.seat_emails_s1_found.
CREATE OR REPLACE TABLE openalex.authors.seat_emails_s1_found AS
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
SELECT work_id, email, evidence, carriers, size(carriers) AS n_carriers, author_sequence, author_id, raw_author_name,
  array_contains(carriers, author_sequence) AS is_carrier,
  exists(toks, t -> (length(t) >= 3 AND instr(l, t) > 0) OR (length(t) >= 4 AND instr(l, substr(t, 1, 4)) > 0))
    OR (length(l) BETWEEN 2 AND 4 AND l = array_join(transform(toks, t -> substr(t, 1, 1)), '')) AS weak_match,
  exists(toks, t -> length(t) >= 4 AND instr(l, t) > 0)
    OR (size(toks) >= 2 AND length(l) >= 3 AND (
         startswith(l, concat(ini_l, fam_l)) OR startswith(l, concat(fam_l, ini_l))
      OR startswith(l, concat(ini_f, fam_f)) OR startswith(l, concat(fam_f, ini_f)))) AS strong_match
FROM j

-- COMMAND ----------

-- #3157 source 1 step b (v2, 9 Dec): tie each (work, address) to one seat. match = weak_match OR strong_match.
-- Rules (column `how`), first that applies:
--   own_named     the one carrier (seat whose strings print it) matches the address by name
--   shared_named  2+ carriers, exactly one of them matches by name
--   other_named   no carrier matches, no seat matches weakly except exactly one non-carrier that matches strongly
--   own_unnamed   one carrier, no seat on the work matches by name
-- Not tied (left to step c): role mailboxes (local part names a role, not a person: editor, journal, office, info ...)
-- and addresses whose top-level domain is rare (< 30 addresses in the whole set: a glued word, e.g. '.eduusa').
-- Revert: DROP TABLE openalex.authors.seat_emails_s1.
CREATE OR REPLACE TABLE openalex.authors.seat_emails_s1
COMMENT 'oxjob #3157 source 1: author emails printed in raw affiliation strings, tied to seats (internal only, never served)'
AS
WITH tld AS (
  SELECT tld FROM (SELECT DISTINCT email, regexp_extract(email, '\\.([a-z]+)$', 1) AS tld FROM openalex.authors.seat_emails_s1_found)
  GROUP BY tld HAVING count(*) >= 30
),
g AS (
  SELECT f.*, (weak_match OR strong_match) AS name_match,
    count_if(is_carrier AND (weak_match OR strong_match)) OVER w AS n_carrier_named,
    count_if(NOT is_carrier AND (weak_match OR strong_match)) OVER w AS n_other_named,
    count_if(NOT is_carrier AND strong_match) OVER w AS n_other_strong
  FROM openalex.authors.seat_emails_s1_found f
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
-- Revert: DROP TABLE openalex.authors.seat_emails_s1_unassigned.
CREATE OR REPLACE TABLE openalex.authors.seat_emails_s1_unassigned
COMMENT 'oxjob #3157 source 1: affiliation-string emails on a work that no single seat claims (internal only)'
AS
WITH f AS (
  SELECT f.*, (weak_match OR strong_match) AS name_match FROM openalex.authors.seat_emails_s1_found f
  LEFT ANTI JOIN openalex.authors.seat_emails_s1 a ON a.work_id = f.work_id AND a.email = f.email
),
tied_elsewhere AS (SELECT DISTINCT email FROM openalex.authors.seat_emails_s1)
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

-- #3157 source 3: emails on PDF correspondence lines read by #736 (openalex.pdf.pdf_corresponding_reads, reader
-- 0f908f5b) and #3094 (pdf_corresponding_reads_v3), tied to seats of the work the PDF was matched to at read time.
-- Rules (column `how`), first that applies:
--   email_named  exactly one seat of the work matches the address strongly and no other seat matches it at all
--                (strong / weak as in s1a_found.sql v2)
--   line_person  the line names one person and prints one address, no seat matches the address at all, and exactly one
--                seat has that person's family name and first initial
-- Anything else is not tied (not stored here). Revert: DROP TABLE openalex.authors.seat_emails_s3.
CREATE OR REPLACE TABLE openalex.authors.seat_emails_s3
COMMENT 'oxjob #3157 source 3: emails from PDF correspondence lines (#736/#3094 reads), tied to seats (internal only)'
AS
WITH reads AS (
  SELECT work_id, pdf_key, tier, who, emails, evidence FROM openalex.pdf.pdf_corresponding_reads
  WHERE error IS NULL AND size(emails) > 0
  UNION ALL
  SELECT work_id, pdf_key, tier, who, emails, evidence FROM openalex.pdf.pdf_corresponding_reads_v3
  WHERE error IS NULL AND size(emails) > 0
),
pairs AS (
  SELECT work_id, regexp_replace(lower(trim(em)), '[._-]+$', '') AS email, first(tier) AS tier,
    first(CASE WHEN size(who) = 1 AND size(emails) = 1 THEN who[0] END) AS sole_person,
    first(pdf_key) AS pdf_key, first(substr(evidence, 1, 1000)) AS evidence
  FROM reads LATERAL VIEW explode(emails) e AS em
  WHERE em RLIKE '^[a-zA-Z0-9][a-zA-Z0-9._%+-]*@[a-zA-Z0-9-]+(\\.[a-zA-Z0-9-]+)*\\.[a-zA-Z]{2,}$'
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
j AS (
  SELECT p.*, b.author_sequence, b.author_id, b.raw_author_name, b.toks,
    regexp_replace(split(p.email, '@')[0], '[^a-z]', '') AS l,
    get(b.toks, size(b.toks) - 1) AS fam_l, get(b.toks, 0) AS fam_f,
    array_join(transform(slice(b.toks, 1, greatest(size(b.toks) - 1, 1)), t -> substr(t, 1, 1)), '') AS ini_l,
    array_join(transform(slice(b.toks, 2, greatest(size(b.toks) - 1, 1)), t -> substr(t, 1, 1)), '') AS ini_f,
    filter(split(lower(translate(coalesce(p.sole_person, ''),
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
    count_if(person_match) OVER w AS n_person
  FROM m WINDOW w AS (PARTITION BY work_id, email)
)
SELECT work_id, author_sequence, author_id AS author_id_at_collect, raw_author_name, email,
  'pdf_corresp_line' AS source, pdf_key AS source_id, evidence,
  CASE WHEN strong_match AND n_strong = 1 AND n_any = 1 THEN 'email_named' ELSE 'line_person' END AS how,
  (weak_match OR strong_match) AS name_match, strong_match, tier, current_timestamp() AS collected_at
FROM g
WHERE (strong_match AND n_strong = 1 AND n_any = 1)
   OR (sole_person IS NOT NULL AND n_any = 0 AND person_match AND n_person = 1)

-- COMMAND ----------

-- #3157: the one table. One row per (seat, address) from every source and rule that passed its blind draw (EXPLORE).
-- A (work, address) tied to different seats by different sources is left out of this table (kept in the source tables)
-- and counted in EXPLORE. Revert: DROP TABLE openalex.authors.seat_emails.
CREATE OR REPLACE TABLE openalex.authors.seat_emails_next
COMMENT 'oxjob #3157: author email addresses per seat (work_id + author_sequence), plain text, INTERNAL ONLY: never served in the API, ES, PostgreSQL, S3 or the snapshot (P2 option B, Nick 9 Dec 2026)'
AS
WITH src AS (
  SELECT work_id, author_sequence, author_id_at_collect, raw_author_name, email, source, source_id, evidence, how, collected_at
  FROM openalex.authors.seat_emails_s1 WHERE how IN ('own_named', 'shared_named', 'own_unnamed')
  UNION ALL
  SELECT work_id, author_sequence, author_id_at_collect, raw_author_name, email, source, source_id, evidence, how, collected_at
  FROM openalex.authors.seat_emails_s3 WHERE how IN ('email_named')
  UNION ALL
  SELECT work_id, author_sequence, author_id_at_collect, raw_author_name, email, source, source_id, evidence, how, collected_at
  FROM openalex.authors.seat_emails_s2 WHERE (how = 'tei_person' AND name_match) OR how = 'email_named'
),
agree AS (
  SELECT work_id, email FROM src GROUP BY work_id, email HAVING count(DISTINCT author_sequence) = 1
)
SELECT s.work_id, first(s.author_sequence) AS author_sequence, first(s.author_id_at_collect) AS author_id_at_collect,
  first(s.raw_author_name) AS raw_author_name, s.email,
  array_sort(collect_set(s.source)) AS sources, array_sort(collect_set(concat(s.source, ':', s.how))) AS rules,
  first(s.evidence) AS evidence, first(s.source_id, true) AS source_id, max(s.collected_at) AS collected_at
FROM src s JOIN agree a ON a.work_id = s.work_id AND a.email = s.email
GROUP BY s.work_id, s.email

-- COMMAND ----------

SELECT assert_true(
  (SELECT count(*) FROM openalex.authors.seat_emails_next)
    >= 0.97 * (SELECT count(*) FROM openalex.authors.seat_emails) OR :allow_large_change = 'true',
  'SEAT_EMAILS_SHRANK_OVER_3_PERCENT')

-- COMMAND ----------

SELECT assert_true(count(*) = 0, 'SEAT_EMAILS_DUPLICATE_SEAT_EMAIL')
FROM (SELECT work_id, email FROM openalex.authors.seat_emails_next GROUP BY 1, 2 HAVING count(*) > 1)

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.authors.seat_emails
COMMENT 'oxjob #3157: author email addresses per seat (work_id + author_sequence), plain text, INTERNAL ONLY: never served in the API, ES, PostgreSQL, S3 or the snapshot (P2 option B, Nick 9 Dec 2026). Refreshed weekly by jobs/seat_emails_weekly.yaml'
AS SELECT * FROM openalex.authors.seat_emails_next

-- COMMAND ----------

DROP TABLE openalex.authors.seat_emails_next
