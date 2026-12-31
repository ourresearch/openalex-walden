-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### Funder-reported links: the papers funders list for their own grants
-- MAGIC
-- MAGIC Each source is one row of `link_sources` (its name, the identifiers tried in order, and whether a link must look like
-- MAGIC the listed output) and one mapping view, `<source>_listed`, that unpacks its newest object (the Awards job's pin) into
-- MAGIC the same columns. One matching path does the rest and writes:
-- MAGIC - `openalex.awards.funder_reported_link_matches`: one row per source, listed output and candidate work, with the tier,
-- MAGIC   the evidence, `accepted` and the object read;
-- MAGIC - `openalex.awards.funder_reported_links`: the accepted links, one row per `(source, work_id, funder_id)` with the
-- MAGIC   source's grant ids (`award_ids`, sorted; empty for a source that lists no grants). Nightly Grants reads it as one leg.
-- MAGIC
-- MAGIC **Rule.** The first tier, in the source's order, with a candidate decides. `doi`, `pmid`: every work holding the
-- MAGIC identifier. `work`: the OpenAlex work the list names, as given. `title`: the same normalized title (at least 20
-- MAGIC characters, year within 1, at most 50 works share it), and one such work or one that shares a listed author. A
-- MAGIC `title_or_author` source accepts a DOI or PMID link when the titles are close or a listed surname is an author's last
-- MAGIC name (`Wolf, M.` and `M. Wolf`: wolf; over 100 authors: the title decides), a `work` link as given (the list names the
-- MAGIC work itself: nothing to compare), and a title link when the title is equal,
-- MAGIC a listed surname is an author's last name, the work is not a dataset-like record while the funder lists an article,
-- MAGIC book or thesis, and the year, volume or first page agrees. A link naming a grant is kept only when the grant is an award
-- MAGIC in `openalex_awards_raw` under provenance = source, and takes that award's `funder_id`.
-- MAGIC
-- MAGIC **`refmatch`** (last, for publications no identifier names): Casey's reference matcher (`notebooks/references/matcher`)
-- MAGIC decides each such output once, in the task `match_listed_outputs` after this one (`MatchListedOutputs.py`), and keeps
-- MAGIC its pick in `openalex.awards.funder_reported_refmatch_picks`, keyed by the output as listed (`listed_key`: title and surnames;
-- MAGIC FWF renumbers its output ids between fetches). The tier takes that linked pick, and accepts it only when the work's
-- MAGIC own title is the listed title (normalized, "; In: <book>" cut) and, as a title link, it is not a dataset-like or
-- MAGIC abstract record while the funder lists an article, book or thesis: the
-- MAGIC title guard of the 23 Nov FWF grade (205 of 209 right). A decision made today is read by tomorrow's run.
-- MAGIC
-- MAGIC **`neartitle`** (oxjob #2632; after refmatch, for the sources that set it: KAKEN, FWF, NWO): the listed title is a near
-- MAGIC spelling of one work's (a typo, a subtitle or issue note the list leaves off), for an output the reference matcher found
-- MAGIC no same-title work for. `MatchNearTitles.py` decides each once, in the task `match_near_titles`, into
-- MAGIC `openalex.awards.funder_reported_neartitle_picks`; the tier takes the linked pick unless it is a held record (whatever
-- MAGIC is listed), a list with authors has none of them on the work, or a book listed without authors meets a thesis or chapter.
-- MAGIC
-- MAGIC **HAL** (oxjob #2594, ZD 28397): the European grants a HAL deposit declares whose own full text prints the grant
-- MAGIC number (HAL's full-text index, `scripts/local/hal_eu_links_to_s3.py`; #362's rule for ANR), as `cordis` or `erc` awards.
-- MAGIC The deposit is its work by HAL location (`oai:HAL:<id>v<n>`; tier `work`, check `none`).
-- MAGIC
-- MAGIC **CORDIS deliverables** (oxjob #2943): the public deliverables of EU projects, loaded as works by
-- MAGIC `notebooks/ingest/CordisDeliverables.py`, each linked to its project's `cordis` or `erc` award (tier `work`).
-- MAGIC
-- MAGIC **CORDIS publication lists** (oxjob #2951): the publications each Horizon 2020 and Horizon Europe project reported to the
-- MAGIC Commission (`scripts/local/cordis_publications_to_s3.py`), as `cordis` or `erc` awards: tier `doi`, check `title_or_author`
-- MAGIC (the DOI's work has the listed title or one of the listed authors; beneficiaries type these lists).
-- MAGIC
-- MAGIC **NSF** (oxjob #2711): the journal papers each NSF award's PI reported, from the NSF Award API (`jrnl`, fed by NSF's
-- MAGIC Public Access Repository; `scripts/local/nsf_par_links_to_s3.py`), as `nsf_award_search` awards: tiers `doi` (no title links: they graded under the bar, 3 Dec), check
-- MAGIC `title_or_author`, and only where the paper's own credit agrees (`credit_agrees`): it names the listed grant or a
-- MAGIC collaborative sibling, or it credits NSF and names no NSF grant at all.
-- MAGIC
-- MAGIC **Repository-declared grants** (oxjob #3341): the grant a repository's record of a paper declares
-- MAGIC (`info:eu-repo/grantAgreement/...`), kept where the paper's own text prints the number, as `aris_ecris`,
-- MAGIC `portal_fis_isciii` and `rscf` awards: the frozen list `openalex.awards.repo_declared_links`, made once from #3341's
-- MAGIC tables (12 Dec 2026), the record's work as given (tier `work`, check `none`). Graded blind on 23 Dec 2026: ARIS 45 of
-- MAGIC 45 right, ISCIII 44 of 45, RSF 45 of 45.
-- MAGIC
-- MAGIC **Gates, per source, before the links change:** it lists outputs and at least 99% of its grant ids are awards in raw;
-- MAGIC its links are at least 95% and (when it holds any) at most 125% of the links it holds now. A source that fails keeps its
-- MAGIC links, the others are written by one MERGE (deletions mirrored; a source dropped from `link_sources` loses its links),
-- MAGIC and the run then fails naming it. A source whose object cannot be read stops the run before anything is written.
-- MAGIC A task of Funder Reported Work Funders (23:30 UTC, before Nightly Grants at 00:00 UTC).
-- MAGIC Undo: `RESTORE TABLE openalex.awards.funder_reported_links TO VERSION AS OF <the version before the run>`.

-- COMMAND ----------

-- The links table exists before anything can fail: its readers always have their input.
CREATE TABLE IF NOT EXISTS openalex.awards.funder_reported_links (source STRING, work_id BIGINT, funder_id BIGINT, award_ids ARRAY<STRING>) USING delta;

-- COMMAND ----------

-- An intentional change bigger than the shrink and growth gates allow (a refmatch backfill batch, an undo) is written for one
-- source on one UTC day by a row here, added by hand with the reason and who said yes. Coverage is never overridden.
CREATE TABLE IF NOT EXISTS openalex.awards.funder_reported_links_gate_overrides (source STRING, run_date DATE, reason STRING, by STRING)
USING delta;

-- COMMAND ----------

-- The reference matcher's decisions (MatchListedOutputs.py writes them), one row per source and listed output it decided,
-- keyed by what the funder lists (listed_key: title and surnames), not its output id, which FWF renumbers between fetches.
-- The refmatch tier reads them, so the table exists before anything reads it.
CREATE TABLE IF NOT EXISTS openalex.awards.funder_reported_refmatch_picks (source STRING, listed_key STRING, output_key STRING,
  title_key STRING, guard_key STRING, text STRING, text_hash BIGINT, work_id BIGINT, score DOUBLE, checklist_p DOUBLE,
  in_band BOOLEAN, linked BOOLEAN, n_candidates INT, status STRING, decided_at TIMESTAMP, run_id STRING) USING delta;

-- COMMAND ----------

-- The near-title decisions (MatchNearTitles.py writes them, oxjob #2632), one row per source and listed article title and
-- year it decided. The neartitle tier reads the linked ones, so the table exists before anything reads it.
CREATE TABLE IF NOT EXISTS openalex.awards.funder_reported_neartitle_picks (source STRING, title_key STRING, year INT, work_id BIGINT,
  distance DOUBLE, extends BOOLEAN, n_best BIGINT, status STRING, decided_at TIMESTAMP, run_id STRING) USING delta;

-- COMMAND ----------

-- Regex backslashes are double-escaped ('\\s', '\\d'), as walden's SQL does. Stop if this engine reads them differently.
SELECT assert_true(regexp_extract('see 10.1234/ab.c x', '(10\\.[0-9]{4,9}/[^\\s]+)', 1) = '10.1234/ab.c',
  'LINKS_REGEX_MODE: double-escaped regex backslashes did not reach the regex engine as single ones, STOP');

-- COMMAND ----------

-- Titles and names are compared as location_work_match_keys.nt (notebooks/location_matching/sql/keys.sql).
CREATE OR REPLACE TEMPORARY FUNCTION match_text(s STRING) RETURNS STRING RETURN
  nullif(trim(regexp_replace(lower(translate(regexp_replace(coalesce(s, ''), '<[^>]+>', ' '),
    'ÁÀÂÄÃÅÇÉÈÊËÍÌÎÏÑÓÒÔÖÕØÚÙÛÜÝáàâäãåçéèêëíìîïñóòôöõøúùûüýÿ',
    'AAAAAACEEEEIIIINOOOOOOUUUUYaaaaaaceeeeiiiinoooooouuuuyy')), '[^\\p{L}\\p{N}]+', ' ')), '');

-- COMMAND ----------

-- A listed output as the funder lists it: its title, and its surnames lower-cased, sorted, then normalized (a SQL function
-- cannot call match_text inside a lambda). The reference matcher keys its
-- decisions on it (MatchListedOutputs.py reads this definition), so a renumbered output keeps its decision.
CREATE OR REPLACE TEMPORARY FUNCTION listed_key(title STRING, surnames ARRAY<STRING>) RETURNS STRING RETURN
  concat_ws('|', match_text(title), match_text(array_join(array_sort(array_distinct(transform(coalesce(surnames, array()),
    x -> lower(x)))), ' ')));

-- COMMAND ----------

-- A title key that compares Japanese (and Chinese) titles as written either way: full-width digits and letters read as
-- ASCII, and no space next to a kanji or kana ('ICTを用いた' = 'ICT を用いた', '（２）' = '(2)'). A key without such a character
-- is unchanged, so no other source's key moves. The refmatch title guard compares it (MatchListedOutputs.py reads it too).
CREATE OR REPLACE TEMPORARY FUNCTION cjk_key(k STRING) RETURNS STRING RETURN
  CASE WHEN k RLIKE '[\\p{IsHan}\\p{IsHiragana}\\p{IsKatakana}]' THEN regexp_replace(translate(k, '０１２３４５６７８９ａｂｃｄｅｆｇｈｉｊｋｌｍｎｏｐｑｒｓｔｕｖｗｘｙｚ', '0123456789abcdefghijklmnopqrstuvwxyz'),
    ' (?=[\\p{IsHan}\\p{IsHiragana}\\p{IsKatakana}])|(?<=[\\p{IsHan}\\p{IsHiragana}\\p{IsKatakana}]) ', '') ELSE k END;

-- COMMAND ----------

-- One row per source. source: the provenance of its awards in openalex_awards_raw (sources.csv), or of its file when it
-- lists no grants. tiers: identifiers tried, in order; the reference matcher (refmatch) comes last for every source, for
-- the publications with a title that nothing else names (a source that lists only DOIs never reaches it).
-- check: title_or_author, the work must look like the listed output; none, the funder's identifiers are trusted.
-- credit_checked_sources (below): NSF's lists hold every paper a PI reported under an award, wider than what paid for it, so a link is
-- kept only where the work's own credit agrees, read from the other funder legs and its own funding text (never from this
-- notebook's links): it names the listed grant or a collaborative sibling of it, or it credits the funder (or a
-- directorate or division of it) and names none of the funder's grants. Graded against the papers' own funding text
-- (oxjob #2711, 28 Nov 2026): papers with no NSF credit, ~70% named NSF; papers naming other NSF grants, 1 in 18 named the
-- listed one. The EU's publication lists are as wide (oxjob #2951, blind of 7 Dec: of the listed papers OpenAlex links to
-- no record of the grant, 51% named it, 71% named it or credited the EU without a number).
CREATE OR REPLACE TEMP VIEW link_sources AS SELECT * FROM VALUES
  ('nwopen', 'doi,title,neartitle', 'title_or_author'),
  ('fwf_open_api', 'doi,pmid,neartitle', 'title_or_author'),
  ('anr_opendata', 'doi,work', 'none'),
  ('kaken', 'doi,work,neartitle', 'none'),
  ('hakai_publications', 'doi', 'none'),
  ('cordis', 'work,doi', 'title_or_author'),   -- work: HAL deposits and deliverables, doi: the publication lists (#2951)
  ('erc', 'work,doi', 'title_or_author'),
  ('nsf_award_search', 'doi', 'title_or_author'),   -- DOI links only: its title links graded 21 of 24 (3 Dec), its DOI links 90 of 91
  ('aris_ecris', 'work', 'none'),   -- oxjob #3341, grants a repository declares and the paper prints: the record's work, as given
  ('portal_fis_isciii', 'work', 'none'),
  ('rscf', 'work', 'none')
AS t(source, tiers, check);

-- COMMAND ----------

-- The sources whose links must also agree with the paper's own credit (step 3), each with its funder family (step 3's
-- credit_families). A list of its own, so link_sources keeps the three columns MatchListedOutputs and MatchNearTitles read.
-- Only links by an identifier or title are checked: a work link (HAL deposits, CORDIS deliverables) is the funder naming the
-- work itself.
CREATE OR REPLACE TEMP VIEW credit_checked_sources AS SELECT * FROM VALUES
  ('nsf_award_search', 'nsf'),
  ('cordis', 'eu'),
  ('erc', 'eu')
AS t(source, family);

-- COMMAND ----------

-- NWO: products_json lists each project's products (NWOpen), the DOI inside url_open_access. Patents and contracts are not works.
CREATE OR REPLACE TEMP VIEW nwopen_listed AS
WITH objects AS (
  SELECT project_id, products_json, _metadata FROM read_files('s3://openalex-ingest/awards/nwopen/*.parquet', format => 'parquet')
),
products AS (
  SELECT project_id, _metadata.file_path AS object, posexplode(from_json(products_json, 'array<map<string,string>>')) AS (i, p)
  FROM objects
  WHERE _metadata.file_path = (SELECT max_by(_metadata.file_path, struct(_metadata.file_modification_time, _metadata.file_path)) FROM objects)
)
SELECT project_id AS award_id, CAST(NULL AS BIGINT) AS funder_id, CAST(i AS STRING) AS output_key, p['url_open_access'] AS doi,
  CAST(NULL AS STRING) AS pmid, CAST(NULL AS BIGINT) AS work_id, p['title'] AS title, try_cast(p['year'] AS INT) AS year, p['edition'] AS volume, p['start'] AS first_page,
  CASE p['type'] WHEN 'Wetenschappelijk artikel' THEN 'article' WHEN 'Boek' THEN 'book' WHEN 'Proefschrift' THEN 'thesis' END AS output_type,
  from_json(p['authors'], 'array<struct<last_name:string>>').last_name AS surnames, object
FROM products
WHERE coalesce(p['type'], '') NOT IN ('Octrooi', 'Contract');

-- COMMAND ----------

-- FWF: outputs lists each project's outputs (Open API) with the authors' surnames. Older objects have no outputs column.
-- output_type: set for publications only (talks, prizes, data and the like stay NULL); a preprint counts as an article.
CREATE OR REPLACE TEMP VIEW fwf_open_api_listed AS
WITH objects AS (
  SELECT code, outputs, _metadata FROM read_files('s3://openalex-ingest/awards/fwf_open_api/*.parquet', format => 'parquet', mergeSchema => true)
),
outputs AS (
  SELECT code, _metadata.file_path AS object, explode(outputs) AS o
  FROM objects
  WHERE _metadata.file_path = (SELECT max_by(_metadata.file_path, struct(_metadata.file_modification_time, _metadata.file_path)) FROM objects)
)
SELECT code AS award_id, CAST(NULL AS BIGINT) AS funder_id, o.output_id AS output_key, o.doi, o.pmid, CAST(NULL AS BIGINT) AS work_id,
  o.title, CAST(NULL AS INT) AS year,
  CAST(NULL AS STRING) AS volume, CAST(NULL AS STRING) AS first_page,
  CASE WHEN o.category = 'publications' THEN CASE o.type WHEN 'Journal Article' THEN 'article' WHEN 'Preprint' THEN 'article' WHEN 'Book' THEN 'book'
    WHEN 'PhD Thesis' THEN 'thesis' WHEN 'Postdoctoral Thesis' THEN 'thesis' WHEN 'Master Thesis' THEN 'thesis'
    ELSE 'publication' END END AS output_type, o.surnames, object
FROM outputs;

-- COMMAND ----------

-- ANR: one row per DOI with the grants that funded it (anr_work_links_to_s3.py), and the works whose HAL deposit names
-- an ANR code in its own text (hal_anr_work_links, oxjob #362).
CREATE OR REPLACE TEMP VIEW anr_opendata_listed AS
SELECT trim(grant_id) AS award_id, CAST(NULL AS BIGINT) AS funder_id, doi AS output_key, doi, CAST(NULL AS STRING) AS pmid,
  CAST(NULL AS BIGINT) AS work_id, CAST(NULL AS STRING) AS title, CAST(NULL AS INT) AS year, CAST(NULL AS STRING) AS volume,
  CAST(NULL AS STRING) AS first_page, CAST(NULL AS STRING) AS output_type, CAST(NULL AS ARRAY<STRING>) AS surnames, object
FROM (SELECT doi, explode(anr_grants) AS grant_id, _metadata.file_path AS object
      FROM read_files('s3://openalex-ingest/awards/anr/anr_work_links.parquet', format => 'parquet'))
WHERE trim(grant_id) <> ''
UNION ALL
SELECT funder_award_id, CAST(NULL AS BIGINT), concat(coalesce(hal_id, ''), '/', work_id), CAST(NULL AS STRING), CAST(NULL AS STRING), work_id,
  CAST(NULL AS STRING), CAST(NULL AS INT), CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS ARRAY<STRING>),
  'openalex.awards.hal_anr_work_links'
FROM openalex.awards.hal_anr_work_links;

-- COMMAND ----------

-- KAKEN: products_json lists each project's research products (the KAKEN API fetch): the DOI, and for the refmatch tier the
-- title and year of journal articles and books (KAKEN lists no authors; other product types have no output_type, so are never
-- matched). Until the version-DOI fallback, the 8 Jul links are kept (their scrape is gone) except on a paper with no DOI now,
-- and except a PMID's copy (oxjob #2875): the 8 Jul list also filed some papers' rows under their PMID as the work id, so an
-- exact copy of the paper's own row (same funder, same grants) sat on the unrelated old work, or merged-away id, whose id is
-- that number (W22988483, a 2012 Russian economics paper, carried the grants of the 2012 paper whose PMID is 22988483).
CREATE OR REPLACE TEMP VIEW kaken_listed AS
WITH objects AS (
  SELECT project_id, products_json, _metadata FROM read_files('s3://openalex-ingest/awards/kaken_api/*.parquet', format => 'parquet')
),
products AS (
  SELECT project_id, _metadata.file_path AS object, posexplode(from_json(products_json, 'array<map<string,string>>')) AS (i, p)
  FROM objects
  WHERE _metadata.file_path = (SELECT max_by(_metadata.file_path, struct(_metadata.file_modification_time, _metadata.file_path)) FROM objects)
),
works AS (   -- the one read of the works: which have no DOI now, and each paper's PMID
  SELECT id, doi IS NULL AS no_doi, try_cast(regexp_extract(ids['pmid'], '(\\d+)$', 1) AS BIGINT) AS pmid
  FROM openalex.works.openalex_works WHERE doi IS NULL OR ids['pmid'] IS NOT NULL
),
pmid_copies AS (   -- each 8 Jul row of a paper with a PMID, keyed by that PMID as a work id (never the paper's own id)
  SELECT DISTINCT w.pmid AS work_id, p.funder_id, array_sort(array_distinct(p.award_ids)) AS award_ids
  FROM openalex.awards.kaken_work_funders p JOIN works w ON w.id = p.work_id
  WHERE w.pmid <> w.id
)
SELECT project_id AS award_id, CAST(NULL AS BIGINT) AS funder_id, CAST(i AS STRING) AS output_key, p['doi'] AS doi,
  CAST(NULL AS STRING) AS pmid, CAST(NULL AS BIGINT) AS work_id,
  CASE WHEN p['type'] IN ('journal_article', 'book') THEN nullif(trim(p['title']), '') END AS title, try_cast(p['year'] AS INT) AS year,
  CAST(NULL AS STRING) AS volume, CAST(NULL AS STRING) AS first_page,
  CASE p['type'] WHEN 'journal_article' THEN 'article' WHEN 'book' THEN 'book' END AS output_type, CAST(array() AS ARRAY<STRING>) AS surnames, object
FROM products
UNION ALL
SELECT award_id, CAST(NULL AS BIGINT), concat('W', k.work_id), CAST(NULL AS STRING), CAST(NULL AS STRING), k.work_id, CAST(NULL AS STRING),
  CAST(NULL AS INT), CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS ARRAY<STRING>),
  'openalex.awards.kaken_work_funders'
FROM openalex.awards.kaken_work_funders k LATERAL VIEW explode(k.award_ids) t AS award_id
WHERE NOT EXISTS (SELECT 1 FROM works w WHERE w.id = k.work_id AND w.no_doi)
  AND NOT EXISTS (SELECT 1 FROM pmid_copies c WHERE c.work_id = k.work_id AND c.funder_id = k.funder_id
                  AND c.award_ids = array_sort(array_distinct(k.award_ids)));

-- COMMAND ----------

-- Hakai: the DOIs on its own publications list (hakai_outputs_to_s3.py). It names no grants, only the funder.
CREATE OR REPLACE TEMP VIEW hakai_publications_listed AS
SELECT CAST(NULL AS STRING) AS award_id, CAST(funder_id AS BIGINT) AS funder_id, doi AS output_key, doi, CAST(NULL AS STRING) AS pmid,
  CAST(NULL AS BIGINT) AS work_id, CAST(NULL AS STRING) AS title, CAST(NULL AS INT) AS year, CAST(NULL AS STRING) AS volume, CAST(NULL AS STRING) AS first_page,
  CAST(NULL AS STRING) AS output_type, CAST(NULL AS ARRAY<STRING>) AS surnames, _metadata.file_path AS object
FROM read_files('s3://openalex-ingest/awards/hakai/hakai_outputs.parquet', format => 'parquet');

-- COMMAND ----------

-- HAL (oxjob #2594): the European grants HAL deposits declare whose own full text prints the grant number, from HAL's
-- full-text index (scripts/local/hal_eu_links_to_s3.py; the rule #362 applies to ANR in hal_anr_work_links: declared links alone
-- graded 66/100 on 25 Nov). The deposit is its work by HAL location. A number counts only when raw holds it as a cordis or
-- erc award, so a grant our feeds lack never weighs on a source's coverage.
CREATE OR REPLACE TEMP VIEW hal_eu_listed AS
WITH objects AS (
  SELECT hal_id, grant_number, _metadata FROM read_files('s3://openalex-ingest/awards/hal_eu/*.parquet', format => 'parquet')
),
verified AS (
  SELECT DISTINCT trim(hal_id) AS hal_id, trim(grant_number) AS award_id, _metadata.file_path AS object
  FROM objects
  WHERE _metadata.file_path = (SELECT max_by(_metadata.file_path, struct(_metadata.file_modification_time, _metadata.file_path)) FROM objects)
    AND trim(grant_number) RLIKE '^([0-9]{6}|101[0-9]{6})$'   -- a European grant agreement number (nih_fold.EU_NUMBER)
),
works AS (
  SELECT DISTINCT regexp_extract(native_id, '^oai:HAL:(.+?)(v[0-9]+)?$', 1) AS hal_id, work_id
  FROM openalex.works.location_work_ids
  WHERE provenance IN ('repo', 'repo_backfill') AND native_id LIKE 'oai:HAL:%' AND work_id IS NOT NULL
),
awards AS (
  SELECT DISTINCT provenance AS source, funder_award_id AS award_id FROM openalex.awards.openalex_awards_raw
  WHERE provenance IN ('cordis', 'erc')
)
SELECT a.source, v.award_id, concat(v.hal_id, '/', w.work_id) AS output_key, w.work_id, v.object
FROM verified v
JOIN awards a ON a.award_id = v.award_id
JOIN works w ON w.hal_id = v.hal_id;

-- COMMAND ----------

-- CORDIS's own project deliverables (oxjob #2943, notebooks/ingest/CordisDeliverables.py): each deliverable is an output of
-- the project whose grant number its record carries (`funders[].awards`), as the work that record became. A number counts only
-- when raw holds it as a cordis or erc award (99.99% did on 4 Dec 2026).
CREATE OR REPLACE TEMP VIEW cordis_deliverables_listed AS
WITH d AS (
  SELECT DISTINCT p.native_id, trim(a) AS award_id
  FROM openalex.repo.cordis_deliverables_parsed p LATERAL VIEW explode(p.funders) f AS fu LATERAL VIEW explode(fu.awards) x AS a
),
works AS (
  SELECT DISTINCT native_id, work_id FROM openalex.works.location_work_ids
  WHERE provenance = 'repo' AND native_id_namespace = 'cordis' AND work_id IS NOT NULL
),
awards AS (
  SELECT DISTINCT provenance AS source, funder_award_id AS award_id FROM openalex.awards.openalex_awards_raw
  WHERE provenance IN ('cordis', 'erc')
)
SELECT a.source, d.award_id, d.native_id AS output_key, w.work_id, 'openalex.repo.cordis_deliverables_parsed' AS object
FROM d
JOIN awards a ON a.award_id = d.award_id
JOIN works w ON w.native_id = d.native_id;

-- COMMAND ----------

-- CORDIS's publication lists (oxjob #2951): the publications each Horizon 2020 and Horizon Europe project reported to the
-- Commission (projectPublications, scripts/local/cordis_publications_to_s3.py), by DOI, as the project's cordis or erc award.
-- A project number counts only when raw holds it as a cordis or erc award. Beneficiaries type these lists, so a DOI link
-- must look like the listed publication (check title_or_author): its title, or a listed author on the work. CORDIS gives the
-- authors as one free-text field in no fixed form ('Bauer, M., Heretsch, P.', 'Frederic Blum; Johann-Mattis List'), so every
-- word of it counts as a surname. No output type: DOI links only, never the reference matcher's (a fifth of the list has no
-- DOI; matching those by title is its own graded step).
CREATE OR REPLACE TEMP VIEW cordis_publications_listed AS
WITH objects AS (
  SELECT output_key, project_id, doi, title, authors, _metadata
  FROM read_files('s3://openalex-ingest/awards/cordis_publications/*.parquet', format => 'parquet')
),
listed AS (
  SELECT trim(output_key) AS output_key, trim(project_id) AS award_id, doi, title,
    filter(split(authors, '[^\\p{L}\\p{N}]+'), w -> length(w) >= 2) AS surnames, _metadata.file_path AS object
  FROM objects
  WHERE _metadata.file_path = (SELECT max_by(_metadata.file_path, struct(_metadata.file_modification_time, _metadata.file_path)) FROM objects)
    AND doi IS NOT NULL
),
awards AS (
  SELECT DISTINCT provenance AS source, funder_award_id AS award_id FROM openalex.awards.openalex_awards_raw
  WHERE provenance IN ('cordis', 'erc')
)
SELECT a.source, l.award_id, l.output_key, l.doi, l.title, l.surnames, l.object
FROM listed l
JOIN awards a ON a.award_id = l.award_id;

-- COMMAND ----------

-- European projects a HAL deposit declares and its text names, CORDIS's own project deliverables (#2943), and the
-- publications projects reported to the Commission (#2951), as CORDIS grants (FP7, H2020, Horizon Europe outside the ERC).
CREATE OR REPLACE TEMP VIEW cordis_listed AS
SELECT award_id, CAST(NULL AS BIGINT) AS funder_id, output_key, CAST(NULL AS STRING) AS doi, CAST(NULL AS STRING) AS pmid, work_id,
  CAST(NULL AS STRING) AS title, CAST(NULL AS INT) AS year, CAST(NULL AS STRING) AS volume, CAST(NULL AS STRING) AS first_page,
  CAST(NULL AS STRING) AS output_type, CAST(NULL AS ARRAY<STRING>) AS surnames, object
FROM hal_eu_listed WHERE source = 'cordis'
UNION ALL
SELECT award_id, CAST(NULL AS BIGINT), output_key, CAST(NULL AS STRING), CAST(NULL AS STRING), work_id, CAST(NULL AS STRING),
  CAST(NULL AS INT), CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS ARRAY<STRING>), object
FROM cordis_deliverables_listed WHERE source = 'cordis'
UNION ALL
SELECT award_id, CAST(NULL AS BIGINT), output_key, doi, CAST(NULL AS STRING), CAST(NULL AS BIGINT), title, CAST(NULL AS INT),
  CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING), surnames, object
FROM cordis_publications_listed WHERE source = 'cordis';

-- COMMAND ----------

-- European projects a HAL deposit declares and its text names, CORDIS's own project deliverables (#2943), and the
-- publications projects reported to the Commission (#2951), as ERC grants.
CREATE OR REPLACE TEMP VIEW erc_listed AS
SELECT award_id, CAST(NULL AS BIGINT) AS funder_id, output_key, CAST(NULL AS STRING) AS doi, CAST(NULL AS STRING) AS pmid, work_id,
  CAST(NULL AS STRING) AS title, CAST(NULL AS INT) AS year, CAST(NULL AS STRING) AS volume, CAST(NULL AS STRING) AS first_page,
  CAST(NULL AS STRING) AS output_type, CAST(NULL AS ARRAY<STRING>) AS surnames, object
FROM hal_eu_listed WHERE source = 'erc'
UNION ALL
SELECT award_id, CAST(NULL AS BIGINT), output_key, CAST(NULL AS STRING), CAST(NULL AS STRING), work_id, CAST(NULL AS STRING),
  CAST(NULL AS INT), CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS ARRAY<STRING>), object
FROM cordis_deliverables_listed WHERE source = 'erc'
UNION ALL
SELECT award_id, CAST(NULL AS BIGINT), output_key, doi, CAST(NULL AS STRING), CAST(NULL AS BIGINT), title, CAST(NULL AS INT),
  CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING), surnames, object
FROM cordis_publications_listed WHERE source = 'erc';

-- COMMAND ----------

-- NSF (oxjob #2711): the journal papers each award's PI reported to NSF, as the NSF Award API lists them (`jrnl`, fed by
-- NSF's Public Access Repository; scripts/local/nsf_par_links_to_s3.py). PIs type these lists, so a DOI link must also look
-- like the listed paper (its title, or a listed surname on the work). Collaborative awards list one paper under each of
-- their numbers: each becomes a link. output_type stays NULL, so the papers no DOI names don't go to the reference matcher
-- yet (a backlog of that size is its own first fill, with allow_backlog_jump).
CREATE OR REPLACE TEMP VIEW nsf_award_search_listed AS
WITH objects AS (
  SELECT award_id, output_key, doi, title, year, volume, pages, surnames, _metadata
  FROM read_files('s3://openalex-ingest/awards/nsf_par/*.parquet', format => 'parquet')
)
SELECT CAST(award_id AS STRING) AS award_id, CAST(NULL AS BIGINT) AS funder_id, CAST(output_key AS STRING) AS output_key,
  CAST(doi AS STRING) AS doi, CAST(NULL AS STRING) AS pmid, CAST(NULL AS BIGINT) AS work_id, CAST(title AS STRING) AS title,
  CAST(year AS INT) AS year, CAST(volume AS STRING) AS volume, CAST(pages AS STRING) AS first_page, CAST(NULL AS STRING) AS output_type,
  CAST(surnames AS ARRAY<STRING>) AS surnames, _metadata.file_path AS object
FROM objects
WHERE _metadata.file_path = (SELECT max_by(_metadata.file_path, struct(_metadata.file_modification_time, _metadata.file_path)) FROM objects);

-- COMMAND ----------

-- Repository-declared grants (oxjob #3341): the grant a university or national repository's record of a paper declares, kept
-- where the paper's own text prints the number. A frozen list, made once from #3341's tables of 12 Dec 2026: one row per source,
-- grant and work, the record's paper as its work. A number counts only when raw holds it under that source, so a grant our
-- feeds lack never weighs on a source's coverage.
CREATE OR REPLACE TEMP VIEW repo_declared_listed AS
WITH awards AS (
  SELECT DISTINCT provenance AS source, funder_award_id AS award_id FROM openalex.awards.openalex_awards_raw
  WHERE provenance IN ('aris_ecris', 'portal_fis_isciii', 'rscf')
)
SELECT DISTINCT d.source, d.award_id, concat_ws('/', d.native_id, CAST(d.work_id AS STRING)) AS output_key, CAST(d.work_id AS BIGINT) AS work_id,
  'repo_declared_links' AS object
FROM openalex.awards.repo_declared_links d
JOIN awards a ON a.source = d.source AND a.award_id = d.award_id;

-- COMMAND ----------

-- The grants of ARIS (Slovenia) that repositories declare and the papers print (#3341).
CREATE OR REPLACE TEMP VIEW aris_ecris_listed AS
SELECT award_id, CAST(NULL AS BIGINT) AS funder_id, output_key, CAST(NULL AS STRING) AS doi, CAST(NULL AS STRING) AS pmid, work_id,
  CAST(NULL AS STRING) AS title, CAST(NULL AS INT) AS year, CAST(NULL AS STRING) AS volume, CAST(NULL AS STRING) AS first_page,
  CAST(NULL AS STRING) AS output_type, CAST(NULL AS ARRAY<STRING>) AS surnames, object
FROM repo_declared_listed WHERE source = 'aris_ecris';

-- COMMAND ----------

-- The grants of ISCIII (Spain) that repositories declare and the papers print (#3341).
CREATE OR REPLACE TEMP VIEW portal_fis_isciii_listed AS
SELECT award_id, CAST(NULL AS BIGINT) AS funder_id, output_key, CAST(NULL AS STRING) AS doi, CAST(NULL AS STRING) AS pmid, work_id,
  CAST(NULL AS STRING) AS title, CAST(NULL AS INT) AS year, CAST(NULL AS STRING) AS volume, CAST(NULL AS STRING) AS first_page,
  CAST(NULL AS STRING) AS output_type, CAST(NULL AS ARRAY<STRING>) AS surnames, object
FROM repo_declared_listed WHERE source = 'portal_fis_isciii';

-- COMMAND ----------

-- The grants of the Russian Science Foundation that repositories declare and the papers print (#3341).
CREATE OR REPLACE TEMP VIEW rscf_listed AS
SELECT award_id, CAST(NULL AS BIGINT) AS funder_id, output_key, CAST(NULL AS STRING) AS doi, CAST(NULL AS STRING) AS pmid, work_id,
  CAST(NULL AS STRING) AS title, CAST(NULL AS INT) AS year, CAST(NULL AS STRING) AS volume, CAST(NULL AS STRING) AS first_page,
  CAST(NULL AS STRING) AS output_type, CAST(NULL AS ARRAY<STRING>) AS surnames, object
FROM repo_declared_listed WHERE source = 'rscf';

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW link_listed AS
SELECT 'nwopen' AS source, * FROM nwopen_listed
UNION ALL SELECT 'fwf_open_api', * FROM fwf_open_api_listed
UNION ALL SELECT 'anr_opendata', * FROM anr_opendata_listed
UNION ALL SELECT 'kaken', * FROM kaken_listed
UNION ALL SELECT 'hakai_publications', * FROM hakai_publications_listed
UNION ALL SELECT 'cordis', * FROM cordis_listed
UNION ALL SELECT 'erc', * FROM erc_listed
UNION ALL SELECT 'nsf_award_search', * FROM nsf_award_search_listed
UNION ALL SELECT 'aris_ecris', * FROM aris_ecris_listed
UNION ALL SELECT 'portal_fis_isciii', * FROM portal_fis_isciii_listed
UNION ALL SELECT 'rscf', * FROM rscf_listed;

-- COMMAND ----------

-- 1. What each configured source lists, read once.
CREATE OR REPLACE TABLE openalex.awards.funder_reported_link_matches USING delta AS
SELECT l.source, l.award_id, l.output_key, l.funder_id, l.doi, l.pmid, l.work_id, l.title, match_text(l.title) AS title_key, l.year,
  nullif(regexp_extract(l.volume, '(\\d+)', 1), '') AS volume, nullif(regexp_extract(l.first_page, '(\\d+)', 1), '') AS first_page,
  l.output_type, l.surnames, l.object
FROM link_listed l LEFT SEMI JOIN link_sources s ON s.source = l.source;

-- COMMAND ----------

-- oxjob #3100: the version of each table the helper table(s) below read. The rewritten statement after them
-- refuses to run (nothing written) if any of them changed in between, so the notebook never mixes two versions
-- of an input, as the single statement it replaces could not.
CREATE OR REPLACE TABLE openalex.awards._funder_reported_input_versions AS
SELECT 'openalex.awards.funder_reported_link_matches' AS tbl, max(version) AS v FROM (DESCRIBE HISTORY openalex.awards.funder_reported_link_matches)
UNION ALL SELECT 'openalex.awards.funder_reported_neartitle_picks', max(version) FROM (DESCRIBE HISTORY openalex.awards.funder_reported_neartitle_picks)
UNION ALL SELECT 'openalex.awards.funder_reported_refmatch_picks', max(version) FROM (DESCRIBE HISTORY openalex.awards.funder_reported_refmatch_picks)
UNION ALL SELECT 'openalex.works.location_work_match_keys', max(version) FROM (DESCRIBE HISTORY openalex.works.location_work_match_keys)
UNION ALL SELECT 'openalex.works.merged_work_ids', max(version) FROM (DESCRIBE HISTORY openalex.works.merged_work_ids)
UNION ALL SELECT 'openalex.works.openalex_works', max(version) FROM (DESCRIBE HISTORY openalex.works.openalex_works)

-- COMMAND ----------

-- oxjob #3100: helper table for the rewritten statement below
-- funder_reported prelude (oxjob #3100): listed_ids and candidates computed once, as in the statement (CTEs verbatim but
-- the works filter, see below). The statement evaluated listed_ids/works/candidates once per reference (4 scans and
-- 3 full shuffles of openalex_works).
CREATE OR REPLACE TABLE openalex.awards._funder_reported_listed_ids AS
WITH
rules AS (
  SELECT 20 AS min_title_chars, 1 AS max_year_gap, 50 AS max_same_title_works, 0.2 AS max_title_distance, 100 AS max_authors_checked,
    array('dataset', 'paratext', 'erratum', 'retraction', 'peer-review', 'supplementary-materials', 'conference-abstract') AS held_work_types
),
listed AS (
  -- refmatch: on for every source, after its identifier tiers; neartitle (a source that sets it) after refmatch
  SELECT m.*, s.check, concat(filter(split(s.tiers, ','), t -> t <> 'neartitle'), array('refmatch'),
    filter(split(s.tiers, ','), t -> t = 'neartitle')) AS tiers,
    nullif(regexp_extract(lower(regexp_replace(m.doi, '\\s+', '')), '(10\\.[0-9]{2,}/[^\\s"<>]+)', 1), '') AS doi_salvaged
  FROM openalex.awards.funder_reported_link_matches m JOIN link_sources s ON s.source = m.source
),
title_listed AS (
  SELECT l.* FROM listed l CROSS JOIN rules r WHERE array_contains(l.tiers, 'title') AND length(l.title_key) >= r.min_title_chars
),
refmatch_picks AS (
  -- the matcher's linked pick for each output as listed (the latest, if it decided it twice); a pick merged into another
  -- work since moves to the survivor, which must still pass the title guard
  SELECT p.source, p.listed_key, p.guard_key, coalesce(m.winner_work_id, p.work_id) AS work_id, p.score
  FROM (SELECT * FROM openalex.awards.funder_reported_refmatch_picks WHERE linked
        QUALIFY row_number() OVER (PARTITION BY source, listed_key ORDER BY decided_at DESC) = 1) p
  LEFT JOIN (SELECT loser_work_id, max(winner_work_id) AS winner_work_id FROM openalex.works.merged_work_ids GROUP BY 1) m
    ON m.loser_work_id = p.work_id
),
neartitle_picks AS (
  -- MatchNearTitles.py's linked pick for each listed article title and year (the latest); a pick merged away moves to its survivor
  SELECT p.source, p.title_key, p.year, coalesce(m.winner_work_id, p.work_id) AS work_id
  FROM (SELECT * FROM openalex.awards.funder_reported_neartitle_picks WHERE status = 'linked'
        QUALIFY row_number() OVER (PARTITION BY source, title_key, year ORDER BY decided_at DESC) = 1) p
  LEFT JOIN (SELECT loser_work_id, max(winner_work_id) AS winner_work_id FROM openalex.works.merged_work_ids GROUP BY 1) m
    ON m.loser_work_id = p.work_id
),
title_works AS (
  -- works with a listed title (location_work_match_keys.nt), unless more than max_same_title_works share it
  SELECT k.id, k.yr, k.nt
  FROM openalex.works.location_work_match_keys k LEFT SEMI JOIN title_listed l ON l.title_key = k.nt
  QUALIFY count(*) OVER (PARTITION BY k.nt) <= (SELECT max_same_title_works FROM rules)
),
listed_ids AS (
  -- each output's identifiers for its tiers. A DOI only when the value holds one: salvaged by regex, and also without URL
  -- leftovers (some works hold the salvaged spelling: '+' and '%28' are DOI characters). Work: the work id the list names.
  -- Title: the works with that title a year apart at most. Refmatch: the matcher's pick for the output as it is listed now.
  SELECT source, award_id, output_key, check, tiers, x.tier, x.id, array_sort(collect_set(x.spelling)) AS matched_by
  FROM listed LATERAL VIEW explode(array(
    named_struct('tier', 'doi', 'spelling', 'salvaged', 'id', concat('https://doi.org/', doi_salvaged)),
    named_struct('tier', 'doi', 'spelling', 'cleaned', 'id', concat('https://doi.org/', nullif(regexp_replace(regexp_replace(regexp_replace(
      try_url_decode(doi_salvaged), '[?#].*$', ''), '[.,:\\x3B]+$', ''), '/(full|abstract|pdf|epdf|html)$', ''), ''))),
    named_struct('tier', 'pmid', 'spelling', 'pmid', 'id', nullif(regexp_extract(trim(pmid), '(\\d+)$', 1), '')),
    named_struct('tier', 'work', 'spelling', 'work', 'id', CAST(work_id AS STRING)))) t AS x
  WHERE x.id IS NOT NULL AND array_contains(tiers, x.tier)
  GROUP BY source, award_id, output_key, check, tiers, x.tier, x.id
  UNION ALL
  SELECT l.source, l.award_id, l.output_key, l.check, l.tiers, 'title', CAST(k.id AS STRING), array('title')
  FROM title_listed l JOIN title_works k ON k.nt = l.title_key CROSS JOIN rules r
  WHERE abs(k.yr - l.year) <= r.max_year_gap
  UNION ALL
  SELECT l.source, l.award_id, l.output_key, l.check, l.tiers, 'refmatch', CAST(p.work_id AS STRING), array('refmatch')
  FROM listed l JOIN refmatch_picks p ON p.source = l.source AND p.listed_key = listed_key(l.title, l.surnames)
  WHERE array_contains(l.tiers, 'refmatch')
  UNION ALL
  SELECT l.source, l.award_id, l.output_key, l.check, l.tiers, 'neartitle', CAST(p.work_id AS STRING), array('neartitle')
  FROM listed l JOIN neartitle_picks p ON p.source = l.source AND p.title_key = l.title_key AND p.year <=> l.year
  WHERE array_contains(l.tiers, 'neartitle')
)
SELECT * FROM listed_ids

-- COMMAND ----------

-- oxjob #3100: helper table for the rewritten statement below
CREATE OR REPLACE TABLE openalex.awards._funder_reported_candidates AS
WITH
rules AS (
  SELECT 20 AS min_title_chars, 1 AS max_year_gap, 50 AS max_same_title_works, 0.2 AS max_title_distance, 100 AS max_authors_checked,
    array('dataset', 'paratext', 'erratum', 'retraction', 'peer-review', 'supplementary-materials', 'conference-abstract') AS held_work_types
),
listed_ids AS (SELECT * FROM openalex.awards._funder_reported_listed_ids),
works AS (
  -- openalex_works, read once: the works an identifier or title points at, under each key they can be found by
  SELECT w.id AS work_id, k.tier, k.id, match_text(w.title) AS title_key, w.type, w.publication_year AS year,
    nullif(regexp_extract(w.biblio.volume, '(\\d+)', 1), '') AS volume, nullif(regexp_extract(w.biblio.first_page, '(\\d+)', 1), '') AS first_page,
    IF(size(w.author_names_all) <= r.max_authors_checked, w.author_names_all, NULL) AS author_names
  -- oxjob #3100: the three IN filters as LEFT JOINs to the DISTINCT key sets (broadcast), one pass over openalex_works with no
  -- shuffle of it; a row is kept iff one of its keys equals a (non-NULL) listed key, as with IN in a WHERE.
  FROM (SELECT /*+ BROADCAST(kd, kp, ki) */ w0.id, w0.doi, w0.pmid, w0.title, w0.type, w0.publication_year, w0.biblio, w0.author_names_all
        FROM (SELECT id, doi, regexp_extract(ids['pmid'], '(\\d+)$', 1) AS pmid, title, type, publication_year, biblio,
                     authorships.author.display_name AS author_names_all
              FROM openalex.works.openalex_works) w0
        LEFT JOIN (SELECT DISTINCT id AS k FROM listed_ids WHERE tier = 'doi') kd ON kd.k = lower(w0.doi)
        LEFT JOIN (SELECT DISTINCT id AS k FROM listed_ids WHERE tier = 'pmid') kp ON kp.k = w0.pmid
        LEFT JOIN (SELECT DISTINCT CAST(id AS BIGINT) AS k FROM listed_ids WHERE tier IN ('title', 'work', 'refmatch', 'neartitle')) ki
          ON ki.k = w0.id
        WHERE kd.k IS NOT NULL OR kp.k IS NOT NULL OR ki.k IS NOT NULL) w
  CROSS JOIN rules r
  LATERAL VIEW explode(array(named_struct('tier', 'doi', 'id', lower(w.doi)), named_struct('tier', 'pmid', 'id', w.pmid),
    named_struct('tier', 'title', 'id', CAST(w.id AS STRING)), named_struct('tier', 'work', 'id', CAST(w.id AS STRING)),
    named_struct('tier', 'refmatch', 'id', CAST(w.id AS STRING)), named_struct('tier', 'neartitle', 'id', CAST(w.id AS STRING)))) t AS k
),
candidates AS (
  -- a work the list names is a candidate even when it is merged away (Nightly moves the link to the survivor)
  SELECT i.source, i.award_id, i.output_key, i.check, i.tiers, i.tier, i.matched_by, coalesce(w.work_id, CAST(i.id AS BIGINT)) AS work_id,
    w.title_key, w.type, w.year, w.volume, w.first_page, w.author_names
  FROM listed_ids i LEFT JOIN works w ON w.tier = i.tier AND w.id = i.id
  WHERE w.work_id IS NOT NULL OR i.tier = 'work'
)
SELECT * FROM candidates

-- COMMAND ----------

-- 2. Which works each listed output is. The table is replaced by its listed outputs with their candidates and evidence.
CREATE OR REPLACE TABLE openalex.awards.funder_reported_link_matches USING delta AS
-- oxjob #3100: same rows as the earlier statement, with fewer shuffles and scans; identical tables
-- on frozen and live inputs. Revert: git revert the commit that added this line.
WITH
-- oxjob #3100: the helper tables' input versions now (the guard in the last WHERE compares them)
input_versions_now AS (
  SELECT 'openalex.awards.funder_reported_link_matches' AS tbl, max(version) AS v FROM (DESCRIBE HISTORY openalex.awards.funder_reported_link_matches)
  UNION ALL SELECT 'openalex.awards.funder_reported_neartitle_picks', max(version) FROM (DESCRIBE HISTORY openalex.awards.funder_reported_neartitle_picks)
  UNION ALL SELECT 'openalex.awards.funder_reported_refmatch_picks', max(version) FROM (DESCRIBE HISTORY openalex.awards.funder_reported_refmatch_picks)
  UNION ALL SELECT 'openalex.works.location_work_match_keys', max(version) FROM (DESCRIBE HISTORY openalex.works.location_work_match_keys)
  UNION ALL SELECT 'openalex.works.merged_work_ids', max(version) FROM (DESCRIBE HISTORY openalex.works.merged_work_ids)
  UNION ALL SELECT 'openalex.works.openalex_works', max(version) FROM (DESCRIBE HISTORY openalex.works.openalex_works)
),
rules AS (
  SELECT 20 AS min_title_chars, 1 AS max_year_gap, 50 AS max_same_title_works, 0.2 AS max_title_distance, 100 AS max_authors_checked,
    array('dataset', 'paratext', 'erratum', 'retraction', 'peer-review', 'supplementary-materials', 'conference-abstract') AS held_work_types
),
listed AS (
  -- refmatch: on for every source, after its identifier tiers; neartitle (a source that sets it) after refmatch
  SELECT m.*, s.check, concat(filter(split(s.tiers, ','), t -> t <> 'neartitle'), array('refmatch'),
    filter(split(s.tiers, ','), t -> t = 'neartitle')) AS tiers,
    nullif(regexp_extract(lower(regexp_replace(m.doi, '\\s+', '')), '(10\\.[0-9]{2,}/[^\\s"<>]+)', 1), '') AS doi_salvaged
  FROM openalex.awards.funder_reported_link_matches m JOIN link_sources s ON s.source = m.source
),
refmatch_picks AS (
  -- the matcher's linked pick for each output as listed (the latest, if it decided it twice); a pick merged into another
  -- work since moves to the survivor, which must still pass the title guard
  SELECT p.source, p.listed_key, p.guard_key, coalesce(m.winner_work_id, p.work_id) AS work_id, p.score
  FROM (SELECT * FROM openalex.awards.funder_reported_refmatch_picks WHERE linked
        QUALIFY row_number() OVER (PARTITION BY source, listed_key ORDER BY decided_at DESC) = 1) p
  LEFT JOIN (SELECT loser_work_id, max(winner_work_id) AS winner_work_id FROM openalex.works.merged_work_ids GROUP BY 1) m
    ON m.loser_work_id = p.work_id
),
candidates AS (SELECT * FROM openalex.awards._funder_reported_candidates),
listed_names AS (
  -- the last word of each listed surname ('van der Linden' -> linden)
  SELECT DISTINCT source, award_id, output_key, name
  FROM (SELECT source, award_id, output_key, element_at(split(match_text(s), ' '), -1) AS name FROM listed LATERAL VIEW explode(surnames) t AS s)
  WHERE length(name) >= 2
),
candidate_names AS (
  -- an author's last name: the last word before a comma ('Wolf, M.'), else the last word
  SELECT source, award_id, output_key, work_id, element_at(split(match_text(IF(n LIKE '%,%', split_part(n, ',', 1), n)), ' '), -1) AS name
  FROM candidates LATERAL VIEW explode(author_names) t AS n
  WHERE check <> 'none'
),
author_matches AS (
  -- explode and join: a listed surname is the last name of one of the work's authors
  SELECT DISTINCT c.source, c.award_id, c.output_key, c.work_id
  FROM candidate_names c
  JOIN listed_names l ON l.source = c.source AND l.award_id <=> c.award_id AND l.output_key = c.output_key AND l.name = c.name
),
title_picks AS (
  -- the title tier names one work: the only candidate, or the only one sharing a listed author
  SELECT c.source, c.award_id, c.output_key,
    CASE WHEN count(*) = 1 THEN max(c.work_id) WHEN count(a.work_id) = 1 THEN max(a.work_id) END AS work_id
  FROM candidates c
  LEFT JOIN author_matches a ON a.source = c.source AND a.award_id <=> c.award_id AND a.output_key = c.output_key AND a.work_id = c.work_id
  WHERE c.tier = 'title'
  GROUP BY c.source, c.award_id, c.output_key
),
decided AS (
  -- the first tier with a candidate decides: no fall-through
  SELECT c.*
  FROM candidates c
  LEFT JOIN title_picks p ON p.source = c.source AND p.award_id <=> c.award_id AND p.output_key = c.output_key
  WHERE c.tier <> 'title' OR c.work_id = p.work_id
  QUALIFY rank() OVER (PARTITION BY c.source, c.award_id, c.output_key ORDER BY array_position(c.tiers, c.tier)) = 1
),
judged AS (
  SELECT l.source, l.award_id, l.output_key, l.check, l.funder_id AS listed_funder_id, l.doi, l.pmid, l.title, l.title_key, l.year, l.volume,
    l.first_page, l.output_type, l.surnames, l.object, d.work_id, d.tier, d.matched_by, d.type AS work_type,
    levenshtein(substr(d.title_key, 1, 200), substr(l.title_key, 1, 200))
      / greatest(length(substr(d.title_key, 1, 200)), length(substr(l.title_key, 1, 200)), 1) AS title_distance,
    coalesce(d.title_key = l.title_key, false) AS title_equal,
    a.work_id IS NOT NULL AS author_on_work,
    -- a year apart counts (the title tier's candidates are a year apart at most; NWO's one-year links graded 192/200, 3 Dec)
    coalesce(abs(d.year - l.year) <= 1 OR d.volume = l.volume OR d.first_page = l.first_page, false) AS year_or_numbers_agree,
    p.score AS refmatch_score, coalesce(cjk_key(d.title_key) = cjk_key(p.guard_key), false) AS refmatch_title_equal,
    -- a list without authors (KAKEN) keys a pick on the title alone: two papers with one title in two projects share it,
    -- so such a pick also needs the listed year (where both are known)
    size(coalesce(l.surnames, array())) > 0 OR l.year IS NULL OR d.year IS NULL OR abs(d.year - l.year) <= 1 AS refmatch_year_ok,
    -- a book listed without authors (KAKEN) is not a thesis or chapter of its title (FWF's published theses keep theirs)
    coalesce(l.output_type = 'book' AND d.type IN ('dissertation', 'book-chapter') AND size(coalesce(l.surnames, array())) = 0, false)
      AS authorless_book_held
  FROM listed l
  LEFT JOIN decided d ON d.source = l.source AND d.award_id <=> l.award_id AND d.output_key = l.output_key
  LEFT JOIN author_matches a ON a.source = d.source AND a.award_id <=> d.award_id AND a.output_key = d.output_key AND a.work_id = d.work_id
  LEFT JOIN refmatch_picks p ON d.tier = 'refmatch' AND p.source = d.source AND p.listed_key = listed_key(l.title, l.surnames)
    AND p.work_id = d.work_id
),
awards AS (
  SELECT DISTINCT provenance AS source, funder_award_id AS award_id, funder_id
  FROM openalex.awards.openalex_awards_raw
  WHERE provenance IN (SELECT source FROM link_sources)
),
linked AS (
  -- a link naming a grant takes its award's funder in raw, and none when the grant is not an award there
  SELECT j.*, IF(j.award_id IS NULL, j.listed_funder_id, a.funder_id) AS funder_id
  FROM judged j LEFT JOIN awards a ON a.source = j.source AND a.award_id = j.award_id
)
SELECT x.source, x.award_id, x.output_key, x.funder_id, x.doi, x.pmid, x.title, x.title_key, x.year, x.volume, x.first_page,
  x.output_type, x.surnames, x.object, x.work_id, x.tier, x.matched_by, x.work_type, x.title_distance, x.title_equal,
  x.author_on_work, x.year_or_numbers_agree, x.refmatch_score, x.refmatch_title_equal,
  -- a refmatch pick needs the title guard, whatever the source's check, and is held back like a title link when it is a
  -- dataset-like or abstract record while the funder lists an article, book or thesis
  x.work_id IS NOT NULL AND x.funder_id IS NOT NULL AND CASE WHEN x.tier = 'refmatch' THEN x.refmatch_title_equal AND x.refmatch_year_ok
      AND NOT coalesce(array_contains(r.held_work_types, x.work_type) AND x.output_type IN ('article', 'book', 'thesis'), false)
      AND NOT x.authorless_book_held
    -- a near title (MatchNearTitles.py): never a held record, whatever the funder lists; a list with authors needs one of
    -- them on the work; a book listed without authors is held as above
    WHEN x.tier = 'neartitle' THEN NOT coalesce(array_contains(r.held_work_types, x.work_type), false)
      AND (size(coalesce(x.surnames, array())) = 0 OR x.author_on_work) AND NOT x.authorless_book_held
    -- a work link: the list names the work itself, so there is no listed title or author to compare
    ELSE x.check = 'none' OR x.tier = 'work' OR coalesce(CASE x.tier
    WHEN 'title' THEN x.title_equal AND x.author_on_work AND x.year_or_numbers_agree
      AND NOT (array_contains(r.held_work_types, x.work_type) AND coalesce(x.output_type IN ('article', 'book', 'thesis'), false))
    ELSE x.title_distance <= r.max_title_distance OR x.author_on_work END, false) END AS accepted
FROM linked x CROSS JOIN rules r
-- oxjob #3100: the helper tables were built from the input versions this statement reads
WHERE (SELECT CASE WHEN count_if(p.v <=> c.v) = 6 THEN true
          ELSE raise_error('INPUTS_CHANGED: an input of the funder-reported helper tables changed while the notebook ran, nothing written') END
   FROM openalex.awards._funder_reported_input_versions p JOIN input_versions_now c ON c.tbl = p.tbl);

-- COMMAND ----------

-- 3. A source in credit_checked_sources keeps a link by an identifier or title only where the work's own credit agrees.
-- The evidence is read from the other funder legs and the work's own funding text, never from this notebook's links, so a
-- link never stands on itself; only works such a source links are looked at.
-- Nor is such a link added where the work already shows the same grant number on another award record of the funder's
-- family and not on the grant's own (shown_elsewhere): a paper-side copy (a deposit's 'CLOVER (734832)') that no fold has
-- merged into the grant, so the grant's own record would show it twice. When a fold retires the copy, the link comes in by
-- itself; a link the work is already served through is never taken back by this. Read from yesterday's Nightly Grants
-- (work_funding_links): over 48 hours old, the check stops.
-- The matches table is written again here with each link's four credit columns and its final accepted.
-- If the check fails (an evidence table gone, unreadable or stale), the handler writes the table without it, the gates
-- below keep every credit-checked source's links as they were, the other sources are written as usual, and the run fails
-- at the end.
DECLARE OR REPLACE VARIABLE credit_check_error STRING;

-- COMMAND ----------

BEGIN
DECLARE EXIT HANDLER FOR SQLEXCEPTION
BEGIN
  DECLARE msg STRING;
  GET DIAGNOSTICS CONDITION 1 msg = MESSAGE_TEXT;
  SET session.credit_check_error = coalesce(left(msg, 300), 'no message');
  CREATE OR REPLACE TABLE openalex.awards.funder_reported_link_matches USING delta AS
  SELECT m.* EXCEPT (accepted), CAST(NULL AS BOOLEAN) AS funder_on_work, CAST(NULL AS BIGINT) AS named_grants,
    CAST(NULL AS BOOLEAN) AS credit_agrees, CAST(NULL AS BOOLEAN) AS shown_elsewhere, m.accepted AND s.source IS NULL AS accepted
  FROM openalex.awards.funder_reported_link_matches m LEFT JOIN credit_checked_sources s ON s.source = m.source;
END;
IF (SELECT coalesce(max(last_altered), TIMESTAMP '1970-01-01') < current_timestamp() - INTERVAL 48 HOURS
    FROM system.information_schema.tables
    WHERE table_catalog = 'openalex' AND table_schema = 'awards' AND table_name = 'work_funding_links') THEN
  SELECT raise_error('openalex.awards.work_funding_links is missing or over 48 hours old: the works'' served grants are unknown');
END IF;
CREATE OR REPLACE TABLE openalex.awards.funder_reported_link_matches USING delta AS WITH
credit_families AS (
  -- NSF: a work credits NSF when it credits NSF or one of its directorates, divisions or programs, which OpenAlex keeps as
  -- funders of their own: these 85 funder records, by OpenAlex funder id (NSF and the 84 records below it in its
  -- published hierarchy, read 28 Nov 2026); a record merged since counts with its survivor. Not by ROR lineage: that
  -- family differs by 38 records (NSF-sponsored centres in, NSF offices out) and is not the rule graded. text_pattern:
  -- the funder named in a funding text. number: a grant number of the family, as it is found in a longer string.
  SELECT 'nsf' AS family, array_union(collect_set(f.funder_id), collect_set(f.merge_into_id)) AS family_ids,
    '(?i)national\\s+science\\s+foundation|\\bnsf\\b' AS text_pattern, '(?<![0-9])([0-9]{7})(?![0-9])' AS number
  FROM openalex.funders.funders f
  WHERE f.funder_id IN (
    4320306076, 4320332167, 4320332168, 4320332169, 4320332170, 4320332171, 4320332172, 4320332173, 4320332174,
    4320332179, 4320332224, 4320332265, 4320332996, 4320333593, 4320333594, 4320333620, 4320333686, 4320334563,
    4320334571, 4320336454, 4320337366, 4320337367, 4320337368, 4320337369, 4320337370, 4320337377, 4320337378,
    4320337380, 4320337386, 4320337387, 4320337388, 4320337389, 4320337390, 4320337391, 4320337392, 4320337393,
    4320337394, 4320337395, 4320337396, 4320337397, 4320337398, 4320337399, 4320337400, 4320337401, 4320337402,
    4320337403, 4320337404, 4320337405, 4320337406, 4320337407, 4320337408, 4320337409, 4320337410, 4320337411,
    4320337412, 4320337433, 4320337434, 4320337435, 4320337436, 4320337437, 4320337438, 4320337439, 4320337440,
    4320337447, 4320337448, 4320337457, 4320337535, 4320337559, 4320337562, 4320337563, 4320338007, 4320338052,
    4320338054, 4320338274, 4320338275, 4320338276, 4320338277, 4320338283, 4320338300, 4562087700, 6287026040,
    6966262553, 7346063001, 7807636480, 7908371197)
  UNION ALL
  -- the EU: its 86 programme funders (those of the ERC call-code guard) and three EU bodies whose grants carry its numbers
  -- (Euratom, IMI, ECSEL): the family of the EU grant fold (nightly_grants/lib/nih_fold.py EU_FAMILY,
  -- oxjob #690); a number is a grant agreement number, six digits (FP7, Horizon 2020) or 101 and six (late Horizon 2020,
  -- Horizon Europe): nih_fold.EU_NUMBER
  SELECT 'eu', array_union(collect_set(f.funder_id), collect_set(f.merge_into_id)),
    '(?i)european\\s+(union|commission|research\\s+council)|horizon\\s*(2020|europe)|\\bh2020\\b|\\bERC\\b|sk.odowska|marie\\s+curie|seventh\\s+framework|\\bfp7\\b|grant\\s+agreement',
    '(?<![0-9])((?:101)?[0-9]{6})(?![0-9])'
  FROM openalex.funders.funders f
  WHERE f.funder_id IN (4320314745, 4320320300, 4320326631, 4320327207, 4320332999, 4320333065, 4320334322, 4320334323, 4320334678, 4320334960,
    4320335254, 4320337662, 4320337663, 4320337664, 4320337665, 4320337668, 4320337669, 4320337670, 4320337671, 4320337755,
    4320337994, 4320337995, 4320337996, 4320337998, 4320338014, 4320338015, 4320338016, 4320338017, 4320338018, 4320338019,
    4320338020, 4320338335, 4320338336, 4320338337, 4320338338, 4320338339, 4320338340, 4320338341, 4320338342, 4320338343,
    4320338344, 4320338345, 4320338348, 4320338349, 4320338350, 4320338351, 4320338352, 4320338353, 4320338357, 4320338358,
    4320338359, 4320338360, 4320338361, 4320338362, 4320338364, 4320338365, 4320338366, 4320338367, 4320338368, 4320338369,
    4320338370, 4320338371, 4320338372, 4320338373, 4320338374, 4320338375, 4320338376, 4320338377, 4320338438, 4320338439,
    4320338440, 4320338441, 4320338442, 4320338444, 4320338445, 4320338446, 4320338447, 4320338448, 4320338449, 4320338450,
    4320338451, 4320338452, 4320338453, 4320338475, 4320338476, 4320338477, 4320338480, 4320338481, 4320338482)
),
family AS (
  SELECT family, explode(family_ids) AS member_id FROM credit_families
),
checked AS (
  -- the links step 3 judges: a credit-checked source's links by an identifier or title (a work link names the work itself)
  SELECT m.*, s.family
  FROM openalex.awards.funder_reported_link_matches m JOIN credit_checked_sources s ON s.source = m.source
  WHERE m.work_id IS NOT NULL AND m.funder_id IS NOT NULL AND m.tier <> 'work'
),
credit_works AS (
  SELECT DISTINCT source, family, work_id FROM checked
),
leg_rows AS (
  -- the work's own credit for the funder, from every funder leg except the funders' lists: publisher deposits (Crossref,
  -- DataCite), PubMed and Europe PMC, MAG, the full-text parse (GROBID) and the funder-level union
  SELECT work_id, funder_id, award_ids FROM openalex.awards.crossref_work_funders
  WHERE work_id IN (SELECT work_id FROM credit_works) AND funder_id IN (SELECT member_id FROM family)
  UNION ALL SELECT work_id, funder_id, award_ids FROM openalex.awards.datacite_work_funders
  WHERE work_id IN (SELECT work_id FROM credit_works) AND funder_id IN (SELECT member_id FROM family)
  UNION ALL SELECT work_id, funder_id, award_ids FROM openalex.awards.europepmc_work_funders
  WHERE work_id IN (SELECT work_id FROM credit_works) AND funder_id IN (SELECT member_id FROM family)
  UNION ALL SELECT work_id, funder_id, award_ids FROM openalex.awards.pubmed_work_funders
  WHERE work_id IN (SELECT work_id FROM credit_works) AND funder_id IN (SELECT member_id FROM family)
  UNION ALL SELECT paper_id, funder_id, award_ids FROM openalex.mid.work_funder
  WHERE paper_id IN (SELECT work_id FROM credit_works) AND funder_id IN (SELECT member_id FROM family)
  UNION ALL SELECT paper_id, funder_id, array(funder_award_id) FROM openalex.pdf.grobid_award_matches
  WHERE paper_id IN (SELECT work_id FROM credit_works) AND funder_id IN (SELECT member_id FROM family)
  UNION ALL SELECT work_id, funder_id, CAST(array() AS ARRAY<STRING>) FROM openalex.awards.funder_reported_work_funders
  WHERE work_id IN (SELECT work_id FROM credit_works) AND funder_id IN (SELECT member_id FROM family)
),
work_credit AS (
  SELECT DISTINCT c.source, c.work_id, r.award_ids
  FROM credit_works c JOIN family f ON f.family = c.family JOIN leg_rows r ON r.work_id = c.work_id AND r.funder_id = f.member_id
),
funding_texts AS (
  -- the work's own funding text (GROBID's acknowledgement and funding sections), where it names the funder
  SELECT DISTINCT c.source, c.work_id, concat_ws(' ', g.acknowledgement, g.funding) AS txt
  FROM credit_works c JOIN credit_families f ON f.family = c.family
  JOIN openalex.pdf.grobid_funder_sections g ON g.work_id = c.work_id
  WHERE concat_ws(' ', g.acknowledgement, g.funding) RLIKE f.text_pattern
),
named AS (
  -- the grant numbers the work names: in its legs (as written, and the number inside 'DMS-1234567' or 'CLOVER (734832)')
  -- and in its text. credited: a number of the family's shape in a credit to the funder itself
  SELECT x.source, x.work_id, k.award_key, k.award_key RLIKE concat('^', x.number, '$') AS credited
  FROM (SELECT w.source, w.work_id, f.number, explode(w.award_ids) AS a
        FROM work_credit w JOIN credit_checked_sources s ON s.source = w.source JOIN credit_families f ON f.family = s.family) x
  -- 'PHY-14-01574' is 1401574: the digits are also read with a hyphen or space between two digits closed up
  LATERAL VIEW explode(concat(array(lower(trim(x.a))), regexp_extract_all(lower(x.a), x.number, 1),
    regexp_extract_all(regexp_replace(x.a, '(?<=[0-9])[-\\s](?=[0-9])', ''), x.number, 1))) k AS award_key
  UNION
  SELECT t.source, t.work_id, k.award_key, false
  FROM (SELECT t.*, f.number FROM funding_texts t JOIN credit_checked_sources s ON s.source = t.source
        JOIN credit_families f ON f.family = s.family) t
  LATERAL VIEW explode(concat(regexp_extract_all(t.txt, t.number, 1),
    regexp_extract_all(regexp_replace(t.txt, '(?<=[0-9])-(?=[0-9])', ''), t.number, 1))) k AS award_key
),
named_grants AS (
  -- of those, the family's awards in raw (any credit-checked source of the same family: an ERC paper that names a CORDIS
  -- grant names an EU grant), and any number a leg credits to the funder: a paper whose deposit says NSF 'DMS-1742881'
  -- names an NSF grant even when that award is not among this source's (blind check, 3 Dec: 4 of 40 kept links were such
  -- papers, read as "credits NSF, names no grant"). A number in running text may be anyone's, so text numbers still count
  -- only when they are the family's awards.
  SELECT DISTINCT n.source, n.work_id, n.award_key
  FROM named n JOIN credit_checked_sources s ON s.source = n.source
  LEFT JOIN (SELECT DISTINCT c.family, lower(r.funder_award_id) AS award_key FROM openalex.awards.openalex_awards_raw r
             JOIN credit_checked_sources c ON c.source = r.provenance) a
    ON a.family = s.family AND a.award_key = n.award_key
  WHERE a.award_key IS NOT NULL OR n.credited
),
credited_works AS (
  SELECT DISTINCT source, work_id FROM work_credit UNION SELECT source, work_id FROM named_grants
),
awards_titled AS (
  -- NSF's collaborative projects: one award per institution, each titled "[program: ]Collaborative Research: <title>";
  -- title_key is the title after that prefix, compared as match_text ("fueling, and feedback" = "fueling and feedback")
  SELECT DISTINCT provenance AS source, lower(funder_award_id) AS award_key,
    match_text(regexp_replace(display_name, '(?i)^.*?collaborative\\s+research\\s*:', '')) AS title_key
  FROM openalex.awards.openalex_awards_raw
  WHERE provenance IN (SELECT source FROM credit_checked_sources) AND display_name RLIKE '(?i)collaborative\\s+research\\s*:'
),
collaborative AS (
  -- a listed grant that is a collaborative sibling of a grant the work names
  SELECT DISTINCT g.source, g.work_id, tb.award_key
  FROM named_grants g
  JOIN awards_titled ta ON ta.source = g.source AND ta.award_key = g.award_key
  JOIN awards_titled tb ON tb.source = ta.source AND tb.title_key = ta.title_key
),
served_records AS (
  -- the award records each judged work is served with (yesterday's Nightly Grants) under a funder of the family, with the
  -- family's numbers in each: a deposit's 'CLOVER (734832)' holds 734832
  SELECT DISTINCT c.source, c.work_id, r.provenance, lower(r.funder_award_id) AS record_award, k.num
  FROM credit_works c
  JOIN openalex.awards.work_funding_links w ON w.work_id = c.work_id AND w.target = 'award' AND w.status = 'served'
  JOIN openalex.awards.openalex_awards_raw r ON r.id = w.award_id
  JOIN family f ON f.family = c.family AND f.member_id = r.funder_id
  JOIN credit_families cf ON cf.family = c.family
  LATERAL VIEW explode(regexp_extract_all(r.funder_award_id, cf.number, 1)) k AS num
),
shown_elsewhere AS (
  -- a judged link whose number the work already shows on another record of the family, and not on the grant's own
  SELECT c.source, c.work_id, c.award_id
  FROM (SELECT DISTINCT source, work_id, lower(award_id) AS award_id FROM checked) c
  JOIN served_records r ON r.source = c.source AND r.work_id = c.work_id AND r.num = c.award_id
  GROUP BY c.source, c.work_id, c.award_id
  HAVING NOT max(r.provenance = c.source AND r.record_award = c.award_id)
),
judged AS (
  -- judged: a credit-checked source's link by an identifier or title, or a listed output no work was found for
  SELECT m.*, s.source IS NOT NULL AND coalesce(m.tier, '') <> 'work' AS judged
  FROM openalex.awards.funder_reported_link_matches m LEFT JOIN credit_checked_sources s ON s.source = m.source
)
SELECT m.* EXCEPT (accepted, judged),
  -- the credit columns are NULL for a row that is not judged: nothing was looked up for it
  IF(m.judged, cw.work_id IS NOT NULL, NULL) AS funder_on_work, IF(m.judged, coalesce(o.n, 0), NULL) AS named_grants,
  -- the work names the listed grant or a collaborative sibling of it, or it credits the funder and names none of its grants
  IF(m.judged, coalesce(nb.award_key IS NOT NULL OR k.award_key IS NOT NULL OR (cw.work_id IS NOT NULL AND o.n IS NULL), false), NULL)
    AS credit_agrees,
  IF(m.judged, e.work_id IS NOT NULL, NULL) AS shown_elsewhere,
  m.accepted AND (NOT m.judged OR (coalesce(nb.award_key IS NOT NULL OR k.award_key IS NOT NULL OR (cw.work_id IS NOT NULL AND o.n IS NULL), false)
    AND e.work_id IS NULL)) AS accepted
FROM judged m
LEFT JOIN credited_works cw ON cw.source = m.source AND cw.work_id = m.work_id
LEFT JOIN named_grants nb ON nb.source = m.source AND nb.work_id = m.work_id AND nb.award_key = lower(m.award_id)
LEFT JOIN (SELECT source, work_id, count(*) AS n FROM named_grants GROUP BY 1, 2) o ON o.source = m.source AND o.work_id = m.work_id
LEFT JOIN collaborative k ON k.source = m.source AND k.work_id = m.work_id AND k.award_key = lower(m.award_id)
LEFT JOIN shown_elsewhere e ON e.source = m.source AND e.work_id = m.work_id AND e.award_id = lower(m.award_id);
END;

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW link_rows AS
SELECT source, work_id, funder_id, array_sort(collect_set(award_id)) AS award_ids
FROM openalex.awards.funder_reported_link_matches
WHERE accepted
GROUP BY source, work_id, funder_id;

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE link_results ARRAY<STRUCT<source: STRING, object: STRING, listed: BIGINT, resolved: BIGINT, award_ids: BIGINT,
  award_ids_in_raw: BIGINT, links: BIGINT, links_now: BIGINT, state: STRING>>;

-- COMMAND ----------

-- Gates, frozen before the write (views are lazy, and shrink and growth read the table the MERGE changes). A link is a
-- (work, funder, grant id), or a (work, funder) for a source that lists no grants.
SET VAR link_results = (
  WITH listed AS (
    SELECT source, max(object) AS object, count(DISTINCT struct(award_id, output_key)) AS listed,
      count(DISTINCT IF(work_id IS NOT NULL, struct(award_id, output_key), NULL)) AS resolved, count(DISTINCT award_id) AS award_ids,
      count(DISTINCT IF(funder_id IS NOT NULL, award_id, NULL)) AS award_ids_in_raw
    FROM openalex.awards.funder_reported_link_matches
    GROUP BY source
  ),
  links AS (SELECT source, sum(greatest(size(award_ids), 1)) AS links FROM link_rows GROUP BY source),
  links_now AS (SELECT source, sum(greatest(size(award_ids), 1)) AS links_now FROM openalex.awards.funder_reported_links GROUP BY source),
  counts AS (
    SELECT s.source, m.object, coalesce(m.listed, 0) AS listed, coalesce(m.resolved, 0) AS resolved, coalesce(m.award_ids, 0) AS award_ids,
      coalesce(m.award_ids_in_raw, 0) AS award_ids_in_raw, coalesce(l.links, 0) AS links, coalesce(n.links_now, 0) AS links_now,
      o.source IS NOT NULL AS overridden, c.source IS NOT NULL AND session.credit_check_error IS NOT NULL AS credit_unchecked
    FROM link_sources s LEFT JOIN credit_checked_sources c USING (source) LEFT JOIN listed m USING (source) LEFT JOIN links l USING (source) LEFT JOIN links_now n USING (source)
    LEFT JOIN (SELECT DISTINCT source FROM openalex.awards.funder_reported_links_gate_overrides WHERE run_date = current_date()) o
      USING (source)
  )
  SELECT array_sort(collect_list(struct(source, object, listed, resolved, award_ids, award_ids_in_raw, links, links_now, CASE
    WHEN listed = 0 OR award_ids_in_raw < 0.99 * award_ids THEN 'kept: coverage'
    WHEN credit_unchecked THEN 'kept: credit check failed'   -- before the override: an override never writes unchecked links
    WHEN overridden THEN 'written'
    WHEN links < 0.95 * links_now THEN 'kept: shrink'
    WHEN links_now > 0 AND links > 1.25 * links_now THEN 'kept: growth'
    ELSE 'written' END AS state)))
  FROM counts
);

-- COMMAND ----------

SELECT inline(session.link_results);

-- COMMAND ----------

-- One write for every source. A source that failed a gate keeps its links. A source dropped from link_sources loses its links.
MERGE INTO openalex.awards.funder_reported_links t
USING (SELECT * FROM link_rows WHERE exists(session.link_results, r -> r.source = link_rows.source AND r.state = 'written')) s
ON t.source = s.source AND t.work_id = s.work_id AND t.funder_id = s.funder_id
WHEN MATCHED AND t.award_ids <> s.award_ids THEN UPDATE SET award_ids = s.award_ids
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND NOT exists(session.link_results, r -> r.source = t.source AND r.state <> 'written') THEN DELETE;

-- COMMAND ----------

SELECT CASE WHEN exists(session.link_results, r -> r.state <> 'written')
  THEN raise_error('LINKS_GATES: ' || concat_ws(', ', transform(filter(session.link_results, r -> r.state <> 'written'),
    r -> r.source || ' ' || r.state)) || '. Coverage: it lists no outputs or under 99% of its grant ids are awards in raw. '
    || 'Shrink, growth: its links fell under 95% or rose over 125% of the links it holds. Its links are kept as they were.'
    || coalesce(' Credit check failed: ' || session.credit_check_error, ''))
  ELSE 'all sources written' END AS result;
