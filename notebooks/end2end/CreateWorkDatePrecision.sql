-- Databricks notebook source
-- oxjob #1709, Jason's ruling D19 (30 Nov 2026, RULINGS § 3 Work dates): publication_date stays exactly as served, and
-- every work gets publication_date_precision: how much of that date the work's record states. day, month or year;
-- NULL when we can't tell (never a string such as 'unknown'). With month, the day shown is a placeholder (01); with
-- year, the month and day are (01-01). Jason: "just add a new attribute that says whether or not we guessed the date."
--
-- Padding only ever makes the 1st of a month (Crossref date-parts [2000], PubMed Year, DataCite "2000",
-- dc:date "2000-12" all become the 1st), so a work dated any other day is day, and CreateWorksEnriched sets that
-- without this table. This notebook decides the works dated on the 1st (216M of 432M on 30 Nov 2026):
--   1. The records the date came from: the best-ranked records (openalex.system.priority_table, as the pick ranks
--      them) whose own date is the work's date. Their precision is the most any of them states for that date, read
--      from the raw record the way its parser reads it: Crossref date-parts, PubMed PubDate / MedlineDate / the
--      'pubmed' history date, DataCite dates and publicationYear, repository dc:date strings (live and backfill).
--   2. As the D19 card says, records that were already padded before they reached us can't tell: MAG (full dates,
--      padded or not) and repositories that write a year or month as the 1st (a repository whose full dc:date dates
--      fall on the 1st 10%+ of the time, against ~3.3% by chance). Such a date counts as unknown; a work dated only
--      by one stays NULL. Crossref, PubMed and DataCite dates count as their records state them.
--   3. A work whose date is no record's own date (a later date taken from another statement, #1644's fill, #1154's
--      RePEc year, a curation): every record that states the date counts; the fill states a year (a month when it is
--      not January), RePEc a year.
-- Static inputs (the legacy backfill does not change): openalex.works.repo_backfill_date_statements and
-- repo_backfill_endpoint_dates, built once by oxjobs #1709 work/build/gen_sql.py (repo_backfill).
-- One row per work this decides; the rest stay NULL. Excluded from the content hash (CreateWorksEnriched): a new field
-- that re-stamped ~430M works would make every syncing user re-download everything; it reaches existing works through
-- the one-time index rebuild and Lakebase backfill, and new and changed works through the normal sync.
-- Revert: drop the Work_Date_Precision task and Works_Enriched's dependency on it (jobs/walden_end2end.yaml), and
-- CreateWorksEnriched's two publication_date_precision cells; the next night's build has no such column.

-- COMMAND ----------

CREATE OR REPLACE TABLE openalex.works.work_publication_date_precision
COMMENT 'oxjob #1709 (D19): publication_date_precision of every work dated on the 1st of a month whose precision we can tell (day, month or year). Works dated any other day are day; works not here stay NULL. Rebuilt by CreateWorkDatePrecision each End 2 End; merged into the build by CreateWorksEnriched.'
AS
WITH
-- works dated on the 1st of a month: the only dates padding can make
works1 AS (
  SELECT id AS work_id, publication_date AS d
  FROM openalex.works.openalex_works_base
  WHERE day(publication_date) = 1
),
locs AS (
  SELECT l.work_id, l.provenance, l.native_id, l.published_date = w.d AS gives_date, pt.priority
  FROM openalex.works.locations_mapped_curated l
  JOIN works1 w ON w.work_id = l.work_id
  LEFT JOIN openalex.system.priority_table pt ON pt.provenance = l.provenance
),
-- the records the work's date came from: the best-ranked records whose own date is the work's. MAG and series records
-- state no precision, so the next records that give the same date decide (MAG 2000-01-01 beside a repository's "2000"
-- is a year); a work only they date falls to the step below and stays NULL
best AS (
  SELECT work_id, min(priority) AS priority FROM locs
  WHERE gives_date AND provenance IN ('crossref', 'pubmed', 'datacite', 'repo')
  GROUP BY work_id
),
chosen AS (
  SELECT l.work_id, l.provenance, l.native_id
  FROM locs l JOIN best b ON b.work_id = l.work_id AND b.priority = l.priority
  WHERE l.gives_date AND l.provenance IN ('crossref', 'pubmed', 'datacite', 'repo')
),
-- works whose date no Crossref, PubMed, DataCite or repository record gives as its own date (MAG-dated, a date taken
-- from a record's other statement, a fill, a curation): every such record of the work that states the date counts
unmatched AS (
  SELECT w.work_id, w.d FROM works1 w LEFT ANTI JOIN best b ON b.work_id = w.work_id
),
needed AS (
  SELECT c.work_id, c.provenance, c.native_id, w.d
  FROM chosen c JOIN works1 w ON w.work_id = c.work_id
  WHERE c.provenance IN ('crossref', 'pubmed', 'datacite', 'repo')
  UNION ALL
  SELECT l.work_id, l.provenance, l.native_id, u.d
  FROM locs l JOIN unmatched u ON u.work_id = l.work_id
  WHERE l.provenance IN ('crossref', 'pubmed', 'datacite', 'repo')
),
-- each record's dates on the 1st of a month, with how much of each the record states (3 day, 2 month, 1 year),
-- read from the raw record the way its parser reads it (Crossref.py, PubMed.py, DataCite.py, Repo.py, RepoBackfill.py)
crossref_st AS (
  SELECT native_id, s.d, s.p
  FROM openalex.crossref.crossref_deduplicated
  LATERAL VIEW explode(array(
      named_struct('d', try_to_date(format_string('%04d-%02d-%02d', get(get(`issued`.`date-parts`, 0), 0), coalesce(get(get(`issued`.`date-parts`, 0), 1), 1), coalesce(get(get(`issued`.`date-parts`, 0), 2), 1))), 'p', size(get(`issued`.`date-parts`, 0))),
      named_struct('d', try_to_date(format_string('%04d-%02d-%02d', get(get(`published`.`date-parts`, 0), 0), coalesce(get(get(`published`.`date-parts`, 0), 1), 1), coalesce(get(get(`published`.`date-parts`, 0), 2), 1))), 'p', size(get(`published`.`date-parts`, 0))),
      named_struct('d', try_to_date(format_string('%04d-%02d-%02d', get(get(`published-online`.`date-parts`, 0), 0), coalesce(get(get(`published-online`.`date-parts`, 0), 1), 1), coalesce(get(get(`published-online`.`date-parts`, 0), 2), 1))), 'p', size(get(`published-online`.`date-parts`, 0))),
      named_struct('d', try_to_date(format_string('%04d-%02d-%02d', get(get(`published-print`.`date-parts`, 0), 0), coalesce(get(get(`published-print`.`date-parts`, 0), 1), 1), coalesce(get(get(`published-print`.`date-parts`, 0), 2), 1))), 'p', size(get(`published-print`.`date-parts`, 0))),
      named_struct('d', try_to_date(format_string('%04d-%02d-%02d', get(get(`approved`.`date-parts`, 0), 0), coalesce(get(get(`approved`.`date-parts`, 0), 1), 1), coalesce(get(get(`approved`.`date-parts`, 0), 2), 1))), 'p', size(get(`approved`.`date-parts`, 0))),
      named_struct('d', try_to_date(format_string('%04d-%02d-%02d', get(get(`posted`.`date-parts`, 0), 0), coalesce(get(get(`posted`.`date-parts`, 0), 1), 1), coalesce(get(get(`posted`.`date-parts`, 0), 2), 1))), 'p', size(get(`posted`.`date-parts`, 0))),
      named_struct('d', to_date(created.`date-time`), 'p', 3),
      named_struct('d', to_date(deposited.`date-time`), 'p', 3))) e AS s
  WHERE native_id IN (SELECT native_id FROM needed WHERE provenance = 'crossref')
),
pubmed_raw AS (
  SELECT get(filter(PubmedData.ArticleIdList.ArticleId, x -> x._IdType = 'pubmed'), 0)._VALUE AS native_id, *
  FROM openalex.pubmed.pubmed_items
),
pubmed_st AS (
  SELECT native_id, s.d, s.p
  FROM pubmed_raw
  LATERAL VIEW explode(array(
      named_struct('d', CASE WHEN MedlineCitation.Article.Journal.JournalIssue.PubDate.Year IS NOT NULL THEN try_to_date(concat_ws('-', MedlineCitation.Article.Journal.JournalIssue.PubDate.Year, coalesce(CASE WHEN length(MedlineCitation.Article.Journal.JournalIssue.PubDate.Month) = 3 THEN date_format(try_to_date(MedlineCitation.Article.Journal.JournalIssue.PubDate.Month, 'MMM'), 'MM') ELSE MedlineCitation.Article.Journal.JournalIssue.PubDate.Month END, '1'), coalesce(CAST(MedlineCitation.Article.Journal.JournalIssue.PubDate.Day AS STRING), '1'))) END, 'p', CASE WHEN MedlineCitation.Article.Journal.JournalIssue.PubDate.Month IS NULL THEN 1 WHEN MedlineCitation.Article.Journal.JournalIssue.PubDate.Day IS NULL THEN 2 ELSE 3 END),
      named_struct('d', CASE WHEN MedlineCitation.Article.Journal.JournalIssue.PubDate.Year IS NULL AND try_cast(nullif(regexp_extract(MedlineCitation.Article.Journal.JournalIssue.PubDate.MedlineDate, '(?<![0-9])(1[5-9][0-9][0-9]|20[0-9][0-9])(?![0-9])', 1), '') AS INT) IS NOT NULL THEN make_date(try_cast(nullif(regexp_extract(MedlineCitation.Article.Journal.JournalIssue.PubDate.MedlineDate, '(?<![0-9])(1[5-9][0-9][0-9]|20[0-9][0-9])(?![0-9])', 1), '') AS INT), coalesce(try_element_at(map('jan', 1, 'ene', 1, 'feb', 2, 'fev', 2, 'fév', 2, 'mar', 3, 'mär', 3, 'mrz', 3, 'apr', 4, 'abr', 4, 'avr', 4, 'may', 5, 'mai', 5, 'jun', 6, 'juin', 6, 'jul', 7, 'juil', 7, 'aug', 8, 'ago', 8, 'aout', 8, 'août', 8, 'sep', 9, 'set', 9, 'oct', 10, 'okt', 10, 'out', 10, 'nov', 11, 'dec', 12, 'déc', 12, 'dic', 12, 'dez', 12), lower(regexp_extract(MedlineCitation.Article.Journal.JournalIssue.PubDate.MedlineDate, '(?i)(?<![a-zà-ÿ])(juin|juil|aout|août|jan|ene|feb|fev|fév|mar|mär|mrz|apr|abr|avr|may|mai|jun|jul|aug|ago|sep|set|oct|okt|out|nov|dec|déc|dic|dez)', 1))), 1), CASE WHEN try_element_at(map('jan', 1, 'ene', 1, 'feb', 2, 'fev', 2, 'fév', 2, 'mar', 3, 'mär', 3, 'mrz', 3, 'apr', 4, 'abr', 4, 'avr', 4, 'may', 5, 'mai', 5, 'jun', 6, 'juin', 6, 'jul', 7, 'juil', 7, 'aug', 8, 'ago', 8, 'aout', 8, 'août', 8, 'sep', 9, 'set', 9, 'oct', 10, 'okt', 10, 'out', 10, 'nov', 11, 'dec', 12, 'déc', 12, 'dic', 12, 'dez', 12), lower(regexp_extract(MedlineCitation.Article.Journal.JournalIssue.PubDate.MedlineDate, '(?i)(?<![a-zà-ÿ])(juin|juil|aout|août|jan|ene|feb|fev|fév|mar|mär|mrz|apr|abr|avr|may|mai|jun|jul|aug|ago|sep|set|oct|okt|out|nov|dec|déc|dic|dez)', 1))) IS NOT NULL AND try_cast(nullif(regexp_extract(MedlineCitation.Article.Journal.JournalIssue.PubDate.MedlineDate, '(?i)^\\s*[12][0-9][0-9][0-9]\\s+(juin|juil|aout|août|jan|ene|feb|fev|fév|mar|mär|mrz|apr|abr|avr|may|mai|jun|jul|aug|ago|sep|set|oct|okt|out|nov|dec|déc|dic|dez)[a-zà-ÿ]*\\.?,?\\s+([0-9]{1,2})(?![0-9])', 2), '') AS INT) BETWEEN 1 AND day(last_day(make_date(try_cast(nullif(regexp_extract(MedlineCitation.Article.Journal.JournalIssue.PubDate.MedlineDate, '(?<![0-9])(1[5-9][0-9][0-9]|20[0-9][0-9])(?![0-9])', 1), '') AS INT), try_element_at(map('jan', 1, 'ene', 1, 'feb', 2, 'fev', 2, 'fév', 2, 'mar', 3, 'mär', 3, 'mrz', 3, 'apr', 4, 'abr', 4, 'avr', 4, 'may', 5, 'mai', 5, 'jun', 6, 'juin', 6, 'jul', 7, 'juil', 7, 'aug', 8, 'ago', 8, 'aout', 8, 'août', 8, 'sep', 9, 'set', 9, 'oct', 10, 'okt', 10, 'out', 10, 'nov', 11, 'dec', 12, 'déc', 12, 'dic', 12, 'dez', 12), lower(regexp_extract(MedlineCitation.Article.Journal.JournalIssue.PubDate.MedlineDate, '(?i)(?<![a-zà-ÿ])(juin|juil|aout|août|jan|ene|feb|fev|fév|mar|mär|mrz|apr|abr|avr|may|mai|jun|jul|aug|ago|sep|set|oct|okt|out|nov|dec|déc|dic|dez)', 1))), 1))) THEN try_cast(nullif(regexp_extract(MedlineCitation.Article.Journal.JournalIssue.PubDate.MedlineDate, '(?i)^\\s*[12][0-9][0-9][0-9]\\s+(juin|juil|aout|août|jan|ene|feb|fev|fév|mar|mär|mrz|apr|abr|avr|may|mai|jun|jul|aug|ago|sep|set|oct|okt|out|nov|dec|déc|dic|dez)[a-zà-ÿ]*\\.?,?\\s+([0-9]{1,2})(?![0-9])', 2), '') AS INT) ELSE 1 END) END, 'p', CASE WHEN try_element_at(map('jan', 1, 'ene', 1, 'feb', 2, 'fev', 2, 'fév', 2, 'mar', 3, 'mär', 3, 'mrz', 3, 'apr', 4, 'abr', 4, 'avr', 4, 'may', 5, 'mai', 5, 'jun', 6, 'juin', 6, 'jul', 7, 'juil', 7, 'aug', 8, 'ago', 8, 'aout', 8, 'août', 8, 'sep', 9, 'set', 9, 'oct', 10, 'okt', 10, 'out', 10, 'nov', 11, 'dec', 12, 'déc', 12, 'dic', 12, 'dez', 12), lower(regexp_extract(MedlineCitation.Article.Journal.JournalIssue.PubDate.MedlineDate, '(?i)(?<![a-zà-ÿ])(juin|juil|aout|août|jan|ene|feb|fev|fév|mar|mär|mrz|apr|abr|avr|may|mai|jun|jul|aug|ago|sep|set|oct|okt|out|nov|dec|déc|dic|dez)', 1))) IS NULL THEN 1 WHEN try_element_at(map('jan', 1, 'ene', 1, 'feb', 2, 'fev', 2, 'fév', 2, 'mar', 3, 'mär', 3, 'mrz', 3, 'apr', 4, 'abr', 4, 'avr', 4, 'may', 5, 'mai', 5, 'jun', 6, 'juin', 6, 'jul', 7, 'juil', 7, 'aug', 8, 'ago', 8, 'aout', 8, 'août', 8, 'sep', 9, 'set', 9, 'oct', 10, 'okt', 10, 'out', 10, 'nov', 11, 'dec', 12, 'déc', 12, 'dic', 12, 'dez', 12), lower(regexp_extract(MedlineCitation.Article.Journal.JournalIssue.PubDate.MedlineDate, '(?i)(?<![a-zà-ÿ])(juin|juil|aout|août|jan|ene|feb|fev|fév|mar|mär|mrz|apr|abr|avr|may|mai|jun|jul|aug|ago|sep|set|oct|okt|out|nov|dec|déc|dic|dez)', 1))) IS NOT NULL AND try_cast(nullif(regexp_extract(MedlineCitation.Article.Journal.JournalIssue.PubDate.MedlineDate, '(?i)^\\s*[12][0-9][0-9][0-9]\\s+(juin|juil|aout|août|jan|ene|feb|fev|fév|mar|mär|mrz|apr|abr|avr|may|mai|jun|jul|aug|ago|sep|set|oct|okt|out|nov|dec|déc|dic|dez)[a-zà-ÿ]*\\.?,?\\s+([0-9]{1,2})(?![0-9])', 2), '') AS INT) BETWEEN 1 AND day(last_day(make_date(try_cast(nullif(regexp_extract(MedlineCitation.Article.Journal.JournalIssue.PubDate.MedlineDate, '(?<![0-9])(1[5-9][0-9][0-9]|20[0-9][0-9])(?![0-9])', 1), '') AS INT), try_element_at(map('jan', 1, 'ene', 1, 'feb', 2, 'fev', 2, 'fév', 2, 'mar', 3, 'mär', 3, 'mrz', 3, 'apr', 4, 'abr', 4, 'avr', 4, 'may', 5, 'mai', 5, 'jun', 6, 'juin', 6, 'jul', 7, 'juil', 7, 'aug', 8, 'ago', 8, 'aout', 8, 'août', 8, 'sep', 9, 'set', 9, 'oct', 10, 'okt', 10, 'out', 10, 'nov', 11, 'dec', 12, 'déc', 12, 'dic', 12, 'dez', 12), lower(regexp_extract(MedlineCitation.Article.Journal.JournalIssue.PubDate.MedlineDate, '(?i)(?<![a-zà-ÿ])(juin|juil|aout|août|jan|ene|feb|fev|fév|mar|mär|mrz|apr|abr|avr|may|mai|jun|jul|aug|ago|sep|set|oct|okt|out|nov|dec|déc|dic|dez)', 1))), 1))) THEN 3 ELSE 2 END),
      named_struct('d', CASE WHEN get(filter(PubmedData.History.PubMedPubDate, x -> x._PubStatus = 'pubmed'), 0).Year BETWEEN 1500 AND 2100 AND get(filter(PubmedData.History.PubMedPubDate, x -> x._PubStatus = 'pubmed'), 0).Month BETWEEN 1 AND 12 THEN date_add(make_date(CAST(get(filter(PubmedData.History.PubMedPubDate, x -> x._PubStatus = 'pubmed'), 0).Year AS INT), CAST(get(filter(PubmedData.History.PubMedPubDate, x -> x._PubStatus = 'pubmed'), 0).Month AS INT), 1), CAST(least(greatest(coalesce(get(filter(PubmedData.History.PubMedPubDate, x -> x._PubStatus = 'pubmed'), 0).Day, 1), 1), 31) AS INT) - 1) END, 'p', CASE WHEN get(filter(PubmedData.History.PubMedPubDate, x -> x._PubStatus = 'pubmed'), 0).Day IS NULL THEN 2 ELSE 3 END))) e AS s
  WHERE native_id IN (SELECT native_id FROM needed WHERE provenance = 'pubmed')
),
datacite_st AS (
  SELECT id AS native_id, s.d, s.p
  FROM openalex.datacite.datacite_items
  LATERAL VIEW explode(concat(
      transform(coalesce(attributes.dates, array()), x -> named_struct('d', try_cast(trim(x.date) AS DATE), 'p', CASE WHEN trim(x.date) RLIKE '^[0-9]{4}$' THEN 1 WHEN trim(x.date) RLIKE '^[0-9]{4}-[0-9]{1,2}$' THEN 2 ELSE 3 END)),
      array(
        named_struct('d', CASE WHEN attributes.publicationYear BETWEEN 1000 AND 9999 THEN make_date(CAST(attributes.publicationYear AS INT), 1, 1) END, 'p', 1),
        named_struct('d', try_cast(attributes.registered AS DATE), 'p', 3),
        named_struct('d', try_cast(attributes.created AS DATE), 'p', 3)))) e AS s
  WHERE id IN (SELECT native_id FROM needed WHERE provenance = 'datacite')
),
-- a repository whose full dc:date dates fall on the 1st of a month far more often than dates do (10% or more of them,
-- against ~3.3% by chance; or fewer than 50 full dates, too few to tell) writes a year or a month as the 1st itself
-- (DSpace's "2000-01-01T00:00:00Z"): its full dates on the 1st can't tell the day, so they count as unknown (p 0).
-- Measured 30 Nov 2026 (oxjob #1709): the timestamp form falls on the 1st 41.7% of the time, plain dates 14.4%.
repo_full_dates AS (
  SELECT repository_id AS endpoint_id, count(*) AS full_dates, count_if(substr(x, 9, 2) = '01') AS on_first
  FROM openalex.repo.repo_items
  LATERAL VIEW explode(`ns0:metadata`.`ns1:dc`.`dc:date`) e AS x
  WHERE x RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}(T[0-9]{2}:[0-9]{2}:[0-9]{2}Z?)?$'
  GROUP BY 1
),
repo_padding_endpoints AS (
  SELECT endpoint_id
  FROM (SELECT endpoint_id, sum(full_dates) AS full_dates, sum(on_first) AS on_first
        FROM (SELECT * FROM repo_full_dates UNION ALL SELECT endpoint_id, full_dates, on_first FROM openalex.works.repo_backfill_endpoint_dates)
        GROUP BY endpoint_id)
  WHERE full_dates < 50 OR on_first >= 0.1 * full_dates
),
repo_st AS (
  SELECT r.native_id, r.d, CASE WHEN r.p = 3 AND pe.endpoint_id IS NOT NULL THEN 0 ELSE r.p END AS p
  FROM (
    SELECT `ns0:header`.`ns0:identifier` AS native_id, repository_id AS endpoint_id, s.d, s.p
    FROM openalex.repo.repo_items
    LATERAL VIEW explode(transform(coalesce(`ns0:metadata`.`ns1:dc`.`dc:date`, array()), x -> CASE
        WHEN to_date(try_to_timestamp(x, "yyyy-MM-dd'T'HH:mm:ss'Z'")) IS NOT NULL THEN named_struct('d', to_date(try_to_timestamp(x, "yyyy-MM-dd'T'HH:mm:ss'Z'")), 'p', 3)
        WHEN to_date(try_to_timestamp(x, "yyyy-MM-dd'T'HH:mm:ss")) IS NOT NULL THEN named_struct('d', to_date(try_to_timestamp(x, "yyyy-MM-dd'T'HH:mm:ss")), 'p', 3)
        WHEN try_to_date(x, 'yyyy-MM-dd') IS NOT NULL THEN named_struct('d', try_to_date(x, 'yyyy-MM-dd'), 'p', 3)
        WHEN try_to_date(x, 'yyyy-MM') IS NOT NULL THEN named_struct('d', try_to_date(x, 'yyyy-MM'), 'p', 2)
        WHEN try_to_date(if(length(trim(x)) = 4, concat(x, '-01-01'), NULL), 'yyyy-MM-dd') IS NOT NULL THEN named_struct('d', try_to_date(if(length(trim(x)) = 4, concat(x, '-01-01'), NULL), 'yyyy-MM-dd'), 'p', 1)
      END)) e AS s
    WHERE `ns0:header`.`ns0:identifier` IN (SELECT native_id FROM needed WHERE provenance = 'repo')
    UNION ALL
    SELECT native_id, endpoint_id, d, p FROM openalex.works.repo_backfill_date_statements
    WHERE native_id IN (SELECT native_id FROM needed WHERE provenance = 'repo')
  ) r
  LEFT JOIN repo_padding_endpoints pe ON pe.endpoint_id = r.endpoint_id
),
record_st AS (
  SELECT provenance, native_id, d, max(p) AS p
  FROM (
    SELECT 'crossref' AS provenance, * FROM crossref_st
    UNION ALL SELECT 'pubmed', * FROM pubmed_st
    UNION ALL SELECT 'datacite', * FROM datacite_st
    UNION ALL SELECT 'repo', * FROM repo_st
  )
  WHERE d IS NOT NULL AND day(d) = 1
  GROUP BY ALL
),
from_records AS (
  SELECT n.work_id, r.p
  FROM needed n
  JOIN record_st r ON r.provenance = n.provenance AND r.native_id = n.native_id AND r.d = n.d
),
-- oxjob #1644's fill (a year, or a year and month, read from the work's records; never a day) and #1154's RePEc year
fills AS (
  SELECT u.work_id, CASE WHEN month(u.d) = 1 THEN 1 ELSE 2 END AS p
  FROM unmatched u JOIN openalex.works.publication_date_fill f ON f.work_id = u.work_id AND f.fill_publication_date = u.d
  UNION ALL
  SELECT u.work_id, 1 AS p
  FROM unmatched u JOIN openalex.works.repec_year_publication_dates r ON r.work_id = u.work_id AND r.repec_date = u.d
)
SELECT work_id, CASE max(p) WHEN 3 THEN 'day' WHEN 2 THEN 'month' WHEN 1 THEN 'year' END AS publication_date_precision
FROM (SELECT * FROM from_records UNION ALL SELECT * FROM fills)
GROUP BY work_id
HAVING max(p) BETWEEN 1 AND 3

