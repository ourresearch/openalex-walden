# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.66-py3-none-any.whl

# COMMAND ----------

# oxjob #4562 (Jason's yes, 1 Jan 2027): Korean journal articles that have no DOI, from the Korea Citation Index (KCI, the
# National Research Foundation of Korea). They reached OpenAlex only through Microsoft Academic until 2021, and since then
# hardly at all. Writes openalex.repo.kci_parsed (zbmath_parsed's columns plus the journal's ISSNs, change feed on), which
# Repo.py streams into repo_works through its own CDC flow (repo_works_kci). KCI articles WITH a DOI are not ours: Crossref
# and the registration agency feeds (#2956, provenance 'kisti') carry them.
#
# Input: `harvest`, KCI's OAI-PMH records (open.kci.go.kr/oai/request, oai_kci, set ARTI; #1776's table), and `load_list`, a
# table of the article ids to load (art): the articles oxjob 4562 found no copy of in OpenAlex (work/kci in its folder: exact
# page link, title, and citation matches, then a model's reading of each remaining article against its closest works).
# Upserts the ids given (a pilot, a wave); it never deletes.
#
# A record's source is the repository 'Korea Citation Index' (endpoint kci_oai) unless its journal is known: rows of
# openalex.sources.article_page_journal_sources (platform 'kci', provenance 'repo'; this notebook writes them, by ISSN) put it
# on the journal, as for CyberLeninka (#2195).
#
# Terms: the same data is on Korea's open data portal (data.go.kr/data/3049042) as free, scope "no restriction".
# Revert, all of it or one wave: DELETE FROM openalex.repo.kci_parsed [WHERE native_id IN (SELECT concat('kci:', art) FROM <that
# wave's load_list>)], and the same native_ids from openalex.sources.article_page_journal_sources WHERE platform = 'kci' AND
# provenance = 'repo' (never provenance 'mag': those rows are #2196's). The Repo pipeline carries the deletes into repo_works
# (CDC), and the next End 2 End drops the locations and the works minted for them. DELETE, never DROP: Repo.py reads this
# table's schema when the pipeline starts, so a missing table stops every repository.

import pyspark.sql.functions as F

from openalex.dlt.normalize import normalize_title_udf

dbutils.widgets.text("harvest", "openalex.oxlane.oxjob1776_kci_oai")
dbutils.widgets.text("load_list", "")
dbutils.widgets.text("target", "openalex.repo.kci_parsed")  # a rehearsal writes a copy (e.g. openalex.oxlane.*)
dbutils.widgets.text("journal_map", "openalex.sources.article_page_journal_sources")
dbutils.widgets.text("kci_source_id", "")  # the registry's 'Korea Citation Index' source: a journal row moves a record off it
HARVEST, LOAD_LIST, TARGET, JOURNAL_MAP = (dbutils.widgets.get(w) for w in ("harvest", "load_list", "target", "journal_map"))
KCI_SOURCE_ID = int(dbutils.widgets.get("kci_source_id"))
assert LOAD_LIST, "load_list is required: a table with the article ids (art) to load"
assert (TARGET == "openalex.repo.kci_parsed") == (JOURNAL_MAP == "openalex.sources.article_page_journal_sources"), "a rehearsal writes two scratch copies, a load the two live tables"
if TARGET == "openalex.repo.kci_parsed":  # a wrong id would leave every record on the KCI source, silently
    bound = [x.source_id for x in spark.sql("SELECT source_id FROM openalex.sources.endpoint_to_source WHERE endpoint_id = 'kci_oai'").collect()]
    assert bound == [KCI_SOURCE_ID], f"endpoint kci_oai is bound to {bound}, not to kci_source_id {KCI_SOURCE_ID}"

# COMMAND ----------

LANG = {"한국어": "ko", "영어": "en", "중국어": "zh", "한문": "zh", "일본어": "ja", "독일어": "de", "프랑스어": "fr", "러시아어": "ru",
        "스페인어": "es", "아랍어": "ar", "태국어": "th", "몽골어": "mn", "베트남어": "vi", "포르투갈어": "pt", "이태리어": "it",
        "폴란드어": "pl", "터키어": "tr", "이란어": "fa", "인도네시아어": "id", "체코어": "cs", "힌두어": "hi", "말레이어": "ms",
        "불가리아어": "bg", "라틴어": "la", "그리스어": "el", "네덜란드어": "nl", "우크라이나": "uk", "히브리어": "he"}  # #2956's map
lang_case = "CASE trim(k.lang) " + " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in LANG.items()) + " END"


def issn(col):
    digits = f"regexp_replace(upper({col}), '[^0-9X]', '')"
    return f"CASE WHEN {digits} RLIKE '^[0-9]{{7}}[0-9X]$' THEN concat(substr({digits}, 1, 4), '-', substr({digits}, 5, 4)) END"


rows = spark.sql(f"""
WITH k AS (
  SELECT * FROM (SELECT h.*, row_number() OVER (PARTITION BY h.art ORDER BY h.datestamp DESC) AS rn
                 FROM {HARVEST} h LEFT SEMI JOIN {LOAD_LIST} l ON l.art = h.art)
  WHERE rn = 1 AND coalesce(trim(doi), '') = ''  -- a DOI KCI has added since: the agency feeds carry the article
)
SELECT
  concat('kci:', k.art) AS native_id,
  'kci' AS native_id_namespace,
  substring(trim(regexp_replace(coalesce(nullif(trim(k.titles.original), ''), k.titles.english), '[[:space:]]+', ' ')), 1, 5000) AS title,
  -- KCI's names, in byline order and as printed: a Hangul name stays whole in `name` (as #2956 keeps KCI's own)
  transform(filter(k.authors, a -> length(trim(a.name)) > 1), a -> named_struct(
    'given', CAST(NULL AS STRING), 'family', CAST(NULL AS STRING), 'name', trim(a.name), 'orcid', CAST(NULL AS STRING),
    'affiliations', CASE WHEN length(trim(a.aff)) > 1
      THEN array(named_struct('name', trim(a.aff), 'department', CAST(NULL AS STRING), 'ror_id', CAST(NULL AS STRING)))
      ELSE CAST(array() AS ARRAY<STRUCT<name: STRING, department: STRING, ror_id: STRING>>) END,
    'is_corresponding', CAST(NULL AS STRING))) AS authors,
  filter(array(
    named_struct('id', k.art, 'namespace', 'kci', 'relationship', 'self'),
    named_struct('id', {issn('k.pissn')}, 'namespace', 'pissn', 'relationship', CAST(NULL AS STRING)),
    named_struct('id', {issn('k.eissn')}, 'namespace', 'eissn', 'relationship', CAST(NULL AS STRING)),
    named_struct('id', nullif(trim(k.uci), ''), 'namespace', 'uci', 'relationship', CAST(NULL AS STRING))
  ), x -> x.id IS NOT NULL) AS ids,
  'article' AS raw_native_type,
  CAST(NULL AS STRING) AS type,
  CAST(NULL AS STRING) AS version,  -- a bibliographic record: KCI's page holds no copy we have checked
  CAST(NULL AS STRING) AS license,
  {lang_case} AS language,
  make_date(try_cast(k.year AS INT), CASE WHEN try_cast(k.mon AS INT) BETWEEN 1 AND 12 THEN try_cast(k.mon AS INT) ELSE 1 END, 1) AS published_date,
  CAST(NULL AS DATE) AS created_date,
  coalesce(try_cast(k.datestamp AS DATE), DATE'2026-11-20') AS updated_date,
  nullif(trim(k.issue), '') AS issue, nullif(trim(k.volume), '') AS volume,
  nullif(trim(k.fpage), '') AS first_page, nullif(trim(k.lpage), '') AS last_page,
  false AS is_retracted,
  substring(coalesce(nullif(trim(k.abstracts.original), ''), nullif(trim(k.abstracts.english), '')), 1, 10000) AS abstract,
  nullif(trim(k.journal), '') AS source_name,
  nullif(trim(k.publisher), '') AS publisher,
  CAST(array() AS ARRAY<STRUCT<doi: STRING, ror: STRING, name: STRING, awards: ARRAY<STRING>>>) AS funders,
  CAST(array() AS ARRAY<STRUCT<doi: STRING, pmid: STRING, arxiv: STRING, title: STRING, authors: STRING, year: STRING, raw: STRING>>) AS references,
  array(named_struct('url', concat('https://www.kci.go.kr/kciportal/ci/sereArticleSearch/ciSereArtiView.kci?sereArticleSearchBean.artiId=', k.art),
                     'content_type', 'html')) AS urls,
  CAST(NULL AS STRING) AS mesh,
  false AS is_oa,
  'kci_oai' AS endpoint_id,
  current_timestamp() AS ingested_at,
  -- kept here only (Repo.py's schema drops them): the journal's ISSNs, KCI's English title
  filter(array_distinct(array({issn('k.pissn')}, {issn('k.eissn')})), x -> x IS NOT NULL) AS kci_issns,
  nullif(trim(k.titles.english), '') AS kci_title_english
FROM k
WHERE try_cast(k.year AS INT) BETWEEN 1900 AND year(current_date()) + 1
""").filter("length(title) >= 4 AND size(authors) > 0").withColumn("normalized_title", normalize_title_udf(F.col("title")))

COLUMNS = spark.table("openalex.repo.zbmath_parsed").columns
COLUMNS = [c for c in COLUMNS if not c.startswith("zb_")] + ["kci_issns", "kci_title_english"]
rows.select(*COLUMNS).createOrReplaceTempView("kci_new")
n_list, n_new = spark.sql(f"SELECT count(DISTINCT art) AS n FROM {LOAD_LIST}").first().n, spark.table("kci_new").count()
print(f"{n_new:,} records from the {n_list:,} articles of {LOAD_LIST}; {n_list - n_new:,} left out (a DOI since, no author, no year, no title)")
assert n_new >= 0.99 * n_list, "more than 1 in 100 listed articles were left out: look before loading"

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET}
COMMENT 'oxjob #4562: Korean journal articles without a DOI, from the Korea Citation Index OAI-PMH feed. Written by notebooks/ingest/KciOai.py; streamed into repo_works by Repo.py (repo_works_kci).'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
AS SELECT * FROM kci_new WHERE FALSE
""")
CONTENT = [c for c in COLUMNS if c not in ("updated_date", "ingested_at")]
_t, _s = (", ".join(f"{p}.`{c}`" for c in CONTENT) for p in ("t", "s"))
spark.sql(f"""
MERGE INTO {TARGET} t USING kci_new s ON t.native_id = s.native_id
WHEN MATCHED AND s.updated_date >= t.updated_date AND to_json(struct({_t})) <> to_json(struct({_s})) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
print(spark.sql(f"SELECT count(*) AS n FROM {TARGET}").first().n, "records in", TARGET)

# COMMAND ----------

# Each record's journal: the one active journal that carries its ISSN. Two journals for one record (an ISSN on two sources, or
# print and online on different ones) match nothing: the record stays on the KCI source until the sources are put right.
# CreateLocationsWithSources first binds a record to its endpoint's source (KCI), then moves it off replaces_source_id.
spark.sql(f"""
MERGE INTO {JOURNAL_MAP} t
USING (
  SELECT p.native_id, max(s.id) AS source_id, max(p.source_name) AS journal_title, max(p.issn) AS issn
  FROM (SELECT native_id, source_name, explode(kci_issns) AS issn FROM {TARGET}) p
  JOIN (SELECT id, upper(x) AS issn FROM openalex.sources.sources LATERAL VIEW explode(issns) e AS x WHERE type = 'journal') s
    ON s.issn = p.issn
  GROUP BY p.native_id HAVING count(DISTINCT s.id) = 1
) s ON t.provenance = 'repo' AND t.native_id = s.native_id
WHEN MATCHED AND t.platform = 'kci' AND t.source_id <> s.source_id THEN UPDATE SET source_id = s.source_id, issn = s.issn, journal_title = s.journal_title
WHEN NOT MATCHED THEN INSERT (provenance, native_id, source_id, replaces_source_id, platform, issn, journal_title, fetched_at, oxjob)
  VALUES ('repo', s.native_id, s.source_id, {KCI_SOURCE_ID}, 'kci', s.issn, s.journal_title, current_timestamp(), 4562)
""")
display(spark.sql(f"""SELECT count(*) AS records, count(m.source_id) AS on_their_journal, count(DISTINCT m.source_id) AS journals,
  count_if(p.abstract IS NOT NULL) AS with_abstract, min(p.published_date) AS first, max(p.published_date) AS last
  FROM {TARGET} p LEFT JOIN {JOURNAL_MAP} m ON m.provenance = 'repo' AND m.native_id = p.native_id"""))
