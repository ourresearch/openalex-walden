# Databricks notebook source
# MAGIC %md
# MAGIC # Chapters showing their book's blurb as their abstract: weekly refresh (oxjob #4084)
# MAGIC
# MAGIC Many chapter DOIs open the book's page, and the page's description became every chapter's abstract (545K works on 2 Jan 2027: chapters,
# MAGIC reference entries, front matter). The wave of 2 Jan 2027 listed them; new chapters arrive every day (about 8,000 in six weeks) and chapters
# MAGIC gain a book link later, so this notebook applies the same rule weekly and only **adds** rows.
# MAGIC
# MAGIC - **Rule.** A text (letters and digits, case-free) that 3+ parts of one book show under 3+ different titles, held only by the stored landing
# MAGIC   page, the PDF or the legacy backfill. A text the chapter's own Crossref, DataCite, PubMed or repository record holds is left alone, and so are
# MAGIC   section-list templates, and a record that another work reads too.
# MAGIC - **Two reads, both by Haiku 5.5, each once (`READS`, seeded with the wave's).** First the book + text pair, with the titles of the parts that show
# MAGIC   it: `whole` (the book's, a series', a template's), `part` n (one part's own abstract, copied onto the others: that part keeps it), `each` or
# MAGIC   `unsure` (left alone). Then each part by itself: only `other` or `junk` goes. The pair alone failed its bar (3% of what it passed was the chapter's own), the
# MAGIC   second read holds those. Same cards as the wave (#4084 `work/card_group.txt`, `card_fallback.txt`; bars in its README).
# MAGIC - **Lists.** `different_item_abstracts` (page and PDF rows, CreateSuperLocations NULLs them) and `different_item_backfill` +
# MAGIC   `abstracts_backfill_not_abstract` (legacy rows, CreateWorksBase anti-joins them), cls `part_shows_whole`.
# MAGIC - **Guard:** stops before writing above `max_new_rows` rows or `max_reads` new texts. A jump that size means an input changed (a wave of new
# MAGIC   book links, say): read a sample, then raise it for one run.
# MAGIC - **Dry run:** `dry_run` = `true` counts the rows of texts already read and the unread texts; it calls no model and writes no list.
# MAGIC - **Revert one run:** `DELETE ... WHERE label_version = '<label>'` on the first two, `WHERE filter_commit = '<label>'` on the third (the label
# MAGIC   carries the run's time). Everything: `LIKE 'oxjob4084-book-blurb-%'`. The texts show again after the next night.

# COMMAND ----------

dbutils.widgets.text("dry_run", "false")
dbutils.widgets.text("max_new_rows", "20000")
dbutils.widgets.text("max_reads", "5000")
DRY_RUN = dbutils.widgets.get("dry_run").strip().lower() == "true"
MAX_NEW_ROWS = int(dbutils.widgets.get("max_new_rows"))
MAX_READS = int(dbutils.widgets.get("max_reads"))
LABEL = "oxjob4084-book-blurb-weekly " + spark.sql("SELECT date_format(current_timestamp(), 'yyyy-MM-dd HH:mm') AS t").first()["t"]
MODEL = "databricks-claude-haiku-5-5"
READS = "openalex.abstracts.book_blurb_reads"  # one verdict per (book, text), work_id NULL, and one per (work, text)
PAGES = "openalex.abstracts.different_item_abstracts"
BF_LIST = "openalex.abstracts.different_item_backfill"
NOT_ABSTRACT = "openalex.abstracts.abstracts_backfill_not_abstract"
S = "openalex.transient.oxjob4084_weekly_"  # scratch
KEY = r"lower(regexp_replace({}, '[^\\p{{L}}\\p{{N}}]', ''))"
print(f"{LABEL} dry_run={DRY_RUN} max_new_rows={MAX_NEW_ROWS:,} max_reads={MAX_READS:,}")

PAIR_CARD = """You check a library catalogue. Below is one BOOK and one TEXT that the catalogue now shows as the abstract of several PARTS of that book (chapters, entries, front matter). Decide what the text is about.

Labels:
- "whole": the text describes, advertises or belongs to the book as a whole, or to a volume, series, collection, journal issue or another book; or it is a template, subject line, copyright or author line, page furniture or a stray fragment that describes no single part.
- "part": the text is the abstract or summary of ONE particular part. Give that part's number in "n" if it is listed, or 0 if it is a part that is not listed.
- "each": the text would be a correct abstract for every listed part (for example, the parts are the same chapter in several versions or languages).
- "unsure": you can't tell.

A text that says "this book", "this volume", "the author(s) of this study", lists what the chapters do, or covers the book's whole topic is "whole", even when one chapter has a similar title. A chapter called Introduction or Conclusion does not own the book's description.

Answer with one JSON object, nothing else: {"label": "whole|part|each|unsure", "n": <number or null>}
"""

PART_CARD = """You check a library catalogue. Each item is one PART of a book (a chapter, an entry, front matter) and a TEXT that the catalogue could show as that part's abstract. Decide whether the text belongs to this part.

Labels:
- "own": the text is this part's own: its abstract or summary, or text taken from this part itself that says what it is about.
- "other": the text belongs to something else: it describes the book as a whole, a series, a volume, another part, or another work.
- "junk": the text describes nothing: page furniture, a template, a citation, page numbers, copyright, a list of names, a broken fragment, references.
- "unsure": you can't tell.

Judge by what the text says, against the part's title and the book's title. Part of an abstract is still "own". If the text says "this book" or "this volume" and describes all of it, it is "other", also for a part called Introduction.

Answer with one JSON object per item, one per line, nothing else: {"id": "<id>", "label": "own|other|junk|unsure"}
"""

# COMMAND ----------

# MAGIC %md ## 1. Parts of one book that show the same text

# COMMAND ----------

spark.sql(rf"""
CREATE OR REPLACE TABLE {S}parts AS
WITH w AS (
  SELECT id AS work_id, replace(lower(doi), 'https://doi.org/', '') AS doi, get(parent_works, 0).id AS book, get(parent_works, 0).display_name AS book_title,
         type, title, {KEY.format('title')} AS title_key, xxhash64({KEY.format('abstract')}) AS text_key, abstract
  FROM openalex.works.openalex_works
  WHERE NOT coalesce(is_xpac, false) AND type IN ('book-chapter', 'reference-entry', 'paratext') AND size(parent_works) > 0 AND length(abstract) > 0
    AND NOT abstract RLIKE '(?i)^(this chapter contains sections|the following sections|this document is part of|this chapter|chapter contents)')
SELECT * FROM w QUALIFY count(*) OVER (PARTITION BY book, text_key) >= 3 AND size(collect_set(title_key) OVER (PARTITION BY book, text_key)) >= 3
""")

# Where each part's text comes from. A part whose own record holds it (any source but the page, the PDF and the backfill) is left alone.
spark.sql(rf"""
CREATE OR REPLACE TABLE {S}rows AS
WITH p AS (SELECT work_id, doi, book, text_key, title_key FROM {S}parts),
lp AS (
  SELECT provenance, native_id, xxhash64(abstract) AS abstract_hash, length(abstract) AS text_len, xxhash64({KEY.format('abstract')}) AS text_key,
         array_distinct(transform(filter(ids, x -> x.namespace = 'doi'), x -> lower(x.id))) AS dois
  FROM openalex.works.locations_parsed
  WHERE provenance IN ('landing_page', 'pdf', 'crossref', 'datacite') AND length(abstract) > 0),
own AS (
  SELECT p.work_id FROM p JOIN lp ON lp.provenance IN ('crossref', 'datacite') AND lower(lp.native_id) = p.doi AND lp.text_key = p.text_key
  UNION
  SELECT p.work_id FROM p JOIN openalex.works.locations_mapped_curated m ON m.work_id = p.work_id AND m.provenance NOT IN ('crossref', 'datacite')
    AND xxhash64({KEY.format('m.abstract')}) = p.text_key
  UNION
  SELECT p.work_id FROM p JOIN openalex.abstracts.repo_description_fill f ON f.work_id = p.work_id),
bf AS (
  SELECT b.work_id, CASE WHEN r.work_id IS NOT NULL THEN r.abstract ELSE b.abstract END AS abstract
  FROM openalex.abstracts.abstracts_backfill b JOIN p ON p.work_id = b.work_id LEFT JOIN openalex.abstracts.abstracts_backfill_repair r ON r.work_id = b.work_id
  LEFT ANTI JOIN {NOT_ABSTRACT} na ON na.work_id = b.work_id)
SELECT p.*, lp.provenance, lp.native_id, lp.abstract_hash, CAST(lp.text_len AS INT) AS text_len
FROM p JOIN lp ON lp.provenance IN ('landing_page', 'pdf') AND size(lp.dois) = 1 AND lp.dois[0] = p.doi AND lp.text_key = p.text_key
LEFT ANTI JOIN own ON own.work_id = p.work_id
LEFT ANTI JOIN {PAGES} d ON d.provenance = lp.provenance AND d.native_id = lp.native_id AND d.abstract_hash = lp.abstract_hash AND d.text_len = lp.text_len
UNION ALL
SELECT p.*, 'backfill', 'backfill', xxhash64(bf.abstract), CAST(length(bf.abstract) AS INT)
FROM p JOIN bf ON bf.work_id = p.work_id AND xxhash64({KEY.format('bf.abstract')}) = p.text_key
LEFT ANTI JOIN own ON own.work_id = p.work_id
""")

# The page and PDF list blanks a record, not a work. So a record that any other work also reads (by DOI or by OAI id: the book itself, another
# part, a repository copy) is left alone. On the wave of 2 Jan 2027 every record had one work. (GPT-6 Astra's and Gemini 4 Argon's reviews, #4084)
spark.sql(rf"""
CREATE OR REPLACE TABLE {S}shared AS
WITH k AS (SELECT provenance, native_id, abstract_hash, text_len, min(work_id) AS work_id, count(DISTINCT work_id) AS works FROM {S}rows WHERE provenance <> 'backfill' GROUP BY ALL),
ids AS (
  SELECT k.*, explode(transform(filter(lp.ids, x -> x.namespace IN ('doi', 'pmh')), x -> lower(x.id))) AS id
  FROM openalex.works.locations_parsed lp JOIN k ON k.provenance = lp.provenance AND k.native_id = lp.native_id AND k.abstract_hash = xxhash64(lp.abstract) AND k.text_len = length(lp.abstract)),
m AS (SELECT DISTINCT lower(native_id) AS id, work_id FROM openalex.works.locations_mapped_curated WHERE provenance IN ('crossref', 'datacite', 'repo', 'repo_backfill'))
SELECT DISTINCT ids.provenance, ids.native_id, ids.abstract_hash, ids.text_len FROM ids LEFT JOIN m ON m.id = ids.id WHERE ids.works > 1 OR m.work_id <> ids.work_id
""")
shared = spark.table(f"{S}shared").count()
spark.sql(f"""DELETE FROM {S}rows r WHERE EXISTS (SELECT 1 FROM {S}shared s WHERE s.provenance = r.provenance AND s.native_id = r.native_id
  AND s.abstract_hash = r.abstract_hash AND s.text_len = r.text_len)""")
print(f"{shared:,} records left alone: another work reads them too")

# COMMAND ----------

# MAGIC %md ## 2. Read each new book + text once, then each part by itself

# COMMAND ----------

spark.sql(rf"""
CREATE OR REPLACE TABLE {S}ask AS
SELECT book, text_key, any_value(book_title) AS book_title, min_by(abstract, work_id) AS text, array_sort(collect_list(struct(work_id, title, title_key))) AS parts
FROM {S}parts p WHERE EXISTS (SELECT 1 FROM {S}rows r WHERE r.book = p.book AND r.text_key = p.text_key)
  AND NOT EXISTS (SELECT 1 FROM {READS} v WHERE v.work_id IS NULL AND v.book = p.book AND v.text_key = p.text_key)
GROUP BY book, text_key
""")
unread = spark.table(f"{S}ask").count()
print(f"{unread:,} unread texts")
assert unread <= MAX_READS, f"{unread:,} unread texts > {MAX_READS:,}: look at {S}ask before raising max_reads"
if not DRY_RUN and unread:
    spark.sql(rf"""
    CREATE OR REPLACE TABLE {S}answers AS
    SELECT book, text_key, parts, ai_query('{MODEL}', concat(:card, '\nBOOK: ', coalesce(book_title, ''), '\nPARTS SHOWING THE TEXT:\n',
      array_join(transform(slice(parts, 1, 60), (x, i) -> concat(i + 1, '. ', left(x.title, 90))), '\n'), '\nTEXT:\n', left(text, 1500)), failOnError => false) AS out
    FROM {S}ask""", args={"card": PAIR_CARD})
    spark.sql(rf"""
    INSERT INTO {READS}
    SELECT book, text_key, CAST(NULL AS BIGINT), label, CASE WHEN label = 'part' AND n BETWEEN 1 AND size(parts) THEN parts[n - 1].title_key END, '{MODEL}', current_timestamp()
    FROM (SELECT *, regexp_extract(out.result, '"label"\\s*:\\s*"(whole|part|each|unsure)"', 1) AS label, try_cast(regexp_extract(out.result, '"n"\\s*:\\s*([0-9]+)', 1) AS INT) AS n FROM {S}answers)
    WHERE label <> ''""")  # no answer: asked again next week

# The parts whose pair was read as not theirs, each with its own title
spark.sql(rf"""
CREATE OR REPLACE TABLE {S}ask_part AS
SELECT p.work_id, p.book, p.text_key, any_value(p.type) AS type, any_value(p.title) AS title, any_value(p.book_title) AS book_title, any_value(p.abstract) AS text
FROM {S}parts p JOIN {S}rows r ON r.work_id = p.work_id AND r.text_key = p.text_key
JOIN {READS} v ON v.work_id IS NULL AND v.book = p.book AND v.text_key = p.text_key AND (v.label = 'whole' OR (v.label = 'part' AND v.owner_title_key <> p.title_key))
WHERE NOT EXISTS (SELECT 1 FROM {READS} d WHERE d.work_id = p.work_id AND d.text_key = p.text_key)
GROUP BY p.work_id, p.book, p.text_key""")
unread_parts = spark.table(f"{S}ask_part").count()
print(f"{unread_parts:,} unread parts")
assert unread_parts <= MAX_NEW_ROWS, f"{unread_parts:,} unread parts > {MAX_NEW_ROWS:,}: look at {S}ask_part before raising max_new_rows"
if not DRY_RUN and unread_parts:
    spark.sql(rf"""
    CREATE OR REPLACE TABLE {S}answers_part AS
    SELECT work_id, book, text_key, ai_query('{MODEL}', concat(:card, '\n### ITEM id=', work_id, '\nBook: ', coalesce(book_title, ''), '\nPart (', type, '): ', coalesce(title, ''),
      '\nTEXT:\n', left(text, 1500)), failOnError => false) AS out FROM {S}ask_part""", args={"card": PART_CARD})
    spark.sql(rf"""
    INSERT INTO {READS}
    SELECT book, text_key, work_id, label, CAST(NULL AS STRING), '{MODEL}', current_timestamp()
    FROM (SELECT *, regexp_extract(out.result, '"label"\\s*:\\s*"(own|other|junk|unsure)"', 1) AS label FROM {S}answers_part) WHERE label <> ''""")

# COMMAND ----------

# MAGIC %md ## 3. Add the rows

# COMMAND ----------

spark.sql(rf"""
CREATE OR REPLACE TABLE {S}new AS
SELECT r.*, try_cast(regexp_extract(r.book, 'W([0-9]+)', 1) AS BIGINT) AS book_id
FROM {S}rows r JOIN {READS} v ON v.work_id IS NULL AND v.book = r.book AND v.text_key = r.text_key AND (v.label = 'whole' OR (v.label = 'part' AND v.owner_title_key <> r.title_key))
JOIN {READS} d ON d.work_id = r.work_id AND d.text_key = r.text_key AND d.label IN ('other', 'junk')
QUALIFY row_number() OVER (PARTITION BY r.provenance, CASE WHEN r.provenance = 'backfill' THEN CAST(r.work_id AS STRING) ELSE r.native_id END, r.abstract_hash, r.text_len ORDER BY r.work_id) = 1
""")
n = spark.sql(f"SELECT count(*) AS n, count(DISTINCT work_id) AS works, count_if(provenance = 'backfill') AS bf FROM {S}new").first()
print(f"{n['n']:,} new rows on {n['works']:,} works ({n['bf']:,} legacy)")
display(spark.sql(f"SELECT p.work_id, p.title, p.book_title, left(p.abstract, 300) AS text FROM {S}parts p JOIN {S}new n USING (work_id) ORDER BY xxhash64(p.work_id, 4084) LIMIT 20"))
assert n["n"] <= MAX_NEW_ROWS, f"{n['n']:,} new rows > {MAX_NEW_ROWS:,}: read a sample before raising max_new_rows"

if not DRY_RUN and n["n"]:
    # the source list first: FlagBackfillNotAbstracts copies it into NOT_ABSTRACT on a rebuild
    spark.sql(f"""INSERT INTO {BF_LIST} (work_id, doi, text_len, cls, page_work_id, page_doi, label_version, created_at)
      SELECT work_id, doi, text_len, 'part_shows_whole', book_id, CAST(NULL AS STRING), '{LABEL}', current_timestamp() FROM {S}new n
      WHERE provenance = 'backfill' AND NOT EXISTS (SELECT 1 FROM {BF_LIST} d WHERE d.work_id = n.work_id)""")
    spark.sql(f"""INSERT INTO {NOT_ABSTRACT} (work_id, reason, text_len, filter_commit, built_at)
      SELECT work_id, 'different_item', text_len, '{LABEL}', current_timestamp() FROM {S}new n
      WHERE provenance = 'backfill' AND NOT EXISTS (SELECT 1 FROM {NOT_ABSTRACT} d WHERE d.work_id = n.work_id)""")
    spark.sql(f"""INSERT INTO {PAGES} (provenance, native_id, doi, abstract_hash, text_len, cls, page_doi, page_work_id, label_version, created_at)
      SELECT provenance, native_id, doi, abstract_hash, text_len, 'part_shows_whole', CAST(NULL AS STRING), book_id, '{LABEL}', current_timestamp() FROM {S}new n
      WHERE provenance <> 'backfill' AND NOT EXISTS (SELECT 1 FROM {PAGES} d WHERE d.provenance = n.provenance AND d.native_id = n.native_id
        AND d.abstract_hash = n.abstract_hash AND d.text_len = n.text_len)""")
    dup = spark.sql(f"SELECT count(*) - count(DISTINCT provenance, native_id, abstract_hash, text_len) AS n FROM {PAGES}").first()["n"]
    assert dup == 0, f"{dup} double keys in {PAGES}: CreateSuperLocations would double locations. Delete this run's rows: label_version = '{LABEL}'"

dbutils.notebook.exit(str({"label": LABEL, "dry_run": DRY_RUN, "unread_texts": unread, "unread_parts": unread_parts, "new_rows": n["n"], "works": n["works"]}))
