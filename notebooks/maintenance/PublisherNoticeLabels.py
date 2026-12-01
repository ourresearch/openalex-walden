# Databricks notebook source
# MAGIC %md
# MAGIC # Publishers' own notice labels: daily rows for `record_declared_types` (oxjob #2728)
# MAGIC
# MAGIC Many publishers label each item on its DOI landing page (`dc.type`, `citation_article_type`, `citation_section` ...):
# MAGIC correction, retraction, announcement, obituary, advertisement, contents. Crossref says only `journal-article`, so the
# MAGIC type cascade served these notices as articles, and errata, ads and obituaries counted toward journal and author
# MAGIC article totals. On 29 Nov 2026 oxjob #2728 wrote 227,978 rows to `openalex.works.record_declared_types` (platform
# MAGIC `publisher-labels`); the End 2 End's CreateWorksBase gives a work typed article the type of its leading record's row
# MAGIC (generic rdt WHEN), and `is_paratext` follows a paratext row. Night 2026-11-30 served them: notices labelled by their
# MAGIC publisher and still typed article went 259,614 -> 31,754. New items and pages crawled for the first time would stay
# MAGIC article, so this notebook re-runs the same rule every day and **adds** rows for keys that have none. It never updates
# MAGIC or deletes a row. ScienceDirect pages are #2574's (`ScienceDirectDeclaredTypes`), so they are left out here.
# MAGIC
# MAGIC **The rule** (#2728 `work/build_src.sql`, `notice_class.sql`, `title_riders.sql`, `build_notice_rows.sql`; bars 60/60 on
# MAGIC three fresh random 60s plus a cohort check, outside review Gemini + GPT, 29 Nov 2026). The label is read from the
# MAGIC stored crawl of the DOI's landing page (`openalex.landing_page.meta_tags_for_work_type`), exact values only, from
# MAGIC `dc.type`, `citation_article_type`, `citation_section`, `dc.type.articletype` (OJS section names: notice-specific
# MAGIC names only), `prism.contenttype`, `article-type`, `articletype`:
# MAGIC - correction(s) / erratum / errata / corrigendum / corrigenda, <= 5 references, at most 4 pages, titled, not a removal
# MAGIC   or withdrawal notice, not titled 'retract...' / 'expression of concern', not a bylined item #1976's shadow model
# MAGIC   reads as an article -> `erratum`
# MAGIC - retraction / retraction notice, <= 2 references, at most 2 pages, not already flagged is_retracted (that is the paper),
# MAGIC   title says notice ('Retracted:', 'Retraction', 'Notice of retraction', 'Statement of retraction', 'Author-initiated' /
# MAGIC   'Voluntary retraction', 'Retratação'); 'RETRACTED ARTICLE:' is left out (Springer marks the paper itself) -> `retraction`
# MAGIC - ad / advertisement, or contents / table of contents / volume contents / editorial board / masthead (not as an OJS
# MAGIC   section name), no byline, <= 5 references -> `paratext`
# MAGIC - announcement(s) / obituary / in memoriam / events / calendar / product review / product news / notice(s), <= 5
# MAGIC   references -> `other` (RULINGS 22 Nov 2026: a notice or summary of another work is other; #2574's mapping); a bylined
# MAGIC   item the shadow model reads as research, a review, a letter or a conference paper abstains; a titled SAGE (10.1177)
# MAGIC   product review the model reads as a book review -> `book-review`
# MAGIC - Title riders, no label needed: a bare 'Errata' / 'Corrigenda' / 'Errata and addenda' title, <= 5 references ->
# MAGIC   `erratum`; a Hindawi (10.1155) 'Retracted: <title>' notice, <= 1 reference and <= 1 author, not is_retracted -> `retraction`.
# MAGIC   A title rider that doesn't fire is no evidence either way (it never vetoes the label path).
# MAGIC - Abstains (no row): labels naming two notice classes; a page that also carries a research label (research article,
# MAGIC   original paper, review, letter, case report ...; Springer's default bare 'Article' does not count), on either path;
# MAGIC   ScienceDirect (a 10.1016 DOI or a page titled '... ScienceDirect'), on either path.
# MAGIC - Keyed on the DOI's own Crossref record leading the work. A record gets a row only when every work it leads agrees:
# MAGIC   every one still typed article has the same new type, none has a type curation, none is under 7 days old. A record
# MAGIC   with any platform's row keeps it.
# MAGIC
# MAGIC **Guards:** never writes while the End 2 End runs (it reads this table; checked just before the write, not a lock: the
# MAGIC job runs at 00:30 UTC with a 1 h timeout, the End 2 End starts at 03:00 UTC, and manual evening End 2 End runs are not
# MAGIC allowed); a work waits 7 days after it is created (references and pages settle); stops before writing when a run would
# MAGIC add more than `max_new_rows` rows (a normal day adds tens; a jump means the rule or an input changed: read a sample
# MAGIC first) or when a key would repeat (CreateWorksBase's LEFT JOIN would repeat the work). Each run builds its own scratch
# MAGIC tables (named with its run id) and writes exactly the batch it counted; they are dropped at the end of a good run.
# MAGIC **Dry run:** job parameter `dry_run` = `true` builds the scratch tables, counts and samples; it never writes the rdt table.
# MAGIC **Revert one run:** pause the job (`pause_status: PAUSED` in `jobs/publisher_notice_labels.yaml`, pushed) and cancel
# MAGIC any active or queued run, then delete the run's rows by the UTC timestamp it printed:
# MAGIC `DELETE FROM openalex.works.record_declared_types WHERE oxjob = 2728 AND platform = 'publisher-labels' AND harvested_at = timestamp'<run ts>+00:00'`
# MAGIC (never while the End 2 End runs). The next night recomputes those works' types under the remaining rules (article,
# MAGIC for most). Revert everything: `... WHERE oxjob = 2728 AND platform = 'publisher-labels' AND type <> 'review'` (#2728's review rows share the platform). Known gap, all rdt platforms:
# MAGIC CreateWorksBase's generic rdt WHEN does not check type curations, so a curation made after a row exists loses to the
# MAGIC row; fix such a ticket by deleting that key's row (the curation then vetoes this job re-adding it).

# COMMAND ----------

import time

spark.conf.set("spark.sql.session.timeZone", "UTC")

RDT = "openalex.works.record_declared_types"
END2END_JOB_ID = 616701029470182
PLATFORM = "publisher-labels"
OXJOB = 2728

dbutils.widgets.text("max_new_rows", "1000")
MAX_NEW_ROWS = int(dbutils.widgets.get("max_new_rows"))
dbutils.widgets.text("dry_run", "false")
DRY_RUN = dbutils.widgets.get("dry_run").strip().lower() == "true"
RUN_TS = spark.sql("SELECT date_format(date_trunc('second', current_timestamp()), 'yyyy-MM-dd HH:mm:ss') AS t").first()["t"]
RUN_ID = RUN_TS.replace("-", "").replace(":", "").replace(" ", "_")
SCRATCH = f"openalex.transient.oxjob2728_notice_daily_{RUN_ID}"
NEW = SCRATCH + "_new"
print(f"run {RUN_TS} UTC dry_run={DRY_RUN} max_new_rows={MAX_NEW_ROWS:,} scratch={SCRATCH}")


def end2end_active():
    from databricks.sdk import WorkspaceClient
    return [r.run_id for r in WorkspaceClient().jobs.list_runs(job_id=END2END_JOB_ID, active_only=True)]


def write(sql):
    """Run one write; retry a few times when another job writes the same table at the same moment. Never while the
    End 2 End runs: checked before every attempt. Shortcut: a check, not a lock (see the header for why the schedule
    covers it); move to a shared writer stage if rdt producers multiply."""
    for attempt in range(4):
        active = end2end_active()
        if active:
            dbutils.notebook.exit(f"skipped: Walden End 2 End started (runs {active}); the next run adds these rows.")
        try:
            return spark.sql(sql)
        except Exception as e:  # noqa: BLE001
            if "Concurrent" not in str(e) or attempt == 3:
                raise
            print(f"concurrent write, retry {attempt + 1}: {str(e)[:200]}")
            time.sleep(60 * (attempt + 1))


active = end2end_active()
if active and not DRY_RUN:
    dbutils.notebook.exit(f"skipped: Walden End 2 End is running (runs {active}); it reads {RDT}. The next run adds these rows.")

# COMMAND ----------

# MAGIC %md ## 1. Every notice-labelled (or notice-titled) work still typed article, with its new type (NULL: it abstains)

# COMMAND ----------

BUILD_SQL = r"""
CREATE OR REPLACE TABLE __SCRATCH__ AS
WITH pg AS (
  -- every stored DOI page, with its type-ish tags; ScienceDirect pages flagged (#2574's), not dropped, so both paths can
  -- leave their DOIs out. A ScienceDirect page title ends '- ScienceDirect' (stored titles may be cut short: '- Sci'); a
  -- bare trailing 'S' is not one ('| PNAS', '| ACS' pages are in).
  SELECT native_id doi, derived_at,
    (native_id LIKE '10.1016/%'
     OR coalesce(tx_page_title RLIKE '(ScienceDirect|-\\s*S(c(i(e(n(c(e(D(i(r(e(c(t)?)?)?)?)?)?)?)?)?)?)?)?)$', FALSE)) is_sd,
    filter(transform(coalesce(tx_meta, array()), t -> named_struct(
        'n', lower(regexp_extract(t, '(?:name|property)="([^"]{1,60})"', 1)),
        'v', lower(trim(regexp_extract(t, 'content="([^"]{0,80})"', 1))))),
      x -> x.n IN ('dc.type', 'citation_article_type', 'citation_section', 'dc.type.articletype', 'prism.contenttype',
                   'article-type', 'articletype')) tt
  FROM __META__
  WHERE native_id_namespace = 'doi' AND native_id LIKE '10.%'),
lab0 AS (
  SELECT pg.*,
    exists(tt, t -> t.v IN ('correction', 'corrections', 'erratum', 'errata', 'corrigendum', 'corrigenda')) l_err,
    exists(tt, t -> t.v IN ('retraction', 'retraction notice', 'retractions')) l_ret,
    exists(tt, t -> t.v IN ('ad', 'advertisement', 'advertisements') AND t.n <> 'dc.type.articletype') l_ad,
    exists(tt, t -> t.v IN ('contents', 'table of contents', 'volume contents', 'editorial board', 'masthead')
                    AND t.n <> 'dc.type.articletype') l_toc,
    exists(tt, t -> t.v IN ('announcement', 'announcements', 'obituary', 'obituaries', 'in memoriam', 'events', 'calendar',
                            'product-review', 'product review', 'product news', 'productnotes', 'notice', 'notices')) l_oth,
    -- a substantive research label beside the notice label = mixed signals: abstain (a bare 'Article' is Springer's default)
    exists(tt, t -> t.v RLIKE '^(research[- ]?articles?|original[- ]?(article|paper|research|contribution|investigation)s?|review[- ]?articles?|reviews?|reviewpaper|research|full[- ]length articles?|regular articles?|research papers?|originalpaper|brief report|short communication|letter|case report)$') l_research
  FROM pg),
lab AS (
  SELECT *, (l_err::int + l_ret::int + l_ad::int + l_toc::int + l_oth::int) n_cls
  FROM lab0 WHERE NOT is_sd AND (l_err OR l_ret OR l_ad OR l_toc OR l_oth)),
w AS (
  SELECT w.id, lower(substr(w.doi, 17)) d, w.title, lower(w.title) tl, lower(trim(w.title)) tlt, w.referenced_works_count nref,
         size(w.authorships) na, w.type_decision.s2_type s2, coalesce(w.is_retracted, FALSE) is_retracted,
         w.primary_location.provenance prov, w.primary_location.native_id nid,
         regexp_extract(lower(substr(w.doi, 17)), '^(10\\.[0-9]+)/', 1) prefix,
         try_cast(regexp_extract(w.biblio.last_page, '([0-9]+)', 1) AS INT)
           - try_cast(regexp_extract(w.biblio.first_page, '([0-9]+)', 1) AS INT) + 1 span
  FROM __WORKS__ w
  WHERE w.type = 'article' AND w.doi IS NOT NULL
    AND w.primary_location.provenance IS NOT NULL AND w.primary_location.native_id IS NOT NULL),
by_label AS (
  SELECT w.*, l.tt, l.derived_at, 'label' path,
    CASE
      WHEN l.n_cls <> 1 OR l.l_research THEN NULL
      WHEN l.l_err THEN CASE WHEN w.nref <= 5 AND (w.span BETWEEN 1 AND 4 OR w.span IS NULL)
           -- an untitled item abstains (the barred rule held only titled errata)
           AND w.tl IS NOT NULL AND NOT w.tl RLIKE '^(temporary )?removal|removal notice|withdraw|retract|expression of concern'
           AND NOT (w.na >= 1 AND coalesce(w.s2, '') = 'article') THEN 'erratum' END
      WHEN l.l_ret THEN CASE WHEN w.nref <= 2 AND (w.span BETWEEN 1 AND 2 OR w.span IS NULL) AND NOT w.is_retracted
           AND coalesce(w.tlt RLIKE '^(retracted\\s*:|retraction|notice of retraction|statement of retraction|author-initiated retraction|voluntary retraction|retrata(ç|c)[aã]o)', FALSE)
           AND NOT coalesce(w.tlt RLIKE '^retracted article', FALSE) THEN 'retraction' END
      WHEN l.l_ad OR l.l_toc THEN CASE WHEN w.nref <= 5 AND w.na = 0 THEN 'paratext' END
      WHEN l.l_oth THEN CASE
        WHEN NOT coalesce(w.nref <= 5, FALSE) THEN NULL
        -- a bylined item the shadow model reads as research, a letter or a conference paper abstains (SAGE files Journal of
        -- Egyptian Archaeology's brief communications under dc.type announcement; cohort check 29 Nov)
        WHEN w.na >= 1 AND coalesce(w.s2, '') IN ('article', 'letter', 'conference-paper', 'review', 'preprint', 'dissertation', 'book-chapter') THEN NULL
        -- SAGE files its book reviews as dc.type product-review (BMJ's 'product review' also holds film and journal reviews)
        WHEN w.s2 = 'book-review' AND w.prefix = '10.1177' AND exists(l.tt, t -> t.v IN ('product-review', 'product review'))
             AND w.tl IS NOT NULL AND NOT w.tl RLIKE '^(multimedia|film|television|tv|exhibition|theat(re|er)|art|music|video|podcast)\\b' THEN 'book-review'
        ELSE 'other' END
    END new_type,
    concat('label: ', array_join(array_sort(transform(l.tt, t -> concat(t.n, '=', t.v))), ' | ')) code
  FROM w JOIN lab l ON l.doi = w.d),
by_title AS (
  -- only rows where the rider fires: a rider that doesn't fire is no evidence either way
  SELECT * FROM (
    SELECT w.*, CAST(NULL AS ARRAY<STRUCT<n: STRING, v: STRING>>) tt, CAST(NULL AS TIMESTAMP) derived_at, 'title' path,
      CASE
        WHEN regexp_replace(w.tlt, '\\.$', '') IN ('errata', 'corrigenda', 'errata and addenda') AND w.nref <= 5 THEN 'erratum'
        WHEN w.tlt RLIKE '^retracted\\s*:' AND w.prefix = '10.1155' AND w.nref <= 1 AND w.na <= 1 AND NOT w.is_retracted THEN 'retraction'
      END new_type,
      concat('title: ', w.title) code
    FROM w
    -- a DOI whose page is ScienceDirect's, names two notice classes or carries a research label abstains on every path
    LEFT ANTI JOIN (SELECT doi FROM lab0 WHERE is_sd OR l_research
                                           OR (l_err::int + l_ret::int + l_ad::int + l_toc::int + l_oth::int) > 1) bad
      ON bad.doi = w.d
    WHERE coalesce(w.prefix, '') <> '10.1016'
      AND (regexp_replace(w.tlt, '\\.$', '') IN ('errata', 'corrigenda', 'errata and addenda') OR w.tlt RLIKE '^retracted\\s*:'))
  WHERE new_type IS NOT NULL)
SELECT u.*, (u.prov = 'crossref' AND lower(u.nid) = u.d) cr_lead
FROM (SELECT * FROM by_label UNION ALL SELECT * FROM by_title) u
"""

# COMMAND ----------

# MAGIC %md ## 2. Rows for keys that have none yet (one per DOI record; every work the record leads must agree)

# COMMAND ----------

NEW_SQL = r"""
CREATE OR REPLACE TABLE __NEW__ AS
WITH typed AS (SELECT * FROM __SCRATCH__ WHERE cr_lead),
rec AS (
  -- a label-path abstention (NULL) vetoes its record; title riders only ever add agreement
  SELECT prov, nid, min(new_type) type, min(d) record_key, substr(min(code), 1, 300) declared_code,
         count(DISTINCT id) typed_works
  FROM typed GROUP BY prov, nid
  HAVING count(*) = count(new_type) AND count(DISTINCT new_type) = 1),
led AS (
  -- every work the record leads: one still typed article without the same new type, one with a type curation, or one
  -- under 7 days old vetoes the record
  SELECT rec.prov, rec.nid, count_if(w.type = 'article') led_articles,
         count_if(w.created_date > date_sub(current_date(), 7)) young,
         count_if(c.work_id IS NOT NULL) curated
  FROM rec
  JOIN __WORKS__ w ON w.primary_location.provenance = rec.prov AND w.primary_location.native_id = rec.nid
  LEFT JOIN (SELECT DISTINCT work_id FROM openalex.works.work_curated_fields WHERE type IS NOT NULL) c ON c.work_id = w.id
  GROUP BY ALL)
SELECT k.prov AS provenance, k.nid AS native_id, k.type, '__PLATFORM__' AS platform, k.record_key, k.declared_code,
       __OXJOB__ AS oxjob, timestamp'__RUN_TS__' AS harvested_at
FROM rec k JOIN led USING (prov, nid)
LEFT ANTI JOIN __RDT__ l ON l.provenance = k.prov AND l.native_id = k.nid
WHERE led.led_articles = k.typed_works AND led.young = 0 AND led.curated = 0
"""


def render(sql, works="openalex.works.openalex_works", meta="openalex.landing_page.meta_tags_for_work_type"):
    for k, v in {"__SCRATCH__": SCRATCH, "__NEW__": NEW, "__WORKS__": works, "__META__": meta, "__RDT__": RDT,
                 "__PLATFORM__": PLATFORM, "__OXJOB__": str(OXJOB), "__RUN_TS__": RUN_TS}.items():
        sql = sql.replace(k, v)
    return sql


spark.sql(render(BUILD_SQL))
display(spark.sql(f"SELECT path, new_type, count(*) AS works FROM {SCRATCH} GROUP BY ALL ORDER BY works DESC"))
spark.sql(render(NEW_SQL))
new_rows = spark.table(NEW).count()
print(f"{RDT}: {new_rows:,} new {PLATFORM} rows")
display(spark.sql(f"SELECT type, count(*) AS rows FROM {NEW} GROUP BY ALL ORDER BY rows DESC"))
display(spark.sql(f"""
  SELECT n.type, n.declared_code, s.id, s.title, s.nref, s.na, s.span, s.s2
  FROM {NEW} n JOIN {SCRATCH} s ON s.prov = n.provenance AND s.nid = n.native_id
  ORDER BY xxhash64(n.native_id, {OXJOB}) LIMIT 30"""))

assert new_rows <= MAX_NEW_ROWS, f"{new_rows:,} new rows > {MAX_NEW_ROWS:,}: read a sample before raising the cap"
dup = spark.sql(f"""
  SELECT count(*) AS n FROM (
    SELECT provenance, native_id FROM {RDT} UNION ALL SELECT provenance, native_id FROM {NEW})
  GROUP BY provenance, native_id HAVING count(*) > 1""").count()
assert dup == 0, f"{dup} repeated keys: CreateWorksBase's LEFT JOIN would repeat those works"

# COMMAND ----------

# MAGIC %md ## 3. Append (never while the End 2 End runs: checked again just before the write)

# COMMAND ----------


def drop_scratch():
    for t in (SCRATCH, NEW):
        spark.sql(f"DROP TABLE IF EXISTS {t}")


if DRY_RUN or not new_rows:
    drop_scratch()
    dbutils.notebook.exit(f"{'dry run' if DRY_RUN else 'nothing to add'}: {new_rows:,} new rows")

write(f"""
INSERT INTO {RDT} (provenance, native_id, type, platform, record_key, declared_code, oxjob, harvested_at)
SELECT n.provenance, n.native_id, n.type, n.platform, n.record_key, n.declared_code, n.oxjob, n.harvested_at
FROM {NEW} n
LEFT ANTI JOIN {RDT} l ON l.provenance = n.provenance AND l.native_id = n.native_id
WHERE n.harvested_at = timestamp'{RUN_TS}'
""")
added = spark.sql(f"""SELECT count(*) AS n FROM {RDT}
  WHERE oxjob = {OXJOB} AND platform = '{PLATFORM}' AND harvested_at = timestamp'{RUN_TS}'""").first()["n"]
drop_scratch()
print(f"added {added:,} rows (harvested_at {RUN_TS} UTC); revert: DELETE FROM {RDT} WHERE oxjob = {OXJOB} "
      f"AND platform = '{PLATFORM}' AND harvested_at = timestamp'{RUN_TS}+00:00'")
dbutils.notebook.exit(f"added {added:,} rows at {RUN_TS} UTC")
