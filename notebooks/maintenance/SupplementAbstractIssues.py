# Databricks notebook source
# MAGIC %md
# MAGIC # Journal-supplement meeting abstracts: daily rows for `record_declared_types` (oxjob #1976, PLAN step S2)
# MAGIC
# MAGIC Societies print the abstracts of their annual meeting in a journal: a `Supplement_N` issue (Oxford Academic), S-, A-,
# MAGIC AB- or e-pages of an issue (IJROBP, CHEST, Fertility and Sterility, Annals of Oncology ...). Crossref says
# MAGIC `journal-article` for each item, with no subtype and no references, so the type cascade served them as articles. On
# MAGIC 28 Nov 2026 oxjob #1976 wrote 1,331,780 rows to `openalex.works.record_declared_types` (platform
# MAGIC `supplement-abstract-issues`, ZD 28544 and 28628; live night 2026-11-29), on 5 Dec 28,566 Acta Cryst A congress
# MAGIC abstracts (ZD 29110), and on 10 Dec a third wave. The End 2 End's CreateWorksBase gives a work typed article the type
# MAGIC of its leading record's row (generic rdt WHEN). New supplements arrive every week (about 16,000 between 16 Nov and
# MAGIC 7 Dec) and would stay article, so this notebook re-runs the rule every day and **adds** rows for keys that have none.
# MAGIC It never updates or deletes a row.
# MAGIC
# MAGIC **The rule** (#1976 `work/supplement_abstracts.md`, `work/supplement_abstracts_s2.md`; wave 1 barred 188/188, this
# MAGIC model-free form barred on 160 random rows of wave 3, 10 Dec 2026):
# MAGIC - **Section** = primary source + volume + issue + the letter prefix of the first page, among works whose issue looks
# MAGIC   like a supplement (`supp`, `S1`) or whose first page has a letter prefix. A section qualifies with >= 20 works, >= 90%
# MAGIC   of them without references and >= 80% of them <= 2 pages.
# MAGIC - **Work:** typed article, 0 references, <= 2 pages (or no last page), published this year or last, in a qualifying
# MAGIC   section, whose source already holds >= 20 rows of this platform (a society that prints its meeting abstracts there:
# MAGIC   this stands in for #1976's shadow model, whose nightly scoring is paused). Where the shadow model did score the work,
# MAGIC   its call must also be conference-abstract (wave 1's guard: a model veto stands).
# MAGIC - **Acta Cryst A** (ZD 29110; #1976 wave 2, barred 150/150 on 5 Dec 2026): the IUCr prints its congress abstract
# MAGIC   books (IUCr Congress, ECM, ACA) as supplement issues `a1`, `a2`, `s1` of Acta Crystallographica Section A, with
# MAGIC   letter-prefixed pages (C588, e268). Every article in those issues gets a row, with no references, page or year test:
# MAGIC   IUCr abstracts often cite 1-5 papers, so their sections never pass the 90%-without-references test above.
# MAGIC - **Left out:** bare 'Withdrawn' slots and removal notices, session headers, front matter (index, disclosures,
# MAGIC   schedule, committee, awards, title page ... as a title of at most 6 words), and digest sections: where >= 50% of a
# MAGIC   section's candidates (>= 10 of them with a title of 40+ letters) carry the title of a work published >= 90 days earlier
# MAGIC   in another source (Pediatrics' allergy synopsis supplements summarize papers published elsewhere: a summary of
# MAGIC   another work is `other`, RULINGS 22 Nov 2026, not a meeting abstract).
# MAGIC - Keyed on the DOI's own Crossref record leading the work. A record gets a row only when it leads exactly one work,
# MAGIC   that work has no type curation and isn't handed to its journal copy (#2209), and it is at least 3 days old. A record
# MAGIC   with any platform's row keeps it.
# MAGIC
# MAGIC **Guards:** never writes while the End 2 End runs (it reads this table; checked just before the write, not a lock: the
# MAGIC job runs at 23:30 UTC with a 1 h timeout, the End 2 End starts at 03:00 UTC); stops before writing when a run would add
# MAGIC more than `max_new_rows` rows (a normal day adds hundreds, a big congress supplement ~2-4K; more means the rule or an
# MAGIC input changed: read a sample first) or when a key would repeat (CreateWorksBase's LEFT JOIN would repeat the work).
# MAGIC Each run builds its own scratch tables (named with its run id) and writes exactly the batch it counted; they are
# MAGIC dropped at the end of a good run. **Dry run:** job parameter `dry_run` = `true` builds the scratch tables, counts and
# MAGIC samples; it never writes the rdt table.
# MAGIC **Revert one run:** pause the job (`pause_status: PAUSED` in `jobs/supplement_abstract_issues.yaml`, pushed) and cancel
# MAGIC any active or queued run, then delete the run's rows by the UTC timestamp it printed:
# MAGIC `DELETE FROM openalex.works.record_declared_types WHERE oxjob = 1976 AND platform = 'supplement-abstract-issues' AND harvested_at = timestamp'<run ts>+00:00'`
# MAGIC (never while the End 2 End runs). The next night types those works back to article. Never delete the platform
# MAGIC without a timestamp: waves 1-3 share it.

# COMMAND ----------

import time

spark.conf.set("spark.sql.session.timeZone", "UTC")

RDT = "openalex.works.record_declared_types"
END2END_JOB_ID = 616701029470182
PLATFORM = "supplement-abstract-issues"
OXJOB = 1976
# the two Acta Crystallographica Section A source records (ZD 29110)
ACTAA_SRCS = "'https://openalex.org/S150871906', 'https://openalex.org/S4393918093'"

dbutils.widgets.text("max_new_rows", "5000")
MAX_NEW_ROWS = int(dbutils.widgets.get("max_new_rows"))
dbutils.widgets.text("dry_run", "false")
DRY_RUN = dbutils.widgets.get("dry_run").strip().lower() == "true"
RUN_TS = spark.sql("SELECT date_format(date_trunc('second', current_timestamp()), 'yyyy-MM-dd HH:mm:ss') AS t").first()["t"]
RUN_ID = RUN_TS.replace("-", "").replace(":", "").replace(" ", "_")
SCRATCH = f"openalex.transient.oxjob1976_suppl_daily_{RUN_ID}"
NEW = SCRATCH + "_new"
print(f"run {RUN_TS} UTC dry_run={DRY_RUN} max_new_rows={MAX_NEW_ROWS:,} scratch={SCRATCH}")


def end2end_active():
    from databricks.sdk import WorkspaceClient
    return [r.run_id for r in WorkspaceClient().jobs.list_runs(job_id=END2END_JOB_ID, active_only=True)]


def write(sql):
    """Run one write; retry a few times when another job writes the same table at the same moment. Never while the
    End 2 End runs: checked before every attempt (a check, not a lock; the schedule covers it)."""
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

# MAGIC %md ## 1. Candidates: article, 0 references, short, in a meeting-abstract section of a source with precedent

# COMMAND ----------

BUILD_SQL = r"""
CREATE OR REPLACE TABLE __SCRATCH__ AS
WITH base AS (
  SELECT id, type, created_date, publication_year AS yr, primary_location.source.id AS src,
         primary_location.source.display_name AS src_name, biblio.volume AS vol, coalesce(biblio.issue, '') AS iss,
         biblio.first_page AS fp, biblio.last_page AS lp,
         regexp_extract(coalesce(biblio.first_page, ''), '^([A-Za-z]*)', 1) AS pfx,
         referenced_works_count AS refs, type_decision.type AS td,
         primary_location.provenance AS prov, primary_location.native_id AS nid, title
  FROM __WORKS__
  WHERE primary_location.source.id IS NOT NULL AND biblio.volume IS NOT NULL
    AND (coalesce(biblio.issue, '') RLIKE '(?i)supp|^s[0-9]' OR coalesce(biblio.first_page, '') RLIKE '^[A-Za-z]+[0-9]')),
w AS (
  SELECT *, (lp IS NULL OR lp = fp OR try_cast(regexp_extract(lp, '([0-9]+)$', 1) AS int)
             - try_cast(regexp_extract(fp, '([0-9]+)$', 1) AS int) BETWEEN 0 AND 1) AS short
  FROM base),
g AS (
  SELECT src, vol, iss, pfx, count(*) AS g_n, avg(int(refs = 0)) AS r0, avg(int(short)) AS sh
  FROM w GROUP BY src, vol, iss, pfx
  HAVING count(*) >= 20 AND avg(int(refs = 0)) >= 0.9 AND avg(int(short)) >= 0.8),
prec AS (
  -- sources that already print meeting abstracts: rows of this platform (waves 1-3 and this job's earlier runs)
  SELECT x.primary_location.source.id AS src, count(*) AS n_prec
  FROM __RDT__ r
  JOIN __WORKS__ x ON x.primary_location.provenance = r.provenance AND x.primary_location.native_id = r.native_id
  WHERE r.platform = '__PLATFORM__' AND r.oxjob = __OXJOB__ AND r.type = 'conference-abstract'
  GROUP BY 1 HAVING count(*) >= 20),
actaa_g AS (
  -- Acta Cryst A congress abstract books (IUCr Congress, ECM, ACA): items per supplement issue
  SELECT vol, iss, count(*) AS g_n FROM w
  WHERE src IN (__ACTAA_SRCS__) AND iss RLIKE '(?i)^(a|s)[0-9]$' AND fp RLIKE '^[A-Za-z][0-9]+$'
  GROUP BY vol, iss),
actaa AS (
  -- wave 2's rule (ZD 29110, barred 150/150 on 5 Dec 2026): every article in those issues. No references or page test:
  -- IUCr abstracts often cite 1-5 papers (29% of them), so their sections never pass the 90%-without-references test.
  SELECT 'actaa' AS arm, w.id, w.created_date, w.yr, w.src, w.src_name, w.vol, w.iss, w.pfx, w.fp, w.prov, w.nid, w.td,
         substr(w.title, 1, 300) AS title, a.g_n, CAST(NULL AS DOUBLE) AS r0, CAST(NULL AS DOUBLE) AS sh,
         CAST(NULL AS BIGINT) AS n_prec,
         xxhash64(lower(regexp_replace(w.title, '[^A-Za-z0-9]', ''))) AS th,
         length(regexp_replace(w.title, '[^A-Za-z0-9]', '')) >= 40 AS long_title
  FROM w JOIN actaa_g a USING (vol, iss)
  WHERE w.src IN (__ACTAA_SRCS__) AND w.iss RLIKE '(?i)^(a|s)[0-9]$' AND w.fp RLIKE '^[A-Za-z][0-9]+$'
    AND w.type = 'article' AND w.prov = 'crossref' AND w.nid IS NOT NULL
    AND NOT w.title RLIKE '(?i)^\\s*(abstract\\s+)?withdrawn\\b'
    AND NOT w.title RLIKE '(?i)\\bhas been (removed|withdrawn)\\b'
    AND NOT w.title RLIKE '(?i)^\\s*(abstracts?|author index|subject index|index|contents|table of contents|editorial board|program(me)?|welcome|foreword|preface|reviewers)\\s*\\.?\\s*$'),
gen AS (
SELECT 'section' AS arm, w.id, w.created_date, w.yr, w.src, w.src_name, w.vol, w.iss, w.pfx, w.fp, w.prov, w.nid, w.td,
       substr(w.title, 1, 300) AS title, g.g_n, g.r0, g.sh, p.n_prec,
       xxhash64(lower(regexp_replace(w.title, '[^A-Za-z0-9]', ''))) AS th,
       length(regexp_replace(w.title, '[^A-Za-z0-9]', '')) >= 40 AS long_title
FROM w
JOIN g USING (src, vol, iss, pfx)
JOIN prec p ON p.src = w.src
WHERE w.type = 'article' AND w.refs = 0 AND w.short
  AND w.prov = 'crossref' AND w.nid IS NOT NULL
  AND (w.td IS NULL OR w.td = 'conference-abstract')
  AND w.yr >= year(current_date()) - 1
  AND NOT (substr(w.title, 1, 120) RLIKE '\\((MP|PD|PNFDLBA|LBA)?[0-9]{1,3}\\)\\s*$' AND w.title RLIKE ':')
  AND NOT w.title RLIKE '(?i)^\\s*(abstract\\s+)?withdrawn\\b'
  AND NOT w.title RLIKE '(?i)\\bhas been (removed|withdrawn)\\b'
  AND NOT w.title RLIKE '(?i)^\\s*(abstracts?|author index|subject index|index|contents|table of contents|editorial board|program(me)?|welcome|foreword|preface|reviewers)\\s*\\.?\\s*$'
  AND NOT (w.title RLIKE '(?i)\\b(poster session|oral session|oral presentations|poster presentations|plenary session)\\b'
           AND NOT w.title RLIKE '[-–]\\s*[A-Z]{0,4}[0-9]{1,4}\\s')
  AND NOT (size(split(trim(w.title), '\\s+')) <= 6
           AND w.title RLIKE '(?i)\\b(index|disclosures?|conflicts? of interest|schedule|programs?|programme|agenda|committees?|acknowledge?ments?|sponsors?|faculty|officers|disclaimer|continuing medical education|awards?|title page|contents|reviewers|introduction|welcome|preface|foreword|editorial|erratum|errata|corrigend[a-z]*)\\b'))
SELECT * FROM gen
UNION ALL
SELECT x.* FROM actaa x LEFT ANTI JOIN gen g2 ON g2.id = x.id
"""

DIGEST_SQL = r"""
CREATE OR REPLACE TABLE __SCRATCH___digest AS
WITH c AS (SELECT id, src, vol, iss, th FROM __SCRATCH__ WHERE long_title),
t AS (
  SELECT xxhash64(lower(regexp_replace(title, '[^A-Za-z0-9]', ''))) AS th, primary_location.source.id AS src, publication_date AS pd
  FROM __WORKS__
  WHERE length(regexp_replace(title, '[^A-Za-z0-9]', '')) >= 40),
e AS (
  SELECT c.id, max(int(t.th IS NOT NULL AND t.src <> c.src AND t.pd < date_sub(x.publication_date, 90))) AS earlier
  FROM c
  JOIN __WORKS__ x ON x.id = c.id
  LEFT JOIN (SELECT t.* FROM t JOIN (SELECT DISTINCT th FROM c) h USING (th)) t ON t.th = c.th
  GROUP BY c.id)
SELECT c.src, c.vol, c.iss, count(*) AS n_long, sum(e.earlier) AS n_earlier
FROM c JOIN e USING (id)
GROUP BY c.src, c.vol, c.iss
HAVING count(*) >= 10 AND sum(e.earlier) / count(*) >= 0.5
"""

NEW_SQL = r"""
CREATE OR REPLACE TABLE __NEW__ AS
WITH k AS (
  SELECT c.* FROM __SCRATCH__ c
  LEFT ANTI JOIN __SCRATCH___digest d ON d.src = c.src AND d.vol <=> c.vol AND d.iss <=> c.iss),
led AS (
  -- every work the record leads: it must lead exactly this one, uncurated, not handed to its journal copy, >= 3 days old
  SELECT k.prov, k.nid, count(DISTINCT w.id) AS led, count_if(w.created_date > date_sub(current_date(), 3)) AS young,
         count_if(c.work_id IS NOT NULL) AS curated, count_if(j.work_id IS NOT NULL) AS jcp
  FROM k
  JOIN __WORKS__ w ON w.primary_location.provenance = k.prov AND w.primary_location.native_id = k.nid
  LEFT JOIN (SELECT DISTINCT work_id FROM openalex.works.work_curated_fields WHERE type IS NOT NULL) c ON c.work_id = w.id
  LEFT JOIN openalex.works.journal_copy_primary_picks j ON j.work_id = w.id
  GROUP BY k.prov, k.nid)
SELECT k.prov AS provenance, k.nid AS native_id, 'conference-abstract' AS type, '__PLATFORM__' AS platform, k.nid AS record_key,
       substr(CASE WHEN k.arm = 'actaa' THEN concat('Acta Cryst A congress abstract supplement (IUCr Congress / ECM / ACA ',
              'abstract book): volume ', k.vol, ' issue ', k.iss, ', page ', k.fp, '; ', k.g_n, ' items in this supplement (daily)')
       ELSE concat('meeting-abstract supplement section: ', k.src_name, ' ', k.vol, coalesce(nullif(concat('(', k.iss, ')'), '()'), ''),
              coalesce(concat(' ', nullif(k.pfx, ''), '-pages'), ''), ', ', k.g_n, ' items, ', int(round(k.r0 * 100)),
              '% without references, ', int(round(k.sh * 100)), '% <= 2 pages; item 0 refs, <= 2 pages; source has ',
              k.n_prec, ' ', '__PLATFORM__', ' rows (daily)') END, 1, 300) AS declared_code,
       __OXJOB__ AS oxjob, timestamp'__RUN_TS__' AS harvested_at
FROM k JOIN led USING (prov, nid)
LEFT ANTI JOIN __RDT__ l ON l.provenance = k.prov AND l.native_id = k.nid
WHERE led.led = 1 AND led.young = 0 AND led.curated = 0 AND led.jcp = 0
"""


def render(sql, works="openalex.works.openalex_works"):
    for k, v in {"__SCRATCH__": SCRATCH, "__NEW__": NEW, "__WORKS__": works, "__RDT__": RDT, "__PLATFORM__": PLATFORM,
                 "__OXJOB__": str(OXJOB), "__RUN_TS__": RUN_TS, "__ACTAA_SRCS__": ACTAA_SRCS}.items():
        sql = sql.replace(k, v)
    return sql


spark.sql(render(BUILD_SQL))
spark.sql(render(DIGEST_SQL))
display(spark.sql(f"SELECT * FROM {SCRATCH}_digest ORDER BY n_long DESC"))
spark.sql(render(NEW_SQL))
new_rows = spark.table(NEW).count()
print(f"{RDT}: {new_rows:,} new {PLATFORM} rows")
display(spark.sql(f"""
  SELECT s.src_name, s.vol, s.iss, s.pfx, count(*) AS rows FROM {NEW} n JOIN {SCRATCH} s ON s.prov = n.provenance AND s.nid = n.native_id
  GROUP BY ALL ORDER BY rows DESC"""))
display(spark.sql(f"""
  SELECT s.id, s.src_name, s.vol, s.iss, s.title FROM {NEW} n JOIN {SCRATCH} s ON s.prov = n.provenance AND s.nid = n.native_id
  ORDER BY xxhash64(n.native_id, {OXJOB}) LIMIT 30"""))

assert new_rows <= MAX_NEW_ROWS, f"{new_rows:,} new rows > {MAX_NEW_ROWS:,}: read a sample before raising the cap"
dup = spark.sql(f"""
  SELECT count(*) AS n FROM (
    SELECT provenance, native_id FROM {RDT} UNION ALL SELECT provenance, native_id FROM {NEW})
  GROUP BY provenance, native_id HAVING count(*) > 1""").count()
assert dup == 0, f"{dup} repeated keys: CreateWorksBase's LEFT JOIN would repeat those works"

# COMMAND ----------

# MAGIC %md ## 2. Append (never while the End 2 End runs: checked again just before the write)

# COMMAND ----------


def drop_scratch():
    for t in (SCRATCH, SCRATCH + "_digest", NEW):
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
