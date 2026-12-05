# Databricks notebook source
# MAGIC %md
# MAGIC # Match near titles: listed outputs whose title is a near spelling of one work's title (oxjob #2632)
# MAGIC
# MAGIC The `neartitle` tier, after `refmatch`, for the sources that set it in `CreateFunderReportedLinks.sql`'s `link_sources`
# MAGIC (KAKEN, FWF, NWO). A funder's list often holds a paper under a title a little off the published one: a typo, "scissor"
# MAGIC for "scissors", "CO2" for "CO 2", the work's title with a subtitle or issue note the list leaves off. The reference
# MAGIC matcher needs equal titles, so it finds no candidate for these. This task decides each such output once into
# MAGIC `openalex.awards.funder_reported_neartitle_picks`, keyed by (source, title_key, year); tomorrow's
# MAGIC `create_funder_reported_links` reads the linked picks as the `neartitle` tier, where a list with authors also needs one
# MAGIC of them on the work, and held records (datasets, abstracts...) are never linked whatever the funder lists.
# MAGIC
# MAGIC **Rule, per listed output no tier resolved today and the reference matcher found no same-title work for** (its latest
# MAGIC decision is `no_candidates`; an output it judged is never second-guessed here), with a title of at least 12 kanji/kana
# MAGIC or 24 other characters once spaces are dropped:
# MAGIC 1. Keys: the listed `title_key` and each work's `location_work_match_keys.nt` (both `match_text`), through the links
# MAGIC    notebook's `cjk_key` (widths), then with every space dropped.
# MAGIC 2. Candidates: works whose key starts with the same 12 (kanji/kana) or 24 (other) characters, published within
# MAGIC    `max_year_gap` of the listed year (or either year unknown). A start shared by more than `max_prefix_works` works is
# MAGIC    skipped (status `common_prefix`): generic starts ("studies on the ...") give no evidence.
# MAGIC 3. Accept a candidate when the edit distance is at most `max_distance` of the shorter key, or the work's key holds the
# MAGIC    listed key whole (the work's title is longer: a subtitle or issue note) with the listed key at least 15 kanji/kana or
# MAGIC    30 other characters. Closest first (distance, then containment); linked only when one work is closest (else `tie`).
# MAGIC
# MAGIC Draft by Nick (#2632, 25 Nov), generalized by ref-matcher. Measured 30 Nov on production inputs (picks to dev): of
# MAGIC 543,955 outputs the matcher found no same-title work for, 191,459 linked, 13,944 ties, 27,715 common prefixes; with the
# MAGIC links notebook's rules, 252,163 KAKEN, 2,012 FWF and 4,956 NWO listed rows. Graded blind 3 Dec (200 links a source, two
# MAGIC graders with 20 plants each, all caught, and a third read; every doubt counted wrong): KAKEN 196/200 (98.0%, Wilson
# MAGIC 95.0-99.2; Japanese 48/50), FWF 195/200 (97.5%, 94.3-98.9), NWO 200/200. The errors left: a numbered series part, a
# MAGIC paper of the same title with one term changed, a thesis or software record of the paper, a conference version.
# MAGIC A run scans the keys table once (about 10 minutes on serverless); a day with nothing new skips it.
# MAGIC A night decides at most `max_per_run` (150,000) outputs, the small lists first, so a first fill lands over several
# MAGIC nights under the links' 25% growth gate. Not decided here: a book listed without authors (not graded for near titles),
# MAGIC and a title more than `max_same_title` works hold exactly (status `common_title`, generic, as the matcher refuses it).
# MAGIC **Cost guard:** more than `max_new` outputs to decide stops the task before the scan (2,000,000 covers the first fill).
# MAGIC A run with nothing new to decide reads only the matches table. A failure writes nothing and never stops the links task.
# MAGIC Undo: drop `neartitle` from the sources' tiers (the next links run drops its links; KAKEN's and NWO's drops are over
# MAGIC the 5% shrink gate, so file that day's override rows for kaken and nwopen first); to unlink one run's picks for good,
# MAGIC `UPDATE openalex.awards.funder_reported_neartitle_picks SET status = 'unlinked' WHERE run_id = '<run>'`.

# COMMAND ----------

import datetime as dt
import os
import re

for name, default in [('matches_table', 'openalex.awards.funder_reported_link_matches'),
                      ('picks_table', 'openalex.awards.funder_reported_neartitle_picks'),
                      ('refmatch_picks_table', 'openalex.awards.funder_reported_refmatch_picks'),
                      ('keys_table', 'openalex.works.location_work_match_keys'),
                      ('max_year_gap', '1'), ('max_distance', '0.15'), ('max_prefix_works', '200'),
                      ('max_same_title', '50'), ('max_per_run', '150000'),
                      ('retry_days', '30'), ('max_new', '2000000'), ('run_id', '')]:
    dbutils.widgets.text(name, default)
W = {k: dbutils.widgets.get(k).strip() for k in ('matches_table', 'picks_table', 'refmatch_picks_table', 'keys_table', 'max_year_gap', 'max_distance',
                                                  'max_prefix_works', 'max_same_title', 'max_per_run', 'retry_days', 'max_new', 'run_id')}
RUN_ID = W['run_id'] or dt.datetime.utcnow().strftime('neartitle-%Y-%m-%dT%H:%M:%S')

# One place for each rule: the links notebook's sources and cjk_key.
LINKS_SQL = open(os.path.join(os.getcwd(), 'CreateFunderReportedLinks.sql'), encoding='utf-8').read()
SOURCES_CELL = re.search(r'CREATE OR REPLACE TEMP VIEW link_sources AS SELECT \* FROM VALUES(.*?)AS t\(source, tiers, check\)',
                         LINKS_SQL, re.S).group(1)
SOURCES = [s for s, t in re.findall(r"\('(\w+)', '([a-z,]+)', '\w+'\)", SOURCES_CELL) if 'neartitle' in t.split(',')]
MATCH_TEXT = re.search(r'CREATE OR REPLACE TEMPORARY FUNCTION match_text\(s STRING\) RETURNS STRING RETURN.*?;', LINKS_SQL,
                       re.S).group(0).rstrip(';')
LISTED_KEY = re.search(r'CREATE OR REPLACE TEMPORARY FUNCTION listed_key\(.*?;', LINKS_SQL, re.S).group(0).rstrip(';')
CJK_KEY = re.search(r'CREATE OR REPLACE TEMPORARY FUNCTION cjk_key\(.*?;', LINKS_SQL, re.S).group(0).rstrip(';')
for f in (MATCH_TEXT, LISTED_KEY, CJK_KEY):
    spark.sql(f)
print(RUN_ID, 'sources:', SOURCES)

# COMMAND ----------

# The listed outputs no tier resolved today and for which the reference matcher found no work of the same title (its latest
# decision is no_candidates: a pick it judged, linked or not, is never second-guessed here), not yet decided here (or with
# no candidate retry_days ago).
TODO_SQL = """
SELECT DISTINCT m.source, m.title_key, m.year, regexp_replace(cjk_key(m.title_key), ' ', '') AS lkey
FROM {matches_table} m
JOIN (SELECT source, listed_key FROM {refmatch_picks_table}
      QUALIFY row_number() OVER (PARTITION BY source, listed_key ORDER BY decided_at DESC) = 1 AND status = 'no_candidates') r
  ON r.source = m.source AND r.listed_key = listed_key(m.title, m.surnames)
LEFT ANTI JOIN (SELECT * FROM {picks_table}
                WHERE status <> 'no_candidates' OR decided_at > current_timestamp() - INTERVAL {retry_days} DAYS) p
  ON p.source = m.source AND p.title_key = m.title_key AND p.year <=> m.year
WHERE m.source IN ({sources}) AND m.work_id IS NULL AND m.output_type IS NOT NULL AND m.title_key IS NOT NULL
  -- a book listed without authors (KAKEN) is not graded for near titles: its errors are reviews and papers of its title
  AND NOT (m.output_type = 'book' AND size(coalesce(m.surnames, array())) = 0)
  AND length(regexp_replace(cjk_key(m.title_key), ' ', '')) >= CASE WHEN m.title_key RLIKE '[\\\\p{{IsHan}}\\\\p{{IsHiragana}}\\\\p{{IsKatakana}}]' THEN 12 ELSE 24 END
"""

# Candidates and the decision, one row per listed (source, title_key, year).
DECIDE_SQL = """
WITH todo AS (
  SELECT *, substr(lkey, 1, CASE WHEN cjk THEN 12 ELSE 24 END) AS pfx
  -- at most max_per_run a night (the small lists first), so a first fill lands over several nights under the growth gate
  FROM (SELECT *, lkey RLIKE '[\\\\p{{IsHan}}\\\\p{{IsHiragana}}\\\\p{{IsKatakana}}]' AS cjk
        FROM (SELECT * FROM ({todo}) ORDER BY source = 'kaken', xxhash64(source, title_key, year) LIMIT {max_per_run}))
),
keys AS (
  -- one read of the keys: each work's prefix by its own key's script (as the listed key's), and how many works share it
  SELECT id, yr, wkey, cjk, pfx, count(*) OVER (PARTITION BY pfx) AS prefix_works
  FROM (SELECT id, yr, wkey, cjk, substr(wkey, 1, CASE WHEN cjk THEN 12 ELSE 24 END) AS pfx
        FROM (SELECT id, yr, wkey, wkey RLIKE '[\\\\p{{IsHan}}\\\\p{{IsHiragana}}\\\\p{{IsKatakana}}]' AS cjk
              -- the keys table holds a row per location: one per work and key here, so a prefix counts works
              FROM (SELECT DISTINCT id, yr, regexp_replace(cjk_key(nt), ' ', '') AS wkey FROM {keys_table} WHERE nt IS NOT NULL)))
  WHERE pfx IN (SELECT pfx FROM todo)
),
pairs AS (
  SELECT t.source, t.title_key, t.year, k.id AS work_id,
    levenshtein(substr(k.wkey, 1, 255), substr(t.lkey, 1, 255)) / least(length(k.wkey), length(t.lkey), 255) AS distance,
    instr(k.wkey, t.lkey) > 0 AND length(t.lkey) >= CASE WHEN t.cjk THEN 15 ELSE 30 END AS extends
  FROM todo t JOIN keys k ON k.pfx = t.pfx AND k.cjk = t.cjk
  WHERE k.prefix_works <= {max_prefix_works} AND (t.year IS NULL OR k.yr IS NULL OR abs(k.yr - t.year) <= {max_year_gap})
),
ok AS (
  -- closest first: an edit distance within max_distance ranks before a containment
  SELECT *, CASE WHEN distance <= {max_distance} THEN distance ELSE 1 + distance END AS rank_key
  FROM pairs WHERE distance <= {max_distance} OR extends
),
picked AS (
  SELECT source, title_key, year, min(work_id) AS work_id, min(distance) AS distance, max(extends) AS extends,
    count(DISTINCT work_id) AS n_best
  FROM (SELECT *, min(rank_key) OVER (PARTITION BY source, title_key, year) AS best FROM ok) WHERE rank_key = best
  GROUP BY source, title_key, year
),
common AS (SELECT DISTINCT pfx FROM keys WHERE prefix_works > {max_prefix_works}),
same_title AS (
  -- a title more than max_same_title works hold exactly is one the matcher refuses as generic: never linked here either
  SELECT t.source, t.title_key, t.year FROM todo t JOIN keys k ON k.pfx = t.pfx AND k.wkey = t.lkey
  GROUP BY 1, 2, 3 HAVING count(DISTINCT k.id) > {max_same_title}
)
SELECT t.source, t.title_key, t.year, IF(p.n_best = 1 AND g.title_key IS NULL, p.work_id, NULL) AS work_id, p.distance, p.extends,
  p.n_best,
  CASE WHEN g.title_key IS NOT NULL THEN 'common_title' WHEN p.n_best = 1 THEN 'linked' WHEN p.n_best > 1 THEN 'tie'
       WHEN c.pfx IS NOT NULL THEN 'common_prefix' ELSE 'no_candidates' END AS status
FROM todo t
LEFT JOIN picked p ON p.source = t.source AND p.title_key = t.title_key AND p.year <=> t.year
LEFT JOIN common c ON c.pfx = t.pfx
LEFT JOIN same_title g ON g.source = t.source AND g.title_key = t.title_key AND g.year <=> t.year
"""


def todo_sql():
    return TODO_SQL.format(sources=', '.join(f"'{s}'" for s in SOURCES) or "''", **W)


def decide_sql():
    return DECIDE_SQL.format(todo=todo_sql(), **W)

# COMMAND ----------

n_todo = spark.sql(f"SELECT count(*) AS n FROM ({todo_sql()})").first().n if SOURCES else 0
print(f'{n_todo:,} listed outputs to decide (at most {W["max_per_run"]} tonight)')
if n_todo > int(W['max_new']):
    raise RuntimeError(f"{n_todo:,} to decide is more than max_new {W['max_new']}: raise it on purpose for a first fill")

# COMMAND ----------

if n_todo:
    spark.sql(f"""
    MERGE INTO {W['picks_table']} t
    USING (SELECT d.*, current_timestamp() AS decided_at, '{RUN_ID}' AS run_id
           FROM ({decide_sql()}) d) s
    ON t.source = s.source AND t.title_key = s.title_key AND t.year <=> s.year
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """)
    display(spark.sql(f"SELECT status, count(*) AS n FROM {W['picks_table']} WHERE run_id = '{RUN_ID}' GROUP BY status"))
