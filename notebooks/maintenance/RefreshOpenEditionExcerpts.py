# Databricks notebook source
# MAGIC %md
# MAGIC # OpenEdition excerpts shown as abstracts: daily refresh (oxjob #2817)
# MAGIC
# MAGIC OpenEdition's OAI feeds (Books, Journals, Hypotheses blogs) give a record with no résumé the first 499 characters of its text plus
# MAGIC "..." as its only `dc:description`, and the work showed it as its abstract (876K works on 2 Dec 2026). Jason (landing-pages charter § 6,
# MAGIC 11 Nov 2026): such an opening is not an abstract unless it says what the work does, argues or finds.
# MAGIC
# MAGIC The 2 Dec write put ~0.4M text keys into `not_abstract_texts` (reason `openedition_excerpt`). New records arrive every day, so this
# MAGIC notebook reads the texts no run has read yet (works that show an excerpt of one of the three feeds, after the night publishes),
# MAGIC with the same reader (`utils/openedition_reader.py`, oeopen-v1), and **adds** the keys it removes. Texts in a language other than the six covered ones, or where
# MAGIC py3langid is unsure, are read only to be recorded as kept. `CreateSuperLocations` NULLs them the next
# MAGIC night. Every verdict, kept or removed, goes to `READS`, so a text is read once. It never updates or deletes a key.
# MAGIC
# MAGIC - **Page copies (3 Dec 2026):** `CreateSuperLocations` falls back repository record -> landing page -> PDF, so a removed excerpt uncovered the landing-page
# MAGIC   parse of the same OAI id, the same opening a little shorter (77K of the 248K works of the 2 Dec write). The page-copy step keys such a text when every
# MAGIC   parsed row carrying it is a copy of a keyed excerpt (letters only, at most 10% apart over the shorter length, at most 1.2x as long; bar 1 of 150).
# MAGIC - **Signature:** the text's record has exactly one description, right-trimmed to 499 characters ending in "...". A record with a real résumé has two or more.
# MAGIC - **Guard:** stops before writing when a run would add more than `max_new_keys` keys (a normal day is a few hundred), and stops asking Jev at `max_usd`.
# MAGIC - **Dry run:** job parameter `dry_run` = `true` counts the unread texts and calls nothing.
# MAGIC - **Revert one run:** `DELETE FROM <table> WHERE filter_commit = '<commit of that run>'` on `not_abstract_texts` and `not_abstract_judged_keys`
# MAGIC   (the run's commit carries its time). Revert everything: `... WHERE filter_commit LIKE 'oeopen-v1: %'` on those two tables and
# MAGIC   `abstracts_backfill_not_abstract`; the works show their excerpt again after the next night.

# COMMAND ----------

import os
import sys
from concurrent.futures import ThreadPoolExecutor

REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
sys.path.insert(0, REPO_ROOT)
from utils import openedition_reader as oe  # noqa: E402
from utils import study_design as sd  # noqa: E402  (JevClient: paces on the shared broker, retries, fails fast when Jev is out of credit)
from py3langid import langid  # noqa: E402  (job environment dependency; the text's own language decides, not the work's)

dbutils.widgets.text("dry_run", "false")
dbutils.widgets.text("max_new_keys", "30000")
dbutils.widgets.text("max_usd", "5")
DRY_RUN = dbutils.widgets.get("dry_run").strip().lower() == "true"
MAX_NEW_KEYS = int(dbutils.widgets.get("max_new_keys"))
MAX_USD = float(dbutils.widgets.get("max_usd"))

ENDPOINTS = ("zya2otthfibselaebfhd", "a8ae2cc8f5713bcc7ef", "xtnqwfvsqevnnaeoxd46")  # OpenEdition's three OAI feeds
READS = "openalex.abstracts.openedition_excerpt_reads"
KEYS = "openalex.abstracts.not_abstract_texts"
JUDGED = "openalex.abstracts.not_abstract_judged_keys"
HELD = "openalex.abstracts.not_abstract_held_texts"
RUN_TS = spark.sql("SELECT date_format(current_timestamp(), 'yyyy-MM-dd HH:mm') AS t").first()["t"]
COMMIT = f"oeopen-v1: OpenEdition excerpt that does not describe the work, refresh {RUN_TS} UTC (oxjob #2817)"
PAGE_COMMIT = f"oeopen-v1: landing-page copy of a keyed OpenEdition excerpt, refresh {RUN_TS} UTC (oxjob #2817)"
REASON = "openedition_excerpt"
spark.sql(f"""CREATE TABLE IF NOT EXISTS {READS} (
  abstract_hash BIGINT, text_len INT, work_id BIGINT, cls STRING, language STRING, p_describes DOUBLE, remove BOOLEAN, reader_version STRING, read_at TIMESTAMP
) COMMENT 'oxjob #2817: one verdict per OpenEdition excerpt text (2 Dec 2026 read + daily refresh). remove = its key went to not_abstract_texts. A text listed here is never read again.'""")
ep = ", ".join(f"'{e}'" for e in ENDPOINTS)

# COMMAND ----------


# The landing-page copies of keyed excerpts (see the first cell). Needs no Jev call and runs on every run, also when no excerpt is new:
# the page may be fetched after its record's excerpt was keyed.
FOLD = ("regexp_replace(translate(replace(replace(lower({c}), 'œ', 'oe'), 'æ', 'ae'), 'àâäáãåçéèêëíìîïñóòôöõúùûüýÿ', "
        "'aaaaaaceeeeiiiinooooouuuuyy'), '[^a-z]', '')")


def page_copies(write):
    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW page_cand AS
    WITH ex AS (
      SELECT p.native_id AS oai, max_by(p.abstract, length(p.abstract)) AS excerpt
      FROM openalex.works.locations_parsed p JOIN {KEYS} k ON k.abstract_hash = xxhash64(p.abstract) AND k.text_len = length(p.abstract)
      WHERE k.reason = '{REASON}' AND p.provenance IN ('repo', 'repo_backfill') AND p.endpoint_id IN ({ep}) GROUP BY 1),
    page AS (
      SELECT xxhash64(abstract) AS abstract_hash, length(abstract) AS text_len, abstract, get(filter(ids, x -> x.namespace = 'pmh').id, 0) AS oai
      FROM openalex.works.locations_parsed WHERE provenance = 'landing_page' AND abstract IS NOT NULL AND length(abstract) BETWEEN 60 AND 1000),
    f AS (
      SELECT page.abstract_hash, page.text_len, page.abstract, {FOLD.format(c="ex.excerpt")} AS a, {FOLD.format(c="page.abstract")} AS b
      FROM page JOIN ex USING (oai)),
    c AS (
      SELECT abstract_hash, text_len, max(abstract) AS abstract, count(*) AS n_copy FROM f
      WHERE length(a) >= 60 AND length(b) >= 60 AND length(b) <= 1.2 * length(a)
        AND levenshtein(left(a, least(length(a), length(b))), left(b, least(length(a), length(b)))) <= 0.1 * least(length(a), length(b))
      GROUP BY 1, 2)
    SELECT c.abstract_hash, c.text_len, max(c.abstract) AS abstract, count(*) AS n_rows, collect_set(p.provenance) AS provenances
    FROM c JOIN openalex.works.locations_parsed p ON xxhash64(p.abstract) = c.abstract_hash AND length(p.abstract) = c.text_len
    LEFT ANTI JOIN {HELD} h ON h.abstract_hash = c.abstract_hash AND h.text_len = c.text_len
    LEFT ANTI JOIN {KEYS} k ON k.abstract_hash = c.abstract_hash AND k.text_len = c.text_len
    GROUP BY 1, 2, c.n_copy HAVING count(*) = c.n_copy""")
    n = spark.table("page_cand").count()
    print(f"{n:,} page copies to key; write={write}")
    if n > MAX_NEW_KEYS:
        raise RuntimeError(f"{n:,} page copies is over max_new_keys {MAX_NEW_KEYS:,}: read a sample, then raise the job parameter for one run")
    if write and n:
        # KEYS goes last: page_cand reads it, so a run that fails between the two inserts is safe to repeat
        spark.sql(f"""INSERT INTO {JUDGED} SELECT c.abstract_hash, c.text_len, '{REASON}', c.n_rows, c.provenances, left(c.abstract, 500), '{PAGE_COMMIT}', current_timestamp()
                      FROM page_cand c LEFT ANTI JOIN {JUDGED} k ON k.abstract_hash = c.abstract_hash AND k.text_len = c.text_len""")
        spark.sql(f"""INSERT INTO {KEYS} SELECT c.abstract_hash, c.text_len, FALSE, '{REASON}', c.n_rows, c.provenances, left(c.abstract, 500), '{PAGE_COMMIT}', current_timestamp()
                      FROM page_cand c""")
    return n


# COMMAND ----------

# Works that show an excerpt of the three feeds, not read yet. The excerpt test is on the raw description (the parsed text is a cleaned copy).
new = spark.sql(f"""
WITH rec AS (
  SELECT DISTINCT xxhash64(p.abstract) AS abstract_hash, length(p.abstract) AS text_len
  FROM openalex.works.locations_parsed p
  JOIN (SELECT `ns0:header`.`ns0:identifier` AS oai, max_by(`ns0:metadata`.`ns1:dc`.`dc:description`, ingested_at) AS d
        FROM openalex.repo.repo_items WHERE repository_id IN ({ep}) GROUP BY 1) r ON r.oai = p.native_id
  WHERE p.provenance IN ('repo', 'repo_backfill') AND p.endpoint_id IN ({ep}) AND p.abstract IS NOT NULL
    AND size(r.d) = 1 AND length(rtrim(r.d[0])) = 499 AND rtrim(r.d[0]) LIKE '%...'
)
SELECT cast(rec.abstract_hash AS STRING) || ':' || rec.text_len AS key, rec.abstract_hash, rec.text_len,
       min_by(struct(w.id AS work_id, w.title, w.type, w.language, w.abstract), w.id) AS w
FROM openalex.works.openalex_works w
JOIN rec ON rec.abstract_hash = xxhash64(w.abstract) AND rec.text_len = length(w.abstract)
LEFT ANTI JOIN {READS} x ON x.abstract_hash = rec.abstract_hash AND x.text_len = rec.text_len
WHERE w.has_abstract
GROUP BY 1, 2, 3""").select("key", "abstract_hash", "text_len", "w.work_id", "w.title", "w.type", "w.language", "w.abstract")
rows = [r.asDict() for r in new.limit(200_000).collect()]
print(f"{len(rows):,} unread texts; dry_run={DRY_RUN}, max_usd={MAX_USD}, max_new_keys={MAX_NEW_KEYS:,}")
if DRY_RUN or not rows:
    n_pages = page_copies(write=not DRY_RUN)
    dbutils.notebook.exit(f"{len(rows)} unread, nothing read; {n_pages} page copies {'found' if DRY_RUN else 'keyed'}")

# COMMAND ----------

ident = langid._load_identifier(norm_probs=True)  # ~10K texts/s in one process; the detected language decides, so texts it can't cover never go to Jev
client = sd.JevClient(dbutils.secrets.get(scope="typesafe", key="api_key"), concurrency=32, rps=100,
                      broker_token=dbutils.secrets.get(scope="typesafe", key="broker_token"), cls="nightly", job="openedition_excerpts")
QS = oe.questions()
out = []
for r in rows:
    r["det"], r["prob"] = ident.classify(r["abstract"])


def read(r):
    cls = oe.work_class(r["type"])
    if oe.language_group(r["det"], r["prob"]) is None or r["language"] not in oe.COVERED or (cls == "other" and (r["det"] != "fr" or r["language"] != "fr")):
        return r, None  # kept without a Jev call: not one of the languages the bar covers
    if client.usd >= MAX_USD:
        return None
    return r, oe.answers(client.decide(oe.state(r["title"], r["type"], r["abstract"]), QS))


with ThreadPoolExecutor(32) as ex:
    for res in ex.map(read, rows):
        if res is None:
            continue
        r, a = res
        if a is not None and not a["ok"]:
            continue  # unread: tried again at the next run
        p, rm = oe.decide(r["type"], r["language"], r["det"], float(r["prob"]), a) if a is not None else (None, False)
        out.append((r["abstract_hash"], r["text_len"], r["work_id"], oe.work_class(r["type"]), r["language"], p, rm, oe.READER_VERSION))
n_rm = sum(x[6] for x in out)
print(f"read {len(out):,} of {len(rows):,}, remove {n_rm:,}, ${client.usd:.2f}; not read (failed or over max_usd) {len(rows) - len(out):,}")
assert out or client.n_ok == 0, "every read failed: check the Jev key, credit and broker"
if n_rm > MAX_NEW_KEYS:
    raise RuntimeError(f"{n_rm:,} new keys is over max_new_keys {MAX_NEW_KEYS:,}: read a sample, then raise the job parameter for one run")

# COMMAND ----------

from pyspark.sql.types import BooleanType, DoubleType, IntegerType, LongType, StringType, StructField, StructType  # noqa: E402

schema = StructType([StructField("abstract_hash", LongType()), StructField("text_len", IntegerType()), StructField("work_id", LongType()),
                     StructField("cls", StringType()), StructField("language", StringType()), StructField("p_describes", DoubleType()),
                     StructField("remove", BooleanType()), StructField("reader_version", StringType())])
spark.createDataFrame(out, schema).createOrReplaceTempView("reads_now")
# Keys join on (hash, length), so one row per key; a text held back in HELD (its works would fall back to an unread text) stays unkeyed.
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW cand AS
SELECT r.abstract_hash, r.text_len, count(*) AS n_rows, collect_set(p.provenance) AS provenances, first(p.abstract) AS abstract
FROM reads_now r JOIN openalex.works.locations_parsed p ON xxhash64(p.abstract) = r.abstract_hash AND length(p.abstract) = r.text_len
WHERE r.remove AND NOT EXISTS (SELECT 1 FROM {HELD} h WHERE h.abstract_hash = r.abstract_hash AND h.text_len = r.text_len)
GROUP BY 1, 2""")
# Each insert skips keys its own table already has, and READS goes last, so a run that fails halfway is safe to repeat.
for table, cols in ((JUDGED, "abstract_hash, text_len, '{r}', n_rows, provenances, left(abstract, 500), '{c}', current_timestamp()"),
                    (KEYS, "abstract_hash, text_len, FALSE, '{r}', n_rows, provenances, left(abstract, 500), '{c}', current_timestamp()")):
    spark.sql(f"INSERT INTO {table} SELECT " + cols.format(r=REASON, c=COMMIT)
              + f" FROM cand c LEFT ANTI JOIN {table} k ON k.abstract_hash = c.abstract_hash AND k.text_len = c.text_len")
spark.sql(f"""
INSERT INTO {READS}
SELECT r.abstract_hash, r.text_len, r.work_id, r.cls, r.language, r.p_describes, r.remove, r.reader_version, current_timestamp()
FROM reads_now r LEFT ANTI JOIN {READS} x ON x.abstract_hash = r.abstract_hash AND x.text_len = r.text_len""")
print(spark.sql(f"SELECT count(*) AS keys_written FROM {KEYS} WHERE filter_commit = '{COMMIT}'").first())
client.lease and client.lease.close()
page_copies(write=True)  # after the excerpts of this run are keyed
