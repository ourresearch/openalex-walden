# Databricks notebook source
# MAGIC %md
# MAGIC ### Author emails from PMC JATS, for seat emails (oxjob #3157 source 5)
# MAGIC
# MAGIC For every PMC open-access article whose newest readable version (`openalex.pubmed_central.pmc_oa_articles`, filled
# MAGIC by PMC Open Data, oxjob #1793) is not yet in the store, stream its JATS `<front>` from NLM's public bucket
# MAGIC (`s3://pmc-oa-opendata`, S3 us-east-1: free, no NAT) and keep, per author of `article-meta`, in the order
# MAGIC `utils/pmc_jats.parse_front` lists them:
# MAGIC - `direct`: the `<email>` elements inside the author's own `<contrib>`;
# MAGIC - `corresp`: when the contrib has none, an `<xref ref-type="corresp" rid=X>` to a `<corresp id=X>` that holds
# MAGIC   exactly one `<email>`.
# MAGIC
# MAGIC Store `openalex_restricted.author_emails.oxjob3157_jats_emails` (append; one row per article version read, errors
# MAGIC included). A run skips every (key, etag) already read by this reader version without error, or failed 3 times.
# MAGIC Addresses on the delete list (`seat_emails_suppress`, sha256) are dropped before the write. Tied to seats by `SeatEmails.sql` (`seat_emails_s5`). **Internal only**: never add
# MAGIC this table, or any email field, to anything End 2 End syncs (ES, PostgreSQL, S3, snapshot).
# MAGIC
# MAGIC Modes: `sample_mod` > 0 reads a 1/sample_mod slice into `out_table` (overwrite); 0 reads everything not yet in
# MAGIC `out_table` (the nightly increment, and the first full read), chunk by chunk, stopping after `max_minutes`.
# MAGIC Revert: `DROP TABLE openalex_restricted.author_emails.oxjob3157_jats_emails` (or `DELETE ... WHERE read_at >= <run start>`).

# COMMAND ----------

import math
import os
import sys
import time

T0 = time.time()
REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if not os.path.exists(os.path.join(REPO_ROOT, "utils", "pmc_jats.py")):
    for cand in ("/Workspace/Repos", "/Workspace/Shared"):
        for dirpath, dirnames, filenames in os.walk(cand):
            if "pmc_jats.py" in filenames and dirpath.endswith("utils"):
                REPO_ROOT = os.path.dirname(dirpath)
                break
sys.path.insert(0, REPO_ROOT)
from utils import pmc_jats  # noqa: E402,F401  (fails fast on the driver if the module is missing)

import pandas as pd  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

dbutils.widgets.text("sample_mod", "0", "> 0: read a 1/sample_mod slice into out_table (overwrite); 0: everything new")
dbutils.widgets.text("out_table", "openalex_restricted.author_emails.oxjob3157_jats_emails")
dbutils.widgets.text("max_minutes", "60", "stop starting new chunks after this long")
dbutils.widgets.text("chunk_size", "25000", "articles per chunk (one append each; a few minutes)")
dbutils.widgets.text("threads", "16", "HTTP threads per Spark task")
dbutils.widgets.text("rows_per_task", "2000", "articles per Spark task")

SAMPLE_MOD = int(dbutils.widgets.get("sample_mod"))
OUT = dbutils.widgets.get("out_table").strip()
MAX_MINUTES = float(dbutils.widgets.get("max_minutes"))
CHUNK = int(dbutils.widgets.get("chunk_size"))
THREADS = int(dbutils.widgets.get("threads"))
ROWS_PER_TASK = int(dbutils.widgets.get("rows_per_task"))
VERSION = "jats-v1"
SCHEMA = ("key string, etag string, pmcid string, version int, doi string, pmid string, n_authors int, "
          "authors array<struct<idx:int, given:string, family:string, emails:array<string>, how:string>>, "
          "n_corresp_emails int, error string, reader_version string, read_at timestamp")
COLS = ["key", "etag", "pmcid", "version", "doi", "pmid", "n_authors", "authors", "n_corresp_emails", "error",
        "reader_version", "read_at"]  # SCHEMA's top-level fields, in order
SUPPRESS = "openalex_restricted.author_emails.seat_emails_suppress"


def load_delete_list():
    """The delete list, read again before every chunk (a listing added mid-run applies to the next chunk); a missing
    table fails the run, which never runs without the list."""
    return {r.h for r in spark.sql(f"SELECT lower(email_sha256) AS h FROM {SUPPRESS}").collect()}


ZS = load_delete_list()
print(f"delete list: {len(ZS):,} addresses")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {OUT} ({SCHEMA})
COMMENT 'oxjob #3157 source 5: author emails in PMC JATS fronts (contrib <email>, or a one-address <corresp> the author points to); internal only, never served'""")

# COMMAND ----------

newest = spark.sql("""
  SELECT key, etag, pmcid, version, doi, pmid, xml_url
  FROM openalex.pubmed_central.pmc_oa_articles
  WHERE error IS NULL AND xml_url IS NOT NULL
  QUALIFY row_number() OVER (PARTITION BY pmcid ORDER BY version DESC, fetched_at DESC) = 1""")
if SAMPLE_MOD > 0:
    todo = newest.where(F.expr(f"pmod(xxhash64(pmcid, 3157), {SAMPLE_MOD}) = 0"))
else:
    # read already by this reader version: once without error, or 3 failed tries; null etags compare equal
    done = spark.sql(f"""SELECT key, coalesce(etag, '') AS etag_k FROM {OUT}
      GROUP BY 1, 2 HAVING count_if(error IS NULL AND reader_version = '{VERSION}') > 0
        OR count_if(error IS NOT NULL AND reader_version = '{VERSION}') >= 3""")
    todo = (newest.withColumn("etag_k", F.coalesce("etag", F.lit("")))
            .join(done, ["key", "etag_k"], "left_anti").drop("etag_k"))
todo = todo.cache()
n_todo = todo.count()
print(f"to do: {n_todo:,} articles")
if n_todo == 0:
    dbutils.notebook.exit("nothing to do")

# COMMAND ----------

def read_partition(batches):
    """Runs on executors: the JATS front of each article, THREADS at a time. Every failure is a row."""
    import datetime as _dt
    import hashlib as _hl
    import re as _re
    import sys as _sys
    from concurrent.futures import ThreadPoolExecutor
    if REPO_ROOT not in _sys.path:
        _sys.path.insert(0, REPO_ROOT)
    from utils import pmc_jats as _pj

    email_re = _re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}")
    frag_re = _re.compile(r"(?=[._%+-]([a-z0-9][^@]*@.+))")

    def emails_in(el):
        out = []
        for e in el.iter("email"):
            out += [x.lower().rstrip("._-") for x in email_re.findall("".join(e.itertext()))]
        return list(dict.fromkeys(out))

    def listed(x):  # as the SQL matcher: the address, and the address without a fragment glued before it
        return any(_hl.sha256(c.rstrip("._-").encode()).hexdigest() in ZS for c in [x] + frag_re.findall(x))

    def unlisted(ems):  # the delete list, applied after the one-address test so a listing never makes a corresp unique
        return [x for x in ems if not listed(x)]

    def one(rec):
        row = {"key": rec["key"], "etag": rec["etag"], "pmcid": rec["pmcid"], "version": None,
               "doi": rec["doi"], "pmid": rec["pmid"], "n_authors": None, "authors": [], "n_corresp_emails": None,
               "error": None, "reader_version": VERSION,
               "read_at": _dt.datetime.now(_dt.timezone.utc).replace(tzinfo=None)}
        try:
            row["version"] = None if pd.isna(rec["version"]) else int(rec["version"])
            root = _pj._front_root(_pj.fetch_front(_pj.https_url(rec["xml_url"])))
            meta = root.find("./front/article-meta")
            if meta is None:
                meta = root.find(".//article-meta")
            if meta is None:
                row["n_authors"] = 0
                return row
            corresp = {c.get("id"): emails_in(c) for c in meta.iter("corresp")}
            row["n_corresp_emails"] = sum(len(v) for v in corresp.values())
            idx = 0
            authors = []
            for group in meta.findall("contrib-group"):
                for c in group.findall("contrib"):
                    if c.get("contrib-type", "author") != "author":
                        continue
                    # same author list as parse_front: an author needs a name (or collab) to be counted
                    name_el = c.find("name")
                    if name_el is None:
                        name_el = c.find("name-alternatives/name")
                    given = family = None
                    if name_el is not None:
                        family = _pj._text(name_el.find("surname")) or None
                        given = _pj._text(name_el.find("given-names")) or None
                        has_name = bool(given or family)
                    else:
                        has_name = bool((c.find("string-name") is not None and _pj._text(c.find("string-name")))
                                        or (c.find("collab") is not None and _pj._text(c.find("collab"))))
                    if not has_name:
                        continue
                    this = idx
                    idx += 1
                    direct = emails_in(c)
                    if direct:
                        if unlisted(direct):
                            authors.append({"idx": this, "given": given, "family": family, "emails": unlisted(direct),
                                            "how": "direct"})
                        continue
                    for x in c.findall(".//xref[@ref-type='corresp']"):
                        ems = [e for rid in (x.get("rid") or "").split() for e in corresp.get(rid, [])]
                        if len(set(ems)) == 1:
                            if unlisted(ems[:1]):
                                authors.append({"idx": this, "given": given, "family": family, "emails": ems[:1],
                                                "how": "corresp"})
                            break
            row["n_authors"] = idx
            row["authors"] = authors
        except Exception as e:  # noqa: BLE001 - kept as a row; read again next run, up to 3 tries
            row["error"] = repr(e)[:300]
        return row

    with ThreadPoolExecutor(THREADS) as pool:
        for pdf in batches:
            rows = list(pool.map(one, pdf.to_dict("records")))
            out = pd.DataFrame(rows, columns=COLS).astype(object).where(lambda d: d.notna(), None)
            out["version"] = out["version"].astype("Int32")
            out["n_authors"] = out["n_authors"].astype("Int32")
            out["n_corresp_emails"] = out["n_corresp_emails"].astype("Int32")
            yield out

# COMMAND ----------

n_chunks = max(1, math.ceil(n_todo / CHUNK))
todo = todo.withColumn("_chunk", F.pmod(F.xxhash64("key"), F.lit(n_chunks)))
min_tasks = spark.sparkContext.defaultParallelism * 2
done_n = 0
for chunk_no in range(n_chunks):
    if (time.time() - T0) / 60 > MAX_MINUTES:
        print(f"stopping before chunk {chunk_no}: {MAX_MINUTES} minutes used; the next run resumes")
        break
    ZS = load_delete_list()  # read_partition is pickled per chunk, so it carries the list as it is now
    t = time.time()
    part = todo.filter(F.col("_chunk") == chunk_no).drop("_chunk")
    n_part = part.count()
    (part.repartition(max(min_tasks, n_part // ROWS_PER_TASK))
         .mapInPandas(read_partition, schema=SCHEMA)
         .write.mode("overwrite" if (SAMPLE_MOD > 0 and chunk_no == 0) else "append").saveAsTable(OUT))
    done_n += n_part
    secs = time.time() - t
    print(f"chunk {chunk_no + 1}/{n_chunks}: {n_part:,} articles in {secs:.0f}s ({n_part / max(secs, 1):.0f}/s); "
          f"ETA {(n_todo - done_n) / max(done_n / (time.time() - T0), 1e-9) / 60:.0f} min", flush=True)

s = spark.sql(f"""SELECT count(*) n, count_if(error IS NULL) ok, count_if(size(authors) > 0) with_email,
  count_if(error IS NOT NULL) failed FROM {OUT} WHERE read_at >= timestamp_seconds({int(T0) - 5})""").first()
print(f"this run: {s.n:,} articles read, {s.ok:,} ok, {s.with_email:,} with an author email, {s.failed:,} failed")
if s.n >= 1000 and s.failed > 0.2 * s.n:  # a broken reader or source, not a few bad files (those stop after 3 tries)
    raise RuntimeError(f"{s.failed}/{s.n} articles failed; see {OUT} WHERE error IS NOT NULL")
