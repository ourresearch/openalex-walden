# Databricks notebook source
# MAGIC %md
# MAGIC # PMC JATS sync (oxjob #2876)
# MAGIC
# MAGIC Serves the journal's own JATS XML for PMC's open-access articles at `content.openalex.org/works/<id>.jats-xml`.
# MAGIC PMC publishes it for every article in its open-access subset in its public S3 bucket (`s3://pmc-oa-opendata`,
# MAGIC AWS Open Data; read daily into `openalex.pubmed_central.pmc_oa_articles` by #1793). Agents and text miners want
# MAGIC it over our Grobid TEI: it keeps the publisher's tables, sections and references exactly.
# MAGIC
# MAGIC **1. Copy.** The latest version of each open-access-subset article (not author manuscripts) that is not yet stored
# MAGIC is fetched over HTTPS, checked (md5 from PMC's metadata, or the object's ETag when PMC regenerated the file since
# MAGIC our metadata copy read it), gzipped and stored in R2 `openalex-jats-xml` as `PMC<digits>.<version>.xml.gz`. One row
# MAGIC per attempt goes to `openalex.pdf.jats_files` (status `stored`, or the miss reason; misses retry after
# MAGIC `retry_days`). The 8.37M-article backfill of 3-4 Dec 2026 ran on Modal (oxjob #2876 `work/fetch_jats.py`).
# MAGIC
# MAGIC **2. Index.** Every work whose PMCID has a stored file, and whose licence group is served (`served_licence_groups`,
# MAGIC default `comm` = CC0, CC BY, BY-SA, BY-ND), maps to its newest stored version. Rows that differ from what D1 holds
# MAGIC (`openalex.pdf.jats_index_synced`) are written to the D1 database `openalex-jats-index` (its own database: the
# MAGIC content index D1 is near its size cap and serves every PDF lookup); works that left the set are deleted there.
# MAGIC The synced table is replaced only after every D1 write succeeded, so a failed run is redone next time.
# MAGIC
# MAGIC Revert: pause the job; `DELETE FROM jats_index` in D1 `openalex-jats-index` stops serving at once.

# COMMAND ----------

import datetime
import gzip
import hashlib
import random
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

import boto3
import requests
from botocore.config import Config
from pyspark.sql import functions as F
from pyspark.sql import types as T
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

dbutils.widgets.text("max_records", "200000", "Max articles to copy per run")
dbutils.widgets.text("retry_days", "7", "Retry an article whose last copy attempt failed after this many days")
dbutils.widgets.text("served_licence_groups", "comm", "Licence groups indexed and served (comm, noncomm, other)")
dbutils.widgets.text("write_workers", "4", "Parallel D1 writers")
dbutils.widgets.text("steps", "copy,index", "Steps to run")
dbutils.widgets.text("dry_run", "false", "true = select and report only")

MAX_RECORDS = int(dbutils.widgets.get("max_records"))
RETRY_DAYS = int(dbutils.widgets.get("retry_days"))
SERVED = [g.strip() for g in dbutils.widgets.get("served_licence_groups").split(",") if g.strip()]
WRITE_WORKERS = max(1, int(dbutils.widgets.get("write_workers")))
STEPS = {s.strip() for s in dbutils.widgets.get("steps").split(",")}
DRY_RUN = dbutils.widgets.get("dry_run").strip().lower() == "true"

BUCKET = "https://pmc-oa-opendata.s3.amazonaws.com/"
USER_AGENT = "OpenAlex PMC JATS sync (https://openalex.org; team@ourresearch.org)"
R2_BUCKET = "openalex-jats-xml"
FILES = "openalex.pdf.jats_files"
SYNCED = "openalex.pdf.jats_index_synced"

CF_ACCOUNT_ID = "a452eddbbe06eb7d02f4879cee70d29c"
D1_DATABASE_ID = "39428aec-3f08-41f5-b363-8d3139899410"  # openalex-jats-index
D1_BATCH = 500
D1_RETRY_STATUSES = {429, 500, 502, 503, 504}

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {FILES} (
  pmc_digits STRING, version INT, r2_key STRING, bucket_key STRING, license_code STRING, licence_group STRING,
  is_retracted BOOLEAN, status STRING, error STRING, md5 STRING, md5_check STRING, size_xml BIGINT, size_gz BIGINT,
  source STRING, attempted_at TIMESTAMP)
COMMENT 'oxjob #2876: PMC open-access JATS copied to R2 openalex-jats-xml (r2_key), one row per copy attempt'
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SYNCED} (work_id BIGINT, jats_key STRING, license STRING)
COMMENT 'oxjob #2876: the work -> JATS rows D1 openalex-jats-index holds (diff base for the next run)'
""")

# COMMAND ----------

# MAGIC %md ## 1. Copy new and updated articles

# COMMAND ----------

def licence_group(col):
    return (F.when(col.isin("CC BY", "CC0", "CC BY-SA", "CC BY-ND"), "comm")
            .when(col.startswith("CC BY-NC"), "noncomm").otherwise("other"))


# latest version of each PMC article in the bucket; xml_url looks like s3://pmc-oa-opendata/PMC1.1/PMC1.1.xml?md5=...
latest = (
    spark.table("openalex.pubmed_central.pmc_oa_articles")
    .filter(F.col("error").isNull() & F.col("pmcid").isNotNull())
    .groupBy(F.regexp_extract("pmcid", r"(\d+)", 1).alias("pmc_digits"))
    .agg(F.max_by(F.struct("version", "is_pmc_openaccess", "is_manuscript", "license_code", "xml_url", "is_retracted"),
                  "version").alias("s"))
    .filter(F.col("s.is_pmc_openaccess") & ~F.col("s.is_manuscript") & F.col("s.xml_url").isNotNull())
    .select("pmc_digits", F.col("s.version").alias("version"), F.col("s.license_code").alias("license_code"),
            licence_group(F.col("s.license_code")).alias("licence_group"), F.col("s.is_retracted").alias("is_retracted"),
            F.regexp_extract("s.xml_url", r"^s3://pmc-oa-opendata/([^?]+)", 1).alias("bucket_key"),
            F.regexp_extract("s.xml_url", r"md5=([0-9a-f]{32})", 1).alias("md5"))
    .filter(F.col("bucket_key") != "")
    .withColumn("r2_key", F.concat(F.lit("PMC"), "pmc_digits", F.lit("."), F.col("version").cast("string"), F.lit(".xml.gz")))
)

if "copy" in STEPS:
    files = spark.table(FILES)
    stored = files.filter(F.col("status") == "stored").select("r2_key").distinct()
    recent_misses = (files.filter((F.col("status") != "stored")
                                  & (F.col("attempted_at") >= F.expr(f"current_timestamp() - INTERVAL {RETRY_DAYS} DAYS")))
                     .select("r2_key").distinct())
    candidates = (latest.join(stored, "r2_key", "left_anti").join(recent_misses, "r2_key", "left_anti")
                  .orderBy(F.when(F.col("licence_group") == "comm", 0).otherwise(1), F.col("pmc_digits").cast("long").desc())
                  .limit(MAX_RECORDS))
    todo = [r.asDict() for r in candidates.collect()]
    print(f"{len(todo):,} articles to copy (cap {MAX_RECORDS:,}); first {[t['pmc_digits'] for t in todo[:5]]}")
else:
    todo = []

# COMMAND ----------

if todo and not DRY_RUN:
    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    session.mount("https://", HTTPAdapter(pool_maxsize=32, max_retries=Retry(
        total=5, backoff_factor=1.5, status_forcelist=[429, 500, 502, 503, 504], allowed_methods=["GET"])))
    s3 = boto3.client(
        "s3",
        endpoint_url=dbutils.secrets.get("cloudflare", "r2-endpoint"),
        aws_access_key_id=dbutils.secrets.get("cloudflare", "r2-access-key-id"),
        aws_secret_access_key=dbutils.secrets.get("cloudflare", "r2-secret-access-key"),
        region_name="auto",
        config=Config(max_pool_connections=32, retries={"max_attempts": 6}),
    )

    def copy(t):
        row = {k: t[k] for k in ("pmc_digits", "version", "r2_key", "bucket_key", "license_code", "licence_group",
                                 "is_retracted")}
        row.update(status="error", error=None, md5=None, md5_check=None, size_xml=None, size_gz=None,
                   source="pmc_jats_sync", attempted_at=datetime.datetime.utcnow())
        try:
            r = session.get(BUCKET + t["bucket_key"], timeout=300)
            if r.status_code != 200:
                return {**row, "status": "not_in_bucket", "error": f"bucket {r.status_code}"}
            body = r.content
            got = hashlib.md5(body).hexdigest()
            # PMC regenerates some files in place (same version, new bytes); the single-part ETag is the md5 of the
            # bytes served now, so a body matching it arrived intact.
            etag = r.headers.get("ETag", "").strip('"')
            check = "metadata" if got == t["md5"] else ("etag" if "-" not in etag and got == etag else None)
            row.update(md5=got, md5_check=check, size_xml=len(body))
            if check is None:
                return {**row, "status": "bad_md5"}
            head = body[:4096].lstrip(b"\xef\xbb\xbf \t\r\n")
            if not (head.startswith((b"<?xml", b"<!DOCTYPE", b"<article"))) or b"<article" not in body[:20000]:
                return {**row, "status": "not_jats", "error": body[:40].hex()}
            gz = gzip.compress(body, compresslevel=6, mtime=0)
            s3.put_object(Bucket=R2_BUCKET, Key=t["r2_key"], Body=gz, ContentType="application/xml; charset=utf-8",
                          ContentEncoding="gzip", Metadata={
                              "pmcid": f"PMC{t['pmc_digits']}", "version": str(t["version"]),
                              "license": quote(t["license_code"] or ""), "md5_xml": got,
                              "resolved_url": quote(BUCKET + t["bucket_key"]),
                              "created_date": datetime.datetime.utcnow().isoformat(), "source": "pmc_jats_sync"})
            return {**row, "status": "stored", "size_gz": len(gz)}
        except Exception as e:
            return {**row, "status": "error", "error": f"{type(e).__name__}: {e}"[:500]}

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=32) as ex:
        rows = list(ex.map(copy, todo))
    schema = spark.table(FILES).schema
    spark.createDataFrame([tuple(r[f.name] for f in schema) for r in rows], schema) \
        .write.mode("append").format("delta").saveAsTable(FILES)
    by_status = {}
    for r in rows:
        by_status[r["status"]] = by_status.get(r["status"], 0) + 1
    print(f"copy: {by_status} ({time.time() - t0:.0f}s)")

# COMMAND ----------

# MAGIC %md ## 2. Index: work -> newest stored JATS, served licence groups only

# COMMAND ----------

def d1_execute(sql_text, params=None):
    url = f"https://api.cloudflare.com/client/v4/accounts/{CF_ACCOUNT_ID}/d1/database/{D1_DATABASE_ID}/query"
    payload = {"sql": sql_text}
    if params:
        payload["params"] = params
    for attempt in range(9):
        resp = requests.post(url, headers={"Authorization": f"Bearer {D1_TOKEN}"}, json=payload, timeout=120)
        if resp.status_code not in D1_RETRY_STATUSES or attempt == 8:
            resp.raise_for_status()
            body = resp.json()
            if not body.get("success"):
                raise RuntimeError(f"D1 error: {body.get('errors')}")
            return body
        retry_after = resp.headers.get("Retry-After")
        time.sleep((float(retry_after) if retry_after and retry_after.isdigit() else min(60.0, 2.0 ** attempt))
                   + random.uniform(0, 1))


def sql_str(s):
    return "NULL" if s is None else "'" + s.replace("'", "''") + "'"


def upsert(batch):
    d1_execute("INSERT OR REPLACE INTO jats_index (work_id, jats_key, license) VALUES "
               + ",".join(f"({w}, {sql_str(k)}, {sql_str(l)})" for w, k, l in batch))
    return len(batch)


def delete(batch):
    d1_execute(f"DELETE FROM jats_index WHERE work_id IN ({','.join(str(w) for w in batch)})")
    return len(batch)


def batches(rows_iter, size):
    batch = []
    for r in rows_iter:
        batch.append(r)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


def run_bounded(ex, fn, batch_iter, label, total):
    """Map fn over batches with at most WRITE_WORKERS * 4 in flight (Executor.map would queue all of them at once)."""
    done, t0, inflight = 0, time.time(), []
    for batch in batch_iter:
        inflight.append(ex.submit(fn, batch))
        if len(inflight) >= WRITE_WORKERS * 4:
            done += inflight.pop(0).result()
            if done % 100000 < D1_BATCH:
                print(f"  {label}: {done:,} / {total:,} ({done / (time.time() - t0):.0f}/s)", flush=True)
    for f in inflight:
        done += f.result()
    return done


if "index" in STEPS:
    D1_TOKEN = dbutils.secrets.get(scope="cloudflare", key="d1_api_token")
    newest = (spark.table(FILES).filter(F.col("status") == "stored")
              .groupBy("pmc_digits")
              .agg(F.max_by(F.struct("r2_key", "license_code", "licence_group"), "version").alias("f"))
              .select("pmc_digits", F.col("f.r2_key").alias("jats_key"), F.col("f.license_code").alias("license_code"),
                      F.col("f.licence_group").alias("licence_group")))
    works = (spark.table("openalex.works.openalex_works")
             .filter(F.col("ids")["pmcid"].isNotNull())
             .select(F.col("id").cast("bigint").alias("work_id"),
                     F.regexp_extract(F.col("ids")["pmcid"], r"(\d+)", 1).alias("pmc_digits")))
    # licence in OpenAlex's own vocabulary: 'CC BY-NC-ND' -> 'cc-by-nc-nd', 'CC0' -> 'cc0'
    index = (works.join(newest, "pmc_digits").filter(F.col("licence_group").isin(SERVED))
             .select("work_id", "jats_key",
                     F.lower(F.regexp_replace(F.trim("license_code"), r"\s+", "-")).alias("license"))
             .dropDuplicates(["work_id"]))
    index.cache()
    synced = spark.table(SYNCED)
    upserts = index.subtract(synced)
    deletes = synced.select("work_id").subtract(index.select("work_id"))
    n_up, n_del, n_index = upserts.count(), deletes.count(), index.count()
    print(f"index: {n_index:,} works served; {n_up:,} rows to write, {n_del:,} to delete "
          f"(served groups {SERVED})")

    if not DRY_RUN and (n_up or n_del):
        t0 = time.time()
        with ThreadPoolExecutor(max_workers=WRITE_WORKERS) as ex:
            up_rows = ((r.work_id, r.jats_key, r.license) for r in upserts.toLocalIterator())
            written = run_bounded(ex, upsert, batches(up_rows, D1_BATCH), "written", n_up)
            del_rows = (r.work_id for r in deletes.toLocalIterator())
            n_deleted = run_bounded(ex, delete, batches(del_rows, D1_BATCH), "deleted", n_del)
        index.write.mode("overwrite").format("delta").saveAsTable(SYNCED)
        d1_execute("INSERT OR REPLACE INTO jats_stats (stat_key, stat_value, updated_at) "
                   "VALUES ('count_served', ?, datetime('now'))", [str(n_index)])
        print(f"D1: {written:,} written, {n_deleted:,} deleted ({time.time() - t0:.0f}s); synced table replaced")

    dbutils.notebook.exit(f"dry_run={DRY_RUN}, copied={len(todo)}, served={n_index}, upserts={n_up}, deletes={n_del}")
