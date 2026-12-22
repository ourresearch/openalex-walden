# Databricks notebook source
# MAGIC %md
# MAGIC # Copy back archived PDFs that a location links again (oxjob #1959; first piece of #2024)
# MAGIC
# MAGIC Unused PDFs move from `openalex-pdfs` to `openalex-pdfs-archive`, one row each in `openalex.pdf.archived_files`.
# MAGIC A later night can link one again (a record points back at an old URL, a parse lands). This task runs before
# MAGIC every D1 sync: each archived file that a `locations_mapped` row names is copied back to `openalex-pdfs`
# MAGIC (Standard), checked against the archived ETag or size, and stamped `restored_at`, so content.openalex.org and
# MAGIC the next manifest find it. The archive copy stays. Files the manifest leaves out (`manifest_excluded_pdfs`:
# MAGIC damaged files, takedowns under legal hold) stay in the archive. More than `max_files` at once fails the task
# MAGIC before any copy (the job emails); the D1 sync still runs.

# COMMAND ----------

from concurrent.futures import ThreadPoolExecutor

import boto3
from botocore.config import Config

dbutils.widgets.text("dry_run", "false", "dry run: count only, change nothing")
dbutils.widgets.text("max_files", "500000", "fail before copying anything if more archived files than this are linked")
DRY_RUN = dbutils.widgets.get("dry_run").strip().lower() in ("true", "1", "yes")
MAX_FILES = int(dbutils.widgets.get("max_files").strip() or "500000")
CF_ACCOUNT_ID = "a452eddbbe06eb7d02f4879cee70d29c"
SRC, DST = "openalex-pdfs-archive", "openalex-pdfs"
THREADS = 64
s3 = boto3.client(
    "s3", endpoint_url=f"https://{CF_ACCOUNT_ID}.r2.cloudflarestorage.com", region_name="auto",
    aws_access_key_id=dbutils.secrets.get(scope="cloudflare", key="closed-r2-access-key-id"),
    aws_secret_access_key=dbutils.secrets.get(scope="cloudflare", key="closed-r2-secret-access-key"),
    config=Config(max_pool_connections=THREADS, read_timeout=300, retries={"max_attempts": 3, "mode": "standard"}))

# COMMAND ----------

linked = [r.asDict() for r in spark.sql("""
SELECT a.key, max(a.etag) AS etag, max(a.size) AS size
FROM openalex.pdf.archived_files a
JOIN (SELECT DISTINCT pdf_s3_id FROM openalex.works.locations_mapped WHERE pdf_s3_id IS NOT NULL) l ON l.pdf_s3_id = a.key
WHERE a.restored_at IS NULL AND a.deleted_at IS NULL
  AND NOT EXISTS (SELECT 1 FROM openalex.pdf.manifest_excluded_pdfs x WHERE x.pdf_uuid = REPLACE(a.key, '.pdf', ''))
GROUP BY a.key
""").collect()]
print(f"archived files a location links: {len(linked):,}")
if len(linked) > MAX_FILES:
    raise Exception(f"{len(linked):,} archived PDFs are linked again, over max_files {MAX_FILES:,}: nothing copied. "
                    "Check what linked them, then rerun with a higher max_files (oxjob #1959)")
if DRY_RUN or not linked:
    dbutils.notebook.exit(f"{'dry run: ' if DRY_RUN else ''}{len(linked):,} to copy back")

# COMMAND ----------


def copy_back(r):
    try:
        out = s3.copy_object(Bucket=DST, Key=r["key"], CopySource={"Bucket": SRC, "Key": r["key"]},
                             StorageClass="STANDARD")
        if out["CopyObjectResult"]["ETag"].strip('"') != r["etag"] and \
                s3.head_object(Bucket=DST, Key=r["key"])["ContentLength"] != r["size"]:
            print(f"{r['key']}: copy doesn't match the archived file")
            return None
        return r["key"]
    except Exception as e:  # one bad key never stops the rest; it is tried again on the next run
        print(f"{r['key']}: {type(e).__name__}: {e}"[:300])
        return None


with ThreadPoolExecutor(THREADS) as ex:
    done = [k for k in ex.map(copy_back, linked) if k]
if done:
    spark.createDataFrame([(k,) for k in done], "key string").createOrReplaceTempView("copied_back")
    spark.sql("""MERGE INTO openalex.pdf.archived_files t USING copied_back c
                 ON t.key = c.key AND t.restored_at IS NULL WHEN MATCHED THEN UPDATE SET t.restored_at = current_timestamp()""")
print(f"copied back: {len(done):,} of {len(linked):,}")
if len(done) < len(linked):
    raise Exception(f"{len(linked) - len(done):,} archived PDFs a location links failed to copy back (oxjob #1959)")
