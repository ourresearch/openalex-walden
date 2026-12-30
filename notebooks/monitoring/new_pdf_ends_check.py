# Databricks notebook source
# MAGIC %md
# MAGIC ### Weekly check: are the PDFs we stored this week whole? (oxjob #981)
# MAGIC
# MAGIC Every writer of `openalex-pdfs` (the harvester, `utils/pdf_store.py`) cuts web junk after a PDF's end and refuses a
# MAGIC PDF cut short (`utils/pdf_end.py`). This reads a random sample of the week's new files and applies the same rule, so a
# MAGIC writer that skips it is caught in a week, not when a client finds the files. Read-only.
# MAGIC
# MAGIC Fails (-> Sentry databricks-jobs) when more than `MAX_BAD` of the sample are cut short, carry junk or were decoded as
# MAGIC text; the failure names the files and their hosts. Expected: 0. Remedy: find the writer from the hosts and the
# MAGIC files' R2 metadata, make it call `store_pdf`, then re-fetch its files.

# COMMAND ----------

import os
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit

import boto3
from botocore.config import Config

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "..")))
from utils.pdf_end import pdf_end  # noqa: E402

SAMPLE = 20_000
MAX_BAD = 3  # 12 of 16,932 the week before the writers had this rule
SINCE = datetime.now(timezone.utc) - timedelta(days=7)

r2 = boto3.client("s3", region_name="auto", endpoint_url=dbutils.secrets.get("cloudflare", "r2-endpoint"),
                  aws_access_key_id=dbutils.secrets.get("cloudflare", "r2-access-key-id"),
                  aws_secret_access_key=dbutils.secrets.get("cloudflare", "r2-secret-access-key"),
                  config=Config(max_pool_connections=64, connect_timeout=10, read_timeout=60,
                                retries={"max_attempts": 8, "mode": "standard"}))
files = spark.sql(f"""
    SELECT taxicab_id AS id, min(url) AS url FROM openalex.taxicab.taxicab_results
    WHERE processed_date >= current_timestamp() - INTERVAL 7 DAYS AND content_type LIKE '%pdf%' AND taxicab_id IS NOT NULL
    GROUP BY taxicab_id ORDER BY rand() LIMIT {SAMPLE}""").collect()

# COMMAND ----------


def look(f):
    try:
        found = r2.get_object(Bucket="openalex-pdfs", Key=f"{f.id}.pdf")
    except r2.exceptions.NoSuchKey:
        return "gone"  # moved out since (closed, or a byte copy)
    if found["LastModified"] < SINCE:
        return "older"  # a fetch that matched a file we already held
    content = found["Body"].read()
    kind = pdf_end(content)[0]
    if kind in ("whole", "loose") and b"\xef\xbf\xbd" in content:
        try:
            content.decode("utf-8")
            return "text"  # binary decoded as text, its bytes replaced with U+FFFD
        except UnicodeDecodeError:
            pass
    return kind


with ThreadPoolExecutor(48) as ex:
    kinds = list(ex.map(look, files))
counts = Counter(kinds)
print(f"{len(files):,} files sampled: {dict(counts)}")
bad = [(k, f.id, f.url) for k, f in zip(kinds, files) if k in ("cut", "junk", "text")]
checked = sum(n for k, n in counts.items() if k not in ("gone", "older"))
assert checked >= SAMPLE // 10, f"only {checked:,} new files could be read: the check says nothing this week"
if len(bad) > MAX_BAD:
    hosts = Counter(urlsplit(url).netloc for _, _, url in bad).most_common(10)
    raise Exception(f"{len(bad)} of {checked:,} PDFs stored this week are damaged (line {MAX_BAD}). A writer is skipping "
                    f"utils/pdf_end. Hosts: {hosts}. Files: {bad[:10]}")
dbutils.notebook.exit(f"{len(bad)} damaged of {checked:,} new PDFs {dict(counts)}")
