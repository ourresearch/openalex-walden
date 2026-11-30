# Databricks notebook source
# MAGIC %md
# MAGIC # Export Content Manifest to R2
# MAGIC
# MAGIC Exports a Parquet manifest with one row per work location that has a PDF or XML in the `openalex-pdfs` R2
# MAGIC bucket (work ids repeat): the file UUIDs, the location's native_id/native_id_namespace, `version`, and
# MAGIC `is_primary` (one per work, the pair the content API serves; rule in `utils/content_files.py`).
# MAGIC Partners doing bulk sync use this to locate files.
# MAGIC
# MAGIC **Runs**: Daily at 03:30 UTC (job "Export Content Manifest to R2")
# MAGIC **Source**: `openalex.works.locations_mapped`
# MAGIC **Target**: `s3://openalex-pdfs/_manifest/content_index/` (R2 via S3 API)
# MAGIC
# MAGIC The folder holds one file, `manifest.parquet`, replaced in full by each run (one upload, so never empty or partial).
# MAGIC
# MAGIC Output is one Parquet file:
# MAGIC ```python
# MAGIC import duckdb
# MAGIC duckdb.sql("SELECT * FROM 'content_index/manifest.parquet' WHERE openalex_id = 'W2741809807'")
# MAGIC ```
# MAGIC
# MAGIC The export is a full replacement each run (not incremental).

# COMMAND ----------

# MAGIC %pip install boto3
# MAGIC %restart_python

# COMMAND ----------

import boto3
import os
import sys

import pyarrow.parquet as pq

# R2 configuration (S3-compatible API)
CF_ACCOUNT_ID = "a452eddbbe06eb7d02f4879cee70d29c"
R2_ENDPOINT = f"https://{CF_ACCOUNT_ID}.r2.cloudflarestorage.com"
R2_BUCKET = "openalex-pdfs"
R2_PREFIX = "_manifest/content_index"

R2_ACCESS_KEY = dbutils.secrets.get(scope="cloudflare", key="r2-access-key-id")
R2_SECRET_KEY = dbutils.secrets.get(scope="cloudflare", key="r2-secret-access-key")

s3 = boto3.client(
    "s3",
    endpoint_url=R2_ENDPOINT,
    aws_access_key_id=R2_ACCESS_KEY,
    aws_secret_access_key=R2_SECRET_KEY,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query Content Index

# COMMAND ----------

REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if not os.path.exists(os.path.join(REPO_ROOT, "utils", "content_files.py")):
    for cand in ("/Workspace/Repos", "/Workspace/Shared"):
        for dirpath, dirnames, filenames in os.walk(cand):
            if "content_files.py" in filenames and dirpath.endswith("utils"):
                REPO_ROOT = os.path.dirname(dirpath)
                break
sys.path.insert(0, REPO_ROOT)
from utils.content_files import content_files_sql  # noqa: E402

# version and is_primary go last, after the six columns of the old one-row-per-work layout.
manifest_df = spark.sql(f"""
    SELECT
      CONCAT('W', work_id) AS openalex_id,
      pdf_uuid,
      grobid_xml_id,
      native_id,
      native_id_namespace,
      updated_date,
      version,
      is_primary
    FROM ({content_files_sql()})
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write Parquet Files and Upload to R2

# COMMAND ----------

# Spark writes ~10 parts (repartition(10); coalesce(1) is too slow), then the driver copies their row groups into one
# file (oxjob #1958): clients copy one name, and one upload swaps it whole, so readers never see a mix of two days.
def export_manifest(manifest_df, r2_prefix):
    name = r2_prefix.split("/")[-1]
    dbfs_path = f"/tmp/{name}"
    dbutils.fs.rm(dbfs_path, recurse=True)
    manifest_df.repartition(10).write.parquet(f"dbfs:{dbfs_path}")
    parts = sorted(f.path.replace("dbfs:", "/dbfs") for f in dbutils.fs.ls(dbfs_path) if f.path.endswith(".parquet"))

    local_file = f"/local_disk0/tmp/{name}_manifest.parquet"
    os.makedirs(os.path.dirname(local_file), exist_ok=True)
    rows = 0
    with pq.ParquetWriter(local_file, pq.read_schema(parts[0]), compression="snappy") as writer:
        for part in parts:
            pf = pq.ParquetFile(part)
            for i in range(pf.num_row_groups):
                group = pf.read_row_group(i)
                writer.write_table(group)
                rows += group.num_rows
    size_mb = os.path.getsize(local_file) / (1024 * 1024)
    print(f"Merged {len(parts)} parts into one file: {rows:,} rows, {size_mb:.1f} MB")

    key = f"{r2_prefix}/manifest.parquet"
    s3.upload_file(local_file, R2_BUCKET, key)
    paginator = s3.get_paginator("list_objects_v2")
    old_keys = [obj["Key"]
                for page in paginator.paginate(Bucket=R2_BUCKET, Prefix=f"{r2_prefix}/")
                for obj in page.get("Contents", []) if obj["Key"] != key]
    if old_keys:
        s3.delete_objects(Bucket=R2_BUCKET, Delete={"Objects": [{"Key": k} for k in old_keys]})
    print(f"Deleted {len(old_keys)} old files")

    os.remove(local_file)
    dbutils.fs.rm(dbfs_path, recurse=True)
    print(f"\nDone. r2://{R2_BUCKET}/{key} ({rows:,} rows, {size_mb:.1f} MB)")


# COMMAND ----------

export_manifest(manifest_df, R2_PREFIX)
