# Databricks notebook source
# MAGIC %md
# MAGIC # Sync ORCID Records (oxjob #3536)
# MAGIC
# MAGIC Keeps a full copy of the ORCID registry: `openalex.orcid.records_raw` (each iD's record file, exactly as ORCID serves
# MAGIC it) and `openalex.orcid.records` (the same, parsed by `orcid_xml.py`, one row per iD).
# MAGIC
# MAGIC **Rule:** every night, fetch every iD whose date on ORCID's change list is newer than when we last fetched it
# MAGIC (ORCID's data-sync bucket; ORCID's public API when the bucket has no file), and drop iDs that left the list.
# MAGIC `mode=full` first loads every file in our S3 copy (`s3://openalex-ingest/orcid/summaries/`, kept by
# MAGIC openalex-ingest `orcid.py`) and rebuilds `records` from scratch.

# COMMAND ----------

import os
import shutil
import sys
import tarfile
import time
from datetime import datetime, timedelta

from pyspark.sql import functions as F
from pyspark.sql import types as T

sys.path.insert(0, os.getcwd())
import orcid_xml as ox
spark.sparkContext.addPyFile(os.path.join(os.getcwd(), "orcid_xml.py"))

dbutils.widgets.dropdown("mode", "nightly", ["nightly", "full"])
dbutils.widgets.text("schema", "openalex.orcid")
dbutils.widgets.dropdown("list_source", "orcid", ["orcid", "s3_copy"])
dbutils.widgets.dropdown("sync", "true", ["true", "false"])
dbutils.widgets.text("folders_per_batch", "100")
dbutils.widgets.text("limit_folders", "0")
dbutils.widgets.text("max_fetch", "1000000")
dbutils.widgets.text("max_api_fetch", "5000")

MODE = dbutils.widgets.get("mode")
SCHEMA = dbutils.widgets.get("schema")
LIST_SOURCE = dbutils.widgets.get("list_source")
SYNC = dbutils.widgets.get("sync") == "true"
FOLDERS_PER_BATCH = int(dbutils.widgets.get("folders_per_batch"))
LIMIT_FOLDERS = int(dbutils.widgets.get("limit_folders"))
MAX_FETCH = int(dbutils.widgets.get("max_fetch"))
MAX_API_FETCH = int(dbutils.widgets.get("max_api_fetch"))

RAW, RECORDS = f"{SCHEMA}.records_raw", f"{SCHEMA}.records"
CHANGE_LIST, FETCHED = f"{SCHEMA}.change_list", f"{SCHEMA}.records_fetched"
VOLUME = "/Volumes/" + SCHEMA.replace(".", "/") + "/files"
S3_COPY = "s3://openalex-ingest/orcid/summaries/"
ORCID_SUMMARIES, ORCID_LISTS = "v3.0-summaries-prod-use2", "orcid-lambda-file-prod-use2"
spark.conf.set("spark.sql.session.timeZone", "UTC")
RUN_START = datetime.utcnow()


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA} COMMENT 'Full copy of the ORCID registry, kept current nightly (oxjob #3536)'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {SCHEMA}.files COMMENT 'ORCID change list as last downloaded (oxjob #3536)'")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {RAW} (
    orcid STRING COMMENT 'ORCID iD, e.g. 0000-0002-1825-0097',
    xml STRING COMMENT 'The record file exactly as ORCID serves it (v3.0 record, or an error notice for locked, deprecated and deactivated iDs)',
    fetched_at TIMESTAMP COMMENT 'When we fetched this version (UTC); a newer date on ORCID change list means fetch again',
    fetched_from STRING COMMENT 's3_copy (our copy of ORCID data sync), orcid_bucket (ORCID data sync) or orcid_api (ORCID public API)')
  COMMENT 'One row per ORCID iD on ORCID change list: the record file as ORCID serves it (oxjob #3536)'
  TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')""")
RECORD_SCHEMA = ox.spark_schema()
OUT_SCHEMA = T.StructType(RECORD_SCHEMA.fields + [T.StructField("fetched_at", T.TimestampType()),
                                                  T.StructField("parsed_at", T.TimestampType())])

# COMMAND ----------

# ORCID's change list: every iD with the time ORCID last changed its record, newest first (~32M rows, ~3.6 GB as CSV).


def orcid_client():
    import boto3
    import botocore
    return boto3.client("s3", region_name="us-east-2",
                        aws_access_key_id=dbutils.secrets.get("orcid", "aws_access_key_id"),
                        aws_secret_access_key=dbutils.secrets.get("orcid", "aws_secret_access_key"),
                        config=botocore.config.Config(retries={"max_attempts": 8, "mode": "adaptive"}))


local_tar, local_csv = "/local_disk0/tmp/orcid_list.tar.gz", "/local_disk0/tmp/last_modified.csv"
os.makedirs("/local_disk0/tmp", exist_ok=True)
if LIST_SOURCE == "orcid":
    orcid_client().download_file(ORCID_LISTS, "last_modified.csv.tar", local_tar)
else:
    dbutils.fs.cp("s3://openalex-ingest/orcid/last_modified.csv.tar", "file:" + local_tar)
with tarfile.open(local_tar, "r:gz") as tf:
    member = next(m for m in tf.getmembers() if m.name.endswith("last_modified.csv"))
    with tf.extractfile(member) as src, open(local_csv, "wb") as dst:
        shutil.copyfileobj(src, dst, 16 << 20)
dbutils.fs.cp("file:" + local_csv, VOLUME + "/last_modified.csv")
os.remove(local_tar)
os.remove(local_csv)

change_list = (spark.read.option("header", True)
               .schema("orcid STRING, path STRING, date_created STRING, last_modified STRING")
               .csv(VOLUME + "/last_modified.csv")
               .select("orcid", F.to_timestamp("last_modified").alias("list_last_modified"))
               .where(F.col("orcid").rlike(r"^\d{4}-\d{4}-\d{4}-\d{3}[\dX]$"))
               .groupBy("orcid").agg(F.max("list_last_modified").alias("list_last_modified")))
if MODE == "full" and LIMIT_FOLDERS:
    folders = sorted(f.name.strip("/") for f in dbutils.fs.ls(S3_COPY) if f.name.endswith("/"))[:LIMIT_FOLDERS]
    change_list = change_list.where(F.substring("orcid", -3, 3).isin(folders))
change_list.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(CHANGE_LIST)
spark.sql(f"COMMENT ON TABLE {CHANGE_LIST} IS 'ORCID change list as of the last ORCID Records run: every iD and when ORCID last changed it (oxjob #3536)'")
change_list = spark.table(CHANGE_LIST)
n_list, newest = change_list.agg(F.count("*"), F.max("list_last_modified")).first()
log(f"change list: {n_list:,} iDs, newest change {newest}")
assert LIMIT_FOLDERS or n_list > 30_000_000, f"change list has only {n_list:,} iDs"
assert newest > RUN_START - timedelta(hours=48), f"change list is stale: newest change {newest}"

# COMMAND ----------


def parse_part(rows):
    now = datetime.utcnow()
    for r in rows:
        yield ox.as_tuple(ox.parse(r.orcid, r.xml), RECORD_SCHEMA) + (r.fetched_at, now)


if MODE == "full":
    folders = sorted(f.name.strip("/") for f in dbutils.fs.ls(S3_COPY) if f.name.endswith("/"))
    if LIMIT_FOLDERS:
        folders = folders[:LIMIT_FOLDERS]
    spark.sql(f"TRUNCATE TABLE {RAW}")
    # ~500 small files per task instead of ~14,000: a batch no longer waits minutes on its slowest tasks
    spark.conf.set("spark.sql.files.maxPartitionBytes", "16m")
    t0 = time.time()
    for i in range(0, len(folders), FOLDERS_PER_BATCH):
        batch = folders[i:i + FOLDERS_PER_BATCH]
        (spark.read.format("binaryFile").option("pathGlobFilter", "*.xml").load([S3_COPY + f + "/" for f in batch])
         .select(F.regexp_extract("path", r"([0-9]{4}-[0-9]{4}-[0-9]{4}-[0-9]{3}[0-9X])\.xml$", 1).alias("orcid"),
                 F.decode("content", "UTF-8").alias("xml"),
                 F.col("modificationTime").alias("fetched_at"),
                 F.lit("s3_copy").alias("fetched_from"))
         .write.mode("append").saveAsTable(RAW))
        done = i + len(batch)
        log(f"S3 copy: {done}/{len(folders)} folders, {(time.time() - t0) / 60:.0f} min")
    # records is rebuilt from records_raw before tonight's fetch, so a failed fetch leaves both tables whole for a nightly rerun.
    (spark.createDataFrame(spark.table(RAW).select("orcid", "xml", "fetched_at").rdd.mapPartitions(parse_part), OUT_SCHEMA)
     .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(RECORDS))
    spark.sql(f"COMMENT ON TABLE {RECORDS} IS 'One row per ORCID iD: its ORCID record parsed (notebooks/orcid/orcid_xml.py), "
              f"rebuilt from records_raw (oxjob #3536)'")
    spark.sql(f"ALTER TABLE {RECORDS} SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")

n_raw = spark.table(RAW).count()
log(f"{RAW}: {n_raw:,} rows")
if MODE == "nightly":
    assert n_raw > 30_000_000, f"{RAW} has {n_raw:,} rows: run mode=full first"

# COMMAND ----------

# The rule: fetch every iD on the list that we don't hold, or whose list date is newer than our fetch.
fetched = None
if SYNC:
    todo = (change_list.join(spark.table(RAW).select("orcid", "fetched_at"), "orcid", "left")
            .where(F.col("fetched_at").isNull() | (F.col("list_last_modified") > F.col("fetched_at") + F.expr("INTERVAL 1 SECOND")))
            .select("orcid"))
    n_todo = todo.count()
    log(f"to fetch: {n_todo:,}")
    assert n_todo <= MAX_FETCH, f"{n_todo:,} iDs to fetch is over max_fetch {MAX_FETCH:,}: check the change list before raising it"

    key_id = dbutils.secrets.get("orcid", "aws_access_key_id")
    key_secret = dbutils.secrets.get("orcid", "aws_secret_access_key")

    def fetch_part(rows):
        import boto3
        import botocore
        from concurrent.futures import ThreadPoolExecutor
        c = boto3.client("s3", region_name="us-east-2", aws_access_key_id=key_id, aws_secret_access_key=key_secret,
                         config=botocore.config.Config(retries={"max_attempts": 8, "mode": "adaptive"}, max_pool_connections=16))

        def one(oid):
            at = datetime.utcnow()
            try:
                body = c.get_object(Bucket=ORCID_SUMMARIES, Key=f"{oid[-3:]}/{oid}.xml")["Body"].read()
                return oid, body.decode("utf-8"), at, "orcid_bucket", None
            except botocore.exceptions.ClientError as e:
                return oid, None, at, None, e.response["Error"]["Code"]
        with ThreadPoolExecutor(16) as ex:
            yield from ex.map(one, [r.orcid for r in rows])

    (spark.createDataFrame(todo.repartition(max(8, n_todo // 2000)).rdd.mapPartitions(fetch_part),
                           "orcid STRING, xml STRING, fetched_at TIMESTAMP, fetched_from STRING, error STRING")
     .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(FETCHED))
    spark.sql(f"COMMENT ON TABLE {FETCHED} IS 'Record files the last ORCID Records run fetched, with any fetch error (oxjob #3536)'")
    fetched = spark.table(FETCHED)
    errors = {r.error: r.n for r in fetched.where("error IS NOT NULL").groupBy("error").agg(F.count("*").alias("n")).collect()}
    log(f"fetched from ORCID's bucket: {fetched.where('error IS NULL').count():,}; errors: {errors}")

    no_file = [r.orcid for r in fetched.where("error = 'NoSuchKey'").select("orcid").limit(MAX_API_FETCH).collect()]
    api_rows = []
    if no_file:
        import requests
        s = requests.Session()
        s.headers.update({"Accept": "application/vnd.orcid+xml", "User-Agent": "openalex-orcid-sync/1.0"})
        for oid in no_file:
            for attempt in range(5):
                r = s.get(f"https://pub.orcid.org/v3.0/{oid}/record", timeout=30)
                if r.status_code not in (429, 500, 502, 503, 504):
                    break
                time.sleep(5 * (attempt + 1))
            if b"<record:record" in r.content[:4000] or b"http://www.orcid.org/ns/error" in r.content[:1000]:
                api_rows.append((oid, r.content.decode("utf-8"), datetime.utcnow(), "orcid_api", None))
            time.sleep(0.25)
        log(f"fetched from ORCID's public API: {len(api_rows):,} of {len(no_file):,} with no file in ORCID's bucket")
    if api_rows:
        spark.createDataFrame(api_rows, fetched.schema).write.mode("append").saveAsTable(FETCHED)
    fetched = spark.table(FETCHED).where("xml IS NOT NULL").drop("error")
    fetched.createOrReplaceTempView("orcid_fetched")
    spark.sql(f"""MERGE INTO {RAW} t USING orcid_fetched s ON t.orcid = s.orcid
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

    # iDs that left ORCID's list leave ours, unless the list came back short.
    if n_list >= 0.99 * n_raw:
        change_list.select("orcid").createOrReplaceTempView("orcid_list")
        spark.sql(f"MERGE INTO {RAW} t USING orcid_list s ON t.orcid = s.orcid WHEN NOT MATCHED BY SOURCE THEN DELETE")
    else:
        log(f"NOT dropping iDs: the list ({n_list:,}) is under 99% of {RAW} ({n_raw:,})")

# COMMAND ----------

# Parse what tonight fetched into records; drop records whose iD left records_raw.
if fetched is not None:
    parsed = spark.createDataFrame(fetched.select("orcid", "xml", "fetched_at").rdd.mapPartitions(parse_part), OUT_SCHEMA)
    parsed.createOrReplaceTempView("orcid_parsed")
    spark.sql(f"""MERGE INTO {RECORDS} t USING orcid_parsed s ON t.orcid = s.orcid
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    spark.sql(f"""MERGE INTO {RECORDS} t USING (SELECT orcid FROM {RAW}) s ON t.orcid = s.orcid
                  WHEN NOT MATCHED BY SOURCE THEN DELETE""")

# COMMAND ----------

# Checks: both tables hold the list's iDs, and nothing on the list is older than its list date.
change_list.createOrReplaceTempView("orcid_list_dates")
c = spark.sql(f"""
  SELECT (SELECT count(*) FROM {RAW}) AS raw_rows,
         (SELECT count(*) FROM {RECORDS}) AS record_rows,
         (SELECT count(*) FROM orcid_list_dates l LEFT ANTI JOIN {RAW} r ON l.orcid = r.orcid) AS missing,
         (SELECT count(*) FROM orcid_list_dates l JOIN {RAW} r ON l.orcid = r.orcid
           WHERE l.list_last_modified > r.fetched_at + INTERVAL 1 SECOND) AS behind""").first()
status = {r.status: r.n for r in spark.sql(f"SELECT status, count(*) n FROM {RECORDS} GROUP BY 1").collect()}
assert status.get("unreadable", 0) + status.get("error", 0) <= 1000, f"records ORCID's format no longer parses: {status}"
log(f"list {n_list:,} | records_raw {c.raw_rows:,} | records {c.record_rows:,} | missing {c.missing:,} | behind {c.behind:,} | {status}")
if SYNC:
    assert c.raw_rows == c.record_rows, "records_raw and records differ in size"
    assert c.missing + c.behind <= max(1000, n_list // 2000), f"{c.missing:,} missing and {c.behind:,} behind ORCID's list"
