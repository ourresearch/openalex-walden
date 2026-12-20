# Databricks notebook source
# oxjob #3776 (#2348 P15): Taylor & Francis registers a DOI for each eBook and reissue, and the Crossref record states only
# that edition's dates; T&F states when the book was first published ("firstPublishedYear") only in its page's product
# data, never in a <meta> tag, so no other step reads it. This reads it from each stored 10.4324 (Routledge) and 10.1201
# (CRC Press) page (R2 openalex-html), listed by landing_page.meta_tags: the newest page per DOI not read yet, so the first
# run reads every page (~2.9M) and the daily run only the new ones. A page's product data holds its book and the book's
# formats (a chapter's page holds its book's), all stating the same year; a page stating none, or several, gives none.
# CreateLocationsMapped dates a T&F Crossref record by this year when it is earlier than the record's own year.
# Revert: drop the ty join in CreateLocationsMapped (and the tandf rows in CreateWorkDatePrecision), then this task.

from concurrent.futures import ThreadPoolExecutor
import datetime
import gzip
import re

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# COMMAND ----------

dbutils.widgets.text("target_table", "openalex.landing_page.tandf_first_published_years")
dbutils.widgets.text("max_threads", "24")
target_table = dbutils.widgets.get("target_table")
max_threads = int(dbutils.widgets.get("max_threads"))

R2_ENDPOINT = dbutils.secrets.get("meta-tags-r2", "r2-endpoint")
if not R2_ENDPOINT.startswith("http"):
    R2_ENDPOINT = "https://" + R2_ENDPOINT
R2_ACCESS_KEY = dbutils.secrets.get("meta-tags-r2", "r2-access-key-id")
R2_SECRET_KEY = dbutils.secrets.get("meta-tags-r2", "r2-secret-access-key")


class R2Client:
    _client = None

    @classmethod
    def get(cls):
        if cls._client is None:
            import boto3
            from botocore.config import Config
            cls._client = boto3.client(
                "s3", endpoint_url=R2_ENDPOINT, aws_access_key_id=R2_ACCESS_KEY, aws_secret_access_key=R2_SECRET_KEY,
                config=Config(retries={"max_attempts": 3}, connect_timeout=10, read_timeout=60,
                              max_pool_connections=max_threads * 2))
        return cls._client

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {target_table} (
  file_key              STRING NOT NULL,
  doi                   STRING,
  first_published_year  INT,
  status                STRING,
  error                 STRING,
  page_listed_at        TIMESTAMP,
  fetched_at            TIMESTAMP
) USING DELTA
COMMENT 'oxjob #3776: the firstPublishedYear a stored Taylor & Francis page (10.4324, 10.1201) states, one row per page read'
""")

# COMMAND ----------

FIRST_PUBLISHED_YEAR = re.compile(r'(?:"|&q;)firstPublishedYear(?:"|&q;)\s*:\s*(?:"|&q;)?(\d{4})')
LAST_YEAR = datetime.date.today().year
result_schema = StructType([
    StructField("first_published_year", IntegerType(), True),
    StructField("status", StringType(), True),
    StructField("error", StringType(), True),
])


def read_year(file_key):
    try:
        raw = R2Client.get().get_object(Bucket="openalex-html", Key=file_key)["Body"].read()
        try:
            html = gzip.decompress(raw).decode("utf-8", errors="replace")
        except OSError:
            html = raw.decode("utf-8", errors="replace")
        years = {int(y) for y in FIRST_PUBLISHED_YEAR.findall(html)}
        year = years.pop() if len(years) == 1 else None
        return {"first_published_year": year if year and 1450 <= year <= LAST_YEAR else None,
                "status": "ok", "error": None}
    except Exception as e:
        return {"first_published_year": None, "status": "error", "error": str(e)[:300]}


@F.pandas_udf(result_schema)
def read_years(file_keys: pd.Series) -> pd.DataFrame:
    with ThreadPoolExecutor(max_workers=max_threads) as ex:
        return pd.DataFrame(list(ex.map(read_year, file_keys.tolist())))

# COMMAND ----------

# the newest page per T&F DOI (meta_tags keeps every page read, bare lowercase DOIs), minus pages read here already;
# a page that failed to read is tried again the next day
keys = spark.sql("""
  SELECT file_key, native_id AS doi, fetched_at AS page_listed_at
  FROM openalex.landing_page.meta_tags
  WHERE native_id_namespace = 'doi' AND status = 'ok' AND (native_id LIKE '10.4324/%' OR native_id LIKE '10.1201/%')
  QUALIFY row_number() OVER (PARTITION BY native_id ORDER BY fetched_at DESC, file_key) = 1
""").join(spark.read.table(target_table).filter("status = 'ok'").select("file_key"), "file_key", "left_anti").localCheckpoint()
print(f"pages to read: {keys.count():,}")

# COMMAND ----------

run_start = spark.sql("SELECT current_timestamp() AS t").collect()[0].t
(keys.repartition(max(8, sc.defaultParallelism * 2))
     .withColumn("r", read_years(F.col("file_key")))
     .select("file_key", "doi", F.col("r.first_published_year").alias("first_published_year"),
             F.col("r.status").alias("status"), F.col("r.error").alias("error"), "page_listed_at",
             F.current_timestamp().alias("fetched_at"))
     .write.mode("append").saveAsTable(target_table))

# COMMAND ----------

display(spark.sql(f"""
  SELECT status, count(*) AS pages, count(first_published_year) AS with_year, min(first_published_year) AS min_year,
         first(error, true) AS an_error
  FROM {target_table} WHERE fetched_at >= '{run_start}' GROUP BY status
"""))
