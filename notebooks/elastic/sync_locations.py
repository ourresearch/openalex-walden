# Databricks notebook source
%pip install elasticsearch==8.19.0

# COMMAND ----------

from datetime import datetime, timedelta
from pyspark.sql import Row, functions as F
from elasticsearch import Elasticsearch, helpers
import logging

logging.basicConfig(level=logging.WARNING, format='[%(asctime)s]: %(message)s')
log = logging.getLogger(__name__)

ELASTIC_URL = dbutils.secrets.get(scope="elastic", key="elastic_url")

CONFIG = {
    "table_name": "openalex.works.locations_mapped_curated",
    "index_name": "locations"  # an alias (oxjob #2040)
}

dbutils.widgets.text("is_full_sync", "false")
IS_FULL_SYNC = dbutils.widgets.get("is_full_sync").lower() == "true"
print(f"IS_FULL_SYNC: {IS_FULL_SYNC}")

# oxjob #2492: a full load into a new index beside the live one (rebuild and swap, docs/ES_INDEX_REBUILD.md). It never
# touches the alias, its replicas or the watermark; the target keeps 0 replicas until checked, then the alias is swapped
# by hand and the next nightly's incremental catches up.
dbutils.widgets.text("target_index", "")
TARGET_INDEX = dbutils.widgets.get("target_index").strip()
if TARGET_INDEX:
    assert IS_FULL_SYNC, "target_index takes a full load (is_full_sync=true)"
    _c = Elasticsearch(hosts=[ELASTIC_URL], request_timeout=180, max_retries=5, retry_on_timeout=True)
    try:
        _live = _c.indices.get_alias(name=CONFIG["index_name"]).body
    finally:
        _c.close()
    assert TARGET_INDEX not in _live, f"target_index {TARGET_INDEX!r} is the live index behind {CONFIG['index_name']}"
WRITE_INDEX = TARGET_INDEX or CONFIG["index_name"]
print(f"Writing to {WRITE_INDEX}")

# Watermark-incremental (oxjob #850): same pattern and table as sync_works, keyed by
# index_name. A failed night no longer ages out of a fixed window — the watermark stays
# put and the next run re-covers the gap.
SYNC_STATE_TABLE = "openalex.works.elastic_sync_state"
FALLBACK_LOOKBACK_DAYS = 2     # incremental fallback when no watermark row exists yet
WATERMARK_BUFFER_SECONDS = 60  # clock skew only. The nightly stamp wave (CreateLocationsMapped)
# lands hours before this task in the same run, so any longer buffer just re-syncs docs
# already sent (sync_works 08-18: a 6h buffer re-sent 42.4M).

# Captured BEFORE any read; becomes the next watermark only if this run finishes clean.
sync_started_at = datetime.utcnow()

def read_watermark():
    if not spark.catalog.tableExists(SYNC_STATE_TABLE):
        return None
    rows = spark.sql(
        f"SELECT last_sync_started_at FROM {SYNC_STATE_TABLE} WHERE index_name = '{CONFIG['index_name']}'"
    ).collect()
    return rows[0].last_sync_started_at if rows else None

def send_partition_to_elastic(partition, index_name):
    client = Elasticsearch(
        hosts=[ELASTIC_URL],
        max_retries=5,
        retry_on_timeout=True,
        request_timeout=180,
        http_compress=True,
    )

    def generate_actions(op_type="index"):
        for row in partition:
            yield {
                "_op_type": op_type,
                "_index": index_name,
                "_id": row.id,
                "_source": row._source.asDict(True)
            }

    count = 0
    errors = []
    try:
        for success, info in helpers.parallel_bulk(
            client,
            generate_actions(),
            chunk_size=500,
            thread_count=1,
            raise_on_error=False,
            raise_on_exception=False
        ):
            if success:
                count += 1
            else:
                errors.append(info)

        if errors:
            print(f"PARTITION HAD {len(errors)} FAILED DOCS (indexed {count}). First 5 reasons:")
            for e in errors[:5]:
                print(str(e)[:500])
            if len(errors) > 1000:
                raise Exception(f"{len(errors)} failed docs in one partition - aborting")
    finally:
        client.close()

    yield (count, len(errors))

# COMMAND ----------

# Explicit mapping: locations-v1's live mapping, minus the urls.conent_type typo field,
# plus endpoint_id, with updated_date as a real date (was keyword in v1).
# v3 (oxjobs #915/#850/#851, 2026-08-30): date-type ingested_at, published_date,
# created_date, openalex_created_dt, openalex_updated_dt (were keyword in v2 — range
# filters silently matched nothing), and add an analyzed `title.text` subfield so
# /locations search can work (#850). Values arrive as Spark string-cast timestamps
# ("2026-08-29 11:00:05.521", 0-6 fractional digits, space separator) or bare dates,
# hence the explicit format list; ignore_malformed guards feed garbage.
# NOTE (fire-time): delete the stale composable template `locations` (index_patterns
# ["locations-*"], v1-era mapping) BEFORE the create, or it merges into v3:
#   DELETE $ES/_index_template/locations
TS_FORMATS = (
    "yyyy-MM-dd HH:mm:ss.SSSSSS||yyyy-MM-dd HH:mm:ss.SSSSS||yyyy-MM-dd HH:mm:ss.SSSS||"
    "yyyy-MM-dd HH:mm:ss.SSS||yyyy-MM-dd HH:mm:ss.SS||yyyy-MM-dd HH:mm:ss.S||"
    "yyyy-MM-dd HH:mm:ss||yyyy-MM-dd||strict_date_optional_time"
)
# oxjob #2492 (Casey 20 Nov): no abstract, authors or references. /locations never returned or queried them, and they were
# 77% of locations-v4's 9.6 TB; serving them later means adding them back here and rebuilding (#911's 28 Aug note no longer holds).
INDEX_MAPPING = {
    "dynamic": "strict",
    "properties": {
        "created_date": {"type": "date", "format": TS_FORMATS, "ignore_malformed": True},
        # oxjob #1573: Crossref/DataCite record DOI, https://doi.org/ form. Built-in `lowercase` normalizer:
        # this index defines no custom `lower`, and adding one needs a close. Added live to locations-v3 2026-10-07.
        "doi": {"type": "keyword", "fields": {"lower": {"type": "keyword", "normalizer": "lowercase"}}},
        "endpoint_id": {"type": "keyword"},
        "first_page": {"type": "keyword"},
        "grobid_s3_id": {"type": "keyword"},
        "id": {"type": "keyword"},
        "ids": {
            "properties": {
                "id": {"type": "keyword"},
                "namespace": {"type": "keyword"},
                "relationship": {"type": "keyword"},
            }
        },
        "ingested_at": {"type": "date", "format": TS_FORMATS, "ignore_malformed": True},
        "is_oa": {"type": "boolean"},
        "is_oa_source": {"type": "boolean"},
        "is_retracted": {"type": "boolean"},
        "issue": {"type": "keyword"},
        "landing_page_url": {"type": "keyword", "ignore_above": 8191},
        "language": {"type": "keyword"},
        "last_page": {"type": "keyword"},
        "license": {"type": "keyword"},
        "merge_key": {
            "properties": {
                "arxiv": {"type": "keyword"},
                "doi": {"type": "keyword"},
                "pmid": {"type": "keyword"},
                "title_author": {"type": "keyword"},
            }
        },
        "native_id": {"type": "keyword", "ignore_above": 8191},
        "native_id_namespace": {"type": "keyword"},
        "openalex_created_dt": {"type": "date", "format": TS_FORMATS, "ignore_malformed": True},
        "openalex_updated_dt": {"type": "date", "format": TS_FORMATS, "ignore_malformed": True},
        "pdf_s3_id": {"type": "keyword"},
        "pdf_url": {"type": "keyword", "ignore_above": 8191},
        "provenance": {"type": "keyword"},
        "published_date": {"type": "date", "format": TS_FORMATS, "ignore_malformed": True},
        "publisher": {"type": "keyword", "ignore_above": 8191},
        "raw_type": {"type": "keyword"},
        "source_id": {"type": "keyword"},
        "source_name": {"type": "keyword", "ignore_above": 8191},
        "title": {"type": "keyword", "ignore_above": 8191, "fields": {"text": {"type": "text"}}},
        "type": {"type": "keyword"},
        "updated_date": {"type": "date", "format": "yyyy-MM-dd"},
        "urls": {
            "properties": {
                "content_type": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}},
                "url": {"type": "keyword"},
            }
        },
        "version": {"type": "keyword"},
        "volume": {"type": "keyword"},
        "work_id": {"type": "keyword"},
    },
}

if IS_FULL_SYNC:
    try:
        client = Elasticsearch(
            hosts=[ELASTIC_URL],
            request_timeout=180,
            max_retries=5,
            retry_on_timeout=True
        )
        if client.indices.exists(index=WRITE_INDEX):
            client.indices.put_settings(index=WRITE_INDEX, body={
                "index": {"number_of_replicas": 0, "refresh_interval": "-1"}
            })
            print(f"Set replicas to 0 and refresh_interval to -1 on {WRITE_INDEX} for full sync")
        else:
            client.indices.create(
                index=WRITE_INDEX,
                body={
                    "settings": {
                        "index": {
                            # oxjob #2040: 12 made 275 GB shards that crowded works copies. #2492 (Casey 20 Nov): 24 for
                            # the lean index, ~30 GB each (0.70 TB fresh), ~2 copies per node at 26; splits to 48 later.
                            "number_of_shards": 24,
                            "number_of_replicas": 0,
                            "refresh_interval": "-1",
                            "codec": "best_compression",  # oxjob #2492: -15% on a locations-v4 sample
                        }
                    },
                    "mappings": INDEX_MAPPING,
                },
            )
            print(f"Created index {WRITE_INDEX} with explicit mapping, replicas=0, refresh_interval=-1")
    finally:
        client.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Execute Sync

# COMMAND ----------

print(f"\n=== Processing {CONFIG['table_name']} ===")

doc_columns = [
    "work_id", "native_id", "native_id_namespace", "provenance", "doi", "merge_key",
    "title", "type", "raw_type", "version", "license", "language",
    "published_date", "created_date", "updated_date",
    "issue", "volume", "first_page", "last_page",
    "is_retracted", "is_oa", "is_oa_source",
    "ids", "urls",
    "source_name", "publisher", "source_id",
    "pdf_url", "landing_page_url", "pdf_s3_id", "grobid_s3_id",
    "endpoint_id", "ingested_at",
    "openalex_created_dt", "openalex_updated_dt",
]

# oxjob #1651: repo/MAG/PubMed locations carry the doi openalex_works gives them (#1616). It changes when another
# location of the work changes, which doesn't re-stamp this one, so changed ids come from a diff against the last
# synced snapshot; the snapshot advances only with the watermark.
NON_RA_DOI_CURRENT = "openalex.works.locations_non_ra_doi_current"
NON_RA_DOI_SNAPSHOT = "openalex.works.locations_non_ra_doi_snapshot"

spark.sql(f"""CREATE OR REPLACE TABLE {NON_RA_DOI_CURRENT} AS
SELECT concat(lm.native_id_namespace, ':', lm.native_id) AS id, min(w.doi) AS doi
FROM (
  SELECT ow.id AS work_id, l.provenance, l.native_id, l.doi
  FROM openalex.works.openalex_works ow LATERAL VIEW explode(ow.locations) t AS l
  WHERE l.doi IS NOT NULL AND l.provenance NOT IN (/*DOI_RA*/ 'crossref', 'datacite', 'medra', 'kisti', 'op', 'airiti')
) w
JOIN {CONFIG['table_name']} lm
  ON lm.work_id = w.work_id AND lm.provenance = w.provenance AND lm.native_id = w.native_id
WHERE lm.native_id_namespace IS NOT NULL
GROUP BY 1""")
non_ra_doi = spark.table(NON_RA_DOI_CURRENT).withColumnRenamed("doi", "non_ra_doi")
print(f"Non-RA locations with a doi: {non_ra_doi.count():,}")

df = (spark.table(CONFIG["table_name"])
    .filter(F.col("native_id").isNotNull() & F.col("native_id_namespace").isNotNull())
    .filter(F.col("work_id").isNotNull() & (F.col("work_id") > 0))
    .withColumn("id", F.concat(F.col("native_id_namespace"), F.lit(":"), F.col("native_id")))
)

if not IS_FULL_SYNC:
    watermark = read_watermark()
    if watermark is not None:
        sync_since = watermark - timedelta(seconds=WATERMARK_BUFFER_SECONDS)
        print(f"Watermark {watermark} minus {WATERMARK_BUFFER_SECONDS}s buffer -> syncing from {sync_since}")
    else:
        sync_since = sync_started_at - timedelta(days=FALLBACK_LOOKBACK_DAYS)
        print(f"No watermark for {CONFIG['index_name']}; falling back to {FALLBACK_LOOKBACK_DAYS}-day lookback from {sync_since}")
    if spark.catalog.tableExists(NON_RA_DOI_SNAPSHOT):
        non_ra_changed = spark.sql(f"""SELECT coalesce(c.id, s.id) AS id
FROM {NON_RA_DOI_CURRENT} c FULL OUTER JOIN {NON_RA_DOI_SNAPSHOT} s ON c.id = s.id
WHERE NOT (c.doi <=> s.doi)""")
    else:
        non_ra_changed = spark.table(NON_RA_DOI_CURRENT).select("id")
    print(f"Non-RA doi changes since the last clean sync: {non_ra_changed.count():,}")
    # oxjob #1170: a curation changes a row of the curated view without re-stamping it, so the locations whose
    # curations were added or deleted since the watermark come from the change feed of location_curations. If the
    # feed doesn't reach back that far (new table), re-send every curated location: a few thousand rows.
    try:
        curation_changed = spark.sql(f"""SELECT DISTINCT location_id AS id
FROM table_changes('openalex.works.location_curations', TIMESTAMP'{sync_since.strftime("%Y-%m-%d %H:%M:%S")}')""")
        curation_changed.count()
    except Exception as e:
        print(f"Change feed unavailable from {sync_since} ({type(e).__name__}); re-sending every curated location")
        curation_changed = spark.sql("SELECT DISTINCT location_id AS id FROM openalex.works.location_curations")
    print(f"Locations with curation changes since the last clean sync: {curation_changed.count():,}")
    non_ra_changed = non_ra_changed.unionByName(curation_changed).distinct()
    stamped = F.coalesce(
        F.col("openalex_updated_dt") >= F.lit(sync_since.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp"), F.lit(False))
    df = df.filter(stamped).unionByName(df.filter(~stamped).join(non_ra_changed, "id", "left_semi"))

for c in ["published_date", "created_date", "updated_date", "ingested_at", "openalex_created_dt", "openalex_updated_dt"]:
    df = df.withColumn(c, F.col(c).cast("string"))

df = (df
    .join(non_ra_doi, "id", "left")
    # oxjob #1651: same rule as CreateWorksBase's Crossref/DataCite branch (#1573)
    .withColumn("doi", F.when(
        F.col("provenance").isin("crossref", "datacite", "medra", "kisti", "op", "airiti") & (F.col("native_id_namespace") == "doi"),  # DOI_RA
        F.concat(F.lit("https://doi.org/"), F.lower(F.col("native_id")))).otherwise(F.col("non_ra_doi")))
    .withColumn("work_id", F.concat(F.lit("https://openalex.org/W"), F.col("work_id").cast("string")))
    .withColumn("source_id", F.when(F.col("source_id").isNotNull(),
        F.concat(F.lit("https://openalex.org/S"), F.col("source_id").cast("string"))))
    .select("id", F.struct(F.col("id"), *[F.col(c) for c in doc_columns]).alias("_source"))
)
record_count = df.count()
print(f"Total records to process: {record_count:,}")

# Same replica strategy as sync_works: replicas -> 0 for large syncs so bulk indexing
# isn't paying for replica writes. A full sync already dropped them at index setup.
LARGE_SYNC_THRESHOLD = 10_000_000
DROP_REPLICAS = IS_FULL_SYNC or record_count >= LARGE_SYNC_THRESHOLD
# oxjob #1642: honour the night's keep_replicas pre-clear like sync_works (#1638), so a large incremental doesn't drop
# locations' replicas and rebuild ~3 TB of copies into the US morning (night 2026-11-09: ~11M location docs from #2093 + #2094).
# shortcut: kept only up to KEEP_REPLICAS_MAX docs; past that, writing every doc twice costs more than one rebuild
# (6 Nov's 205M re-send ran with replicas 0). Break-even, measured 12 Nov: replicas kept ~10.3K docs/s (night 11-12,
# 20.9M in 34 min, 2 writers) vs dropped ~27K docs/s (6 Nov) plus re-copying locations-v4's 3.6 TB of primaries at
# the 40 MB/s per-node recovery throttle (~75 min, index yellow) -> about 75M docs (night 11-13: ~48M with #2187).
KEEP_REPLICAS_MAX = 75_000_000
if DROP_REPLICAS and not IS_FULL_SYNC and record_count <= KEEP_REPLICAS_MAX and spark.sql(
        "SELECT openalex.works.e2e_override_active('keep_replicas', 'false') AS active").collect()[0].active:
    print(f"keep_replicas pre-cleared: replicas stay at 1 for this {record_count:,}-record sync")
    DROP_REPLICAS = False
if DROP_REPLICAS and not IS_FULL_SYNC:
    client = Elasticsearch(hosts=[ELASTIC_URL], request_timeout=180, max_retries=5, retry_on_timeout=True)
    client.indices.put_settings(index=CONFIG["index_name"], body={
        "index": {"number_of_replicas": 0}
    })
    client.close()
    print(f"Large incremental ({record_count:,} docs): set replicas to 0 on {CONFIG['index_name']}")

df = df.repartition(2048)

results_rdd = df.rdd.mapPartitions(lambda p: send_partition_to_elastic(p, WRITE_INDEX))
# ONE action only: a second action would recompute the RDD and re-send every partition.
# collect() straight off the sending RDD, never a DataFrame agg (oxjob #2560): an agg made the sending stage a shuffle
# stage whose finished outputs live on the worker that ran them, so a worker leaving mid-sync (es_sync_boost stepping
# writers down) re-sent every partition it had finished. A collected partition stays done whichever worker leaves.
counts = results_rdd.collect()
totals = Row(partitions=len(counts), indexed=sum(c[0] for c in counts), errors=sum(c[1] for c in counts))
print(f"Processed {totals.partitions} partitions; indexed {totals.indexed or 0:,} docs, "
      f"{totals.errors or 0} doc errors")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Advance Watermark

# COMMAND ----------

# Advance after a clean-enough run: a failed or partial sync leaves the watermark in
# place, so the next incremental run re-covers the gap (no fixed-window ageout).
# Doc-level failures below ERROR_TOLERANCE must not freeze the watermark and regrow
# the window (sync_works 08-18: 1 error out of 43.9M held back a 44M re-sync);
# tolerated docs are retried only if their rows get re-stamped upstream.
# oxjob #1642 (16 Nov 2026): a fixed 500 froze the locations watermark from 12 to 16 Nov: three nights each re-sent everything
# since 12 Nov (night 11-15: 103.5M docs, 2,570 errors = 0.0025%) and the window kept regrowing. Tolerate 1 doc in 10,000.
ERROR_TOLERANCE = max(500, int((totals.indexed or 0) * 1e-4))
total_errors = int(totals.errors or 0)

if TARGET_INDEX:
    print(f"Watermark NOT advanced: a target_index load ({total_errors} doc errors); the nightly owns the watermark")
elif total_errors >= ERROR_TOLERANCE:
    print(f"Watermark NOT advanced: {total_errors} doc errors (tolerance {ERROR_TOLERANCE}). "
          "The incremental window regrows until a clean run.")
else:
    if total_errors:
        print(f"Tolerating {total_errors} doc errors (< {ERROR_TOLERANCE})")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {SYNC_STATE_TABLE} (
  index_name STRING,
  last_sync_started_at TIMESTAMP,
  updated_at TIMESTAMP
)""")
    stamp = sync_started_at.strftime("%Y-%m-%d %H:%M:%S")
    spark.sql(f"""MERGE INTO {SYNC_STATE_TABLE} AS t
USING (SELECT '{CONFIG['index_name']}' AS index_name,
              TIMESTAMP'{stamp}' AS last_sync_started_at,
              CURRENT_TIMESTAMP() AS updated_at) AS s
ON t.index_name = s.index_name
WHEN MATCHED THEN UPDATE SET t.last_sync_started_at = s.last_sync_started_at,
                             t.updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT (index_name, last_sync_started_at, updated_at)
VALUES (s.index_name, s.last_sync_started_at, s.updated_at)
""")
    print(f"Watermark for {CONFIG['index_name']} advanced to {stamp} (UTC)")
    spark.sql(f"CREATE OR REPLACE TABLE {NON_RA_DOI_SNAPSHOT} AS SELECT * FROM {NON_RA_DOI_CURRENT}")
    print("Non-RA doi snapshot advanced")

# COMMAND ----------

client = Elasticsearch(
    hosts=[ELASTIC_URL],
    request_timeout=180,
    max_retries=5,
    retry_on_timeout=True
)

client.indices.refresh(index=WRITE_INDEX, request_timeout=600)
print(f"Refreshed index {WRITE_INDEX}")
print(f"{client.count(index=WRITE_INDEX)['count']} documents in {WRITE_INDEX}")

if TARGET_INDEX:
    client.indices.put_settings(index=WRITE_INDEX, body={"index": {"refresh_interval": "30s"}})
    print(f"{WRITE_INDEX}: refresh_interval 30s; replicas stay 0 until it is checked, then add 1 and swap the alias")
elif IS_FULL_SYNC:
    client.indices.put_settings(index=CONFIG["index_name"], body={
        "index": {"number_of_replicas": 1, "refresh_interval": "30s"}
    })
    print(f"Restored replicas to 1 and refresh_interval to 30s on {CONFIG['index_name']}")
elif DROP_REPLICAS:
    client.indices.put_settings(index=CONFIG["index_name"], body={
        "index": {"number_of_replicas": 1}
    })
    print(f"Restored replicas to 1 on {CONFIG['index_name']}")

client.close()
