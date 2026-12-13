# Databricks notebook source
# NOTE: Unlike larger entities (sources, publishers, etc.) which separate API table creation
# (SQL warehouse) from ES sync (compute), these small entities (10-100 rows) combine both
# steps in a single notebook for simplicity.
#
# The "indexes" vocabulary (crossref, pubmed, datacite, doaj, arxiv, and the DOI agencies medra, kisti, op and
# airiti, whose works carry them in indexed_in since #2955-#2958; added here by #3353) is fixed and tiny, so
# display_name/description/created_date are inlined below rather than kept in a base table.
# Descriptions live in the ES docs (unlike source-types, which injects them API-side).

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

# Snapshot existing hashes for change detection
if spark.catalog.tableExists("openalex.common.indexes_api"):
    spark.sql("""
        CREATE OR REPLACE TABLE openalex.common.indexes_api_hash AS
        SELECT id, updated_date,
            xxhash64(CONCAT_WS('|',
                COALESCE(display_name, ''),
                COALESCE(description, ''),
                COALESCE(CAST(works_count AS STRING), ''),
                COALESCE(CAST(cited_by_count AS STRING), '')
            )) AS content_hash
        FROM openalex.common.indexes_api
    """)
else:
    spark.sql("""
        CREATE TABLE IF NOT EXISTS openalex.common.indexes_api_hash (
            id STRING, updated_date TIMESTAMP, content_hash BIGINT
        )
    """)
print("Hash snapshot complete")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Rebuild indexes_api table
# MAGIC -- Counts are core-corpus only (is_xpac IS NOT TRUE), unlike the other small vocabs:
# MAGIC -- expansion works are overwhelmingly datacite-indexed (131M all vs 36M core), and the
# MAGIC -- doc's works_api_url resolves to the default (core) corpus, so all-corpus counts
# MAGIC -- would visibly contradict the link they sit next to. See oxjob #672.
# MAGIC CREATE OR REPLACE TABLE openalex.common.indexes_api AS
# MAGIC WITH vocab AS (
# MAGIC     SELECT * FROM VALUES
# MAGIC         ('crossref', 'Crossref', 'Crossref, the largest DOI registration agency, indexing scholarly journal articles, books, and conference proceedings'),
# MAGIC         ('pubmed',   'PubMed',   'PubMed, the National Library of Medicine''s index of biomedical and life sciences literature'),
# MAGIC         ('datacite', 'DataCite', 'DataCite, a DOI registration agency focused on research data and other non-traditional scholarly outputs'),
# MAGIC         ('doaj',     'DOAJ',     'The article index of DOAJ, the Directory of Open Access Journals: works DOAJ holds an article record of. Whether a journal is on the DOAJ journal list is a different attribute, is_in_doaj on the source'),
# MAGIC         ('arxiv',    'arXiv',    'arXiv, the open-access preprint repository for physics, mathematics, computer science, and related fields'),
# MAGIC         ('medra',    'mEDRA',    'mEDRA, the multilingual European DOI Registration Agency, which registers DOIs for publishers mostly in Europe'),
# MAGIC         ('kisti',    'KISTI',    'KISTI, the Korea Institute of Science and Technology Information, the DOI registration agency for Korean scholarly works'),
# MAGIC         ('op',       'Publications Office of the EU', 'The Publications Office of the European Union, the DOI registration agency for publications of the EU institutions'),
# MAGIC         ('airiti',   'Airiti',   'Airiti, a DOI registration agency for scholarly works from Taiwan and other Chinese-language publishers')
# MAGIC     AS t(id, display_name, description)
# MAGIC ),
# MAGIC index_counts AS (
# MAGIC     SELECT
# MAGIC         index_key,
# MAGIC         count(*) as works_count,
# MAGIC         sum(cited_by_count) as total_citations
# MAGIC     FROM (
# MAGIC         SELECT DISTINCT
# MAGIC             w.id,
# MAGIC             w.cited_by_count,
# MAGIC             ix as index_key
# MAGIC         FROM openalex.works.openalex_works w
# MAGIC         LATERAL VIEW explode(w.indexed_in) as ix
# MAGIC         WHERE ix IS NOT NULL
# MAGIC           AND w.is_xpac IS NOT TRUE
# MAGIC           AND NOT openalex.common.is_hidden_work(TO_JSON(w.parent_works))  -- oxjob #2724: hidden pieces count toward no entity
# MAGIC     ) distinct_records
# MAGIC     GROUP BY index_key
# MAGIC )
# MAGIC SELECT
# MAGIC     CONCAT('https://openalex.org/indexes/', v.id) as id,
# MAGIC     v.display_name,
# MAGIC     v.description,
# MAGIC     CONCAT('https://api.openalex.org/works?filter=indexed_in:', v.id) as works_api_url,
# MAGIC     ic.works_count,
# MAGIC     ic.total_citations as cited_by_count,
# MAGIC     TIMESTAMP '2026-07-23 00:00:00' AS created_date,
# MAGIC     CAST(NULL AS TIMESTAMP) AS updated_date
# MAGIC FROM vocab v
# MAGIC JOIN index_counts ic on v.id = ic.index_key

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Set updated_date based on content hash comparison
# MAGIC WITH new_hashes AS (
# MAGIC     SELECT id,
# MAGIC         xxhash64(CONCAT_WS('|',
# MAGIC             COALESCE(display_name, ''),
# MAGIC             COALESCE(description, ''),
# MAGIC             COALESCE(CAST(works_count AS STRING), ''),
# MAGIC             COALESCE(CAST(cited_by_count AS STRING), '')
# MAGIC         )) AS content_hash
# MAGIC     FROM openalex.common.indexes_api
# MAGIC )
# MAGIC MERGE INTO openalex.common.indexes_api AS target
# MAGIC USING (
# MAGIC     SELECT n.id,
# MAGIC         CASE
# MAGIC             WHEN p.id IS NULL THEN DATE_TRUNC('SECOND', CURRENT_TIMESTAMP())
# MAGIC             WHEN n.content_hash <> p.content_hash THEN DATE_TRUNC('SECOND', CURRENT_TIMESTAMP())
# MAGIC             ELSE p.updated_date
# MAGIC         END AS new_updated_date
# MAGIC     FROM new_hashes n
# MAGIC     LEFT JOIN openalex.common.indexes_api_hash p ON n.id = p.id
# MAGIC ) AS source
# MAGIC ON target.id = source.id
# MAGIC WHEN MATCHED THEN UPDATE SET target.updated_date = source.new_updated_date

# COMMAND ----------

from pyspark.sql import functions as F
from elasticsearch import Elasticsearch, helpers
import logging

logging.basicConfig(level=logging.WARNING, format='[%(asctime)s]: %(message)s')
log = logging.getLogger(__name__)

ELASTIC_URL = dbutils.secrets.get(scope="elastic", key="elastic_url")

CONFIG = {
    "table_name": "openalex.common.indexes_api",
    "index_name": "indexes-v1"
}

def send_partition_to_elastic(partition, index_name):
    client = Elasticsearch(
        hosts=[ELASTIC_URL],
        max_retries=3,
        request_timeout=180
    )

    def generate_actions():
        for row in partition:
            yield {
                "_op_type": "index",
                "_index": index_name,
                "_id": row.id,
                "_source": row._source.asDict(True)
            }

    try:
        count = 0
        for success, info in helpers.parallel_bulk(
            client,
            generate_actions(),
            chunk_size=500,
            thread_count=4
        ):
            count += 1
            if not success:
                print(f"FAILED TO INDEX: {info}")
                raise Exception(f"Failed to index document: {info}")

        print(f"Successfully indexed {count} documents to {index_name}")

    except Exception as e:
        log.error(f"Error indexing to {index_name}: {e}", stack_info=True, exc_info=True)
        print(f"Error indexing to {index_name}: {e}")

# COMMAND ----------

print(f"\n=== Processing {CONFIG['table_name']} ===")

try:
    df = (spark.table(CONFIG['table_name'])
        .select("id", F.struct(F.col("*")).alias("_source"))
    )
    df = df.repartition(1)
    print(f"Total records: {df.count()}")

    def send_partition_wrapper(partition):
        return send_partition_to_elastic(partition, CONFIG['index_name'])

    df.foreachPartition(send_partition_wrapper)

    print(f"Completed indexing {CONFIG['table_name']} to {CONFIG['index_name']}")

except Exception as e:
    print(f"Failed to process {CONFIG['table_name']}: {e}")
    log.error(f"Failed: {CONFIG['table_name']}: {e}", stack_info=True, exc_info=True)

print("\nIndexing operation completed!")
