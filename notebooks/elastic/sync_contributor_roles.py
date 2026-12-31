# Databricks notebook source
# NOTE: Like sync_study_designs, this tiny closed-vocabulary entity builds its API table and
# syncs it to Elasticsearch in one notebook.
#
# "contributor-roles" (oxjob #2075) is the vocabulary behind works.authorships[].contributor_roles:
# CRediT's 14 roles (ANSI/NISO Z39.104-2022, CC BY 4.0) plus `editor` (D11 round one, 22 Nov 2026) and `translator`
# (oxjob #2512, 22 Nov 2026). The vocabulary lives in utils/contributor_roles.py (ROLES, DISPLAY_NAME, DESCRIPTION,
# STANDARD_TERMS), and the five clinical-trial roles (oxjob #3261: TRIAL_ROLES; only trials' investigators carry them, so
# their works_count is 0 and they link to no works list; the API keeps them out of every list until trials launch).
# Each record lists its standard_terms: the same role in other vocabularies (Crossref, JATS4R, ORCID;
# for editor and translator also DataCite, JATS, MARC relators, CSL, schema.org, Wikidata), as /relationships and
# /author-types do.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import os
import sys

REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if not os.path.exists(os.path.join(REPO_ROOT, "utils", "contributor_roles.py")):
    for cand in ("/Workspace/Repos", "/Workspace/Shared"):
        for dirpath, dirnames, filenames in os.walk(cand):
            if "contributor_roles.py" in filenames and dirpath.endswith("utils"):
                REPO_ROOT = os.path.dirname(dirpath)
                break
sys.path.insert(0, REPO_ROOT)
from utils import contributor_roles as cr  # noqa: E402

TABLE = "openalex.common.contributor_roles_api"
HASH = "openalex.common.contributor_roles_api_hash"
HASH_EXPR = """xxhash64(CONCAT_WS('|',
    COALESCE(display_name, ''),
    COALESCE(description, ''),
    COALESCE(TO_JSON(ids), ''),
    COALESCE(TO_JSON(standard_terms), ''),
    COALESCE(CAST(works_count AS STRING), ''),
    COALESCE(CAST(cited_by_count AS STRING), '')
))"""

# COMMAND ----------

# Snapshot existing hashes for change detection
if spark.catalog.tableExists(TABLE):
    spark.sql(f"CREATE OR REPLACE TABLE {HASH} AS SELECT id, updated_date, {HASH_EXPR} AS content_hash FROM {TABLE}")
else:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {HASH} (id STRING, updated_date TIMESTAMP, content_hash BIGINT)")
print("Hash snapshot complete")

# COMMAND ----------

# Rebuild contributor_roles_api. works_count follows the filter the record links to
# (authorships.contributor_roles.id: works where any author has the role, each work once) and is
# core-corpus only (is_xpac IS NOT TRUE), as in sync_study_designs. Until the first End 2 End that
# carries the field, authorships have no contributor_roles: counts are 0 instead of failing the job.
vocab = spark.createDataFrame(
    [(s, cr.DISPLAY_NAME[s], cr.DESCRIPTION[s], cr.credit_url(s),
      [dict(zip(("vocabulary", "term", "url", "match"), t)) for t in cr.STANDARD_TERMS[s]]) for s in cr.ROLES],
    "slug STRING, display_name STRING, description STRING, credit_url STRING, "
    "standard_terms ARRAY<STRUCT<vocabulary: STRING, term: STRING, url: STRING, match: STRING>>",
)
vocab.createOrReplaceTempView("contributor_role_vocab")

authorship_fields = spark.table("openalex.works.openalex_works").schema["authorships"].dataType.elementType.fieldNames()
if "contributor_roles" in authorship_fields:
    counts_sql = """
        SELECT role_id AS id, COUNT(*) AS works_count, SUM(cited_by_count) AS cited_by_count
        FROM (
            SELECT DISTINCT w.id AS work_id, r.id AS role_id, w.cited_by_count
            FROM openalex.works.openalex_works w
            LATERAL VIEW explode(w.authorships) AS a
            LATERAL VIEW explode(a.contributor_roles) AS r
            WHERE w.is_xpac IS NOT TRUE
              AND NOT openalex.common.is_hidden_work(TO_JSON(w.parent_works))  -- oxjob #2724: hidden pieces count toward no entity
        )
        GROUP BY role_id"""
else:
    print("openalex_works authorships have no contributor_roles yet: counts are 0")
    counts_sql = "SELECT CAST(NULL AS STRING) AS id, CAST(0 AS BIGINT) AS works_count, CAST(0 AS BIGINT) AS cited_by_count WHERE FALSE"

spark.sql(f"""
CREATE OR REPLACE TABLE {TABLE} AS
WITH counts AS ({counts_sql})
SELECT
    CONCAT('{cr.ID_PREFIX}', v.slug) AS id,
    v.display_name,
    v.description,
    v.standard_terms,
    named_struct('openalex', CONCAT('{cr.ID_PREFIX}', v.slug), 'credit', v.credit_url) AS ids,
    COALESCE(c.works_count, 0) AS works_count,
    COALESCE(c.cited_by_count, 0) AS cited_by_count,
    CASE WHEN v.slug IN ({", ".join(f"'{r}'" for r in cr.TRIAL_ROLES)}) THEN CAST(NULL AS STRING)
         ELSE CONCAT('https://api.openalex.org/works?filter=authorships.contributor_roles.id:', v.slug) END AS works_api_url,
    CASE WHEN v.slug IN ({", ".join(f"'{r}'" for r in cr.TRIAL_ROLES)}) THEN TIMESTAMP '2026-12-11 00:00:00'
         ELSE TIMESTAMP '2026-11-19 00:00:00' END AS created_date,
    CAST(NULL AS TIMESTAMP) AS updated_date
FROM contributor_role_vocab v
LEFT JOIN counts c ON c.id = CONCAT('{cr.ID_PREFIX}', v.slug)
""")
display(spark.table(TABLE).select("id", "display_name", "works_count"))

# COMMAND ----------

# Set updated_date based on content hash comparison
spark.sql(f"""
WITH new_hashes AS (SELECT id, {HASH_EXPR} AS content_hash FROM {TABLE})
MERGE INTO {TABLE} AS target
USING (
    SELECT n.id,
        CASE
            WHEN p.id IS NULL THEN DATE_TRUNC('SECOND', CURRENT_TIMESTAMP())
            WHEN n.content_hash <> p.content_hash THEN DATE_TRUNC('SECOND', CURRENT_TIMESTAMP())
            ELSE p.updated_date
        END AS new_updated_date
    FROM new_hashes n
    LEFT JOIN {HASH} p ON n.id = p.id
) AS source
ON target.id = source.id
WHEN MATCHED THEN UPDATE SET target.updated_date = source.new_updated_date
""")

# COMMAND ----------

from elasticsearch import Elasticsearch, helpers  # noqa: E402
import logging  # noqa: E402

logging.basicConfig(level=logging.WARNING, format='[%(asctime)s]: %(message)s')
log = logging.getLogger(__name__)

ELASTIC_URL = dbutils.secrets.get(scope="elastic", key="elastic_url")
INDEX_NAME = "contributor-roles-v1"

# standard_terms: displayed, not searched (as author-types-v1 and work-relationships-v1).
STANDARD_TERMS_MAPPING = {
    "properties": {
        "vocabulary": {"type": "keyword"},
        "term": {"type": "keyword"},
        "url": {"type": "keyword", "index": False},
        "match": {"type": "keyword"},             # the SKOS mapping level, as work-relationships (oxjob #3261)
    }
}

# Created here on first run; shape copied from study-designs-v1, plus the ids object.
INDEX_BODY = {
    "settings": {
        "index": {
            "number_of_shards": 1,
            "number_of_replicas": 1,
            "refresh_interval": "30s",
            "analysis": {
                "normalizer": {"lower": {"filter": ["lowercase"]}},
                "analyzer": {
                    "search_analyzer": {
                        "filter": ["lowercase", "kstem", "stop"],
                        "tokenizer": "standard",
                    }
                },
            },
        }
    },
    "mappings": {
        "properties": {
            "id": {
                "type": "keyword",
                "fields": {"lower": {"type": "keyword", "normalizer": "lower"}},
            },
            "display_name": {
                "type": "text",
                "analyzer": "search_analyzer",
                "fields": {
                    "autocomplete": {
                        "type": "search_as_you_type",
                        "doc_values": False,
                        "max_shingle_size": 2,
                    },
                    "keyword": {"type": "keyword"},
                },
            },
            "description": {"type": "text", "analyzer": "search_analyzer"},
            "standard_terms": STANDARD_TERMS_MAPPING,
            "ids": {
                "properties": {
                    "openalex": {"type": "keyword"},
                    "credit": {"type": "keyword"},
                }
            },
            "works_count": {"type": "long"},
            "cited_by_count": {"type": "long"},
            "works_api_url": {"type": "keyword", "index": False},
            "created_date": {"type": "date"},
            "updated_date": {"type": "date"},
        }
    },
}

client = Elasticsearch(hosts=[ELASTIC_URL], max_retries=3, request_timeout=180)
try:
    if not client.indices.exists(index=INDEX_NAME):
        client.indices.create(index=INDEX_NAME, body=INDEX_BODY)
        print(f"Created index {INDEX_NAME} with explicit mapping")
    else:
        # oxjob #2075 D11: standard_terms joined the records after the index was created; adding a field is allowed
        # (standard_terms.match, oxjob #3261, too)
        client.indices.put_mapping(index=INDEX_NAME, properties={"standard_terms": STANDARD_TERMS_MAPPING})
    rows = [r.asDict(True) for r in spark.table(TABLE).collect()]   # twenty-one rows
    actions = [{"_op_type": "index", "_index": INDEX_NAME, "_id": r["id"], "_source": r} for r in rows]
    ok, errors = helpers.bulk(client, actions, raise_on_error=False)
    if errors:
        raise RuntimeError(f"{len(errors)} documents failed to index: {errors[:3]}")
    client.indices.refresh(index=INDEX_NAME)
    live_ids = {r["id"] for r in rows}
    hits = client.search(index=INDEX_NAME, size=1000, _source=False, query={"match_all": {}})["hits"]["hits"]
    stale = [h["_id"] for h in hits if h["_id"] not in live_ids]
    for doc_id in stale:
        client.delete(index=INDEX_NAME, id=doc_id)
    print(f"Indexed {ok} documents to {INDEX_NAME}; deleted {len(stale)} stale")
finally:
    client.close()
