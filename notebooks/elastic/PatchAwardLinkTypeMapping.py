# Databricks notebook source
# MAGIC %md
# MAGIC ### Each award link's `link_type` (NIH "is part of", Kyle's rule of 7 Dec 2026). One-off, run BEFORE the first Nightly Grants night with config `parts.link_type` on.
# MAGIC
# MAGIC Maps `link_type` as a keyword under parent_awards, parent_awards_full, sub_awards and sub_awards_full on awards-v4, the way their `relationship`
# MAGIC is mapped. The API's `parent_awards.link_type` filter is a term query on it. Without this PUT, dynamic mapping would make it `text`; Nightly Grants'
# MAGIC sync refuses to write until it is mapped as below (lib/sync_awards.py LINK_TYPE_FIELD_MAPPINGS).
# MAGIC
# MAGIC Adding a field to a live index is allowed; nothing is re-indexed here. Linked awards pick it up as Nightly Grants re-sends each one.
# MAGIC A mapping cannot be taken back without a reindex; an unused one costs nothing. A re-run is a no-op.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json
from elasticsearch import Elasticsearch

ELASTIC_URL = dbutils.secrets.get(scope="elastic", key="elastic_url")
AWARDS_INDEX, ARRAYS, LIKE = "awards-v4", ("parent_awards", "parent_awards_full", "sub_awards", "sub_awards_full"), "relationship"
WANT = {"type": "keyword"}
client = Elasticsearch(hosts=[ELASTIC_URL], max_retries=3, request_timeout=180)

current = client.indices.get_mapping(index=AWARDS_INDEX)[AWARDS_INDEX]["mappings"]["properties"]
body = {"properties": {}}
for arr in ARRAYS:
    props = (current.get(arr) or {}).get("properties") or {}
    assert props.get(LIKE) == WANT, f"awards-v4 maps {arr}.{LIKE} as {json.dumps(props.get(LIKE))}, not a keyword; stop and compare"
    assert props.get("link_type") in (None, WANT), f"awards-v4 already maps {arr}.link_type differently: {json.dumps(props.get('link_type'))}; stop"
    # an array mapped nested keeps its type in the PUT; an object array has none
    body["properties"][arr] = {**({"type": current[arr]["type"]} if "type" in current[arr] else {}), "properties": {"link_type": WANT}}
print(json.dumps(body, indent=2))
client.indices.put_mapping(index=AWARDS_INDEX, body=body)

# COMMAND ----------

after = client.indices.get_mapping(index=AWARDS_INDEX)[AWARDS_INDEX]["mappings"]["properties"]
for arr in ARRAYS:
    assert after[arr]["properties"]["link_type"] == WANT, f"{arr}.link_type after the PUT: {json.dumps(after[arr]['properties'].get('link_type'))}"
print("mapped on", AWARDS_INDEX, ", ".join(f"{a}.link_type" for a in ARRAYS), "as keyword")
