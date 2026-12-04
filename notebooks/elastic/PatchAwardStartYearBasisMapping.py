# Databricks notebook source
# MAGIC %md
# MAGIC ### Start year read from the grant number, marked (IAMHRF item 5). One-off, run ONLY if the mark is chosen, BEFORE the first
# MAGIC Nightly Grants night with `"number_years": {"mark": true}`.
# MAGIC
# MAGIC Maps `start_year_basis` on awards-v4 as `keyword` ('grant_number' where Nightly Grants read the start year from the number,
# MAGIC absent elsewhere). Without this PUT dynamic mapping would type it `text`, and a later filter on it would need a reindex;
# MAGIC Nightly Grants' sync refuses to write while the mark is on and the field is not keyword (sync_awards.BASIS_MAPPING).
# MAGIC Adding a property to a live index is allowed; nothing is re-indexed here. A re-run is a no-op. Unmarked, nothing needs it.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json
from elasticsearch import Elasticsearch

ELASTIC_URL = dbutils.secrets.get(scope="elastic", key="elastic_url")
AWARDS_INDEX = "awards-v4"
FIELD, MAPPING = "start_year_basis", {"type": "keyword"}
client = Elasticsearch(hosts=[ELASTIC_URL], max_retries=3, request_timeout=180)

current = client.indices.get_mapping(index=AWARDS_INDEX)[AWARDS_INDEX]["mappings"]["properties"]
assert current.get(FIELD) in (None, MAPPING), f"awards-v4 already maps {FIELD} differently: {json.dumps(current.get(FIELD))}; stop"
client.indices.put_mapping(index=AWARDS_INDEX, body={"properties": {FIELD: MAPPING}})

# COMMAND ----------

after = client.indices.get_mapping(index=AWARDS_INDEX)[AWARDS_INDEX]["mappings"]["properties"]
assert after.get(FIELD) == MAPPING, f"awards-v4 maps {FIELD} as {after.get(FIELD)} after the PUT"
print("mapped", FIELD, "on", AWARDS_INDEX, "as", MAPPING)
