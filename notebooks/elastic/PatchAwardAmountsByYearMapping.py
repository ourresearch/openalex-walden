# Databricks notebook source
# MAGIC %md
# MAGIC ### Amounts by year on grants (oxjob #2326 decision 6). One-off, run BEFORE the first Nightly Grants night that serves them.
# MAGIC
# MAGIC Maps `amounts_by_year` on awards-v4 as `nested` (like `recipient_countries`): one object per funded year record,
# MAGIC `{year: integer, amount: double, currency: keyword, funder_award_id: keyword}`. Nested keeps each year paired with its own
# MAGIC amount, so a later filter or sum per year needs no reindex. Without this PUT, dynamic mapping would make the list an
# MAGIC object, `amount` a 32-bit float (3,153,750.0 is a float to the guesser) and the yearly number text; Nightly Grants' sync
# MAGIC refuses to write until the four fields are mapped as below (lib/sync_awards.py AWARD_FIELD_MAPPINGS).
# MAGIC
# MAGIC Adding a field to a live index is allowed; nothing is re-indexed here. NIH project records pick it up as Nightly Grants
# MAGIC re-sends each one whose list is new. A mapping cannot be taken back without a reindex; an unused one costs nothing.
# MAGIC A re-run is a no-op.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json
from elasticsearch import Elasticsearch

ELASTIC_URL = dbutils.secrets.get(scope="elastic", key="elastic_url")
AWARDS_INDEX, FIELD = "awards-v4", "amounts_by_year"
WANT = {"type": "nested", "properties": {"year": {"type": "integer"}, "amount": {"type": "double"},
                                         "currency": {"type": "keyword"}, "funder_award_id": {"type": "keyword"}}}
client = Elasticsearch(hosts=[ELASTIC_URL], max_retries=3, request_timeout=180)

current = client.indices.get_mapping(index=AWARDS_INDEX)[AWARDS_INDEX]["mappings"]["properties"]
assert current.get(FIELD) in (None, WANT), f"awards-v4 already maps {FIELD} differently: {json.dumps(current.get(FIELD))}; stop"
print(json.dumps({"properties": {FIELD: WANT}}, indent=2))
client.indices.put_mapping(index=AWARDS_INDEX, body={"properties": {FIELD: WANT}})

# COMMAND ----------

after = client.indices.get_mapping(index=AWARDS_INDEX)[AWARDS_INDEX]["mappings"]["properties"]
assert after[FIELD] == WANT, f"awards-v4 does not match after the PUT: {json.dumps(after[FIELD])}"
print("mapped on", AWARDS_INDEX, json.dumps(after[FIELD]))
