# Databricks notebook source
# MAGIC %md
# MAGIC ### Proposal links on grants (oxjob #2933). One-off, run BEFORE the first Nightly Grants night that serves them.
# MAGIC
# MAGIC Maps the proposals list (its name is lib/award_proposals.py FIELD) on awards-v4 as an object of four keywords:
# MAGIC `{url, work_id, source, asserted_by}`. The API's `has_proposal` filter is an exists query on `proposals.url`. Without this PUT,
# MAGIC dynamic mapping would make each leaf `text` with a `.keyword` copy; Nightly Grants' sync refuses to write until the four
# MAGIC fields are mapped as below (lib/sync_awards.py PROPOSALS_FIELD_MAPPINGS) once config `award_proposals` is on.
# MAGIC
# MAGIC Adding a field to a live index is allowed; nothing is re-indexed here. The ~150 awards with a proposal pick it up as Nightly
# MAGIC Grants re-sends each one whose list is new. A mapping cannot be taken back without a reindex; an unused one costs nothing.
# MAGIC A re-run is a no-op.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json, os, sys
from elasticsearch import Elasticsearch

sys.path.insert(0, os.path.join(os.getcwd(), "..", "awards", "nightly_grants", "lib"))
from award_proposals import FIELD

ELASTIC_URL = dbutils.secrets.get(scope="elastic", key="elastic_url")
AWARDS_INDEX = "awards-v4"
WANT = {"properties": {leaf: {"type": "keyword"} for leaf in ("asserted_by", "source", "url", "work_id")}}
client = Elasticsearch(hosts=[ELASTIC_URL], max_retries=3, request_timeout=180)

current = client.indices.get_mapping(index=AWARDS_INDEX)[AWARDS_INDEX]["mappings"]["properties"]
assert current.get(FIELD) in (None, WANT), f"awards-v4 already maps {FIELD} differently: {json.dumps(current.get(FIELD))}; stop"
print(json.dumps({"properties": {FIELD: WANT}}, indent=2))
client.indices.put_mapping(index=AWARDS_INDEX, body={"properties": {FIELD: WANT}})

# COMMAND ----------

after = client.indices.get_mapping(index=AWARDS_INDEX)[AWARDS_INDEX]["mappings"]["properties"]
assert after[FIELD] == WANT, f"awards-v4 does not match after the PUT: {json.dumps(after[FIELD])}"
print("mapped on", AWARDS_INDEX, FIELD, json.dumps(after[FIELD]))
