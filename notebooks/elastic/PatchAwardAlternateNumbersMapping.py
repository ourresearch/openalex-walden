# Databricks notebook source
# MAGIC %md
# MAGIC ### Old NIH numbers on grants (oxjob #2326, IAMHRF ask 3). One-off, run BEFORE the first Nightly Grants night that serves them.
# MAGIC
# MAGIC Maps the old-numbers list (its name is lib/nih_fold.py ALTERNATE_IDS) on awards-v4 exactly as `funder_award_id` is mapped (a copy of its live mapping, which must
# MAGIC be `keyword` with the house `.lower` copy under the index's `lower` normalizer). The API's `funder_award_id` filter reads both fields' `.lower` copies, so an old number such
# MAGIC as 5R01DE022069-03 finds its project in any case. Without this PUT, dynamic mapping would make the numbers `text` with no
# MAGIC `.lower`; Nightly Grants' sync refuses to write until both are mapped as below (lib/sync_awards.py ALTERNATE_IDS_FIELD_MAPPINGS).
# MAGIC
# MAGIC Adding a field to a live index is allowed; nothing is re-indexed here. NIH project records pick it up as Nightly Grants
# MAGIC re-sends each one whose list is new. A mapping cannot be taken back without a reindex; an unused one costs nothing.
# MAGIC A re-run is a no-op.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json, os, sys
from elasticsearch import Elasticsearch

sys.path.insert(0, os.path.join(os.getcwd(), "..", "awards", "nightly_grants", "lib"))
from nih_fold import ALTERNATE_IDS

ELASTIC_URL = dbutils.secrets.get(scope="elastic", key="elastic_url")
AWARDS_INDEX, FIELD, LIKE = "awards-v4", ALTERNATE_IDS, "funder_award_id"
client = Elasticsearch(hosts=[ELASTIC_URL], max_retries=3, request_timeout=180)

settings = client.indices.get_settings(index=AWARDS_INDEX)[AWARDS_INDEX]["settings"]["index"]
assert "lower" in settings.get("analysis", {}).get("normalizer", {}), "awards-v4 has no `lower` normalizer; stop"
current = client.indices.get_mapping(index=AWARDS_INDEX)[AWARDS_INDEX]["mappings"]["properties"]
# the new field reads exactly like the one the filter already reads: a copy of its mapping, which must have the shape the API needs
WANT = current.get(LIKE) or {}
lower = (WANT.get("fields") or {}).get("lower") or {}
assert WANT.get("type") == "keyword" and lower.get("type") == "keyword" and lower.get("normalizer") == "lower", \
    f"awards-v4 maps {LIKE} as {json.dumps(WANT)}, not keyword with a `lower`-normalized .lower; stop and compare"
assert current.get(FIELD) in (None, WANT), f"awards-v4 already maps {FIELD} differently: {json.dumps(current.get(FIELD))}; stop"
print(json.dumps({"properties": {FIELD: WANT}}, indent=2))
client.indices.put_mapping(index=AWARDS_INDEX, body={"properties": {FIELD: WANT}})

# COMMAND ----------

after = client.indices.get_mapping(index=AWARDS_INDEX)[AWARDS_INDEX]["mappings"]["properties"]
assert after[FIELD] == WANT, f"awards-v4 does not match after the PUT: {json.dumps(after[FIELD])}"
print("mapped on", AWARDS_INDEX, FIELD, json.dumps(after[FIELD]), "as", LIKE)
