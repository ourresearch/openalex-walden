# Databricks notebook source
# MAGIC %md
# MAGIC ### Mapping for `current_institutions` on authors (oxjob #4071). One-off, run BEFORE the first Authors build that serves it.
# MAGIC
# MAGIC The same mapping as `last_known_institutions` on the live index, copied from there: keyword ids with a `lower` subfield
# MAGIC (what elastic-api's term filters query) and `display_name.autocomplete`. Without this PUT, dynamic mapping would make the
# MAGIC ids `text` and every filter on them would match nothing.
# MAGIC
# MAGIC Adding a property to a live index is allowed and re-indexes nothing; a mapping can't be removed again, and an unused one
# MAGIC is harmless. A re-run is a no-op.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json
from elasticsearch import Elasticsearch

dbutils.widgets.text("index_name", "authors-v23")   # the live index, as sync_authors
INDEX = dbutils.widgets.get("index_name")
client = Elasticsearch(hosts=[dbutils.secrets.get(scope="elastic", key="elastic_url")], max_retries=3, request_timeout=180)


def mapping_of(field):
    return client.indices.get_mapping(index=INDEX)[INDEX]["mappings"]["properties"].get(field)


wanted = mapping_of("last_known_institutions")
assert wanted["properties"]["lineage"]["fields"]["lower"]["type"] == "keyword", "last_known_institutions is not the shape we expect; stop"
assert mapping_of("current_institutions") in (None, wanted), "current_institutions is already mapped another way; stop and compare"
print(json.dumps(wanted, indent=2))
client.indices.put_mapping(index=INDEX, properties={"current_institutions": wanted})
assert mapping_of("current_institutions") == wanted
print(f"current_institutions mapped on {INDEX}")
