# Databricks notebook source
# MAGIC %md
# MAGIC ### Mapping for `has_ai_disclosure` and `ai_disclosure` on works (oxjob #2788). One-off, run BEFORE the first night whose sync writes the fields, and on a rebuild target before its load.
# MAGIC
# MAGIC `has_ai_disclosure` is a boolean. `ai_disclosure`, the work's own statement (up to ~100 words, on ~0.5M works), is `text`
# MAGIC with no keyword sub-field: it is served, not filtered on; indexed, so a search inside statements can come later without
# MAGIC a rebuild. Adding a property is allowed on a live index; nothing is re-indexed here. Re-running is safe: an identical
# MAGIC mapping is left alone, any other mapping of a field stops the run.
# MAGIC
# MAGIC Widget `index`: `works` (the alias: every index behind it) or a concrete rebuild target.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json
from elasticsearch import Elasticsearch

dbutils.widgets.text("index", "works")
TARGET = dbutils.widgets.get("index").strip()
FIELDS = {"has_ai_disclosure": {"type": "boolean"}, "ai_disclosure": {"type": "text"}}

client = Elasticsearch(hosts=[dbutils.secrets.get(scope="elastic", key="elastic_url")], max_retries=3, request_timeout=180)
resolved = client.indices.resolve_index(name=TARGET)
indices = sorted({i["name"] for i in resolved.get("indices", [])}
                 | {n for a in resolved.get("aliases", []) for n in a.get("indices", [])})
assert indices, f"{TARGET} resolves to no index"
result = {}
for idx in indices:
    props = client.indices.get_mapping(index=idx)[idx]["mappings"]["properties"]
    for field, want in FIELDS.items():
        current = props.get(field)
        if current is None:
            client.indices.put_mapping(index=idx, properties={field: want})
            print(f"{idx}: added {field}")
        else:
            assert current == want, f"{idx}: {field} is already mapped as {current}; stop and compare"
            print(f"{idx}: {field} already mapped")
    props = client.indices.get_mapping(index=idx)[idx]["mappings"]["properties"]
    result[idx] = {f: props[f] for f in FIELDS}
    print(idx, json.dumps(result[idx]))
client.close()
dbutils.notebook.exit(json.dumps(result))  # the run's output: each index's mapping of the fields
