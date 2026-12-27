# Databricks notebook source
# MAGIC %md
# MAGIC ### Mapping for `acknowledgements` and `acknowledgements_full` on works (oxjob #2090). One-off, run BEFORE the first night whose sync writes the fields, and on a rebuild target before its load.
# MAGIC
# MAGIC `acknowledgements` is what the API serves: `{text, license}`, openly licensed copies only, text not indexed.
# MAGIC `acknowledgements_full` is every acknowledgement text we hold, searched and never served. Adding a property is allowed on a
# MAGIC live index and re-indexes nothing, but a mapped field stays until the next rebuild. Re-running is safe: an identical mapping
# MAGIC is left alone, any other mapping of a field stops the run.
# MAGIC
# MAGIC Widget `index`: `works` (the alias: every index behind it) or a concrete rebuild target.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json
from elasticsearch import Elasticsearch

dbutils.widgets.text("index", "works")
TARGET = dbutils.widgets.get("index").strip()
SERVED = {"properties": {"text": {"type": "text", "index": False}, "license": {"type": "keyword"}}}

client = Elasticsearch(hosts=[dbutils.secrets.get(scope="elastic", key="elastic_url")], max_retries=3, request_timeout=180)
resolved = client.indices.resolve_index(name=TARGET)
indices = sorted({i["name"] for i in resolved.get("indices", [])}
                 | {n for a in resolved.get("aliases", []) for n in a.get("indices", [])})
assert indices, f"{TARGET} resolves to no index"
result = {}
for idx in indices:
    props = client.indices.get_mapping(index=idx)[idx]["mappings"]["properties"]
    # the searched field takes the live mapping of abstract: same analyzers, same sub-fields
    fields = {"acknowledgements_full": props["abstract"], "acknowledgements": SERVED}
    for field, want in fields.items():
        current = props.get(field)
        if current is None:
            client.indices.put_mapping(index=idx, properties={field: want})
            print(f"{idx}: added {field}")
        else:
            assert current == want, f"{idx}: {field} is already mapped as {current}; stop and compare"
            print(f"{idx}: {field} already mapped")
    props = client.indices.get_mapping(index=idx)[idx]["mappings"]["properties"]
    result[idx] = {f: props[f] for f in fields}
    print(idx, json.dumps(result[idx]))
client.close()
dbutils.notebook.exit(json.dumps(result))  # the run's output: each index's mapping of the fields
