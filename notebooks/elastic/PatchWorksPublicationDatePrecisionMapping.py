# Databricks notebook source
# MAGIC %md
# MAGIC ### Mapping for `publication_date_precision` on works (oxjob #1709, policy ruling D19). One-off, run BEFORE the first night whose sync writes the field, and on a rebuild target before its load.
# MAGIC
# MAGIC `publication_date_precision` (day, month or year; absent when we can't tell) is a keyword with a `lower`
# MAGIC sub-field, the house shape of `indexed_in`, so elastic-api's term filter (which reads `<field>.lower`) and group_by
# MAGIC both work. Without this PUT, dynamic mapping would make it `text` and every filter would match nothing (the oxjob #1901
# MAGIC trap). Adding a property is allowed on a live index; nothing is re-indexed here. Re-running is safe: an identical
# MAGIC mapping is left alone, any other mapping of the field stops the run.
# MAGIC
# MAGIC Widget `index`: `works` (the alias: every index behind it) or a concrete rebuild target such as `works-v43`.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json
from elasticsearch import Elasticsearch

dbutils.widgets.text("index", "works")
TARGET = dbutils.widgets.get("index").strip()
FIELD = "publication_date_precision"
HOUSE = {"type": "keyword", "fields": {"lower": {"type": "keyword", "normalizer": "lower"}}}

client = Elasticsearch(hosts=[dbutils.secrets.get(scope="elastic", key="elastic_url")], max_retries=3, request_timeout=180)
resolved = client.indices.resolve_index(name=TARGET)
indices = sorted({i["name"] for i in resolved.get("indices", [])}
                 | {n for a in resolved.get("aliases", []) for n in a.get("indices", [])})
assert indices, f"{TARGET} resolves to no index"
result = {}
for idx in indices:
    props = client.indices.get_mapping(index=idx)[idx]["mappings"]["properties"]
    assert props.get("indexed_in") == HOUSE, f"{idx}: indexed_in is {props.get('indexed_in')}; the house shape moved, stop"
    current = props.get(FIELD)
    if current is None:
        client.indices.put_mapping(index=idx, properties={FIELD: HOUSE})
        print(f"{idx}: added {FIELD}")
    else:
        assert current == HOUSE, f"{idx}: {FIELD} is already mapped as {current}; stop and compare"
        print(f"{idx}: {FIELD} already mapped")
    result[idx] = client.indices.get_mapping(index=idx)[idx]["mappings"]["properties"][FIELD]
    print(idx, json.dumps(result[idx]))
client.close()
dbutils.notebook.exit(json.dumps(result))  # the run's output: each index's mapping of the field
