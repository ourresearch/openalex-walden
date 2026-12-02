# Databricks notebook source
# MAGIC %md
# MAGIC ### Mapping for `citation_location` on works (oxjob #2755). One-off, run BEFORE the first night whose sync should write the field, and on a rebuild target before its load.
# MAGIC
# MAGIC `citation_location` (the location to cite) is the same struct as `primary_location`, so it gets `primary_location`'s live
# MAGIC mapping, copied from the same index. Without this PUT, dynamic mapping would make its strings `text` and every
# MAGIC `citation_location.*` filter would match nothing (the oxjob #1901 trap); sync_works therefore leaves the field out of every
# MAGIC document until each index behind its write target has it mapped exactly like `primary_location`. Adding a property is allowed
# MAGIC on a live index; nothing is re-indexed here, so works already in the index get the field only when they are next written
# MAGIC (a full sync or a rebuild). Re-running is safe: an identical mapping is left alone, any other mapping of the field stops the run.
# MAGIC
# MAGIC The run stops before any PUT if the index would pass its field limit (`index.mapping.total_fields.limit`).
# MAGIC
# MAGIC Widget `index`: `works` (the alias: every index behind it) or a concrete rebuild target such as `works-v43`.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json
from elasticsearch import Elasticsearch

dbutils.widgets.text("index", "works")
TARGET = dbutils.widgets.get("index").strip()
FIELD, LIKE = "citation_location", "primary_location"


def count_fields(props):
    """Every mapped field, objects and sub-fields included, as total_fields.limit counts them."""
    n = 0
    for p in props.values():
        n += 1 + len(p.get("fields") or {}) + count_fields(p.get("properties") or {})
    return n


client = Elasticsearch(hosts=[dbutils.secrets.get(scope="elastic", key="elastic_url")], max_retries=3, request_timeout=180)
resolved = client.indices.resolve_index(name=TARGET)
indices = sorted({i["name"] for i in resolved.get("indices", [])}
                 | {n for a in resolved.get("aliases", []) for n in a.get("indices", [])})
assert indices, f"{TARGET} resolves to no index"

todo = []
for idx in indices:
    props = client.indices.get_mapping(index=idx)[idx]["mappings"]["properties"]
    house = props.get(LIKE)
    assert house and house.get("properties"), f"{idx}: {LIKE} is not an object field; stop"
    current = props.get(FIELD)
    if current is not None:
        assert current == house, f"{idx}: {FIELD} is already mapped differently from {LIKE}; stop and compare"
        print(f"{idx}: {FIELD} already mapped like {LIKE}")
        continue
    settings = client.indices.get_settings(index=idx, include_defaults=True, flat_settings=True)[idx]
    limit = int((settings.get("settings") or {}).get("index.mapping.total_fields.limit")
                or (settings.get("defaults") or {}).get("index.mapping.total_fields.limit") or 1000)
    have, add = count_fields(props), count_fields({FIELD: house})
    print(f"{idx}: {have} fields, {FIELD} adds {add}, limit {limit}")
    assert have + add <= limit, f"{idx}: {have} + {add} fields would pass the limit of {limit}; raise it first"
    todo.append((idx, house))

result = {}
for idx, house in todo:
    client.indices.put_mapping(index=idx, properties={FIELD: house})
for idx in indices:
    props = client.indices.get_mapping(index=idx)[idx]["mappings"]["properties"]
    assert props.get(FIELD) == props[LIKE], f"{idx}: {FIELD} did not end up like {LIKE}"
    result[idx] = count_fields({FIELD: props[FIELD]})
    print(f"{idx}: {FIELD} mapped like {LIKE} ({result[idx]} fields)")
client.close()
dbutils.notebook.exit(json.dumps(result))  # the run's output: fields mapped under citation_location, per index
