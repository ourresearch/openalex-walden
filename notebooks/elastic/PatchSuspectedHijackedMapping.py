# Databricks notebook source
# MAGIC %md
# MAGIC ### Mapping for `is_suspected_hijacked` (oxjob #2600). One-off, run BEFORE the first sync that writes the field, and on a rebuild target before its load.
# MAGIC
# MAGIC Sources: a boolean at the top level. Works: a boolean in the source object of `primary_location`, `best_oa_location`,
# MAGIC `locations` and `locations_full` (the last two must stay mapped alike: sync_works refuses to run otherwise). Every
# MAGIC path that maps `is_core` gets the new field beside it, so the set of paths follows the live mapping. Adding a
# MAGIC property is allowed on a live index; nothing is re-indexed. Re-running is safe: an identical mapping is left alone,
# MAGIC any other mapping of the field stops the run.
# MAGIC
# MAGIC Widget `index`: `sources`, `works` (aliases: every index behind them) or a concrete rebuild target.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json
from elasticsearch import Elasticsearch

dbutils.widgets.text("index", "sources,works")
TARGETS = [t.strip() for t in dbutils.widgets.get("index").split(",") if t.strip()]
FIELD, SIBLING = "is_suspected_hijacked", "is_core"
BOOL = {"type": "boolean"}

client = Elasticsearch(hosts=[dbutils.secrets.get(scope="elastic", key="elastic_url")], max_retries=3, request_timeout=180)


def sibling_paths(props, prefix=()):
    """Every object path whose properties hold is_core (the field goes beside it)."""
    for name, spec in props.items():
        sub = spec.get("properties")
        if sub is None:
            continue
        if SIBLING in sub:
            yield prefix + (name,), sub
        yield from sibling_paths(sub, prefix + (name,))


def nest(path, leaf):
    body = leaf
    for name in reversed(path):
        body = {name: {"properties": body}}
    return body


result = {}
for target in TARGETS:
    resolved = client.indices.resolve_index(name=target)
    indices = sorted({i["name"] for i in resolved.get("indices", [])}
                     | {n for a in resolved.get("aliases", []) for n in a.get("indices", [])})
    assert indices, f"{target} resolves to no index"
    for idx in indices:
        props = client.indices.get_mapping(index=idx)[idx]["mappings"]["properties"]
        paths = [((), props)] if SIBLING in props else []
        paths += list(sibling_paths(props))
        assert paths, f"{idx}: no {SIBLING} anywhere; stop and look"
        for path, sub in paths:
            label = ".".join(path + (FIELD,))
            assert sub[SIBLING].get("type") == "boolean", f"{idx}: {'.'.join(path + (SIBLING,))} is {sub[SIBLING]}; stop"
            current = sub.get(FIELD)
            if current is None:
                client.indices.put_mapping(index=idx, properties=nest(path, {FIELD: BOOL}) if path else {FIELD: BOOL})
                print(f"{idx}: added {label}")
            else:
                assert current == BOOL, f"{idx}: {label} is already mapped as {current}; stop and compare"
                print(f"{idx}: {label} already mapped")
            result.setdefault(idx, []).append(label)
        after = client.indices.get_mapping(index=idx)[idx]["mappings"]["properties"]
        if "locations" in after and "locations_full" in after:
            assert after["locations"] == after["locations_full"], f"{idx}: locations and locations_full differ after the PUT"
client.close()
print(json.dumps(result, indent=1))
dbutils.notebook.exit(json.dumps(result))  # the run's output: each index's new paths
