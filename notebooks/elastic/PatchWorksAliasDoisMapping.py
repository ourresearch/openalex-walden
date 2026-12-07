# Databricks notebook source
# MAGIC %md
# MAGIC ### Mapping for `alias_dois` on works (oxjob #2957). One-off, run BEFORE the first night whose sync writes the field, and on a rebuild target before its load.
# MAGIC
# MAGIC `alias_dois` is internal (the API never serves it): the other DOIs a registry gives the publication a work holds
# MAGIC (`openalex.works.doi_aliases`; the EU Publications Office registers one DOI per language version and per format),
# MAGIC as full lowercase `https://doi.org/` URLs. The API's doi filter and the `/works/doi:` index fallback query it with
# MAGIC lowercase values; the index's `lower` normalizer makes any case match anyway (a normalizer can't be added to a
# MAGIC mapped field later). sync_works writes it only when every index behind its write target
# MAGIC maps it as keyword, so the field never gets a dynamic `text` mapping (the oxjob #1901 trap). Adding a property is
# MAGIC allowed on a live index; nothing is re-indexed here. Re-running is safe: an identical mapping is left alone, any
# MAGIC other mapping of the field stops the run. IndexRebuild copies the live mapping, so a rebuild keeps it.
# MAGIC
# MAGIC Widget `index`: `works` (the alias: every index behind it) or a concrete rebuild target such as `works-v43`.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json
from elasticsearch import Elasticsearch

dbutils.widgets.text("index", "works")
TARGET = dbutils.widgets.get("index").strip()
FIELD = "alias_dois"
MAPPING = {"type": "keyword", "normalizer": "lower"}  # the normalizer locations_full.doi.lower uses

client = Elasticsearch(hosts=[dbutils.secrets.get(scope="elastic", key="elastic_url")], max_retries=3, request_timeout=180)
resolved = client.indices.resolve_index(name=TARGET)
indices = sorted({i["name"] for i in resolved.get("indices", [])}
                 | {n for a in resolved.get("aliases", []) for n in a.get("indices", [])})
assert indices, f"{TARGET} resolves to no index"
result = {}
for idx in indices:
    props = client.indices.get_mapping(index=idx)[idx]["mappings"]["properties"]
    assert "ids" in props and "locations_full" in props, f"{idx} does not look like a works index"
    lower = client.indices.get_settings(index=idx)[idx]["settings"]["index"].get("analysis", {}).get("normalizer", {})
    assert "lower" in lower, f"{idx} has no 'lower' normalizer"
    current = props.get(FIELD)
    if current is None:
        client.indices.put_mapping(index=idx, properties={FIELD: MAPPING})
        print(f"{idx}: added {FIELD}")
    else:
        assert current == MAPPING, f"{idx}: {FIELD} is already mapped as {current}; stop and compare"
        print(f"{idx}: {FIELD} already mapped")
    result[idx] = client.indices.get_mapping(index=idx)[idx]["mappings"]["properties"][FIELD]
    print(idx, json.dumps(result[idx]))
client.close()
dbutils.notebook.exit(json.dumps(result))  # the run's output: each index's mapping of the field
