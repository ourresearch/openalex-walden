# Databricks notebook source
# MAGIC %md
# MAGIC ### Mapping for `ids.isbn` on works (oxjob #3090). One-off, run BEFORE the first night whose sync writes the field, and on a rebuild target before its load.
# MAGIC
# MAGIC `ids.isbn` lists a book's ISBNs as ISBN-13 digits (`openalex_works.isbns`, built by CreateWorksBase's work_isbns
# MAGIC cell; served on books only). The API's `ids.isbn` filter normalises what users type (hyphens, ISBN-10) to the same
# MAGIC 13 digits, so a plain keyword is enough. The works index maps `ids` dynamically, so without this a first write would
# MAGIC map it as `text` (the oxjob #1901 trap); sync_works writes it only when every index behind its write target maps it as
# MAGIC keyword. Adding a property is allowed on a live index; nothing is re-indexed here. Re-running is safe: an identical
# MAGIC mapping is left alone, any other mapping of the field stops the run. IndexRebuild copies the live mapping, so a
# MAGIC rebuild keeps it.
# MAGIC
# MAGIC Widget `index`: `works` (the alias: every index behind it) or a concrete rebuild target such as `works-v43`.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json
from elasticsearch import Elasticsearch

dbutils.widgets.text("index", "works")
TARGET = dbutils.widgets.get("index").strip()
MAPPING = {"type": "keyword"}

client = Elasticsearch(hosts=[dbutils.secrets.get(scope="elastic", key="elastic_url")], max_retries=3, request_timeout=180)
resolved = client.indices.resolve_index(name=TARGET)
indices = sorted({i["name"] for i in resolved.get("indices", [])}
                 | {n for a in resolved.get("aliases", []) for n in a.get("indices", [])})
assert indices, f"{TARGET} resolves to no index"
result = {}
for idx in indices:
    props = client.indices.get_mapping(index=idx)[idx]["mappings"]["properties"]
    assert "ids" in props and "locations_full" in props, f"{idx} does not look like a works index"
    current = (props["ids"].get("properties") or {}).get("isbn")
    if current is None:
        client.indices.put_mapping(index=idx, properties={"ids": {"properties": {"isbn": MAPPING}}})
        print(f"{idx}: added ids.isbn")
    else:
        assert current == MAPPING, f"{idx}: ids.isbn is already mapped as {current}; stop and compare"
        print(f"{idx}: ids.isbn already mapped")
    result[idx] = client.indices.get_mapping(index=idx)[idx]["mappings"]["properties"]["ids"]["properties"]["isbn"]
    print(idx, json.dumps(result[idx]))
client.close()
dbutils.notebook.exit(json.dumps(result))  # the run's output: each index's mapping of the field
