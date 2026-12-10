# Databricks notebook source
# MAGIC %md
# MAGIC # Map works' clinical-trials fields (oxjob #3261, Launch B)
# MAGIC Adds `clinical_trials` (nested: id, registration_numbers, link_type) and `cited_by_clinical_trial_count` to every
# MAGIC index behind the `works` alias, generated from the trials contract's `works_side` entries
# MAGIC (`notebooks/clinical_trials/index/trials_mapping.py`). Run it, with `apply=true`, before the first End 2 End that
# MAGIC builds the fields: the works index maps unknown fields dynamically, which would make them text for good, and
# MAGIC sync_works sends them only once this mapping is in place. Adding fields to a mapping cannot be undone, but unused
# MAGIC fields cost nothing: if the launch is called off, they stay empty. `apply=false` (the default) prints the plan.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json, os, sys

dbutils.widgets.text("apply", "false")
dbutils.widgets.text("alias", "works")
sys.path.insert(0, os.path.join(os.path.dirname(os.getcwd()), "clinical_trials", "index"))
import trials_mapping as tm
from elasticsearch import Elasticsearch

fields, sha = tm.load_fields()
add = tm.works_side_mapping(fields)["properties"]
es = Elasticsearch(hosts=[dbutils.secrets.get(scope="elastic", key="elastic_url")], request_timeout=180, max_retries=3)
indices = sorted(es.indices.get_alias(name=dbutils.widgets.get("alias")).keys())
print("contract", sha[:12], "| indices", indices)
print(json.dumps(add, indent=1))

# COMMAND ----------

def flat(props):
    return tm.flatten(props)

expected = flat(add)
for index in indices:
    live = es.indices.get_mapping(index=index)[index]["mappings"].get("properties", {})
    have = {k: v for k, v in live.items() if k in add}
    if have:
        diff = [p for p, m in expected.items() if flat(have).get(p) != m]
        assert not diff, f"{index}: already maps these fields differently: {diff}. Stop: a reindex is needed."
        print(index, "already mapped, nothing to do")
        continue
    if dbutils.widgets.get("apply").lower() == "true":
        es.indices.put_mapping(index=index, properties=add)
        live = es.indices.get_mapping(index=index)[index]["mappings"]["properties"]
        diff = [p for p, m in expected.items() if flat({k: live[k] for k in add}).get(p) != m]
        assert not diff, f"{index}: mapping after PUT differs: {diff}"
        print(index, "mapped and checked")
    else:
        print(index, "would map (apply=false)")
