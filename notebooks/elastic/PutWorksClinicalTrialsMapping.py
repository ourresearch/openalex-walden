# Databricks notebook source
# MAGIC %md
# MAGIC # Map works' clinical-trials fields (oxjob #3261, Launch B)
# MAGIC Adds `clinical_trials` (nested: id, registration_numbers, reports_results) and `cited_by_clinical_trial_count` to every
# MAGIC index behind the `works` alias, generated from the trials contract's `works_side` entries
# MAGIC (`notebooks/clinical_trials/index/trials_mapping.py`). Run it, with `apply=true`, before the first End 2 End that
# MAGIC builds the fields: the works index maps unknown fields dynamically, which would make them text for good, and
# MAGIC sync_works sends them only once this mapping is in place. Adding fields to a mapping cannot be undone, but unused
# MAGIC fields cost nothing: if the launch is called off, they stay empty. `apply=false` (the default) prints the plan.
# MAGIC
# MAGIC It also counts the works the End 2 End will re-stamp for the fields, and refuses (with `apply` either way) when
# MAGIC that is over 1.2 x `expected_works` (#3259's measured number of works with trial links). Only works with a link or
# MAGIC a citing trial stamp: the content hash leaves out an empty list and a zero count (CreateWorksEnriched cell 37), and
# MAGIC a work that loses every link stamps because its hash had them. Guardrails' 7.5M line is the backstop, not the plan.
# MAGIC
# MAGIC First it checks that the contract, the released links and CreateWorksBase's empty columns (in this checkout) have one
# MAGIC shape: CreateWorksEnriched joins the links over those columns, and the End 2 End would stop on a difference.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json, os, re, sys

dbutils.widgets.text("apply", "false")
dbutils.widgets.text("alias", "works")
dbutils.widgets.text("expected_works", "")                  # required: #3259's count of works with trial links
RELEASED = "openalex.clinical_trials.work_clinical_trials_release"
dbutils.widgets.text("links_table", RELEASED)               # another table only to rehearse
LINKS = dbutils.widgets.get("links_table")
assert dbutils.widgets.get("apply").lower() != "true" or LINKS == RELEASED, "apply reads the released links"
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

types = tm.works_side_types(fields)
shape = lambda df: {f.name: f.dataType.simpleString() for f in df.schema if f.name != "work_id"}
released = shape(spark.table(LINKS))
base = "".join("".join(c["source"]) for c in json.load(open(os.path.join(os.path.dirname(os.getcwd()), "end2end", "CreateWorksBase.ipynb")))["cells"] if c["cell_type"] == "code")
seeds = [m for c in types for m in re.findall(r"CAST\(\s*(?:ARRAY\(\)|0) AS [^()]+\) AS " + c + r"\b", base)]
assert len(seeds) == len(types), f"CreateWorksBase: {len(seeds)} empty trials columns found, {len(types)} expected"
seeded = shape(spark.sql("SELECT " + ", ".join(seeds)))
assert types == released == seeded, f"SHAPES_DIFFER: contract {types}; released links {released}; CreateWorksBase {seeded}"

# COMMAND ----------

# The works this change re-stamps: those whose hashed form gains or loses the fields. The served works' current
# clinical_trials (none before the first End 2 End that carries them) against the release the End 2 End will read.
expected_works = int(dbutils.widgets.get("expected_works"))
has_col = "clinical_trials" in spark.table("openalex.works.openalex_works").columns
now = ("SELECT id AS work_id, TO_JSON(clinical_trials) ct, cited_by_clinical_trial_count n FROM openalex.works.openalex_works "
       "WHERE SIZE(clinical_trials) > 0 OR cited_by_clinical_trial_count > 0") if has_col else \
      "SELECT CAST(NULL AS BIGINT) work_id, CAST(NULL AS STRING) ct, CAST(NULL AS INT) n WHERE FALSE"
r = spark.sql(f"""
WITH rel AS (SELECT work_id, TO_JSON(clinical_trials) ct, cited_by_clinical_trial_count n
             FROM {LINKS}
             WHERE SIZE(clinical_trials) > 0 OR cited_by_clinical_trial_count > 0),
     cur AS ({now})
SELECT count(*) AS stamps, count_if(cur.work_id IS NULL) AS gain, count_if(rel.work_id IS NULL) AS lose
FROM rel FULL OUTER JOIN cur ON rel.work_id = cur.work_id
WHERE NOT (rel.ct <=> cur.ct) OR NOT (rel.n <=> cur.n)""").collect()[0]
print(f"re-stamps: {r.stamps:,} ({r.gain:,} gain links, {r.lose:,} lose them); expected about {expected_works:,}")
assert r.stamps <= 1.2 * expected_works, f"STAMPS_OVER_PLAN: {r.stamps:,} > 1.2 x {expected_works:,}. Stop and find out why."

# COMMAND ----------

def flat(props):
    return tm.flatten(props)

expected = flat(add)
for index in indices:
    live = es.indices.get_mapping(index=index)[index]["mappings"].get("properties", {})
    have = {k: v for k, v in live.items() if k in add}
    if have:
        assert flat(have) == expected, f"{index}: already maps these fields differently: {flat(have)}. Stop: a reindex is needed."
        print(index, "already mapped, nothing to do")
        continue
    if dbutils.widgets.get("apply").lower() == "true":
        es.indices.put_mapping(index=index, properties=add)
        live = es.indices.get_mapping(index=index)[index]["mappings"]["properties"]
        assert flat({k: live[k] for k in add}) == expected, f"{index}: mapping after PUT differs: {flat({k: live[k] for k in add})}"
        print(index, "mapped and checked")
    else:
        print(index, "would map (apply=false)")
