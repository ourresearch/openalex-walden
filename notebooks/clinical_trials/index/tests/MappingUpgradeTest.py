# Databricks notebook source
# MAGIC %md
# MAGIC # Additive contract change on a live index (oxjob #3261)
# MAGIC Replays, on a throwaway index, what production does when a commit vendors a contract that only adds fields: an
# MAGIC index built and synced on the old contract; an observe run on the new contract passing without touching the
# MAGIC mapping; the first real sync on it putting the added fields (`trials_mapping.additive_patch`) so the mapping equals
# MAGIC the new contract's, then resending every document with the new fields stored and filterable; the strict mapping
# MAGIC still refusing an unknown field; a second sync sending and putting nothing; a drifted index still refused. With
# MAGIC `gold_table` set (a dev gold built on the new contract), a sample of it is synced into the same index first. Writes only
# MAGIC `openalex.oxjobs.ct3261_up_*` tables and the `*-upgradetest` indices, all dropped at the end.

# COMMAND ----------

# MAGIC %pip install elasticsearch==8.19.0

# COMMAND ----------

import json, os, sys, tempfile
HERE = os.getcwd()
sys.path.insert(0, os.path.dirname(HERE))
import trials_mapping as tm
import sync_clinical_trials as sct
from elasticsearch import Elasticsearch, BadRequestError
from pyspark.sql import functions as F

VOL = "/Volumes/openalex/oxjobs/data/clinical-trials-nightly-index-snapshot/"
dbutils.widgets.text("old_fields", "")       # empty: the new contract without ADDED, as if a commit had just added them
dbutils.widgets.text("new_fields", tm.FIELDS_PATH)
dbutils.widgets.text("golden", VOL + "golden51.ndjson")
dbutils.widgets.text("gold_table", "")
dbutils.widgets.text("gold_sample", "20000")
T = "openalex.oxjobs.ct3261_up_"
INDEX, ALIAS, REDIRECTS = "clinical-trials-upgradetest", "ct3261-upgradetest", "merge-clinical-trials-upgradetest"
assert INDEX.endswith("-upgradetest") and REDIRECTS.endswith("-upgradetest")
es = Elasticsearch(hosts=[dbutils.secrets.get(scope="elastic", key="elastic_url")], request_timeout=180)

LOAD = tm.load_fields
NEW_PATH, OLD_PATH = dbutils.widgets.get("new_fields"), dbutils.widgets.get("old_fields")
ADDED = ("secondary_ids", "masking", "conditions_mesh", "registrations[].license")
if not OLD_PATH:
    body = json.load(open(NEW_PATH))
    body["fields"] = [e for e in body["fields"] if not any(e["path"] == p or e["path"].startswith((p + ".", p + "[")) for p in ADDED)]
    OLD_PATH = os.path.join(tempfile.mkdtemp(), "fields_before.json")
    json.dump(body, open(OLD_PATH, "w"))
OLD, OLD_SHA = LOAD(OLD_PATH)
NEW, NEW_SHA = LOAD(NEW_PATH)
assert OLD_SHA != NEW_SHA, "the two contracts are the same file"


def use(path):
    """The sync reads the repo's contract through tm.load_fields(); point it at one of the two."""
    tm.load_fields = lambda p=path: LOAD(p)


CFG = {"mode": "elasticsearch", "api_table": T + "api", "aliases_table": T + "aliases", "entities_table": T + "entities",
       "lookup_table": T + "lookup",
       "runs_table": T + "sync_runs", "ledger_table": T + "ledger", "work_prefix": T + "sync_", "read_alias": ALIAS,
       "redirect_index": REDIRECTS, "write_redirects": True, "gold_run_id": "test",
       "secret_scope": "elastic", "secret_key": "elastic_url", "first_watermark": "2026-12-05 00:00:00",
       "delete_fuse": 0.05, "canary": "OPENALEX-CANARY-3257", "canary_nct": "NCT04381936"}
print("old contract", OLD_SHA[:12], "new contract", NEW_SHA[:12])

# COMMAND ----------

raw = spark.read.json(dbutils.widgets.get("golden"))


def gold(fields):
    """The golden trials as gold built on `fields`: its top-level columns, in contract order."""
    cols = tm.top_level_fields(fields)
    sel = ["CAST(id AS BIGINT) id"] + [f"`{c}`" for c in cols if c not in ("id", "updated_date", "created_date")] + \
          ["CAST(updated_date AS TIMESTAMP) updated_date", "CAST(created_date AS DATE) created_date", "'h' content_hash"]
    df, known = raw.selectExpr(*sel), {e["path"] for e in fields["fields"]}
    for e in NEW["fields"]:                                # a field the contract adds inside an array it already has
        top, _, leaf = e["path"].partition("[].")
        if leaf and "." not in leaf and e["path"] not in known and top in cols:
            df = df.withColumn(top, F.transform(top, lambda x: x.dropFields(leaf)))
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T + "api")


for t in ("sync_runs", "ledger"):
    spark.sql(f"DROP TABLE IF EXISTS {T}{t}")
for i in (INDEX, REDIRECTS):
    if es.indices.exists(index=i):
        es.indices.delete(index=i)
old_body = tm.build_mapping(OLD, OLD_SHA)
es.indices.create(index=INDEX, settings={**old_body["settings"], "number_of_replicas": 0}, mappings=old_body["mappings"])
es.indices.update_aliases(actions=[{"add": {"index": INDEX, "alias": ALIAS}}])
es.indices.create(index=REDIRECTS, mappings={"properties": {"id": {"type": "keyword"}, "merge_into_id": {"type": "keyword"}}})
gold(OLD)
spark.sql(f"CREATE OR REPLACE TABLE {T}entities AS SELECT id stable_id, 'ACTIVE' status, CAST(NULL AS BIGINT) redirect_to FROM {T}api "
          f"UNION ALL SELECT 999, 'REDIRECTED', 3")
spark.sql(f"CREATE OR REPLACE TABLE {T}aliases AS SELECT CAST(999 AS BIGINT) old_id, CAST(3 AS BIGINT) canonical_id")
spark.sql(f"CREATE OR REPLACE TABLE {T}lookup (registry STRING, number STRING, trial_id BIGINT, kind STRING)")

# COMMAND ----------

results = []


def check(name, ok, detail=""):
    results.append((name, bool(ok), detail))
    print(("PASS " if ok else "FAIL ") + name, detail)


def step(name, expect_error=None, mode="elasticsearch", **over):
    """One sync on the contract use() selected, with gold claiming that same contract."""
    try:
        _, counts = sct.run(spark, dbutils, {**CFG, "mode": mode, **over}, name, tm.load_fields()[1])
        err = None
    except sct.SyncError as e:
        counts, err = {}, str(e)
    ok = (err is None) if expect_error is None else (err is not None and err.startswith(expect_error))
    check(name, ok, err or json.dumps(counts))
    return counts


def live():
    return es.indices.get_mapping(index=INDEX)[INDEX]["mappings"]


new_mappings = tm.build_mapping(NEW, NEW_SHA)["mappings"]
want_added = sorted(set(tm.flatten(new_mappings["properties"])) - set(tm.flatten(old_body["mappings"]["properties"])))
print("fields the new contract adds:", want_added)

use(OLD_PATH)
c = step("1 first load on the old contract")
check("1 counts", c.get("upserts") == 51 and c.get("index_docs") == 51, c)

use(NEW_PATH)
gold(NEW)
_, added, refusals = tm.additive_patch(live(), new_mappings)
check("2a the change is additive", not refusals and added == want_added, f"added {added} refusals {refusals}")
c = step("2b observe on the new contract passes and puts nothing", mode="observe")
d = tm.mapping_diff(live(), old_body["mappings"])
check("2c mapping still the old contract's", not d, d[:5])

c = step("3 sync on the new contract puts the fields, then resends")
d = tm.mapping_diff(live(), new_mappings)
check("3 mapping equals the new contract's", not d and c.get("mapping_paths_added") == len(want_added), (d[:5], c))
check("4 every document resent", c.get("upserts") == 51 and c.get("index_docs") == 51, c)
new_tops = [f for f in tm.top_level_fields(NEW) if f not in tm.top_level_fields(OLD)]
g = {r.id: r.asDict(recursive=True) for r in spark.table(T + "api").select("id", *new_tops).collect()}
stored = {int(h["_id"].rsplit("R", 1)[1]): h["_source"] for h in
          es.search(index=INDEX, size=100, query={"match_all": {}}, source=new_tops)["hits"]["hits"]}
same = [rid for rid in g if all(stored[rid].get(f) == g[rid][f] for f in new_tops)]
check("4 new fields stored as gold has them", len(same) == 51, f"{len(same)} of 51 equal; fields {new_tops}")
if "secondary_ids" in new_tops:
    rid = next(r for r in g if g[r]["secondary_ids"])
    sid = g[rid]["secondary_ids"][0]
    hits = es.search(index=INDEX, query={"term": {"secondary_ids.lower": sid.lower()}}, source=False)["hits"]["hits"]
    check("4 filter on secondary_ids", f"https://openalex.org/R{rid}" in [h["_id"] for h in hits], f"{sid} -> {[h['_id'] for h in hits]}")
if "masking" in new_tops:
    aggs = es.search(index=INDEX, size=0, aggs={"m": {"terms": {"field": "masking"}}})["aggregations"]["m"]["buckets"]
    want = sorted({r["masking"] for r in g.values() if r["masking"] is not None})
    check("4 group by masking", sorted(b["key"] for b in aggs) == want, aggs)
if "conditions_mesh" in new_tops:
    rid = next(r for r in g if g[r]["conditions_mesh"])
    ui = g[rid]["conditions_mesh"][0]["descriptor_ui"]
    n = es.count(index=INDEX, query={"term": {"conditions_mesh.descriptor_ui.lower": ui.lower()}})["count"]
    want = sum(1 for r in g.values() if any(m["descriptor_ui"] == ui for m in (r["conditions_mesh"] or [])))
    check("4 filter on conditions_mesh.descriptor_ui", n == want and n > 0, f"{ui}: {n} vs gold {want}")
try:
    es.index(index=INDEX, id="strict-probe", document={"id": "strict-probe", "sponsors": [{"raw_institution_name": "x", "note": "prose"}]})
    check("5 strict mapping refuses an unknown leaf", False, "indexed")
    es.delete(index=INDEX, id="strict-probe", refresh=True)
except BadRequestError as e:
    check("5 strict mapping refuses an unknown leaf", "strict_dynamic_mapping_exception" in str(e), str(e)[:160])
c = step("6 second sync sends nothing and puts nothing")
check("6 counts", c.get("upserts") == 0 and c.get("index_docs") == 51 and "mapping_paths_added" not in c, c)

# COMMAND ----------

# a sample of a dev gold built on the new contract, into the same index (the 51 golden trials leave as GONE)
gt, n = dbutils.widgets.get("gold_table"), int(dbutils.widgets.get("gold_sample"))
if gt:
    flag = " OR ".join([f"size(`{f}`) > 0" if f != "masking" else "masking IS NOT NULL" for f in new_tops]) or "true"
    # half with a new field filled, half at random (ids picked first: gold's `ids` map can't go through a set operation)
    spark.sql(f"""CREATE OR REPLACE TABLE {T}api_dev AS SELECT g.* FROM {gt} g WHERE g.id IN (
        SELECT id FROM (SELECT id FROM {gt} WHERE {flag} ORDER BY xxhash64(id) LIMIT {n // 2})
        UNION SELECT id FROM (SELECT id FROM {gt} ORDER BY xxhash64(id, 7) LIMIT {n // 2}))""")
    spark.sql(f"""CREATE OR REPLACE TABLE {T}entities_dev AS
        SELECT id stable_id, 'ACTIVE' status, CAST(NULL AS BIGINT) redirect_to FROM {T}api_dev
        UNION ALL SELECT id, 'GONE', CAST(NULL AS BIGINT) FROM {T}api""")
    spark.sql(f"CREATE OR REPLACE TABLE {T}aliases_dev (old_id BIGINT, canonical_id BIGINT)")
    rows = spark.table(T + "api_dev").count()
    c = step(f"7 dev gold sample ({gt}, {rows} trials)", api_table=T + "api_dev",
             entities_table=T + "entities_dev", aliases_table=T + "aliases_dev", write_redirects=False, delete_fuse=1.0)
    check("7 counts", c.get("upserts") == rows and c.get("index_docs") == rows, c)
    for f in new_tops:
        print(f, "trials with a value in the index:", es.count(index=INDEX, query={"exists": {"field": f}})["count"])

# a drifted index (a field no contract names) is still refused, not "upgraded"
es.indices.put_mapping(index=INDEX, properties={"surprise": {"type": "text"}})
step("8 drifted mapping refused", expect_error="INDEX_MAPPING_NOT_CONTRACT", mode="observe")

# COMMAND ----------

tm.load_fields = LOAD
for i in (INDEX, REDIRECTS):
    es.indices.delete(index=i)
for t in spark.sql("SHOW TABLES IN openalex.oxjobs LIKE 'ct3261_up_*'").collect():
    spark.sql(f"DROP TABLE IF EXISTS openalex.oxjobs.{t.tableName}")
failed = [r for r in results if not r[1]]
assert not failed, f"FAILED: {failed}"
print(f"ALL {len(results)} CHECKS PASS")
