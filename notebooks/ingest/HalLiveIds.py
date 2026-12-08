# Databricks notebook source
# MAGIC %md
# MAGIC # HAL's live record ids (oxjob #2932)
# MAGIC
# MAGIC Every HAL id HAL's search API serves today (about 4.8M records, 480 requests, ~35 min) into
# MAGIC `openalex.repo.hal_live_ids`, replaced weekly. `HalRemovedRecords` compares the HAL copies we hold against it. A short
# MAGIC pull writes nothing: a missing id would read as a record HAL removed.

# COMMAND ----------

import json, time, urllib.parse, urllib.request

import pandas as pd

API = "https://api.archives-ouvertes.fr/search/"
UA = {"User-Agent": "OpenAlex (mailto:team@ourresearch.org)"}


def page(cursor):
    q = {"q": "*:*", "fl": "halId_s", "rows": "10000", "sort": "docid asc", "cursorMark": cursor, "wt": "json"}
    url = API + "?" + urllib.parse.urlencode(q)
    for attempt in range(6):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=300) as r:
                return json.load(r)
        except Exception as e:  # noqa: BLE001
            err = e
            time.sleep(10 * (attempt + 1))
    raise RuntimeError(f"HAL search API failed: {err}")


ids, cursor, found = set(), "*", None
while True:
    d = page(cursor)
    if found is None:
        found = d["response"]["numFound"]
    ids.update(x["halId_s"].strip().lower() for x in d["response"]["docs"] if x.get("halId_s"))
    nxt = d.get("nextCursorMark")
    if not d["response"]["docs"] or not nxt or nxt == cursor:
        break
    cursor = nxt

# 4,782,819 records on 2026-12-08: far fewer means HAL changed its API, not that records went away
if found < 4_500_000 or len(ids) < found - 1000:
    raise RuntimeError(f"HAL returned {len(ids):,} ids of {found:,} records; nothing written")
print(f"{len(ids):,} HAL ids ({found:,} records)")

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS openalex.repo.hal_live_ids (hal_id STRING, pulled_at TIMESTAMP)
COMMENT 'Every HAL id (lower case) HAL search API served at pulled_at; replaced weekly by notebooks/ingest/HalLiveIds (oxjob #2932)'
""")
spark.createDataFrame(pd.DataFrame({"hal_id": sorted(ids)})).createOrReplaceTempView("hal_live_ids_pull")
spark.sql("INSERT OVERWRITE openalex.repo.hal_live_ids SELECT hal_id, current_timestamp() FROM hal_live_ids_pull")
