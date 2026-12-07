# Databricks notebook source
# MAGIC %md
# MAGIC # HAL's merge list (oxjob #2932)
# MAGIC
# MAGIC When HAL merges two deposits of one item, the surviving record lists the ids merged into it in `halIdSameAs_s`.
# MAGIC The list is only in HAL's search API (not in the TEI we harvest, nor in HAL's other OAI formats). Every day the whole
# MAGIC list (about 147K surviving records naming 165K merged-away ids, 16 requests) goes into `openalex.repo.hal_same_as`,
# MAGIC one row per merged-away id and the id it was merged into. Rows are only added, never deleted, and a short pull
# MAGIC writes nothing. End 2 End's MergeDeclaredLinks (class `hal_same_as`) reads the table each night.

# COMMAND ----------

import json, time, urllib.parse, urllib.request
from pyspark.sql import Row

API = "https://api.archives-ouvertes.fr/search/"
UA = {"User-Agent": "OpenAlex (mailto:team@ourresearch.org)"}


def page(cursor):
    q = {"q": "*:*", "fq": "halIdSameAs_s:*", "fl": "halId_s,halIdSameAs_s", "rows": "10000",
         "sort": "docid asc", "cursorMark": cursor, "wt": "json"}
    url = API + "?" + urllib.parse.urlencode(q)
    for attempt in range(6):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=300) as r:
                return json.load(r)
        except Exception as e:  # noqa: BLE001
            err = e
            time.sleep(10 * (attempt + 1))
    raise RuntimeError(f"HAL search API failed: {err}")


docs, cursor, found = [], "*", None
while True:
    d = page(cursor)
    if found is None:
        found = d["response"]["numFound"]
    docs += d["response"]["docs"]
    nxt = d.get("nextCursorMark")
    if not d["response"]["docs"] or not nxt or nxt == cursor:
        break
    cursor = nxt
# 147,379 records on 2026-12-06: far fewer means HAL changed the field or the API, not that merges went away
if found < 100000 or len(docs) < found:
    raise RuntimeError(f"HAL returned {len(docs)} of {found} records with halIdSameAs_s; nothing written")
pairs = {(o.strip(), x["halId_s"].strip()) for x in docs for o in x.get("halIdSameAs_s") or []
         if o.strip() and o.strip() != x["halId_s"].strip()}
print(f"{len(docs)} surviving records, {len(pairs)} merged-away ids")

# COMMAND ----------

spark.sql("""CREATE TABLE IF NOT EXISTS openalex.repo.hal_same_as (old_hal_id STRING, survivor_hal_id STRING, first_seen DATE)
COMMENT 'oxjob #2932: HAL merge list from the search API (halIdSameAs_s on the surviving record), one row per merged-away HAL id and the id it was merged into. Added daily by the HAL TEI job (HalSameAs), never deleted. Read by MergeDeclaredLinks (hal_same_as class).'""")
spark.createDataFrame([Row(old_hal_id=o, survivor_hal_id=s) for o, s in sorted(pairs)]).createOrReplaceTempView("hal_same_as_pull")
spark.sql("""MERGE INTO openalex.repo.hal_same_as t
USING hal_same_as_pull s ON t.old_hal_id = s.old_hal_id AND t.survivor_hal_id = s.survivor_hal_id
WHEN NOT MATCHED THEN INSERT (old_hal_id, survivor_hal_id, first_seen) VALUES (s.old_hal_id, s.survivor_hal_id, current_date())""")
display(spark.sql("SELECT first_seen, COUNT(*) AS ids FROM openalex.repo.hal_same_as GROUP BY 1 ORDER BY 1 DESC LIMIT 10"))
