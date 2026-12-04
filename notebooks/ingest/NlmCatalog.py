# Databricks notebook source
# MAGIC %md
# MAGIC # NLM Catalog journals (oxjob #2853)
# MAGIC
# MAGIC Loads NCBI's list of the journals in NLM's catalog (J_Entrez.txt: every journal PubMed and NCBI databases cite,
# MAGIC ~42K, refreshed daily) into `openalex.sources.nlm_catalog`, one row per NLM journal id (NlmUniqueID) with its print
# MAGIC and online ISSN. `CreateSourcesApi` gives each journal's NLM id to the source carrying one of its ISSNs (`ids.nlm`).
# MAGIC
# MAGIC A failed or short download leaves the table as it was, and Sync Sources reads the previous day's list.

# COMMAND ----------

dbutils.widgets.text("table", "openalex.sources.nlm_catalog")
dbutils.widgets.text("url", "https://ftp.ncbi.nlm.nih.gov/pubmed/J_Entrez.txt")
TABLE = dbutils.widgets.get("table")
URL = dbutils.widgets.get("url")

# COMMAND ----------

import re, urllib.request
from pyspark.sql import functions as F

ISSN = re.compile(r"[0-9]{4}-[0-9]{3}[0-9Xx]")


def issn(value):
    m = ISSN.search(value or "")
    return m.group(0).upper() if m else None


req = urllib.request.Request(URL, headers={"User-Agent": "OpenAlex walden (mailto:team@ourresearch.org)"})
text = urllib.request.urlopen(req, timeout=300).read().decode("utf-8", errors="replace")

# records are "Key: value" lines separated by a row of dashes
rows = []
for block in text.split("--------------------------------------------------------"):
    r = dict(line.split(":", 1) for line in block.strip().splitlines() if ":" in line)
    r = {k.strip(): v.strip() for k, v in r.items()}
    if r.get("NlmId"):
        rows.append((r["NlmId"], r.get("JournalTitle") or None, r.get("MedAbbr") or None, r.get("IsoAbbr") or None,
                     issn(r.get("ISSN (Print)")), issn(r.get("ISSN (Online)"))))

current = spark.table(TABLE).count() if spark.catalog.tableExists(TABLE) else 0
print(f"{len(rows):,} journals today, {current:,} in {TABLE}")
assert len(rows) >= 40000, "today's list has under 40,000 journals: table left as it was"
assert len(rows) >= 0.95 * current, "today's list is over 5% shorter than the last one loaded: table left as it was"
assert len({r[0] for r in rows}) == len(rows), "an NLM id appears twice in today's list: table left as it was"

# COMMAND ----------

(spark.createDataFrame(rows, "nlm STRING, title STRING, med_abbr STRING, iso_abbr STRING, issn_print STRING, "
                             "issn_online STRING")
 .withColumn("loaded_at", F.current_timestamp())
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TABLE))

display(spark.sql(f"""
  SELECT COUNT(*) AS journals, COUNT(issn_print) AS with_print_issn, COUNT(issn_online) AS with_online_issn,
         COUNT_IF(issn_print IS NULL AND issn_online IS NULL) AS no_issn
  FROM {TABLE}"""))
