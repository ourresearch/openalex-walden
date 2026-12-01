# Databricks notebook source
# MAGIC %md
# MAGIC # ROR load: one plain notebook (oxjob #2014; Casey and Rohan, 1 Dec 2026)
# MAGIC
# MAGIC Loads ROR into `openalex.institutions.ror`, one row per ROR record, from the newest daily dump that openalex-ingest's
# MAGIC `ror.py` (Heroku) saves under `s3://openalex-ingest/ror/json/<yyyy>/<mm>/<dd>/`. Each file is ROR's full data dump, so the
# MAGIC newest file alone is the whole registry: this is the Retraction Watch pattern (a full, atomic reload), not a stream.
# MAGIC
# MAGIC It replaces the declarative pipeline `ROR` (`ROR.py`), whose `ror` is the newest copy of each record across every daily
# MAGIC file since January 2025 (81M rows of repeats in `ror_raw` and `ror_parsed`). On 1 Dec 2026 the newest file loaded this
# MAGIC way gave the same 152,297 records as that `ror`, all 11 columns identical (`pipeline-cleanup-1129/kit4/ror`).
# MAGIC
# MAGIC Until the switch, the default target and the job `ROR Load (shadow)` are `openalex.institutions.ror_shadow`, which nothing
# MAGIC reads, so the two can be compared day by day and a hand run can't overwrite the live table. The switch changes both. A failed
# MAGIC run leaves the table as it was.

# COMMAND ----------

dbutils.widgets.text("source", "s3://openalex-ingest/ror/json")
dbutils.widgets.text("table", "openalex.institutions.ror_shadow")   # the live table only after the switch (ROR Load's RUN.md)
SOURCE = dbutils.widgets.get("source").rstrip("/")
TABLE = dbutils.widgets.get("table")

# COMMAND ----------

from pyspark.sql import functions as F

# the columns, and their two dates, exactly as ROR.py's ror_parsed selects them
COLUMNS = ["id", "names", "locations", "links", "external_ids", "relationships", "types", "status", "established",
           "created_date", "updated_date"]


def listing(path):
    """(path, name) of each entry directly under `path`, sorted by path."""
    return sorted((r.path, r.name) for r in spark.sql(f"LIST '{path}/'").collect())


def newest_dump(root):
    """The newest dump: the last .json file in the last <yyyy>/<mm>/<dd>/ folder that holds one (an empty newest folder,
    e.g. a failed download, falls back to the day before)."""
    def dated(path):
        return [p.rstrip("/") for p, n in reversed(listing(path)) if n.rstrip("/").isdigit()]
    for year in dated(root):
        for month in dated(year):
            for day in dated(month):
                files = [p for p, n in listing(day) if n.endswith(".json")]
                if files:
                    return files[-1]
    raise AssertionError(f"no ROR dump under {root}: table left as it was")


FILE = newest_dump(SOURCE)
ror = (spark.sql(f"SELECT * FROM read_files('{FILE}', format => 'json', inferColumnTypes => true)")
       .withColumn("created_date", F.to_date(F.col("admin.created.date"), "yyyy-MM-dd"))
       .withColumn("updated_date", F.to_date(F.col("admin.last_modified.date"), "yyyy-MM-dd"))
       .select(*COLUMNS))
n, ids = ror.agg(F.count("*"), F.countDistinct("id")).first()
current = spark.table(TABLE).count() if spark.catalog.tableExists(TABLE) else 0
print(f"{FILE}: {n:,} records, {ids:,} ids; {current:,} in {TABLE}")
assert n == ids, f"the dump repeats {n - ids:,} ROR ids: table left as it was"
assert n >= max(100_000, 0.99 * current), "the dump is under 100,000 records or over 1% shorter than the table: table left as it was"

# COMMAND ----------

ror.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TABLE)
spark.sql(f"ALTER TABLE {TABLE} SET TBLPROPERTIES ('openalex.ror_source_file' = '{FILE}')")
display(spark.sql(f"SELECT status, count(*) AS records, max(updated_date) AS newest_update FROM {TABLE} GROUP BY 1 ORDER BY 2 DESC"))
