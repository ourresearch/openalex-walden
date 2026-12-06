# Databricks notebook source
# MAGIC %md
# MAGIC # Funder Exports (oxjob #3033)
# MAGIC
# MAGIC Per funder, every night: the public **Data health** tab (records by start year and by month first held, counts by source
# MAGIC and provenance, field completeness for the 15 fields, the share of grants with an output by start year, the share of the
# MAGIC works naming the funder that carry a grant number, unresolved numbers, likely duplicate grants, numbers that don't fit the
# MAGIC funder's formats, duplicate funder records), the **suggested claims** for its inbox, and the **link sources** behind every
# MAGIC funding claim on it (private). The last task of the Funder Curations job: it reads last night's served grants and links.
# MAGIC
# MAGIC Published as `openalex.curations.funder_exports` (one JSON payload per funder and kind: `data_health`,
# MAGIC `unresolved_numbers`, `suggested_claims`; every row carries tonight's `run_date`, and `changed_run_date` moves only when a
# MAGIC payload changes), `openalex.curations.funder_link_sources` (served claims with their source, tonight's `run_date`), and a
# MAGIC row in `openalex.curations.funder_export_runs` written last. users-api reads them through the SQL Statement API, as it
# MAGIC reads curation receipts (CONTRACT.md section 6 has the payload shapes). Code: `curations/funder_exports.py`.
# MAGIC Nothing else reads these tables; a failure here leaves yesterday's exports.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.join(os.getcwd(), "curations"))
import funder_exports as fx

T = fx.TABLES
for key, cols in fx.DDL.items():
    spark.sql(f"CREATE TABLE IF NOT EXISTS {T[key]} {cols}")
for key in ("patterns", "names", "outcomes"):        # the Funder Curations job's tables; empty until its first run
    import funder_curations as fc
    spark.sql(f"CREATE TABLE IF NOT EXISTS {T[key]} {fc.DDL[key]}")

# COMMAND ----------

spark.sql(f"CREATE OR REPLACE TABLE {T['exports']}_flags AS {fx.flags_sql(T)}")
spark.sql(f"CREATE OR REPLACE TABLE {T['exports']}_health AS {fx.data_health_sql(T['exports'] + '_flags', T)}")
spark.sql(f"""CREATE OR REPLACE TABLE {T['exports']}_tonight AS
  SELECT funder_id,'data_health' kind,payload FROM {T['exports']}_health
  UNION ALL SELECT funder_id,'unresolved_numbers',unresolved_payload FROM {T['exports']}_health WHERE unresolved_payload IS NOT NULL
  UNION ALL SELECT funder_id,'suggested_claims',payload FROM ({fx.suggested_claims_sql(T)})""")
n = spark.sql(f"SELECT count(*) n, count(DISTINCT funder_id, kind) k FROM {T['exports']}_tonight").collect()[0]
assert n.n == n.k, f"FUNDER_EXPORTS_UNIQUE: {n.n} rows, {n.k} keys"
before = spark.sql(f"SELECT count(*) n FROM {T['exports']}").collect()[0].n
assert before == 0 or n.n >= 0.9 * before, f"FUNDER_EXPORTS_GUARD: {n.n} payloads tonight vs {before} published (< 90%): nothing merged"

# COMMAND ----------

spark.sql(f"CREATE OR REPLACE TABLE {T['link_sources']} CLUSTER BY (funder_id, award_id) AS {fx.link_sources_sql(T)}")
spark.sql(fx.merge_exports_sql(T["exports"] + "_tonight", T))
spark.sql(f"OPTIMIZE {T['exports']}")

# COMMAND ----------

# Written last: users-api reads this run only once its row exists.
spark.sql(f"DELETE FROM {T['runs']} WHERE run_date = current_date()")
spark.sql(f"""INSERT INTO {T['runs']} SELECT current_date(), current_timestamp(),
  (SELECT count(DISTINCT funder_id) FROM {T['exports']}), (SELECT count(*) FROM {T['exports']} WHERE changed_run_date = current_date())""")
spark.sql(f"SELECT * FROM {T['runs']} ORDER BY run_date DESC LIMIT 3").show()
