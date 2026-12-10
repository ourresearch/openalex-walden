# Databricks notebook source
# MAGIC %md
# MAGIC # Trial-work links, step 2 of 2: links and served fields (oxjob #3259)
# MAGIC
# MAGIC Reads step 1's `trial_work_link_typed` and the verdicts, and rebuilds in full (deterministic; ~1.5M pairs):
# MAGIC `trial_work_links` (one row per link: registry, registration_number, work_id, link_type, held_by; internal),
# MAGIC `work_clinical_trials` (the works field of SCHEMA § 9, exactly one row per work that has or had a link; an
# MAGIC emptied list is written as []), and `trial_link_counts` (the trial side, keyed by trial_id, for the gold build).
# MAGIC Which types are served: `config.json` (a type ships only above its bar). `R` ids come from `trial_lookup` here
# MAGIC and nowhere upstream.

# COMMAND ----------

import json, os, sys
sys.path.insert(0, os.path.join(os.getcwd(), "lib"))
import trial_work_links as twl  # noqa: E402

dbutils.widgets.text("trial_lookup", "openalex.clinical_trials.trial_lookup")
dbutils.widgets.text("verdicts", "openalex.clinical_trials.trial_work_link_verdicts")
dbutils.widgets.text("out_schema", "openalex.clinical_trials")
I = {k: dbutils.widgets.get(k) for k in ("trial_lookup", "verdicts", "out_schema")}
O = I["out_schema"] + "."
SERVED = json.load(open(os.path.join(os.getcwd(), "config.json")))["served_types"]
assert set(SERVED) <= set(twl.LINK_TYPES), SERVED
print("served:", SERVED or "none")

# COMMAND ----------

spark.sql(f"CREATE OR REPLACE TABLE {O}trial_work_links AS {twl.links_sql(O + 'trial_work_link_typed', I['verdicts'], SERVED)}")
display(spark.sql(f"""SELECT link_type, held_by, served, count(*) links, count(DISTINCT work_id) works
FROM {O}trial_work_links GROUP BY ALL ORDER BY 1, 2"""))

# COMMAND ----------

# The works field. The previous build's works stay (an emptied list is written as [], so the works join clears it).
prev = O + "work_clinical_trials"
has_prev = spark.catalog.tableExists(prev)
new = twl.work_field_sql(O + "trial_work_links", I["trial_lookup"], previous=prev if has_prev else None)
spark.sql(f"CREATE OR REPLACE TABLE {O}work_clinical_trials_next AS {new}")
n, n_ids = spark.sql(f"SELECT count(*), count(DISTINCT work_id) FROM {O}work_clinical_trials_next").first()
assert n == n_ids, f"work_clinical_trials: {n} rows for {n_ids} works"
if has_prev:
    changed = spark.sql(f"""SELECT count(*) FROM {O}work_clinical_trials_next n
      LEFT JOIN {prev} p ON p.work_id = n.work_id
      WHERE p.work_id IS NULL OR to_json(n.clinical_trials) <> to_json(p.clinical_trials)
        OR n.cited_by_clinical_trial_count <> p.cited_by_clinical_trial_count""").first()[0]
    print(f"works whose field changes tonight: {changed:,}")
spark.sql(f"CREATE OR REPLACE TABLE {prev} AS SELECT * FROM {O}work_clinical_trials_next")
spark.sql(f"DROP TABLE {O}work_clinical_trials_next")

# COMMAND ----------

spark.sql(f"""CREATE OR REPLACE TABLE {O}trial_link_counts AS {twl.trial_counts_sql(O + 'trial_work_links', I['trial_lookup'],
  "(SELECT work_id, year(publication_date) AS year FROM " + O + "trial_work_link_work_facts)")}""")
n, n_ids = spark.sql(f"SELECT count(*), count(DISTINCT trial_id) FROM {O}trial_link_counts").first()
assert n == n_ids, f"trial_link_counts: {n} rows for {n_ids} trials"
print(f"trial_link_counts: {n:,} trials")
