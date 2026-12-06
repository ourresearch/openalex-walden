# Databricks notebook source
# MAGIC %md
# MAGIC # Funder Curations (oxjob #3033)
# MAGIC
# MAGIC Turns tonight's mirrors of users-api's funder, award and author-award curations and the funders' grant uploads
# MAGIC (`SyncFunderCurations`, the task before this one) into the tables the night's other jobs read:
# MAGIC
# MAGIC - `openalex.funders.funder_curated_names`: alternate and excluded names, read by the Funder Names job (19:30 UTC):
# MAGIC   `FunderResolver` adds the alternates to each funder's names and drops the excluded ones; `FunderResolverNumbers`
# MAGIC   takes the excluded names off the final answers (a negative rule, whatever rule or the matcher said).
# MAGIC - `openalex.funders.funder_curated_number_patterns`: grant-number formats as checked regexes (with an example's shape),
# MAGIC   read by `FunderResolverNumbers` (a held number that fits only this funder's format is kept), the reported-grant checks
# MAGIC   below, and `FunderExports` (numbers that don't fit, suggested claims).
# MAGIC - `openalex.funders.funder_curated_descriptions`: read by `CreateFundersAPI`.
# MAGIC - `openalex.awards.researcher_award_checks` and `openalex.awards.curated_awards_raw`: a reported grant is served only once a
# MAGIC   check passes; the funders' uploads load as their source. Nightly Grants (00:00 UTC) reads both (config `curations`).
# MAGIC - `openalex.funders.funder_curation_outcomes`, `openalex.awards.funder_upload_loads`: read by `CurationReceipts`.
# MAGIC
# MAGIC Code and rules: `notebooks/funders/curations/funder_curations.py`. Each step is on its own: one that fails leaves its
# MAGIC tables as they were and the others still run; the task then fails, so the failure email goes out. Nothing here is read by
# MAGIC the works build.

# COMMAND ----------

import os
import sys
import traceback

sys.path.insert(0, os.path.join(os.getcwd(), "curations"))
import funder_curations as fc

T = fc.TABLES
errors = []


def step(name, fn):
    try:
        fn()
        print("ok:", name)
    except Exception as exc:
        errors.append(name)
        print(f"FAILED: {name}: {type(exc).__name__}: {exc}")
        traceback.print_exc()


def table(name, sql):
    spark.sql(f"CREATE OR REPLACE TABLE {name} AS {sql}")


def view(name, sql):
    spark.sql(sql).createOrReplaceTempView(name)

# COMMAND ----------

# Every output exists before anything reads it (the Funder Names job, Nightly Grants and CurationReceipts read them too).
for key, cols in fc.DDL.items():
    spark.sql(f"CREATE TABLE IF NOT EXISTS {T[key]} {cols}")
spark.sql(f"CREATE TABLE IF NOT EXISTS {T['raw']} {fc.RAW_DDL}")

# COMMAND ----------

# Funder curations: names, formats, descriptions, merge requests.


def funder_curations():
    table(T["outcomes"] + "_keyed", fc.funder_keyed_sql(T))          # one read of the mirror (serverless: no .cache())
    view("fc_keyed", f"SELECT * FROM {T['outcomes']}_keyed")
    view("fc_conflicts", fc.name_conflicts_sql("fc_keyed"))
    table(T["names"], fc.names_sql("fc_keyed", "fc_conflicts"))
    rows, bad = [], []
    for r in spark.sql(fc.pattern_winners_sql("fc_keyed")).collect():
        regex, reason = fc.pattern_regex(r.pattern)
        if regex:
            rows.append((int(r.funder_id), r.pattern, regex, fc.pattern_shape(r.pattern), r.curation_id, r.created))
        else:
            bad.append((r.curation_id, "invalid_pattern:" + reason))
    schema = "funder_id BIGINT, pattern STRING, regex STRING, shape STRING, curation_id STRING, created TIMESTAMP"
    spark.createDataFrame(rows, schema).createOrReplaceTempView("fc_patterns")
    table(T["patterns"], "SELECT * FROM fc_patterns")
    spark.createDataFrame(bad, "curation_id STRING, reason STRING").createOrReplaceTempView("fc_bad_patterns")
    table(T["descriptions"], fc.descriptions_sql("fc_keyed"))
    view("fc_funder_outcomes", fc.funder_outcomes_sql("fc_keyed", "fc_conflicts", "fc_bad_patterns"))


step("funder curations", funder_curations)

# COMMAND ----------

# Reported grants: checked, held, rejected; the checked ones become 'researcher' grant rows.


def reported():
    view("rep_keyed", fc.reported_keyed_sql(T))
    table(T["checks"], fc.reported_checks_sql("rep_keyed", T["patterns"], T))


step("reported grants", reported)

# COMMAND ----------

# Uploads, then tonight's curated grant rows (researcher + funder_upload) in one swap.


def curated_rows():
    # the rows loaded now, copied before the swap below replaces the table they come from
    table(T["raw"] + "_loaded", f"SELECT * FROM {T['raw']} WHERE provenance='funder_upload'")
    view("cur_uploaded", f"SELECT * FROM {T['raw']}_loaded")
    table(T["loads"] + "_tonight", fc.upload_decisions_sql(T, "cur_uploaded"))
    view("upload_decisions", f"SELECT * FROM {T['loads']}_tonight")
    view("rep_keyed", fc.reported_keyed_sql(T))
    view("cur_upload_rows", fc.upload_raw_sql("upload_decisions", T, "cur_uploaded"))
    table(T["raw"] + "_next", fc.curated_raw_sql(fc.researcher_raw_sql(T["checks"], "rep_keyed", T), "SELECT * FROM cur_upload_rows"))
    n = spark.sql(f"SELECT count(*) n, count(DISTINCT id, funder_id, lower(funder_award_id)) k FROM {T['raw']}_next").collect()[0]
    assert n.n == n.k, f"CURATED_RAW_UNIQUE: {n.n} rows, {n.k} keys"
    table(T["raw"], f"SELECT * FROM {T['raw']}_next")
    spark.sql(f"""MERGE INTO {T['loads']} t USING (SELECT upload_id,funder_id,status,reason,rows,readable,unreadable,duplicates,dropped,
        current_timestamp() changed_at FROM upload_decisions) s ON t.upload_id=s.upload_id
      WHEN MATCHED AND NOT (t.status <=> s.status AND t.reason <=> s.reason AND t.rows <=> s.rows) THEN UPDATE SET *
      WHEN NOT MATCHED THEN INSERT *""")


step("curated grant rows and uploads", curated_rows)

# COMMAND ----------

# What became of every funder curation (reported grants and uploads are read from their own tables by CurationReceipts).


def outcomes():
    table(T["outcomes"], "SELECT * FROM fc_funder_outcomes")


if "funder curations" not in errors:
    step("outcomes", outcomes)

# COMMAND ----------

for name in ("names", "patterns", "descriptions", "outcomes", "checks", "loads"):
    print(name, spark.sql(f"SELECT count(*) n FROM {T[name]}").collect()[0].n)
spark.sql(f"SELECT provenance, count(*) n FROM {T['raw']} GROUP BY 1").show()
if errors:
    raise RuntimeError("FUNDER CURATIONS: steps failed (their tables are as they were): " + ", ".join(errors))
