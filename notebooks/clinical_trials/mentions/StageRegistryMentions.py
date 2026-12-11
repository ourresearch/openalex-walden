# Databricks notebook source
# MAGIC %md
# MAGIC # Registry numbers found in papers (oxjob #3258)
# MAGIC
# MAGIC Builds `openalex.clinical_trials.work_registry_mentions`: one row per (work_id, registry, registration_number) for
# MAGIC every trial registry number a work names, with the sources that name it (`found_in`). A mention is not a link
# MAGIC type: the links task (#3259) reads this table and types the links.
# MAGIC
# MAGIC Sources: PubMed's DataBankList and Crossref's clinical-trial-number (restaged whole every run: about a minute),
# MAGIC and titles, abstracts and full text (scanned for candidate tokens; incremental runs scan only works whose text
# MAGIC changed since the watermark, `registry_mention_watermarks`). Candidates keep 120 characters of context on each
# MAGIC side, so a rule change re-reads the candidates instead of rescanning the text. Europe PMC's text-mined numbers
# MAGIC are staged by hand, for measuring recall only, and never reach the final table.
# MAGIC
# MAGIC The patterns live in `registry_patterns.py` and the SQL in `mention_sql.py` (this folder); their tests are in
# MAGIC `tests/`. Parameters: `mode` = incremental (the nightly) or full (a backfill: rescans everything); `gate` =
# MAGIC approved (the nightly: only (source, rule) pairs whose judged sample passed, approved_rules.json) or all (a
# MAGIC development build); `schema`.
# MAGIC
# MAGIC Revert: drop the tables this notebook creates (`registry_number_candidates`, `work_registry_mention_sources`,
# MAGIC `work_registry_mentions`, `registry_mention_watermarks`); nothing else reads or writes them but the links task.

# COMMAND ----------

import os
import sys
import time

sys.path.insert(0, os.getcwd())
import mention_sql as ms  # noqa: E402
import registry_patterns as rp  # noqa: E402

dbutils.widgets.dropdown("mode", "incremental", ["incremental", "full"])  # noqa: F821
dbutils.widgets.dropdown("gate", "approved", ["approved", "all"])  # noqa: F821
dbutils.widgets.text("schema", ms.SCHEMA)  # noqa: F821
MODE = dbutils.widgets.get("mode")  # noqa: F821
GATE = dbutils.widgets.get("gate")  # noqa: F821
SCHEMA = dbutils.widgets.get("schema")  # noqa: F821
print(f"mode={MODE} gate={GATE} schema={SCHEMA} patterns={rp.PATTERN_VERSION} capture={rp.CAPTURE_FP}")
print(f"approved (found_in, rule) pairs: {len(ms.approved())}")


def run(label, sql):
    t0 = time.time()
    out = spark.sql(sql)  # noqa: F821
    rows = out.collect() if out.columns else []
    print(f"{label}: {time.time() - t0:.0f}s {rows[:1]}")
    return rows


for stmt in ms.ddl(SCHEMA):
    run("ddl", stmt)

# COMMAND ----------

# The window: text that changed after the last complete run, up to now. The watermark moves only after every step
# below has committed, so a failed night rescans its window the next night (scans replace by work, so a rescan
# is idempotent).
started = run("start", "SELECT current_timestamp() t")[0]["t"]
marks = {r["found_in"]: r["done_through"] for r in run(
    "watermarks", f"SELECT found_in, done_through FROM {SCHEMA}.registry_mention_watermarks")}
if MODE == "incremental":
    missing = [k for k in ms.TEXT_SCANS if k not in marks]
    assert not missing, f"no watermark for {missing}: run once with mode=full first"
    stale = run("stale candidates", ms.stale_candidates_sql(SCHEMA))[0]["n"]
    assert stale == 0, f"{stale} candidates were found with an older CAPTURE: run once with mode=full"

for key, (found_in, src) in ms.TEXT_SCANS.items():
    if MODE == "full":
        cuts = run(f"cuts {key}", ms.id_cuts_sql(key))[0]["cuts"]
        for i, stmt in enumerate(ms.scan_full(key, cuts, SCHEMA)):
            run(f"scan {key} full, range {i + 1} of {len(cuts) + 1}", stmt)
    else:
        for stmt in ms.scan_window(key, marks[key], started, SCHEMA):
            run(f"scan {key} since {marks[key]}", stmt)

# COMMAND ----------

run("stage pubmed", ms.stage_pubmed(SCHEMA))
run("stage crossref", ms.stage_crossref(SCHEMA))
for found_in in ("title", "abstract", "fulltext"):
    run(f"stage {found_in}", ms.stage_text(found_in, SCHEMA))

# COMMAND ----------

before = run("rows before", f"SELECT count(*) n FROM {SCHEMA}.work_registry_mentions")[0]["n"]
run("build", ms.build_final(SCHEMA, GATE))
for check in ms.checks(SCHEMA, before):
    run("check", check)

# COMMAND ----------

for key in ms.TEXT_SCANS:
    run(f"watermark {key}", ms.advance_watermark(key, started, SCHEMA))
run("summary", f"""SELECT count(*) mentions, count(DISTINCT work_id) works, count(DISTINCT registration_number) numbers
FROM {SCHEMA}.work_registry_mentions""")
