# Databricks notebook source
# MAGIC %md
# MAGIC # Regression tests (oxjob #3128)
# MAGIC
# MAGIC Re-checks real records that past fixes made right, every night, on the published works table. Each test is one
# MAGIC narrow fact about one record (`openalex.common.regression_tests`, e.g. "on W4396818879, Kyle Demes's slot does not
# MAGIC include I70931966"); this writes one row per test to `openalex.common.regression_test_runs` (run_kind `nightly`).
# MAGIC Works are checked on the published works table, authors (A...) on `openalex.authors.openalex_authors` as the Authors
# MAGIC job last published it.
# MAGIC
# MAGIC Warning only: a failing test never fails this task, and nothing depends on it. It runs after Optimize_Works_Enriched,
# MAGIC like every reader of `openalex_works`, so a night Guardrails rejects is not checked (nothing was published). It
# MAGIC changes no works. The morning alert (new regressions to Casey's Chief of staff) and the developer's pre-ship check
# MAGIC read the same tables: `scripts/regression_tests.py`. Field paths and states: `utils/regression_tests.py`.

# COMMAND ----------

import collections
import datetime
import os
import sys

REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
sys.path.insert(0, REPO_ROOT)
from utils import regression_tests as rt  # noqa: E402

dbutils.widgets.text("job_run_id", "")
dbutils.widgets.text("table", rt.PROD_TABLE)
dbutils.widgets.text("run_kind", "nightly")  # a test run passes 'build' so it doesn't count as a night
job_run_id = dbutils.widgets.get("job_run_id") or None
table = dbutils.widgets.get("table")
run_kind = dbutils.widgets.get("run_kind")


def query(statement):
    return [r.asDict() for r in spark.sql(statement).collect()]


for ddl in rt.DDL:
    spark.sql(ddl)

# COMMAND ----------

tests = query(rt.active_tests_sql())
checked_at = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
results = rt.run_by_entity(tests, query, lambda t: set(spark.table(t).columns), works_table=table) if tests else []
for statement in rt.insert_runs_sql(results, checked_at, run_kind, job_run_id, table, "End 2 End"):
    spark.sql(statement)

counts = collections.Counter(r["outcome"] for r in results)
print(f"{len(results)} tests checked on {table} at {checked_at:%Y-%m-%d %H:%M} UTC: " +
      ", ".join(f"{n} {k}" for k, n in sorted(counts.items())))
by_id = {int(t["test_id"]): t for t in tests}
for r in results:
    if r["outcome"] != "pass":
        t = by_id[r["test_id"]]
        print(f"  {r['outcome']}: test {r['test_id']} {t['record_id']} {t['field']} {t['check_type']} "
              f"{t['expected'] or ''} (#{t['oxjob']}): {r['actual']}")
