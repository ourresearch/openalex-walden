# Databricks notebook source
# MAGIC %md
# MAGIC ### Apply Pairing Answers (oxjob #2952)
# MAGIC The tagger's step 5p holds the new (paper, funder, number) pairs its clause rule cannot place and asks one question per
# MAGIC text through Answer Model Asks (step '5p', Haiku 5.5). This task runs after it (run_if ALL_DONE): it asks Sonnet 5.5 the
# MAGIC same question for the texts where Haiku left a pair with no funder in its clause unfiled (blind-1215's arm 4), files the
# MAGIC numbers the answers give to their funder (or its parent or child) through step 5b's own statement, logs every answer in
# MAGIC `award_pairing_answers`, keeps unanswered pairs held and asks them again the next night. It
# MAGIC fails when most questions got no usable answer. Code and rules: `notebooks/awards/pairing/apply_answers.py`. A dev run sets
# MAGIC `schema` here and Answer Model Asks' `asks_table` and `replies_table` to the same dev schema (the funder lineage it reads
# MAGIC stays production's).
# MAGIC
# MAGIC Revert: remove this task with step 5p's cells; the pairs it filed are the 'yes' rows of `award_pairing_answers`.

# COMMAND ----------

import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.getcwd(), "pairing"))
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "..")))
import apply_answers  # noqa: E402
from utils import fmapi_per_token as fm  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("schema", apply_answers.SCHEMA, "schema of every table it reads and writes (a dev copy for dev runs)")
dbutils.widgets.text("sonnet", '{"parallel": 8, "cap_usd": 12, "minutes": 45}', "Sonnet's second opinion: parallel, cap, time")
dbutils.widgets.text("job_started_ms", "", "the job run's start, {{job.start_time.timestamp_ms}} (empty: no job limit)")
dbutils.widgets.text("stop_after_minutes", "", "ask Sonnet no later than this long after the job started")
SCHEMA, SONNET = dbutils.widgets.get("schema"), json.loads(dbutils.widgets.get("sonnet"))
STOP = time.time() + 60 * float(SONNET["minutes"])
if dbutils.widgets.get("job_started_ms") and dbutils.widgets.get("stop_after_minutes"):
    STOP = min(STOP, int(dbutils.widgets.get("job_started_ms")) / 1000 + 60 * float(dbutils.widgets.get("stop_after_minutes")))


def context():
    return dbutils.notebook.entry_point.getDbutils().notebook().getContext()


AUTH = fm.Auth(lambda: context().apiToken().get())


def second(asks):
    replies, summary = fm.answer_step(context().apiUrl().get(), AUTH, asks, parallel=int(SONNET["parallel"]),
                                      cap_usd=float(SONNET["cap_usd"]), deadline=STOP)
    print("sonnet: " + json.dumps(summary))
    return {r["key"]: (r["result"], r["error"], r["endpoint"]) for r in replies}


JOB_START = int(dbutils.widgets.get("job_started_ms")) if dbutils.widgets.get("job_started_ms") else None
print(apply_answers.run(spark, SCHEMA, second=second, not_before_ms=JOB_START))
