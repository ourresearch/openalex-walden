# Databricks notebook source
# MAGIC %md
# MAGIC ### Answer Model Asks
# MAGIC Answers the model asks that steps of the PDF tagger stage in `openalex.pdf.model_asks`, by per-token calls to each row's
# MAGIC endpoint (`utils/fmapi_per_token.py`, oxjob #2205), and writes them to `openalex.pdf.model_replies`. `ai_query` over a table
# MAGIC bills 10-minute compute slots, not tokens: the tagger's own Sonnet pass billed $37.54 on 11 Dec 2026 for about $4.76 of
# MAGIC tokens at list. Only new callers use it; existing `ai_query` callers stay where they are (Jason's rule 176).
# MAGIC
# MAGIC `openalex.pdf.model_asks` is created by the tagger's step 0 (its steps stage before this task runs); this task creates only
# MAGIC `openalex.pdf.model_replies`, its one writer. A step stages one row per (step, key) after deleting its own rows; this task
# MAGIC answers the steps it is given, each under its
# MAGIC own parallelism, cap and time limit (`minutes`, from the step's start), and replaces that step's replies. `out` has
# MAGIC `ai_query(..., failOnError => false)`'s shape. A cap or time limit that stops a step answers the rest "not asked: ..."; the
# MAGIC task writes every step's replies first, then fails, naming them. In a job, `job_started_ms` ({{job.start_time.timestamp_ms}})
# MAGIC and `stop_after_minutes` also stop every step that long after the job started, so the job's own limit never kills the task
# MAGIC with its answers unwritten. Leave about 30 minutes under any limit: calls already started still finish (each up to 6
# MAGIC attempts). Steps that read the replies run after it with run_if ALL_DONE.
# MAGIC
# MAGIC Revert: remove this task and the steps that stage or read asks; drop `openalex.pdf.model_asks` and `openalex.pdf.model_replies`.

# COMMAND ----------

import json
import os
import re
import sys

from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType

REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
sys.path.insert(0, REPO_ROOT)
from utils import fmapi_per_token as fm  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("steps", "[]", 'JSON list of {"step": ..., "parallel": 16, "cap_usd": ..., "minutes": ...}')
dbutils.widgets.text("asks_table", "openalex.pdf.model_asks", "asks (scratch tables for dev runs)")
dbutils.widgets.text("replies_table", "openalex.pdf.model_replies", "replies (scratch tables for dev runs)")
dbutils.widgets.text("job_started_ms", "", "the job run's start, {{job.start_time.timestamp_ms}} (empty: no job limit)")
dbutils.widgets.text("stop_after_minutes", "", "stop asking this long after the job started")
STEPS = json.loads(dbutils.widgets.get("steps"))
ASKS, REPLIES = dbutils.widgets.get("asks_table"), dbutils.widgets.get("replies_table")
for s in STEPS:
    s["step"] = str(s.get("step"))
    if not re.fullmatch(r"[a-z0-9_]+", str(s.get("step"))) or not 0 <= float(s.get("cap_usd", "nan")) < float("inf"):
        raise ValueError(f"each step needs a name of [a-z0-9_] and a finite cap_usd >= 0: {s}")
    if s.get("minutes") is not None and not 0 < float(s["minutes"]) < float("inf"):
        raise ValueError(f"minutes, when given, must be a positive number: {s}")
if len({s["step"] for s in STEPS}) != len(STEPS):
    raise ValueError("a step is listed twice")
JOB_STOP = None
if dbutils.widgets.get("job_started_ms") and dbutils.widgets.get("stop_after_minutes"):
    JOB_STOP = int(dbutils.widgets.get("job_started_ms")) / 1000 + 60 * float(dbutils.widgets.get("stop_after_minutes"))

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {REPLIES} (step STRING, key STRING, endpoint STRING,
  out STRUCT<result: STRING, errorMessage: STRING>, input_tokens INT, output_tokens INT, usd DOUBLE, asked_at TIMESTAMP)
  COMMENT 'Answers to openalex.pdf.model_asks, one row per (step, key); out has ai_query failOnError => false shape (oxjob #2205)'""")

REPLY_SCHEMA = StructType([
    StructField("step", StringType()), StructField("key", StringType()), StructField("endpoint", StringType()),
    StructField("out", StructType([StructField("result", StringType()), StructField("errorMessage", StringType())])),
    StructField("input_tokens", IntegerType()), StructField("output_tokens", IntegerType()), StructField("usd", DoubleType()),
    StructField("asked_at", TimestampType())])

# COMMAND ----------

import time  # noqa: E402
from datetime import datetime, timezone  # noqa: E402


def context():
    return dbutils.notebook.entry_point.getDbutils().notebook().getContext()


HOST = context().apiUrl().get()
AUTH = fm.Auth(lambda: context().apiToken().get())  # read again after a 401: a run of hours can outlive its first token
# a run that fails before writing a step leaves it with no answers, never with the last run's
for s in STEPS:
    spark.sql(f"DELETE FROM {REPLIES} WHERE step = :step", args={"step": s["step"]})
stopped = {}
for s in STEPS:
    step = s["step"]
    rows = [r.asDict() for r in spark.sql(
        f"SELECT key, endpoint, prompt, max_tokens FROM {ASKS} WHERE step = :step", args={"step": step}).collect()]
    stops = [time.time() + 60 * float(s["minutes"]) if s.get("minutes") is not None else None, JOB_STOP]
    deadline = min((x for x in stops if x is not None), default=None)
    replies, summary = fm.answer_step(HOST, AUTH, rows, parallel=int(s.get("parallel", 16)), cap_usd=float(s["cap_usd"]),
                                      deadline=deadline)
    now = datetime.now(timezone.utc)
    df = spark.createDataFrame(
        [(step, r["key"], r["endpoint"], (r["result"], r["error"]), r["input_tokens"], r["output_tokens"], r["usd"], now)
         for r in replies], REPLY_SCHEMA)
    df.write.mode("overwrite").option("replaceWhere", f"step = '{step}'").saveAsTable(REPLIES)
    print(f"{step}: " + json.dumps(summary))
    if summary["not_asked"]:
        stopped[step] = summary["not_asked"]

# COMMAND ----------

if stopped:
    raise RuntimeError("caps or time limits reached, asks left for the next run: " + ", ".join(f"{k} {v:,}" for k, v in stopped.items()))
