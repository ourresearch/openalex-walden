# Databricks notebook source
# MAGIC %md
# MAGIC # Funder Claim Verdicts (oxjob #2373)
# MAGIC
# MAGIC Each paper-text claim on a shared name is judged on its own sentence: the sentence picker's prompt (Haiku 5.5) with the
# MAGIC owners' cards, once per inputs (`utils/funder_matcher/claims.py`). Its own job, after Funder Names: it reads that night's
# MAGIC claims, context rows and final answers (it asks nothing the number owner decided) and appends verdicts to
# MAGIC `funder_claim_verdicts`. The NEXT Funder Names run's final answers read them (`final.py` step 1d); until then the claim
# MAGIC waits, so a work with an in-scope claim is linked one Funder Names run later (the tagger links a work only when all its
# MAGIC strings are decided). Forward only: claims first found on or after the start date (`claims.SINCE`). Restart-safe: a
# MAGIC killed run resumes without re-asking; the oldest unasked claims go first; three failed asks release a claim to the
# MAGIC name-level answer. The last line says how many in-scope claims were not asked and why.

# COMMAND ----------

import os
import sys

REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if not os.path.exists(os.path.join(REPO_ROOT, "utils", "funder_matcher", "claims.py")):
    for cand in ("/Workspace/Repos", "/Workspace/Shared"):
        for dirpath, dirnames, filenames in os.walk(cand):
            if "claims.py" in filenames and dirpath.endswith(os.path.join("utils", "funder_matcher")):
                REPO_ROOT = os.path.dirname(os.path.dirname(dirpath))
                break
sys.path.insert(0, REPO_ROOT)
from utils.funder_matcher import claims as CV  # noqa: E402
from utils.funder_matcher import decide as D  # noqa: E402
from utils.funder_matcher import nightly as fm  # noqa: E402

dbutils.widgets.text("verdicts_table", fm.Tables().verdicts, "where verdicts are appended")
dbutils.widgets.text("since", CV.SINCE or "", "claims first found on or after this date (YYYY-MM-DD) are judged; empty = not switched on")
dbutils.widgets.text("max_minutes", "240", "stop starting LLM passes after this many minutes; claims not reached wait for the next run, oldest first")
dbutils.widgets.text("max_usd", "10", "stop starting LLM passes past this estimated spend this run")
dbutils.widgets.text("max_claims", "200000", "safety cap: claims written per run (oldest first; the rest wait for the next run)")
dbutils.widgets.text("llm_batch", "1000", "inputs per ai_query pass")
dbutils.widgets.text("llm_parallel", "64", "parallel ai_query calls")

# COMMAND ----------

SINCE = dbutils.widgets.get("since").strip()
if not SINCE:
    dbutils.notebook.exit("claim verdicts: no start date (claims.SINCE); nothing judged")
T = fm.Tables(verdicts=dbutils.widgets.get("verdicts_table").strip())
tot = CV.run_verdicts(fm.SparkEnv(spark), T, S=D.Settings(), since=SINCE, max_minutes=float(dbutils.widgets.get("max_minutes")),
                      max_usd=float(dbutils.widgets.get("max_usd")), max_claims=int(dbutils.widgets.get("max_claims")),
                      llm_batch=int(dbutils.widgets.get("llm_batch")), llm_parallel=int(dbutils.widgets.get("llm_parallel")))
print(tot)
left = CV.unreached(tot)
if left:
    # the verdicts judged are written; ending the run as failed is the alert (the job's failure email), nothing waits on this run
    raise RuntimeError(left + "; totals: " + str(tot))
dbutils.notebook.exit(str(tot))
