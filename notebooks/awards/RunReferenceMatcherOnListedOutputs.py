# Databricks notebook source
# MAGIC %md
# MAGIC # Run Reference Matcher On Listed Outputs: the whole reference matcher on funders' listed outputs (oxjob #1765)
# MAGIC
# MAGIC `MatchListedOutputs` decides a listed output only when a work has exactly its title. What it leaves unmatched
# MAGIC (`openalex.awards.listed_outputs_unmatched`) goes through here: the reference matcher's own search, reader and decision,
# MAGIC on a table of texts, in the matcher's **test mode**, so nothing is served, nothing is applied to `work_references` and no
# MAGIC text is marked seen. Its decisions land in scratch tables; a later, graded change reads them as a links tier.
# MAGIC
# MAGIC **This notebook holds no matcher code.** It runs `notebooks/references/matcher/MatchReferences.py` with seven lines
# MAGIC substituted (`SUBSTITUTIONS` below): its scratch tables and run ledger become ours; the Modal app, the output folder and
# MAGIC the warehouse become constants no run parameter can change; the trained models stay production's; a failed stage fails.
# MAGIC
# MAGIC **It runs only the matcher code that was reviewed.** `REVIEWED` holds the sha256 of the matcher's four files. If any
# MAGIC differs (the matcher changed on main), the run stops before reading or writing anything. Then: read the change, rebuild
# MAGIC and redeploy the Modal app (`scripts/local/listed_outputs_matcher_modal.py`), rerun the parity batch against
# MAGIC production's decisions, and update `REVIEWED` in the same commit. The Modal app is a frozen copy of the same commit, so
# MAGIC the two sides can't mix versions.
# MAGIC
# MAGIC Job "Funder Reported Listed Match" (no schedule; started by hand): one task per stage, `stage` =
# MAGIC prepare | search | candidates | reader | decide. `test_texts` = `openalex.transient.listmatch_<batch>_texts`, a table of
# MAGIC (text_hash, text, raw_text). With `texts_from` (a dev table, or the unmatched listed outputs) the prepare stage first
# MAGIC copies that batch's texts into it, and refuses more than `max_texts` of them: the cap on what a run can spend, set
# MAGIC before any GPU starts. Every table a run writes is `openalex.transient.listmatch_<batch>_*` (the Modal app accepts
# MAGIC only openalex.works and openalex.transient tables); its links table keeps one set of rows per run, by `run_id`.
# MAGIC Ledger: `openalex.transient.listmatch_runs`.

# COMMAND ----------

import hashlib
import os
import re

MATCHER_DIR = os.path.normpath(os.path.join(os.getcwd(), "..", "references", "matcher"))
ENDPOINT = "https://wordslikethis--listed-outputs-matcher-api.us-east.modal.run"   # our Modal app, never production's
OUTPUT_DIR = "/Volumes/openalex/works/data/listed_outputs_matcher"                  # ours; production's is .../reference_matcher
PRODUCTION_MODELS = "/Volumes/openalex/works/data/reference_matcher/model"          # read only
WAREHOUSE = "69a583ace3bdc8d0"                                                      # shared-m, never the jobs tier
TEXTS_RX = r"openalex\.transient\.listmatch_[a-z0-9]{1,40}_texts"                   # a batch name has no underscore
TEXTS_FROM_RX = r"openalex_dev\.rohan_lab\.[a-z0-9_]{1,80}|openalex\.awards\.listed_outputs_unmatched"

# The matcher as reviewed on 16 Dec 2026 (walden fcea7515, 7 Dec). The Modal app is still the frozen copy of 74e4b1f2 (30 Nov): since
# then only this notebook's runner changed (the models are fitted while Modal searches, a call given up on is cancelled); refmatch.py
# and both SQL files are the same bytes, and the app's requests and output files still fit.
REVIEWED = {
    "MatchReferences.py": "e8c53199a01d735ca950e11af010f75a381eb028a4345c414cf7bba19e43dacf",
    "refmatch.py": "fa591742568b890aafb2fa2ef4b21c3afc91f9a8c5662f8527280fa790837e24",
    "sql/junk_rules.sql": "1d8cb5d590d505f525aa0722c2ef071b2a66cb6911067e0d9c98d68fc3e5394f",
    "sql/ref_text_key.sql": "2abdf7356f53a4f30b40c7b3bfec9c3449e6f13b0dcbec914e1036cb56377881",
}

# (the matcher's line, ours). Each occurs exactly once in the reviewed MatchReferences.py.
SUBSTITUTIONS = [
    # scratch tables: <batch>_texts -> <batch>_m_*
    ('P = "openalex.transient.oxjob2296_test_" if TEST else "openalex.works.reference_matcher_night_"',
     'P = re.sub(r"_texts$", "_m_", W["test_texts"])'),
    # the run ledger: ours, not the nightly matcher's
    ('RUNS, NIGHTS = "openalex.works.reference_matcher_runs", "openalex.works.reference_matcher_nights"',
     'RUNS, NIGHTS = None, "openalex.transient.listmatch_runs"'),
    # constants, not widgets: a run started with other values, or by hand in the workspace, can't reach production's Modal app
    # (which would refresh its index and take the shared token) or write under production's folder
    ('VOL = W["volume_dir"].rstrip("/")', f'VOL = "{OUTPUT_DIR}"'),
    ('''f"{W['endpoint']}{path}"''', f'"{ENDPOINT}" + path'),
    ('"warehouse": W["warehouse_id"]', f'"warehouse": "{WAREHOUSE}"'),
    # the trained models stay production's (read only)
    ('TRAIN = f"{VOL}/model"', f'TRAIN = "{PRODUCTION_MODELS}"'),
    # a failed stage fails its task (the matcher's test mode logs the failure and exits clean, as its shadow mode does)
    ('    if MODE == "live":\n        raise\n', '    raise\n'),
]


def reviewed_matcher(directory):
    """MatchReferences.py's source, only if all four matcher files are the reviewed ones."""
    for name, want in REVIEWED.items():
        with open(os.path.join(directory, name), "rb") as f:
            got = hashlib.sha256(f.read()).hexdigest()
        if got != want:
            raise RuntimeError(f"{name} is not the reviewed matcher (sha256 {got[:12]}, reviewed {want[:12]}): the matcher changed "
                               "on main. Review the change, redeploy the Modal app, rerun the parity batch, then update REVIEWED")
    with open(os.path.join(directory, "MatchReferences.py"), encoding="utf-8") as f:
        return f.read()


def with_substitutions(source):
    for theirs, ours in SUBSTITUTIONS:
        n = source.count(theirs)
        if n != 1:
            raise RuntimeError(f"expected exactly one of this line in MatchReferences.py, found {n}: {theirs}")
        source = source.replace(theirs, ours)
    return source


def check_parameters(mode, test_texts, texts_from, job_run_id, max_texts):
    if mode != "test":
        raise ValueError(f"this job runs the matcher in test mode only, got mode {mode!r}")
    if not re.fullmatch(TEXTS_RX, test_texts):
        raise ValueError(f"test_texts must be openalex.transient.listmatch_<batch>_texts (batch: letters and digits), got {test_texts!r}")
    if texts_from and not re.fullmatch(TEXTS_FROM_RX, texts_from):
        raise ValueError(f"texts_from must be a table in openalex_dev.rohan_lab or the unmatched listed outputs, got {texts_from!r}")
    # the matcher puts the run id into SQL and into its output folder's name; a job run's id is digits
    if not re.fullmatch(r"[0-9]{1,20}", job_run_id):
        raise ValueError(f"job_run_id must be the job run's id (digits): start this from the job, got {job_run_id!r}")
    if not re.fullmatch(r"[0-9]{1,9}", max_texts) or int(max_texts) < 1:
        raise ValueError(f"max_texts must be a positive whole number, got {max_texts!r}")


def copy_texts_sql(test_texts, texts_from):
    """The batch's texts, one row per text, from where they were prepared (the matcher's test mode wants text_hash, text, raw_text)."""
    return (f"CREATE OR REPLACE TABLE {test_texts} COMMENT 'Funder Reported Listed Match: texts of one batch, from {texts_from}' AS "
            f"SELECT text_hash, text, min(raw_text) AS raw_text FROM {texts_from} WHERE text_hash IS NOT NULL AND text IS NOT NULL GROUP BY text_hash, text")


def check_size(texts, max_texts):
    if texts == 0:
        raise ValueError("the batch has no texts")
    if texts > max_texts:
        raise ValueError(f"the batch has {texts:,} texts, over max_texts {max_texts:,}: raise max_texts on purpose to spend on it")


# COMMAND ----------

for name, default in (("mode", "test"), ("test_texts", ""), ("texts_from", ""), ("stage", "prepare"), ("job_run_id", ""), ("max_texts", "5000")):
    dbutils.widgets.text(name, default)
mode, test_texts, texts_from, stage, job_run_id, max_texts = (
    dbutils.widgets.get(k).strip() for k in ("mode", "test_texts", "texts_from", "stage", "job_run_id", "max_texts"))
check_parameters(mode, test_texts, texts_from, job_run_id, max_texts)
matcher = with_substitutions(reviewed_matcher(MATCHER_DIR))   # before anything is written
if stage == "prepare":
    if texts_from:
        spark.sql(copy_texts_sql(test_texts, texts_from))
    check_size(spark.table(test_texts).count(), int(max_texts))
os.chdir(MATCHER_DIR)   # the matcher imports refmatch.py and reads sql/ from its own folder
exec(compile(matcher, "MatchReferences.py", "exec"), globals())
