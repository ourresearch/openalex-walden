# Databricks notebook source
# MAGIC %md
# MAGIC # Clinical trials: does every registry word still have a place in our lists? (oxjob #3257, contract v3)
# MAGIC Runs at the end of Nightly Clinical Trials, whatever the other tasks did (`run_if: ALL_DONE`). Nothing waits on it:
# MAGIC the build has already published, with null where a word is unknown. It fails, so the job's failure alert fires, when
# MAGIC 1. a registry used a status or treatment type the contract's mapping doesn't have (`registry_new_words`), or
# MAGIC 2. ClinicalTrials.gov changed one of its two lists, which ours mirror.
# MAGIC
# MAGIC When ClinicalTrials.gov's list can't be read tonight, that is printed and nothing fails: the next night reads it again.

# COMMAND ----------

import os
import sys

dbutils.widgets.text("table_prefix", "", "dev_ for the dev tables")
S = "openalex.clinical_trials." + dbutils.widgets.get("table_prefix").strip()
sys.path.insert(0, os.path.join(os.getcwd(), "lib"))
import registry_words as rw

found = rw.new_word_lines([r.asDict() for r in spark.sql(
    f"SELECT * FROM {S}registry_new_words ORDER BY registrations DESC, registry, word").collect()])
try:
    found += rw.standard_changes(rw.fetch())
except Exception as e:
    print(f"ClinicalTrials.gov's lists couldn't be read tonight ({type(e).__name__}: {e}); checked again tomorrow")
print("\n".join(found) or "every word has a mapping, and ClinicalTrials.gov's lists are unchanged")
if found:
    raise RuntimeError("TRIALS_NEW_REGISTRY_WORD:\n" + "\n".join(found) + "\n"
        "What to do: these records are served with null and the registry's own words, so nothing is wrong on the site. Give "
        "the word its row in oxjobs working/clinical-trials-schema/contract/mappings/ (#3244 owns the file; a new value in "
        "a list is Jason's decision, a new word for an old value isn't), then run "
        "trial_build/tests/revendor.sh <oxjobs commit>, the tests, and push. A word we choose to leave without a value gets "
        "a row with null, which ends this alert.")
dbutils.notebook.exit("every word has a mapping")
