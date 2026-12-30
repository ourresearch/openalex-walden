# Databricks notebook source
# MAGIC %md
# MAGIC # Proposal links (oxjob #2933)
# MAGIC
# MAGIC Kyle, 7 Dec 2026: "when there's a new open grant proposal, link it to our output", daily. Each day this links the Open
# MAGIC Grants records no person has decided yet to the award that funded them: rules in code first (not funded, a personal
# MAGIC fellowship, no proposal link, not a public URL, document already served, link not answering), then Opus 5.5 with the 18 Dec
# MAGIC check's prompt, its rule 2 tightened on 18 Dec after the check (post hoc). Answers are appended to
# MAGIC `openalex.awards.award_proposal_links`; the 00:00 UTC Nightly serves
# MAGIC each record's latest link as asserted_by `matcher` unless a person has decided it (`lib/award_proposals.py`). Rules and
# MAGIC numbers: `lib/proposal_links.py`. DataCite "Proposal" deposits stay with the weekly review (`proposals/REVIEW.md`).
# MAGIC The run fails (the job's failure email) when the OGrants repository cannot be read (`NO_INTERNET`), when a record went
# MAGIC unanswered, or when the spend cap stopped a pass; what it answered is written first.

# COMMAND ----------

import datetime
import os
import sys

PACKAGE_ROOT = os.getcwd()                            # this notebook's folder in the git checkout
sys.path.insert(0, os.path.join(PACKAGE_ROOT, "lib"))
import proposal_links as PL  # noqa: E402

dbutils.widgets.text("table", PL.TABLE, "where answers are appended (a dev copy for a check run)")
dbutils.widgets.text("max_usd", "5", "no model pass starts past this estimated spend this run (a day brings about 0-3 records)")

# COMMAND ----------

blob = PL.fetch_ogrants()
tot = PL.run(spark, PACKAGE_ROOT, blob, datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None),
             max_usd=float(dbutils.widgets.get("max_usd")), table=dbutils.widgets.get("table").strip())
print(tot)
left = PL.unreached(tot)
if left:
    # the answers given are written; ending the run as failed is the alert (the job's failure email)
    raise RuntimeError(left + "; totals: " + str(tot))
dbutils.notebook.exit(str(tot))
