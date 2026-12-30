# Databricks notebook source
# Innovate UK award recipients (oxjob #2014): every partner UKRI lists on a project, with its role and its share of the award, the
# way CreateCordisRecipients.py does it for CORDIS. A task of the Awards job, after that one (both write one table).
#
# Input: OBJECT, the object sources.csv's innovate_uk row names (a test holds the two equal), column organisations_json
# (scripts/local/innovateuk_to_s3.py: each partner once, with role, country and award).
# Output: the provenance = 'innovate_uk' slice of openalex.awards.award_recipients_raw, nothing else. One MERGE on the
# Nightly's RECIPIENT_RAW_UNIQUE key: unchanged rows stay as they are, changed shares update, new rows insert, rows UKRI no
# longer lists are deleted.
#
# Rows: one organisation row per (award, partner, role, country). share = the partner's award / the project's, so the shares of
# a project add up to 1 (2 projects on 7 Dec 2026 fall short: UKRI left a partner's name blank). A partner UKRI gives no award figure for (the company in a Knowledge Transfer Partnership, mostly) is
# listed without a share. No country rows: UKRI gives a UK region, not a country, and the awards' country isn't in question.
# The lead organisation shown on the award stays innovate_uk.sql's; recipients never feed it.
#
# Guards, all before the write: a malformed or duplicate row, an empty result, a project whose shares add up to more than 1, or
# more removed rows than `max_removed` (blank: 1% of the slice, at least 100) stop the run and change nothing. mode=dry writes nothing.
# Undo: remove this task (jobs/create_or_update_awards.yaml) and its call in CreateAwardRecipientsRaw.ipynb, and delete this slice from award_recipients_raw (not RESTORE:
# CORDIS's task writes the same table). The Nightly then stops at RECIPIENT_ROWS_DROP_innovate_uk_organisation until allowed.

import json

dbutils.widgets.text("target", "openalex.awards.award_recipients_raw")
dbutils.widgets.text("awards_raw", "openalex.awards.openalex_awards_raw")
dbutils.widgets.text("max_removed", "")     # blank: 1% of the slice's rows, at least 100
dbutils.widgets.dropdown("mode", "apply", ["apply", "dry"])
TARGET = dbutils.widgets.get("target").strip()
AWARDS_RAW = dbutils.widgets.get("awards_raw").strip()
MAX_REMOVED = dbutils.widgets.get("max_removed").strip()
MODE = dbutils.widgets.get("mode")

PROD = ("openalex.awards.award_recipients_raw", "openalex.awards.openalex_awards_raw")
OBJECT = "s3://openalex-ingest/awards/innovateuk/innovateuk_projects_20261207.parquet"
SLICE = "provenance = 'innovate_uk'"
KEY = ("provenance", "staging_id", "funder_id", "award_key", "kind", "country_code", "region_code", "region_vocabulary",
       "basis", "name", "role", "ror")           # award_recipients.py RECIPIENT_RAW_UNIQUE
ORGANISATIONS = "array<struct<role:string,name:string,country:string,award:double>>"
ADAPTER = "innovate-uk-recipients-v1"
# a prod write needs the prod pair; any other target is a dev copy (openalex_dev only), never a second prod table
if (TARGET, AWARDS_RAW) != PROD and not TARGET.startswith("openalex_dev."):
    raise ValueError(f"target/awards_raw must be the prod pair {PROD} or a target under openalex_dev")


def rows_sql(source, awards_raw):
    """The rows, as the Nightly reads them (award_recipients.py). `source` is the object's rows (a fixture table in the tests)."""
    return f"""
WITH ex AS (
  SELECT CAST(project_number AS STRING) number, award_amount total, x
  FROM {source} LATERAL VIEW explode(from_json(organisations_json, '{ORGANISATIONS}')) e AS x
),
a AS (SELECT DISTINCT provenance, funder_id, funder_award_id FROM {awards_raw} WHERE {SLICE}),
r AS (
  SELECT a.provenance, a.funder_id, a.funder_award_id, ex.x.name name, ex.x.role role, ex.x.country country_code,
         CASE WHEN ex.total > 0 THEN round(ex.x.award / ex.total, 6) END share
  FROM ex JOIN a ON a.funder_award_id = ex.number
)
SELECT abs(xxhash64(concat(funder_id, ':', lower(funder_award_id)))) % 9000000000 staging_id, funder_id,
  lower(funder_award_id) award_key, provenance, funder_award_id, 'organisation' kind, country_code,
  CAST(NULL AS STRING) region_code, CAST(NULL AS STRING) region_vocabulary, 'funder_reported' basis, share,
  CASE WHEN share IS NOT NULL THEN 'award_offered' END share_basis, 'organisations_json.name' source_field,
  'funder' asserted_by, '{ADAPTER}' adapter_version, current_timestamp() asserted_at, name, role, CAST(NULL AS STRING) ror
FROM r
"""


def bad_rows_sql(rows):
    return f"""SELECT count(*) n FROM {rows} WHERE NOT coalesce(length(funder_award_id) > 0 AND staging_id IS NOT NULL
      AND funder_id IS NOT NULL AND length(trim(name)) > 0 AND role IN ('lead','partner') AND (share IS NULL OR share BETWEEN 0 AND 1)
      AND (country_code IS NULL OR country_code = 'GB'), false)"""


def duplicate_keys_sql(rows):
    return f"SELECT count(*) n FROM (SELECT 1 FROM {rows} GROUP BY {', '.join(KEY)} HAVING count(*) > 1)"


def shares_over_sql(rows):
    return f"""SELECT count(*) n FROM (SELECT funder_award_id FROM {rows} GROUP BY funder_award_id
      HAVING sum(share) > 1.001)"""

# COMMAND ----------

# A temp view, not a cache (serverless has none): every check below and the MERGE read the same object and awards raw.
spark.sql(rows_sql(f"read_files('{OBJECT}', format => 'parquet')", AWARDS_RAW)).createOrReplaceTempView("iuk_recipients_new")
one = lambda sql: spark.sql(sql).collect()[0]
bad, dup, over = (one(q("iuk_recipients_new")).n for q in (bad_rows_sql, duplicate_keys_sql, shares_over_sql))
if bad or dup or over:
    raise ValueError(f"IUK_RECIPIENTS_SHAPE: {bad} malformed rows, {dup} duplicate keys, {over} projects whose shares add up to more than 1")
on = " AND ".join(f"t.{k} <=> s.{k}" for k in KEY)
old = one(f"SELECT count(*) n FROM {TARGET} WHERE {SLICE}").n
new = one("SELECT count(*) n FROM iuk_recipients_new").n
removed = one(f"SELECT count(*) n FROM (SELECT * FROM {TARGET} WHERE {SLICE}) t LEFT ANTI JOIN iuk_recipients_new s ON {on}").n
cap = int(MAX_REMOVED) if MAX_REMOVED else max(100, old // 100)
summary = {"object": OBJECT, "rows_before": old, "rows_after": new, "added": new - old + removed, "removed": removed,
           "max_removed": cap, "mode": MODE}
print(json.dumps(summary))
if not new:
    raise ValueError("IUK_RECIPIENTS_EMPTY: no rows built from " + OBJECT)
if removed > cap:
    raise ValueError(f"IUK_RECIPIENTS_REMOVED: {removed} rows would go (cap {cap}); check the object, or rerun with a reviewed max_removed")

# COMMAND ----------

if MODE == "dry":
    dbutils.notebook.exit(json.dumps({**summary, "state": "DRY"}))
spark.sql(f"""MERGE INTO {TARGET} t USING iuk_recipients_new s ON {on}
WHEN MATCHED AND NOT (t.share <=> s.share AND t.share_basis <=> s.share_basis AND t.adapter_version <=> s.adapter_version)
  THEN UPDATE SET share = s.share, share_basis = s.share_basis, adapter_version = s.adapter_version, asserted_at = s.asserted_at
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.{SLICE} THEN DELETE""")
after = one(f"SELECT count(*) n FROM {TARGET} WHERE {SLICE}").n
if after != new:
    raise ValueError(f"IUK_RECIPIENTS_WRITE: the slice holds {after} rows after the MERGE, {new} built")
dbutils.notebook.exit(json.dumps({**summary, "state": "WRITTEN"}))
