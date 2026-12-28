# Databricks notebook source
# Wellcome award recipients (oxjob #4091, ZD 31213): each grant's lead organisation, the partner organisations Wellcome funds at
# other places, and the countries of both. A task of the Awards job, after CORDIS's and Innovate UK's (all three write one table).
#
# Input: the newest s3://openalex-ingest/awards/wellcome/*.parquet (the object the Awards run just loaded: same pin). Before #4091
# these rows came from openalex.awards.wellcome_raw, a hand load of the 2025 edition: 6,670 newer grants had no recipient at all.
# additional_locations_json (ingest wellcome_awards.py) is the workbook's second sheet: [{funded, name, city, country}] per grant.
# Output: the provenance = 'wellcome_trust' slice of openalex.awards.award_recipients_raw, nothing else. One MERGE on the
# Nightly's RECIPIENT_RAW_UNIQUE key: unchanged rows stay, new rows insert, rows Wellcome no longer lists are deleted. A grant
# the newest object leaves out keeps the rows it has, as the Awards job keeps the grant.
#
# Rows:
# - organisation: the lead (`lead`), and each additional location Wellcome marks "Yes, receives funding" (`partner`). A "No" is a
#   place where research happens and no money goes: left out.
# - country: one per distinct country of those organisations, basis organisation_location. Wellcome gives no shares, so share is
#   NULL and the Nightly splits equally (help.openalex.org/data/awards/#recipientcountries), as for CORDIS without shares.
# A country name that is no single ISO country (Serbia and Montenegro) gives no country row; the run prints those names.
#
# Guards, all before the write: an object without the second sheet, a malformed or duplicate row, an empty result, or more removed
# rows than `max_removed` (blank: 1% of the slice, at least 100) stop the run and change nothing. mode=dry writes nothing.
# Undo: remove this task (jobs/create_or_update_awards.yaml), then put this slice back from the table's version before the first
# run (DELETE the slice, INSERT it from VERSION AS OF). Not RESTORE: CORDIS and Innovate UK write the same table. The Nightly then
# stops at RECIPIENT_ROWS_DROP_wellcome_trust_* until allowed.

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
PREFIX = "s3://openalex-ingest/awards/wellcome/"
SLICE = "provenance = 'wellcome_trust'"
KEY = ("provenance", "staging_id", "funder_id", "award_key", "kind", "country_code", "region_code", "region_vocabulary",
       "basis", "name", "role", "ror")           # award_recipients.py RECIPIENT_RAW_UNIQUE
LOCATIONS = "array<struct<funded:string,name:string,city:string,country:string>>"
ADAPTER = "wellcome-recipients-v1"
# CreateAwardRecipientsRaw.ipynb's spellings (country_aliases), then the four only Wellcome's second sheet uses
ALIASES = {"bolivia, plurinational state of": "BO", "bosnia-herzegovina": "BA", "congo, democratic republic of": "CD",
           "congo, the democratic republic of the": "CD", "cote d'ivoire": "CI", "czech republic": "CZ", "côte d'ivoire": "CI",
           "dominican republic": "DO", "korea, republic of": "KR", "palestine, state of": "PS", "palestinian territories": "PS",
           "taiwan, province of china": "TW", "tanzania, united republic of": "TZ", "trinidad and tobago": "TT", "türkiye": "TR",
           "venezuela, bolivarian republic of": "VE", "viet nam": "VN",
           "congo, republic of": "CG", "reunion": "RE", "cape verde": "CV", "sao tome & principe": "ST"}
# a prod write needs the prod pair; any other target is a dev copy (openalex_dev only), never a second prod table
if (TARGET, AWARDS_RAW) != PROD and not TARGET.startswith("openalex_dev."):
    raise ValueError(f"target/awards_raw must be the prod pair {PROD} or a target under openalex_dev")


def organisations_sql(source, awards_raw, countries="openalex.common.countries"):
    """CTEs up to `o`: one row per organisation Wellcome funds on a grant we hold. `source` is the object's rows."""
    aliases = ", ".join('("{}", "{}")'.format(k, v) for k, v in ALIASES.items())
    return f"""
WITH country_names AS (
  SELECT value, min(code) code FROM (
    SELECT lower(trim(v)) value, upper(id) code FROM {countries} LATERAL VIEW explode(array(id, alpha_3, display_name, full_name)) c AS v
    WHERE nullif(trim(v), '') IS NOT NULL)
  GROUP BY value HAVING count(DISTINCT code) = 1
),
codes AS (
  SELECT value, code FROM country_names
  UNION ALL
  SELECT x.value, x.code FROM (SELECT * FROM VALUES {aliases} AS t(value, code)) x LEFT ANTI JOIN country_names n ON n.value = x.value
),
listed AS (
  SELECT grant_ref, recipient_org_name name, recipient_orgcountry country, 'lead' role,
         CASE WHEN recipient_org_id RLIKE '^https://ror.org/[0-9a-z]{{9}}$' THEN recipient_org_id END ror
  FROM {source}
  UNION ALL
  SELECT grant_ref, x.name, x.country, 'partner', CAST(NULL AS STRING)
  FROM (SELECT grant_ref, x FROM {source} LATERAL VIEW explode(from_json(additional_locations_json, '{LOCATIONS}')) e AS x) y
  WHERE x.funded = 'Yes'
),
a AS (SELECT DISTINCT provenance, funder_id, funder_award_id FROM {awards_raw} WHERE {SLICE}),
o AS (
  SELECT a.provenance, a.funder_id, a.funder_award_id, trim(l.name) name, l.role, l.ror, l.country, c.code country_code
  FROM listed l JOIN a ON a.funder_award_id = l.grant_ref LEFT JOIN codes c ON c.value = lower(trim(l.country))
)"""


def rows_sql(source, awards_raw, countries="openalex.common.countries"):
    """The rows, as the Nightly reads them (award_recipients.py): one source assertion per row."""
    return organisations_sql(source, awards_raw, countries) + f""",
r AS (
  SELECT DISTINCT provenance, funder_id, funder_award_id, 'organisation' kind, country_code, 'funder_reported' basis,
         CASE role WHEN 'lead' THEN 'recipient_org_name' ELSE 'additional_locations_json.name' END source_field, name, role, ror
  FROM o WHERE nullif(name, '') IS NOT NULL
  UNION ALL
  SELECT provenance, funder_id, funder_award_id, 'country', country_code, 'organisation_location',
         CASE min(role) WHEN 'lead' THEN 'recipient_orgcountry' ELSE 'additional_locations_json.country' END,
         CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING)
  FROM o WHERE country_code IS NOT NULL GROUP BY provenance, funder_id, funder_award_id, country_code
)
SELECT abs(xxhash64(concat(funder_id, ':', lower(funder_award_id)))) % 9000000000 staging_id, funder_id,
  lower(funder_award_id) award_key, provenance, funder_award_id, kind, country_code, CAST(NULL AS STRING) region_code,
  CAST(NULL AS STRING) region_vocabulary, basis, CAST(NULL AS DOUBLE) share, CAST(NULL AS STRING) share_basis, source_field,
  'funder' asserted_by, '{ADAPTER}' adapter_version, current_timestamp() asserted_at, name, role, ror
FROM r
"""


def kept_sql(source, target):
    """The rows the table holds for grants this object leaves out: they go into the MERGE's source, so it doesn't delete them."""
    return f"""SELECT t.staging_id, t.funder_id, t.award_key, t.provenance, t.funder_award_id, t.kind, t.country_code, t.region_code,
  t.region_vocabulary, t.basis, t.share, t.share_basis, t.source_field, t.asserted_by, t.adapter_version, t.asserted_at, t.name, t.role, t.ror
FROM {target} t LEFT ANTI JOIN {source} s ON lower(s.grant_ref) = t.award_key WHERE t.{SLICE}"""


def unmapped_sql(source, awards_raw, countries="openalex.common.countries"):
    return organisations_sql(source, awards_raw, countries) + """
SELECT country, count(*) n FROM o WHERE country_code IS NULL GROUP BY country ORDER BY n DESC, country"""


def bad_rows_sql(rows):
    return f"""SELECT count(*) n FROM {rows} WHERE NOT coalesce(length(funder_award_id) > 0 AND staging_id IS NOT NULL
      AND funder_id IS NOT NULL AND share IS NULL AND CASE kind
        WHEN 'country' THEN country_code RLIKE '^[A-Z]{{2}}$' AND name IS NULL AND role IS NULL AND ror IS NULL
        WHEN 'organisation' THEN length(trim(name)) > 0 AND role IN ('lead','partner')
          AND (country_code IS NULL OR country_code RLIKE '^[A-Z]{{2}}$') END, false)"""


def duplicate_keys_sql(rows):
    return f"SELECT count(*) n FROM (SELECT 1 FROM {rows} GROUP BY {', '.join(KEY)} HAVING count(*) > 1)"


def pin_sql(prefix):
    """The Awards job's own pin of a prefix (CreateOrUpdateAwards.sql): newest modification time, then path."""
    return (f"SELECT max_by(_metadata.file_path, struct(_metadata.file_modification_time, _metadata.file_path)) o "
            f"FROM read_files('{prefix}*.parquet', format => 'parquet')")

# COMMAND ----------

one = lambda sql: spark.sql(sql).collect()[0]
OBJECT = one(pin_sql(PREFIX)).o
SOURCE = f"read_files('{OBJECT}', format => 'parquet')"
if "additional_locations_json" not in spark.sql(f"SELECT * FROM {SOURCE} LIMIT 0").columns:
    raise ValueError(f"WELLCOME_RECIPIENTS_NO_COLUMN: {OBJECT} has no additional_locations_json (ingest wellcome_awards.py)")
# A temp view, not a cache (serverless has none): every check below and the MERGE read the same object and awards raw.
spark.sql(rows_sql(SOURCE, AWARDS_RAW) + " UNION ALL " + kept_sql(SOURCE, TARGET)).createOrReplaceTempView("wellcome_recipients_new")
bad, dup = (one(q("wellcome_recipients_new")).n for q in (bad_rows_sql, duplicate_keys_sql))
if bad or dup:
    raise ValueError(f"WELLCOME_RECIPIENTS_SHAPE: {bad} malformed rows, {dup} duplicate keys")
on = " AND ".join(f"t.{k} <=> s.{k}" for k in KEY)
old = one(f"SELECT count(*) n FROM {TARGET} WHERE {SLICE}").n
new = one("SELECT count(*) n FROM wellcome_recipients_new").n
removed = one(f"SELECT count(*) n FROM (SELECT * FROM {TARGET} WHERE {SLICE}) t LEFT ANTI JOIN wellcome_recipients_new s ON {on}").n
cap = int(MAX_REMOVED) if MAX_REMOVED else max(100, old // 100)
by_kind = {f"{r.kind}_{r.role or 'rows'}": r.n for r in spark.sql(
    "SELECT kind, role, count(*) n FROM wellcome_recipients_new GROUP BY 1, 2 ORDER BY 1, 2").collect()}
several = one("""SELECT count(*) n FROM (SELECT award_key FROM wellcome_recipients_new WHERE kind = 'country'
  GROUP BY award_key HAVING count(*) > 1)""").n
summary = {"object": OBJECT, "rows_before": old, "rows_after": new, "added": new - old + removed, "removed": removed, **by_kind,
           "awards_with_several_countries": several, "max_removed": cap, "mode": MODE,
           "unmapped_countries": {str(r.country): r.n for r in spark.sql(unmapped_sql(SOURCE, AWARDS_RAW)).collect()}}
print(json.dumps(summary))
if new <= one(f"SELECT count(*) n FROM ({kept_sql(SOURCE, TARGET)})").n:
    raise ValueError("WELLCOME_RECIPIENTS_EMPTY: no rows built from " + OBJECT)
if removed > cap:
    raise ValueError(f"WELLCOME_RECIPIENTS_REMOVED: {removed} rows would go (cap {cap}); check the object, or rerun with a reviewed max_removed")

# COMMAND ----------

if MODE == "dry":
    dbutils.notebook.exit(json.dumps({**summary, "state": "DRY"}))
spark.sql(f"""MERGE INTO {TARGET} t USING wellcome_recipients_new s ON {on}
WHEN MATCHED AND NOT (t.share <=> s.share AND t.source_field <=> s.source_field AND t.adapter_version <=> s.adapter_version)
  THEN UPDATE SET share = s.share, share_basis = s.share_basis, source_field = s.source_field,
    adapter_version = s.adapter_version, asserted_at = s.asserted_at
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.{SLICE} THEN DELETE""")
after = one(f"SELECT count(*) n FROM {TARGET} WHERE {SLICE}").n
if after != new:
    raise ValueError(f"WELLCOME_RECIPIENTS_WRITE: the slice holds {after} rows after the MERGE, {new} built")
dbutils.notebook.exit(json.dumps({**summary, "state": "WRITTEN"}))
