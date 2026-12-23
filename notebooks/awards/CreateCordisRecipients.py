# Databricks notebook source
# CORDIS and ERC award recipients, from the CORDIS feed itself (oxjob #123.5, ZD 27257): every organisation CORDIS lists on a
# project, with its CORDIS role, rebuilt on every Awards run (a task after create_or_update_awards), so a project the monthly
# CORDIS fetch adds gets its organisations the same day and the 16 Oct 2026 one-off rows (af1016) are replaced by the feed's.
#
# Input: the newest s3://openalex-ingest/awards/european_commission/*.parquet (the object the Awards run just loaded: same pin,
# newest modification time then path), column organisations_json (ingest cordis_awards.py: every organisation, CORDIS's order,
# role label and PIC). An object without that column changes nothing before the feed first carried it, and stops the
# task after (CORDIS_RECIPIENTS_NO_COLUMN).
# Output: the provenance IN ('cordis','erc') slice of openalex.awards.award_recipients_raw, nothing else. One MERGE on the
# Nightly's RECIPIENT_RAW_UNIQUE key: unchanged rows are left as they are (asserted_at too), changed shares update, new rows
# insert, rows CORDIS no longer lists are deleted.
#
# Rows (the af1016 rule, extended to every role):
# - one organisation row per (award, name, role, country). Roles: coordinator -> lead and participant -> partner (as served
#   since 16 Oct); thirdParty -> third_party, associatedPartner -> associated_partner, internationalPartner ->
#   international_partner, and CORDIS's own `partner` (H2020 MSCA partner organisations) -> partner_organisation. A role
#   CORDIS adds later stops the run (CORDIS_ROLE_UNKNOWN) rather than dropping or guessing.
#   A beneficiary's row (lead, partner) carries share = its EC contribution / the beneficiaries' total (two CORDIS entries
#   with the same name, role and country: their sum), when every beneficiary has a contribution and the total is > 0
#   (share_basis ec_contribution; oxjob #3291, ZD 29720). The other roles' share stays NULL: associated and MSCA partner
#   organisations get no EU money, and a third party's contribution sits inside its beneficiary's (all 24 Horizon Europe
#   projects with a third party > 0 on 11 Dec: beneficiaries' total = ecMaxContribution). So an award's organisation
#   shares sum to 1 and, per country, to its country share where it has one.
# - one country row per (award, organisation country), basis organisation_location, from the beneficiaries only (coordinator
#   and participants, the organisations that sign and receive EU money). Share = the country's EC contribution / the award's,
#   only when every beneficiary has a country and a contribution and the total is > 0 (share_basis ec_contribution); else
#   NULL (the Nightly splits equally).
# - an award is a cordis or erc row of the awards raw table whose funder_award_id is the CORDIS project id.
# institution_awarded and lead_investigator stay the coordinator's (cordis.sql / erc.sql); recipients never feed them.
# - ror, on organisation rows only: the ROR id of the organisation's PIC (CORDIS's organisation id) in cordis_pic_rors.csv beside
#   this notebook, else NULL. The Nightly (award_recipient_orgs.py) takes a ROR before the name, country-guarded, so a legal name
#   the matcher has no answer for (ACADEMISCH ZIEKENHUIS LEIDEN) still reaches its institution (oxjob #2118, ZD 27257, 29720).
#   (EC contributions are summed as decimals: float sums depend on row order, and flipped ~60 shares' 6th decimal from run to run.)
#   Two CORDIS entries in one row (same name, role, country) carry a ROR only when their PICs all give the same one.
#   The file: 2,146 PICs from scanR's public pic_ror.json (French research ministry; 25 Nov 2026 copy), each with a second check,
#   in the same country. 1,005: the ROR record also carries the CORDIS legal or short name (blind-judged 21 Dec 2026, 58 of 60
#   pairs right for each of three judges). 1,141: the CORDIS homepage host is the ROR record's, no other record carries a CORDIS
#   name of the PIC, the record has no ROR children, and no served row of the PIC shows another institution (but MIRTEC, 7
#   rows our matcher gave to CERTH under a spelling only the S3 object has; blind-judged 22 Dec 2026, 60 of 60 for each of two judges; 57 subsidiary-to-group or sister pairs then dropped by hand). The map alone is
#   right about 81-84% of the time (#123.5): never add PICs from it without a second check.
#   A change to the file swaps the rows it touches (ror is in the key), so past max_removed run this once by hand, mode=dry first.
#
# Guards, all before the write: a malformed or duplicate row, an unknown role, an empty result, or more removed rows than
# `max_removed` (blank: 1% of the slice, at least 100) stop the run and change nothing. mode=dry reports and writes nothing.
# Undo: put back this task's rows from the version before this run's MERGE, and remove this task from
# jobs/create_or_update_awards.yaml. Not RESTORE TABLE: CreateInnovateUKRecipients.py writes the same table.

import csv
import json
import os
import re

dbutils.widgets.text("target", "openalex.awards.award_recipients_raw")
dbutils.widgets.text("awards_raw", "openalex.awards.openalex_awards_raw")
dbutils.widgets.text("object", "")          # blank: the newest object under PREFIX; a dev check names its own copy
dbutils.widgets.text("max_removed", "")     # blank: 1% of the slice's rows, at least 100
dbutils.widgets.dropdown("mode", "apply", ["apply", "dry"])
TARGET = dbutils.widgets.get("target").strip()
AWARDS_RAW = dbutils.widgets.get("awards_raw").strip()
OBJECT = dbutils.widgets.get("object").strip()
MAX_REMOVED = dbutils.widgets.get("max_removed").strip()
MODE = dbutils.widgets.get("mode")

PROD = ("openalex.awards.award_recipients_raw", "openalex.awards.openalex_awards_raw")
PREFIX = "s3://openalex-ingest/awards/european_commission/"
SLICE = "provenance IN ('cordis','erc')"
KEY = ("provenance", "staging_id", "funder_id", "award_key", "kind", "country_code", "region_code", "region_vocabulary",
       "basis", "name", "role", "ror")           # award_recipients.py RECIPIENT_RAW_UNIQUE
ROLES = {"coordinator": "lead", "participant": "partner", "thirdParty": "third_party",
         "associatedPartner": "associated_partner", "internationalPartner": "international_partner",
         "partner": "partner_organisation"}
BENEFICIARIES = ("lead", "partner")
ORGANISATIONS = ("array<struct<role:string,name:string,short_name:string,country:string,city:string,organisation_id:string,"
                 "activity_type:string,ec_contribution:string,order:string,terminated:boolean>>")
ADAPTER = "cordis-recipients-v2"
# a prod write needs the prod pair; any other target is a dev copy (openalex_dev only), never a second prod table
if (TARGET, AWARDS_RAW) != PROD and not TARGET.startswith("openalex_dev."):
    raise ValueError(f"target/awards_raw must be the prod pair {PROD} or a target under openalex_dev")
# CORDIS's name, spaces collapsed; a name CORDIS ships still CSV-quoted ("X ""Y""", 84 names on 9 Dec) is unquoted.
_N = "trim(regexp_replace(ex.x.name, '\\\\s+', ' '))"
NAME_SQL = (f"CASE WHEN {_N} LIKE '\"%\"' AND {_N} LIKE '%\"\"%' "
            f"THEN trim(replace(substr({_N}, 2, length({_N}) - 2), '\"\"', '\"')) ELSE {_N} END")
ROLE_CASE = " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in ROLES.items())


def pic_rors_sql(path):
    """cordis_pic_rors.csv as a relation (pic, ror). A malformed or repeated PIC stops the run: a repeat would double its shares."""
    with open(path, newline="", encoding="utf-8") as fh:
        rows = [(r["pic"], r["ror"]) for r in csv.DictReader(fh)]
    bad = [r for r in rows if not re.fullmatch(r"[0-9]{9}", r[0]) or not re.fullmatch(r"https://ror\.org/0[0-9a-z]{6}[0-9]{2}", r[1])]
    if bad or not rows or len({r[0] for r in rows}) != len(rows):
        raise ValueError(f"CORDIS_PIC_RORS_INVALID: {len(rows)} rows, {len({r[0] for r in rows})} PICs, malformed {bad[:5]}")
    return "SELECT * FROM VALUES " + ",".join(f"('{p}','{r}')" for p, r in rows) + " AS pic_rors(pic, ror)"


def rows_sql(source, awards_raw, pic_rors):
    """The rows, as the Nightly reads them (award_recipients.py): one source assertion per row. `source` is the object's rows
    (read_files of OBJECT here; a fixture table in the tests), `pic_rors` the relation pic_rors_sql gives."""
    return f"""
WITH src AS (
  SELECT cordis_project_id, from_json(organisations_json, '{ORGANISATIONS}') orgs
  FROM {source} WHERE nullif(trim(cordis_project_id), '') IS NOT NULL
),
ex AS (SELECT src.cordis_project_id, x FROM src LATERAL VIEW explode(src.orgs) e AS x),
a AS (SELECT DISTINCT provenance, funder_id, funder_award_id FROM {awards_raw} WHERE {SLICE}),
iso AS (SELECT DISTINCT upper(id) a2 FROM openalex.common.countries),
p AS ({pic_rors}),
o AS (
  SELECT a.provenance, a.funder_id, a.funder_award_id, {NAME_SQL} name,
         ex.x.role cordis_role, CASE ex.x.role {ROLE_CASE} END role, iso.a2 country_code,
         try_cast(ex.x.ec_contribution AS DECIMAL(20,4)) ec, p.ror
  FROM ex JOIN a ON a.funder_award_id = ex.cordis_project_id
  LEFT JOIN p ON p.pic = trim(ex.x.organisation_id)
  LEFT JOIN iso ON iso.a2 = CASE upper(trim(ex.x.country)) WHEN 'UK' THEN 'GB' WHEN 'EL' THEN 'GR' ELSE upper(trim(ex.x.country)) END
  WHERE nullif(trim(ex.x.name), '') IS NOT NULL
),
b AS (SELECT * FROM o WHERE role IN {BENEFICIARIES}),
t AS (
  SELECT provenance, funder_award_id, CAST(sum(ec) AS DOUBLE) total, count_if(ec IS NULL OR ec < 0 OR country_code IS NULL) = 0 complete,
         count_if(ec IS NULL OR ec < 0) = 0 paid
  FROM b GROUP BY provenance, funder_award_id
),
r AS (
  SELECT o.provenance, o.funder_id, o.funder_award_id, 'organisation' kind, o.country_code, o.name, o.role,
         'organisations_json.name' source_field,
         CASE WHEN any_value(t.paid) AND any_value(t.total) > 0 THEN round(CAST(sum(o.ec) AS DOUBLE) / any_value(t.total), 6) END share,
         CASE WHEN count(o.ror) = count(*) AND count(DISTINCT o.ror) = 1 THEN max(o.ror) END ror
  FROM o LEFT JOIN t ON t.provenance = o.provenance AND t.funder_award_id = o.funder_award_id AND o.role IN {BENEFICIARIES}
  GROUP BY o.provenance, o.funder_id, o.funder_award_id, o.country_code, o.name, o.role
  UNION ALL
  SELECT b.provenance, b.funder_id, b.funder_award_id, 'country', b.country_code, CAST(NULL AS STRING), CAST(NULL AS STRING),
         'organisations_json.country',
         CASE WHEN any_value(t.complete) AND any_value(t.total) > 0 THEN round(CAST(sum(b.ec) AS DOUBLE) / any_value(t.total), 6) END,
         CAST(NULL AS STRING)
  FROM b JOIN t ON t.provenance = b.provenance AND t.funder_award_id = b.funder_award_id
  WHERE b.country_code IS NOT NULL
  GROUP BY b.provenance, b.funder_id, b.funder_award_id, b.country_code
)
SELECT abs(xxhash64(concat(funder_id, ':', lower(funder_award_id)))) % 9000000000 staging_id, funder_id,
  lower(funder_award_id) award_key, provenance, funder_award_id, kind, country_code, CAST(NULL AS STRING) region_code,
  CAST(NULL AS STRING) region_vocabulary, CASE kind WHEN 'country' THEN 'organisation_location' ELSE 'funder_reported' END basis,
  share, CASE WHEN share IS NOT NULL THEN 'ec_contribution' END share_basis, source_field, 'funder' asserted_by,
  '{ADAPTER}' adapter_version, current_timestamp() asserted_at, name, role, ror
FROM r
"""


def unknown_roles_sql(source, awards_raw, pic_rors):
    """The CORDIS roles ROLES doesn't map: the rows query up to its organisations, then those with no role."""
    return rows_sql(source, awards_raw, pic_rors).split("\nb AS (", 1)[0].rstrip().rstrip(",") + \
        "\nSELECT DISTINCT cordis_role FROM o WHERE role IS NULL"


def pin_sql(prefix):
    """The Awards job's own pin of a prefix (CreateOrUpdateAwards.sql): newest modification time, then path."""
    return (f"SELECT max_by(_metadata.file_path, struct(_metadata.file_modification_time, _metadata.file_path)) o "
            f"FROM read_files('{prefix}*.parquet', format => 'parquet')")

# COMMAND ----------

if not OBJECT:
    OBJECT = spark.sql(pin_sql(PREFIX)).collect()[0].o
print("object:", OBJECT)
cols = spark.sql(f"SELECT * FROM read_files('{OBJECT}', format => 'parquet') LIMIT 0").columns
if "organisations_json" not in cols:
    # Before the feed first carried the column, skip. After that, a missing column means the fetcher broke or was reverted:
    # stop, rather than leave the recipients silently frozen.
    built = spark.sql(f"SELECT count(*) n FROM {TARGET} WHERE {SLICE} AND adapter_version = '{ADAPTER}'").collect()[0].n
    if built:
        raise ValueError(f"CORDIS_RECIPIENTS_NO_COLUMN: {OBJECT} has no organisations_json, but {built} rows came from it before")
    dbutils.notebook.exit(json.dumps({"object": OBJECT, "state": "SKIPPED",
                                      "reason": "no organisations_json in this object yet: cordis/erc recipients left as they are"}))

# COMMAND ----------

SOURCE = f"read_files('{OBJECT}', format => 'parquet')"
PIC_RORS = pic_rors_sql(os.path.join(os.getcwd(), "cordis_pic_rors.csv"))      # beside this notebook (notebooks/awards)
unknown = [r.cordis_role for r in spark.sql(unknown_roles_sql(SOURCE, AWARDS_RAW, PIC_RORS)).collect()]
if unknown:
    raise ValueError(f"CORDIS_ROLE_UNKNOWN: {unknown}: map each in ROLES (and award_recipients.py's ORG_ROLES) first")
# A temp view, not a cache (serverless has none): every check below and the MERGE read the same object and awards raw.
spark.sql(rows_sql(SOURCE, AWARDS_RAW, PIC_RORS)).createOrReplaceTempView("cordis_recipients_new")

# COMMAND ----------

# Guards before any write: the Nightly's own shape and key checks, then the removal cap.
on = " AND ".join(f"t.{k} <=> s.{k}" for k in KEY)
bad = spark.sql(f"""SELECT count(*) n FROM cordis_recipients_new WHERE NOT coalesce(
    length(provenance) > 0 AND length(funder_award_id) > 0 AND staging_id IS NOT NULL AND funder_id IS NOT NULL
    AND length(award_key) > 0 AND (share IS NULL OR share BETWEEN 0 AND 1)
    AND CASE kind WHEN 'country' THEN country_code RLIKE '^[A-Z]{{2}}$' AND name IS NULL AND role IS NULL
                  WHEN 'organisation' THEN length(trim(name)) > 0 AND role IN {tuple(ROLES.values())}
                    AND (country_code IS NULL OR country_code RLIKE '^[A-Z]{{2}}$') END, false)""").collect()[0].n
dup = spark.sql(f"SELECT count(*) n FROM (SELECT 1 FROM cordis_recipients_new GROUP BY {', '.join(KEY)} HAVING count(*) > 1)").collect()[0].n
if bad or dup:
    raise ValueError(f"CORDIS_RECIPIENTS_SHAPE: {bad} malformed rows, {dup} duplicate keys")

report = spark.sql(f"""
WITH old AS (SELECT * FROM {TARGET} WHERE {SLICE}), new AS (SELECT * FROM cordis_recipients_new),
j AS (SELECT coalesce(s.provenance, t.provenance) provenance, coalesce(s.kind, t.kind) kind, coalesce(s.role, t.role) role,
        CASE WHEN t.staging_id IS NULL THEN 'added' WHEN s.staging_id IS NULL THEN 'removed'
             WHEN t.share <=> s.share AND t.share_basis <=> s.share_basis THEN 'same' ELSE 'share_changed' END change
      FROM old t FULL JOIN new s ON {on})
SELECT provenance, kind, role, count_if(change = 'same') same, count_if(change = 'share_changed') share_changed,
       count_if(change = 'added') added, count_if(change = 'removed') removed
FROM j GROUP BY ALL ORDER BY ALL""").collect()
for r in report:
    print(r.asDict())
old_n = spark.sql(f"SELECT count(*) n FROM {TARGET} WHERE {SLICE}").collect()[0].n
new = spark.sql("SELECT count(*) n, count(ror) with_ror FROM cordis_recipients_new").collect()[0]
new_n = new.n
removed = sum(r.removed for r in report)
cap = int(MAX_REMOVED) if MAX_REMOVED else max(100, old_n // 100)
summary = {"object": OBJECT, "rows_before": old_n, "rows_after": new_n, "with_ror": new.with_ror, "added": sum(r.added for r in report),
           "removed": removed, "share_changed": sum(r.share_changed for r in report), "max_removed": cap, "mode": MODE}
print(json.dumps(summary))
if not new_n:
    raise ValueError("CORDIS_RECIPIENTS_EMPTY: no rows built from " + OBJECT)
if removed > cap:
    raise ValueError(f"CORDIS_RECIPIENTS_REMOVED: {removed} rows would go (cap {cap}); check the object, or rerun with a reviewed max_removed")

# COMMAND ----------

if MODE == "dry":
    dbutils.notebook.exit(json.dumps({**summary, "state": "DRY"}))
# Only the cordis/erc slice: unchanged rows untouched, changed shares and new adapter rows updated, new inserted, gone deleted.
spark.sql(f"""MERGE INTO {TARGET} t USING cordis_recipients_new s ON {on}
WHEN MATCHED AND NOT (t.share <=> s.share AND t.share_basis <=> s.share_basis AND t.source_field <=> s.source_field
    AND t.adapter_version <=> s.adapter_version AND t.funder_award_id <=> s.funder_award_id AND t.asserted_by <=> s.asserted_by)
  THEN UPDATE SET share = s.share, share_basis = s.share_basis, source_field = s.source_field, adapter_version = s.adapter_version,
    funder_award_id = s.funder_award_id, asserted_by = s.asserted_by, asserted_at = s.asserted_at
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.{SLICE} THEN DELETE""")
after = spark.sql(f"SELECT count(*) n FROM {TARGET} WHERE {SLICE}").collect()[0].n
if after != new_n:
    raise ValueError(f"CORDIS_RECIPIENTS_WRITE: the slice holds {after} rows after the MERGE, {new_n} built")
dbutils.notebook.exit(json.dumps({**summary, "state": "WRITTEN"}))
