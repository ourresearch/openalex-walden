# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.60-py3-none-any.whl

# COMMAND ----------

import dlt
import re
import unicodedata
from pyspark.sql.types import *
import pyspark.sql.functions as F
import pandas as pd

from openalex.dlt.normalize import normalize_title_udf, normalize_license, normalize_license_udf, walden_works_schema
from openalex.dlt.transform import apply_initial_processing, apply_final_merge_key_and_filter, enrich_with_features_and_author_keys
from openalex.dlt.heritage_feeds import HERITAGE_DATACITE_CLIENTS

# COMMAND ----------


@F.pandas_udf(StringType())
def normalize_license_udf_vectorized(license_series: pd.Series) -> pd.Series:
    normalized = (
        license_series.fillna("")
        .str.replace(r"[\s\-]", "", regex=True)
        .str.lower()
    )

    extracted = normalized.str.extract(master_pattern)

    # Vectorized version using idxmax
    first_match = extracted.notna().idxmax(axis=1)
    has_match = extracted.notna().any(axis=1)

    # Restore formatting from label
    result = first_match.where(has_match).str.replace("_", "-").str.replace("2-0", "2.0")

    return result

# COMMAND ----------

@dlt.table(
  name="datacite_items",
  comment="Datacite ingest from s3",
  table_properties={'quality': 'bronze'}
)
@dlt.expect("rescued_data_null", "_rescued_data IS NULL")
def datacite_items():
  return (spark.readStream
      .format("cloudFiles")
      .option("cloudFiles.format", "json")
      .option("cloudFiles.inferColumnTypes", "true")
      .option("inferSchema", "true")
      .option("sampleSize", "10000000")
      .option("mergeSchema", "true")
      .option("compression", "gzip")
      .option("pathGlobFilter", "*.json*.gz")
      # Discovery via UC managed file events on the openalex-ingest external location (oxjob #585)
      .option("cloudFiles.useManagedFileEvents", "true")
      .load("s3a://openalex-ingest/datacite/")
      .withColumn("ingested_at", F.current_timestamp())
  )

# COMMAND ----------

# @TODO This seems to be entirely unnecessary. id is native_id and will get deduped in apply_changes by updated_date
# which may be more accurate (i.e. you can have 2021 record with multiple 2025 updates and 2022 record with no updates and the deduplication below would keep the latter one)
# @dlt.table(
#   name="datacite_exploded",
#   comment="Datacite deduped on created_date and id column",
#   table_properties={"quality": "silver"}
# )
# def datacite_exploded():
#   return (dlt.read_stream("datacite_items")
#     .withColumn("created_date", F.to_date(F.col("attributes.updated")))
#     .dropDuplicates(["id", "created_date"]).drop("created_date")
#   )

# COMMAND ----------

MAX_TITLE_LENGTH = 5000
MAX_ABSTRACT_LENGTH = 10000
MAX_AUTHOR_NAME_LENGTH = 500
MAX_AFFILIATION_STRING_LENGTH = 1000

# CDL/EZID Kernel Metadata Reserved Codes used as sentinels for unavailable values
# (e.g. "(:unav)", "(:Unkn) Unknown"). See notebooks/authors/CleanPlaceholderAuthorNames.ipynb.
PLACEHOLDER_NAME_REGEX = r"^\s*\(:un[a-z]{2,3}\)(\s*(unknown( author)?|unassigned))?\s*$"

def _null_if_placeholder(col):
    return F.when(F.lower(col).rlike(PLACEHOLDER_NAME_REGEX), F.lit(None).cast("string")).otherwise(col)

def _is_placeholder_or_empty(col):
    return col.isNull() | (F.length(F.trim(col)) == 0) | F.lower(col).rlike(PLACEHOLDER_NAME_REGEX)

# oxjob #1865: the date chain below can pick a FUTURE date that the record itself does not call its publication
# date: a Submitted/Accepted/Valid/Created/Collected/Updated/Other date (e.g. Submitted 2029 beside Issued 2026),
# an embargo-end Available date beside an earlier publicationYear (LBS: publicationYear 2005, "Available
# 2030-07-31 = Embargo end date"), a "2099 permanent embargo" Other date, or a " 2028-12-30" string whose leading
# space wins the string array_min. Those works then top every newest-first list. This expression runs only when
# the chain's pick is after today, and only reads dates the record already carries:
#   1. pick's year > publicationYear: the record says it was published earlier. Take its earliest Issued date on
#      or before 31 Dec of publicationYear, else 1 Jan of publicationYear.
#   2. publicationYear not in the future: drop future dates of non-publication dateTypes and rerun the same
#      chain (Submitted first, string min, registration), never earlier than 1 Jan of publicationYear.
# A record that itself states a future publication (future publicationYear, or a future Issued/Available date in
# its own publicationYear) is left as it is: overriding a record's stated date is a separate decision (#1865).
# #126's full dateType redesign would replace both this and the chain. Python twin + tests: oxjob #1865 work/rules.py.
_DC_NOT_FUTURE = "NOT coalesce(try_cast(d.date AS DATE) > current_date(), false)"
_DC_PUB_TYPE = "lower(d.dateType) IN ('issued', 'available', 'copyrighted')"
_DC_PY = "CAST(attributes.publicationYear AS INT)"
_DC_PY_JAN1 = f"CASE WHEN attributes.publicationYear BETWEEN 1000 AND 9999 THEN make_date({_DC_PY}, 1, 1) END"
_DC_KEPT_DATES = f"filter(attributes.dates, d -> {_DC_PUB_TYPE} OR {_DC_NOT_FUTURE})"
DATACITE_FUTURE_DATE_FIX_SQL = f"""
CASE
  WHEN published_date IS NULL OR published_date <= current_date() THEN published_date
  WHEN attributes.publicationYear BETWEEN 1000 AND 9999 AND year(published_date) > attributes.publicationYear THEN
    coalesce(
      array_min(filter(
        transform(filter(attributes.dates, d -> lower(d.dateType) = 'issued'), d -> try_cast(d.date AS DATE)),
        x -> x >= DATE'1900-01-01' AND x <= make_date({_DC_PY}, 12, 31))),
      {_DC_PY_JAN1})
  WHEN (attributes.publicationYear IS NULL OR attributes.publicationYear <= year(current_date()))
       AND exists(attributes.dates, d -> NOT coalesce({_DC_PUB_TYPE}, false) AND try_cast(d.date AS DATE) > current_date()) THEN
    greatest(
      coalesce(
        try_cast(array_min(filter({_DC_KEPT_DATES}, d -> lower(d.dateType) = 'submitted').date) AS DATE),
        try_cast(array_min({_DC_KEPT_DATES}.date) AS DATE),
        least(try_cast(attributes.registered AS DATE), try_cast(attributes.created AS DATE))),
      {_DC_PY_JAN1})
  ELSE published_date
END
"""

# oxjob #2091: a record with no dates[] leaves the chain only its DOI registration timestamp, which for a backfilled DOI
# is years after the work came out (EMSL/PNNL registered ~1.3M datasets of 2019-2025 in 2026; a 2005 Boreal Environment
# Research article was registered in 2024). The record's own publicationYear (mandatory in DataCite) is then its only
# statement of when the work came out: when the registration date falls in a later year, take 1 Jan of publicationYear
# (year-only dates are 1 Jan, as in the #1865 rule above and Crossref.py). Same year: keep the registration day, a
# plausible and more precise date. 1900+ only: the floor applied after the chain drops earlier dates anyway. Records
# with any dates are untouched (#126). Records parsed before this rule are fixed by the one-time table
# openalex.works.datacite_publication_year_fix, which CreateLocationsMapped applies (notebooks/maintenance/
# BuildDataCitePublicationYearFix.sql). Revert: drop this expression and its withColumn line.
DATACITE_NODATES_PY_SQL = f"""
CASE
  WHEN (attributes.dates IS NULL OR size(attributes.dates) = 0)
       AND attributes.publicationYear BETWEEN 1900 AND 9999
       AND year(published_date) > {_DC_PY}
    THEN make_date({_DC_PY}, 1, 1)
  ELSE published_date
END
"""

# oxjob #126 (support factory, ZD 7975 / 8145 / 22287 / 26237): the chain above prefers a Submitted date, else the
# string-earliest date of ANY dateType, so a record WITH dates[] is often dated by a date DataCite itself defines as
# something other than publication: a deposit-era Submitted/Updated/Issued stamp years after its own publicationYear
# (CMU KiltHub 10.1184/r1/6473273: publicationYear 2010, everything else 2018-06-29), a field-collection date (DRUM
# 10.13020/3eks-j059: Collected 1998, Available 2020-05-12, publicationYear 2020), or a manuscript's Submitted date the
# year before it came out (10.11576/ao-7841: Submitted 2025-01-27, Issued 2026-03-06, publicationYear 2026). This
# expression only acts where the pick contradicts the record's own publication statements, and only takes dates the
# record states (publicationYear and its Issued/Available/Copyrighted dates), so it follows the 26 Oct 2026 rule
# "right = what the record owner says" (plans/data-bugs.md). Three cases, publicationYear 1900..this year:
#   late:    pick's year > publicationYear -> earliest dated Issued on or before 31 Dec of publicationYear, else
#            earliest dated Issued/Available/Copyrighted in that year, else any Issued <= that year, else 1 Jan
#            (generalises #1865's rule 1 from future picks to every pick).
#   content: pick < publicationYear and the pick is a Collected/Coverage/Valid date (what the content covers, never
#            when it was published) -> earliest Issued/Available/Copyrighted date in publicationYear.
#   prepub1: pick in the year before publicationYear and it is a Submitted/Accepted/Created date -> same.
# Untouched: a pick that is itself an Issued/Available/Copyrighted date; Submitted/Accepted/Created picks 2+ years
# early (digitised theses where that date may be the work's real date: #126's open dateType review); records with no
# publication-type date in publicationYear. Day precision: a dated value ("2026-03-06") beats a year-only one ("2026").
# Bar (16 Nov 2026, 75 sampled visible works): new date = the record's own publication year 75/75; on landing pages
# that state a date, 7/8 agree with the new year, 0/8 with the old. Records parsed before this rule are fixed by
# rows of openalex.works.datacite_publication_year_fix (rule '126_*'). Revert: drop this expression and its
# withColumn line, and delete those rows.
_DC_PUB_DATE = "lower(d.dateType) IN ('issued', 'available', 'copyrighted')"
_DC_DATED = "length(trim(d.date)) >= 7"  # states a month
_DC_HAS_DAY = "length(trim(d.date)) >= 10"
_DC_D = "try_cast(d.date AS DATE)"


def _dc_pick_is(cond):
    """The parsed pick (published_date) is one of the record's dates matching cond. coalesce: an unparseable date or a
    missing dateType reads as "not the pick", not NULL (exists() is three-valued; NULL would skip the row)."""
    return f"exists(attributes.dates, d -> coalesce({cond}, false) AND coalesce({_DC_D} = published_date, false))"


def _dc_doi(prefix):
    """The record's DOI has this prefix (read from the DOI: attributes.prefix is NULL on most records)."""
    return f"lower(native_id) LIKE '{prefix}/%'"



def _dc_min_date(dtype_cond, x_cond):
    """Earliest parsed date among attributes.dates whose dateType matches dtype_cond, kept when x_cond(x) holds."""
    return (f"array_min(filter(transform(filter(attributes.dates, d -> {dtype_cond}), d -> try_cast(d.date AS DATE)),"
            f" x -> {x_cond}))")


_DC_IN_PY = f"year(x) = {_DC_PY}"
_DC_LE_PY = f"x >= DATE'1900-01-01' AND x <= make_date({_DC_PY}, 12, 31)"
_DC_PUB_IN_PY = (f"coalesce({_dc_min_date(f'{_DC_PUB_DATE} AND {_DC_DATED}', _DC_IN_PY)},"
                 f" {_dc_min_date(_DC_PUB_DATE, _DC_IN_PY)})")
# oxjob #2947 (5 Dec 2026): two more cases, tried after `late` and before #126's content / prepub1:
#   issued:   an Issued date earlier than the pick wins (the earliest Issued or Available date before the pick, at the
#             precision each states). DataCite defines Issued as the date the resource was published or distributed, and
#             the help page dates a work by the earliest date it was made public (the release, never the DOI date).
#             The pick is then a Submitted date: NIFS (10.57451, ~44.7M LHD shot records) states Issued = its two batch
#             releases (2021-09-02 analyzed data, 2023-04-03 raw data), Submitted = the DOI deposit and publicationYear
#             = the deposit year (2024-2026).
#   nonpaper: on a dataset, sample, image or other non-paper record (resourceTypeGeneral below), a pick earlier than
#             publicationYear that is a Collected/Coverage/Valid, Updated, Accepted or Other date never dates the work:
#             none of them says when it was published (an IGSN sample's collection day, SESAR's last edit before its
#             publish date, a genebank's accession year). Take the record's earliest Issued/Available/Copyrighted date
#             up to publicationYear (at the precision each states; DANS's Issued never, IPK's Created too), else 1 Jan
#             of publicationYear. A Created pick counts only at NAKALA (10.34847) and the FAO genebanks (10.18730), where
#             it is the object's own making; UNITE (10.15156) and GBIF (10.15468) use Created for the first release and
#             publicationYear for a later DOI year, so their Created date stays (the right year there). Submitted is
#             left out: a dataset moved from an older repository states its first release there as Submitted (Neotoma
#             10.21233, Dataverse copies; 4 of 4 Submitted picks in the bar's rest were the first release).
# Bar (5 Dec 2026, 96 seeded moved dates, each read on its landing page or provider API): oxjob #2947 work/s2.
# Records parsed before this rule: rows '2947_*' of openalex.works.datacite_publication_year_fix. Revert: drop the
# `issued` and `nonpaper` WHEN lines from both CASEs below (the builder copies them verbatim), then RESTORE that table
# to its version before the 2947 build (oxjob #2947's write log names it; never a DELETE of the '2947%' rows, which
# would also drop ~1.2M relabelled 126 rows). Records DataCite re-sends after the ship are parsed by this rule and keep
# its date until re-parsed (find them by updated_date after the ship).
_DC_DANS = f"coalesce({_dc_doi('10.17026')}, false)"
# IPK Gatersleben (10.25642) states its first release as Created ("Initial date of assigning the DOI") and moves
# Issued and publicationYear forward with each metadata update (10.25642/ipk/gbis/68144: Created 2020-03-22, DOI
# registered that day, publicationYear 2021 after a 2021 update), so there Created is a release date.
_DC_IPK_CREATED = f"(lower(d.dateType) = 'created' AND coalesce({_dc_doi('10.25642')}, false))"
# Release dates a work may take: Issued (not at DANS, whose Issued is the find record's production date: its bar, 0 of 8
# Issued dates were releases), Available, Copyrighted, IPK's Created.
_DC_RELEASE_DATE = (f"coalesce(({_DC_PUB_DATE} AND NOT (lower(d.dateType) = 'issued' AND {_DC_DANS}))"
                    f" OR {_DC_IPK_CREATED}, false)")
_DC_M = f"CASE WHEN {_DC_DATED} THEN month({_DC_D}) ELSE 13 END"
_DC_DAY = f"CASE WHEN {_DC_HAS_DAY} THEN day({_DC_D}) ELSE 32 END"


def _dc_earliest(type_cond, keep_cond):
    """Earliest of the record's dates matching type_cond and keep_cond (both read d), ordered by what each date states:
    year, then month (13 when only the year is stated), then day (32 when not stated). So a year-only "2021" never
    beats "2021-09-02", and "2021-06" never beats "2021-06-15", while "2019" beats "2021-03-01"."""
    return (f"array_min(transform(filter(attributes.dates, d -> coalesce({type_cond}, false)"
            f" AND coalesce({keep_cond}, false)),"
            f" d -> named_struct('y', year({_DC_D}), 'm', {_DC_M}, 'd', {_DC_DAY}, 'x', {_DC_D}))).x")


# issued: a date stated before the pick at the precision it states (a day before the pick's day, a month before its
# month, a year before its year), 1900 or later.
_DC_BEFORE_PICK = (f"{_DC_D} >= DATE'1900-01-01' AND {_DC_D} < published_date AND ({_DC_HAS_DAY}"
                   f" OR ({_DC_DATED} AND trunc({_DC_D}, 'MM') < trunc(published_date, 'MM'))"
                   f" OR year({_DC_D}) < year(published_date))")
_DC_ISSUED_EARLIER = _dc_earliest(f"lower(d.dateType) = 'issued' AND NOT {_DC_DANS}", _DC_BEFORE_PICK)
_DC_RELEASE_EARLIER = _dc_earliest(f"lower(d.dateType) IN ('issued', 'available') AND NOT {_DC_DANS}", _DC_BEFORE_PICK)
_DC_NONPAPER_TYPES = ("'Dataset', 'PhysicalObject', 'Image', 'Collection', 'Sound', 'Audiovisual', 'Film', 'Model',"
                      " 'Software', 'Workflow', 'ComputationalNotebook', 'InteractiveResource', 'Instrument', 'Service',"
                      " 'Event', 'Other'")
_DC_CREATED_IS_MAKING = f"({_dc_doi('10.34847')} OR {_dc_doi('10.18730')})"
# the pick is a date the record calls a publication (or, at IPK, release) date: the 2947 and 126 early cases leave it
_DC_PICK_IS_PUB = _dc_pick_is(f"{_DC_PUB_DATE} OR {_DC_IPK_CREATED}")
_DC_PICK_IS_CONTENT = _dc_pick_is("lower(d.dateType) IN ('collected', 'coverage', 'valid')")
_DC_PICK_IS_NOT_PUB = _dc_pick_is("lower(d.dateType) IN ('collected', 'coverage', 'valid', 'updated', 'accepted', 'other')")
_DC_PICK_IS_CREATED = _dc_pick_is("lower(d.dateType) IN ('created')")
_DC_PICK_IS_PREPUB = _dc_pick_is("lower(d.dateType) IN ('submitted', 'accepted', 'created')")
# Not where the pick is itself a publication-type date (DANS states Available = its Dataverse release beside an earlier
# production-date Issued).
_DC_ISSUED_WHEN = f"{_DC_ISSUED_EARLIER} IS NOT NULL AND NOT {_DC_PICK_IS_PUB}"
_DC_NONPAPER_WHEN = (
    f"year(published_date) < {_DC_PY}"
    f" AND coalesce(attributes.types.resourceTypeGeneral IN ({_DC_NONPAPER_TYPES}), false)"
    f" AND NOT {_DC_PICK_IS_PUB}"
    f" AND ({_DC_PICK_IS_NOT_PUB}"
    f" OR (coalesce({_DC_CREATED_IS_MAKING}, false)"
    f" AND {_DC_PICK_IS_CREATED}))")
_DC_RELEASE_UP_TO_PY = f"{_DC_D} >= DATE'1900-01-01' AND year({_DC_D}) <= {_DC_PY}"
_DC_NONPAPER_DATE = f"coalesce({_dc_earliest(_DC_RELEASE_DATE, _DC_RELEASE_UP_TO_PY)}, make_date({_DC_PY}, 1, 1))"
# oxjob #2994 (5 Dec 2026, ZD 29217): `sameyear`, tried after `nonpaper`. A Collected/Coverage/Valid pick in
# publicationYear itself (126 `content` and 2947 `nonpaper` act only on earlier years) gives way to the record's earliest
# release date (_DC_RELEASE_DATE) later than the pick in that year, at the precision each states, on every resource
# type: what the content covers never says when it was published. Kept as they are: a record with no such release date
# (a year-only Issued "2022" would move OSF's day-level registration date back to 1 Jan), and a pick that is also the
# record's Submitted date (the chain prefers Submitted, and a deposit date there may be the first release: #2947's bar).
# Example: Zenodo report 10.5281/zenodo.24686684, Collected 2026-11-29 (an HTTP capture), Issued 2026-11-30,
# publicationYear 2026 -> 2026-11-30. Records parsed before this rule: rows '2994_sameyear' of
# openalex.works.datacite_publication_year_fix. Revert: drop this WHEN from both CASEs, then DELETE FROM that table WHERE
# rule = '2994_sameyear' (no other rule's rows change when it is added or removed: every other case needs a pick outside
# publicationYear or an earlier Issued date). Records DataCite re-sends after the ship are parsed by this rule and keep
# its date until re-parsed (find them by updated_date after the ship).
# Not a release still to come (an embargo's Available date later this year): that pick stays until a re-parse after it.
_DC_RELEASE_AFTER_PICK = _dc_earliest(
    _DC_RELEASE_DATE, f"year({_DC_D}) = {_DC_PY} AND {_DC_D} > published_date AND {_DC_D} <= current_date()")
_DC_PICK_IS_SUBMITTED = _dc_pick_is("lower(d.dateType) = 'submitted'")
_DC_SAMEYEAR_WHEN = (f"year(published_date) = {_DC_PY}"
                     f" AND NOT {_DC_PICK_IS_PUB}"
                     f" AND NOT {_DC_PICK_IS_SUBMITTED}"
                     f" AND {_DC_PICK_IS_CONTENT}"
                     f" AND {_DC_RELEASE_AFTER_PICK} IS NOT NULL")
# oxjob #3030 (6 Dec 2026): `pdb`, tried last. At the Protein Data Bank (wwPDB, DOI prefix 10.2210) Submitted is the
# deposition day ("Deposition date") and Available the release day ("Release date", the record's publicationYear): a
# structure is public from its release, months or years after its deposition. The chain prefers Submitted, so every
# structure released after the day it was deposited was dated by its deposition (126 `prepub1` already moves those
# deposited the year before publicationYear, to the same date). Here a Submitted pick gives way to the earliest Available
# date after it, up to today (a release still to come keeps the pick until a re-parse after it). Only on structure DOIs
# (10.2210/pdb...; not RCSB's Molecule of the Month articles): elsewhere a Submitted date may be the first release (#2947's
# bar: Neotoma, Dataverse copies). Records re-parsed after the ship keep this date even after a revert until re-parsed
# again (find them by updated_date after the ship). Example:
# 10.2210/pdb6vxx/pdb, Submitted 2020-02-25, Available 2020-03-11, publicationYear 2020 -> 2020-03-11. Records parsed
# before this rule: rows '3030_pdb' of openalex.works.datacite_publication_year_fix. Revert: drop this WHEN from both
# CASEs, then DELETE FROM that table WHERE rule = '3030_pdb' (tried last, so adding or removing it changes no other rule's
# rows).
_DC_PDB_RELEASE = _dc_earliest("lower(d.dateType) = 'available'", f"{_DC_D} > published_date AND {_DC_D} <= current_date()")
_DC_PDB_WHEN = ("coalesce(lower(native_id) LIKE '10.2210/pdb%', false)"
                f" AND {_DC_PICK_IS_SUBMITTED}"
                f" AND NOT {_DC_PICK_IS_PUB}"
                f" AND {_DC_PDB_RELEASE} IS NOT NULL")
_DC_GUARD = ("published_date IS NULL OR attributes.dates IS NULL OR size(attributes.dates) = 0"
             " OR NOT coalesce(attributes.publicationYear BETWEEN 1900 AND year(current_date()), false)")
_DC_LATE_WHEN = f"year(published_date) > {_DC_PY}"
_DC_EARLY_WHEN = (f"year(published_date) < {_DC_PY}"
                  f" AND NOT {_DC_PICK_IS_PUB}"
                  f" AND ({_DC_PICK_IS_CONTENT}"
                  f" OR (year(published_date) = {_DC_PY} - 1"
                  f" AND {_DC_PICK_IS_PREPUB}))")
DATACITE_PY_AGREE_SQL = f"""
CASE
  WHEN {_DC_GUARD} THEN published_date
  WHEN {_DC_LATE_WHEN} THEN
    coalesce({_dc_min_date(f"lower(d.dateType) = 'issued' AND {_DC_DATED}", _DC_LE_PY)},
             {_DC_PUB_IN_PY},
             {_dc_min_date("lower(d.dateType) = 'issued'", _DC_LE_PY)},
             make_date({_DC_PY}, 1, 1))
  WHEN {_DC_ISSUED_WHEN} THEN {_DC_RELEASE_EARLIER}
  WHEN {_DC_NONPAPER_WHEN} THEN {_DC_NONPAPER_DATE}
  WHEN {_DC_SAMEYEAR_WHEN} THEN {_DC_RELEASE_AFTER_PICK}
  WHEN {_DC_EARLY_WHEN} THEN coalesce({_DC_PUB_IN_PY}, published_date)
  WHEN {_DC_PDB_WHEN} THEN {_DC_PDB_RELEASE}
  ELSE published_date
END
"""
# Which case moved a date: the fix-table builder labels its rows with this (same conditions, same order).
DATACITE_PY_AGREE_RULE_SQL = f"""
CASE
  WHEN {_DC_GUARD} THEN NULL
  WHEN {_DC_LATE_WHEN} THEN '126_late'
  WHEN {_DC_ISSUED_WHEN} THEN '2947_issued'
  WHEN {_DC_NONPAPER_WHEN} THEN '2947_nonpaper'
  WHEN {_DC_SAMEYEAR_WHEN} THEN '2994_sameyear'
  WHEN {_DC_EARLY_WHEN} THEN
    CASE WHEN {_DC_PICK_IS_CONTENT} THEN '126_content' ELSE '126_prepub1' END
  WHEN {_DC_PDB_WHEN} THEN '3030_pdb'
END
"""

def _not_heritage_client(client_col):
    """True unless the record's DataCite client is on the #1647 heritage list. A NULL client is kept."""
    if not HERITAGE_DATACITE_CLIENTS:
        return F.lit(True)
    return ~F.coalesce(F.lower(client_col).isin(*sorted(HERITAGE_DATACITE_CLIENTS)), F.lit(False))


# oxjob #3342 (Dec 2026): two DataCite clients the #1647 heritage removal left in as 'no clean split' do split, by
# fields every record carries (heritage material leaves where the holder already splits it: Jason + Kyle, 6 Nov 2026).
# Their archive part is not ingested; their scholarship and their digitized old print stay.
# - cul.columbia (10.7916), landing page on Columbia's Digital Library Collections (dlc.library.columbia.edu or its
#   staging host): a record that is a PART of an item (title 'page 4', 'Image 174', 'Leaf 1 verso', 'Side B', a bare
#   number ...) leaves, and so does every record of the archive projects lcaaj, carnegie and biggert. Whole items
#   behind /resolve/ URLs stay (no field names their project, and they include digitized printed books), as do the
#   /durst/ and /catalog/ projects (digitized old print: 6 Nov 2026, Q2) and the University Seminars' papers.
#   Academic Commons, the journals host and every other host stay.
# - usc.dl (10.25549): the DOI's collection code names the USC Digital Library collection. Only collections listed in
#   USC_DL_ARCHIVE_CODES are dropped; theses (usctheses), InscriptiFact and any collection not listed are ingested.
# Records already in datacite_works leave through openalex.works.location_denylist (endpoints oxjob3342_columbia_dlc and
# oxjob3342_usc_archive), the same rules record for record. Revert: revert this commit (or empty COLUMBIA_DLC_HOSTS and
# USC_DL_ARCHIVE_CODES), then backfill the gap for the two clients; oxjobs #3342 work/REVERT.md.
COLUMBIA_DLC_HOSTS = ("dlc.library.columbia.edu", "dlc-staging.library.columbia.edu")
COLUMBIA_DLC_KEEP_PROJECTS = ("durst", "catalog")
COLUMBIA_DLC_ARCHIVE_PROJECTS = ("lcaaj", "carnegie", "biggert")
COLUMBIA_DLC_PART_RE = (
    r"(?i)^(.*[ ,;:.\]\[(-])?(page|pages|p\.|image|images|leaf|leaves|folio|ff?\.|side|reel|part|frame|copy|plate|sheet|disc|tape|track|item|box|folder|q\.)(\s*[0-9][0-9ivxlc]*|\s+[0-9ivxlc]+)[a-z]?(\s*(recto|verso|r|v))?\s*$"
    r"|^(preservation image|transcript|video|audio|side [ab]|recto|verso|cover|back cover|front cover|spine|[0-9]+[a-z]?|[0-9]+f)$"
)
# The seminar papers, and a whole volume of a digitized old book ('Quốc triều đăng khoa lục. Q.04').
COLUMBIA_DLC_KEEP_TITLE_RE = r"(?i)^\s*(speaker.?s paper|seminar conclusion paper)\b.*seminar [0-9]+|^\s*\S.{3,}\.\s*q\.\s*[0-9]+\s*$"
# Records of works that stay although the rules above would drop them (oxjob #3342): 3 letters whose works are cited or
# have another location, 16 held on desk (openalex.works.oxjob3342_desk_holds: research manuscripts and reports in the
# Carnegie-Myrdal files, volumes of old books, two whole recordings).
COLUMBIA_DLC_KEEP_DOIS = (
    "10.7916/d8-h62t-6r93", "10.7916/d8-1her-zx05", "10.7916/d8-r1bt-j504",
    "10.7916/d8-fqcw-n951", "10.7916/d8-nvs4-2733", "10.7916/d8-3852-1w29", "10.7916/d8-yjqj-ef92",
    "10.7916/d8-f1qb-v433", "10.7916/d8-5r9c-9q21", "10.7916/d8-k5j9-dw50", "10.7916/d8-s9j0-3j37",
    "10.7916/7hcv-6d52", "10.7916/3gcx-e545",
    "10.7916/d8-afbf-f686", "10.7916/d8-j0p3-ef04", "10.7916/d8-xs0n-gt44", "10.7916/d8-34tv-9d51",
    "10.7916/d8-jhv7-t929", "10.7916/d8-vdk0-rq37",
)
# USC Digital Library collections that are archives through and through: WPA census cards, the Los Angeles Examiner's press
# photographs, missionary and commercial photographs, the campus newspaper, Hamlin Garland's letters ... The 55 of 100
# works or more, each read on 20 to 40 full records (13 Dec 2026); 200 fresh records held 0 scholarly and 0 old printed ones
# by two graders. Every other collection is ingested, and so is a new one. Records already held leave through
# location_denylist, endpoint oxjob3342_usc_archive (oxjobs #3342 work/usc/).
USC_DL_ARCHIVE_CODES = frozenset((
    "acsc", "browneg", "chang", "chi", "chinasociety", "chs", "clamor", "cry", "dance", "dancestry",
    "dohenyfamily", "examiner", "fame", "feucht", "fickett", "finch", "florcanto", "gar", "garland", "gg", "hanley",
    "hhrohp", "hunn", "ias", "ihcoh", "impa", "jarda", "kda", "klein", "laarc", "lachs", "lastar", "lipton", "lwzky",
    "maston", "milner", "pcard", "peterson", "plat", "scl", "selfhelp", "sev", "shulman", "slhc", "taa",
    "taiwan", "thom", "uaic", "uschist", "viet", "whit", "whittier", "whittington", "wpacards", "wpamaps",
))


def _not_split_heritage(client_col, doi_col, url_col, title_col):
    """True unless the record is on the archive side of cul.columbia's or usc.dl's own split (oxjob #3342)."""
    client = F.lower(client_col)
    host = F.lower(F.regexp_extract(url_col, r"^https?://([^/:?]+)", 1))
    project = F.lower(F.regexp_extract(url_col, r"^https?://[^/]+/([^/?]+)", 1))
    title = F.trim(title_col)
    code = F.regexp_extract(F.lower(doi_col), r"^10\.25549/([a-z]+)", 1)
    columbia_dlc = (
        (client == "cul.columbia")
        & host.isin(*COLUMBIA_DLC_HOSTS)
        & ~project.isin(*COLUMBIA_DLC_KEEP_PROJECTS)
        & ~F.lower(doi_col).isin(*COLUMBIA_DLC_KEEP_DOIS)
        & ~F.coalesce(title.rlike(COLUMBIA_DLC_KEEP_TITLE_RE), F.lit(False))
        & (project.isin(*COLUMBIA_DLC_ARCHIVE_PROJECTS) | F.coalesce(title.rlike(COLUMBIA_DLC_PART_RE), F.lit(False)))
    )
    usc_archive = (client == "usc.dl") & code.isin(*sorted(USC_DL_ARCHIVE_CODES)) if USC_DL_ARCHIVE_CODES else F.lit(False)
    return ~F.coalesce(columbia_dlc | usc_archive, F.lit(False))


# oxjob #693: `container` is the journal DataCite says the record is published in, filled from relatedItems or an IsPartOf
# relatedIdentifier. When it names the journal by ISSN, e-ISSN or ISSN-L that no IsPartOf/IsPublishedIn relatedIdentifier
# already carries, the ISSN joins `ids` (relationship IsPublishedIn), so CreateLocationsWithSources' container-ISSN tier
# also sees journals named only in relatedItems (OICC Press's Journal of Nanostructure in Chemistry, 21: Inquiries into Art).
def _container_issn_ids():
    """The container's ISSN as an `ids` entry, or an empty array."""
    key = lambda c: F.regexp_replace(F.upper(c), "[^0-9X]", "")  # noqa: E731
    return F.filter(
        F.array(F.struct(
            F.col("attributes.container.identifier").alias("id"),
            F.lower(F.col("attributes.container.identifierType")).alias("namespace"),
            F.lit("IsPublishedIn").alias("relationship"),
        )),
        lambda x: x["namespace"].isin("issn", "eissn", "lissn")
        & F.coalesce(x["id"].rlike(r"\d{4}-?\d{3}[\dXx]"), F.lit(False))
        & ~F.coalesce(F.exists("attributes.relatedIdentifiers", lambda r: (
            F.lower(r["relatedIdentifierType"]).contains("issn")
            & F.lower(r["relationType"]).isin("ispartof", "ispublishedin")
            & (key(r["relatedIdentifier"]) == key(x["id"])))), F.lit(False)),
    )


# oxjob #3339 (12 Dec 2026): volume, issue and pages, which the parser wrote as NULL for every record. A record states them
# in a relatedItem with relationType IsPublishedIn: the journal, book or proceedings it is published in, with the volume,
# issue and pages it takes there (10.82440/stz.v215i11.89189: Stimmen der Zeit 215 / 11 / 791-792). Read from the first
# such item that states any of the four, and not from:
#   - another relationType: a plant-name client cites the same book as IsPartOf / References on every record;
#   - an item that is itself an article, chapter or paper (relatedItemType JournalArticle, BookChapter, ConferencePaper,
#     DataPaper, PeerReview, Preprint): IGSN samples name the articles that describe them, whose pages are not theirs;
#   - DataCite's derived `container`: 18 of 45 sampled were mis-parsed (volume 'IPAC2017').
# A value is kept as stated (trimmed) when it is short and holds a digit or is a Roman numeral: volume and pages up to
# 20 characters, issue up to 15. Longer or wordy values are labels, not numbers: OJS sends the whole issue label as the
# issue on ~81K records ('Stimmen der Zeit, Bd. 144 (1948): Stimmen der Zeit, Band 144'), some clients a series title as
# the volume ('Zeitschrift für Pädagogik, Beiheft'), others 'Articles In Press', 'online first', '-'. A dropped value never
# drops the record's other fields. A last page only with a first page. relatedItems is array<string> (JSON) in
# datacite_items' inferred schema, hence from_json. CreateWorksBase reads DataCite biblio only on works that hold no
# Crossref record, so no Crossref value is overwritten or mixed with DataCite's. Records parsed before this rule:
# openalex.works.datacite_biblio_fix (notebooks/maintenance/BuildDataCiteBiblioFix.sql, which copies these expressions
# verbatim), applied by CreateLocationsMapped. Bar (12 Dec 2026, fresh random 60 of the changed works): the rule on the
# live DataCite record = the mapped values 60/60 (oxjob #3339 work/bar_result_seed33391212.ndjson).
# Revert: the four withColumn lines back to F.lit(None).cast("string"), drop _dc_biblio and these constants; then
# CreateLocationsMapped's bf join and the table. Records re-parsed after the ship keep their biblio until re-parsed again.
# The five expressions are written out (no f-strings), so tests read them from the source without running it.
# A value: the item's field, trimmed, when it is 1..20 characters (issue 1..15) and holds a digit or is a Roman numeral.
DATACITE_BIBLIO_ITEM_SQL = (
    "get(filter(transform(attributes.relatedItems, x -> from_json(x, "
    "'struct<relationType:string,relatedItemType:string,volume:string,issue:string,firstPage:string,lastPage:string>')), "
    "r -> lower(trim(r.relationType)) = 'ispublishedin' AND NOT "
    "coalesce(lower(trim(r.relatedItemType)) IN ('journalarticle', 'bookchapter', 'conferencepaper', "
    "'datapaper', 'peerreview', 'preprint'), false) AND coalesce(nullif(trim(r.volume), ''), "
    "nullif(trim(r.issue), ''), nullif(trim(r.firstPage), ''), nullif(trim(r.lastPage), '')) IS NOT "
    "NULL), 0)")
DATACITE_VOLUME_SQL = (
    "CASE WHEN length(trim(_dc_biblio.volume)) BETWEEN 1 AND 20 AND (trim(_dc_biblio.volume) RLIKE "
    "'[0-9]' OR trim(_dc_biblio.volume) RLIKE '(?i)^[ivxlcdm]+$') THEN trim(_dc_biblio.volume) END")
DATACITE_ISSUE_SQL = (
    "CASE WHEN length(trim(_dc_biblio.issue)) BETWEEN 1 AND 15 AND (trim(_dc_biblio.issue) RLIKE "
    "'[0-9]' OR trim(_dc_biblio.issue) RLIKE '(?i)^[ivxlcdm]+$') THEN trim(_dc_biblio.issue) END")
DATACITE_FIRST_PAGE_SQL = (
    "CASE WHEN length(trim(_dc_biblio.firstPage)) BETWEEN 1 AND 20 AND (trim(_dc_biblio.firstPage) "
    "RLIKE '[0-9]' OR trim(_dc_biblio.firstPage) RLIKE '(?i)^[ivxlcdm]+$') THEN "
    "trim(_dc_biblio.firstPage) END")
DATACITE_LAST_PAGE_SQL = (
    "CASE WHEN (CASE WHEN length(trim(_dc_biblio.firstPage)) BETWEEN 1 AND 20 AND "
    "(trim(_dc_biblio.firstPage) RLIKE '[0-9]' OR trim(_dc_biblio.firstPage) RLIKE '(?i)^[ivxlcdm]+$') "
    "THEN trim(_dc_biblio.firstPage) END) IS NOT NULL THEN CASE WHEN length(trim(_dc_biblio.lastPage)) "
    "BETWEEN 1 AND 20 AND (trim(_dc_biblio.lastPage) RLIKE '[0-9]' OR trim(_dc_biblio.lastPage) RLIKE "
    "'(?i)^[ivxlcdm]+$') THEN trim(_dc_biblio.lastPage) END END")


def past_takedowns(table):
    """Stream one of this pipeline's own tables, passing over commits that delete rows: a promised deletion removes records
    here by hand, and dlt.read_stream would fail on that commit (oxjob #3834; tested: the checkpoint holds, nothing is re-read).
    Never UPDATE or MERGE into these tables: a commit that changes rows is passed over whole, its new rows too."""
    return spark.readStream.option("skipChangeCommits", "true").table(f"LIVE.{table}")


@dlt.table(
    name="datacite_parsed",
    comment="Datacite works table in the Walden schema",
    table_properties={"quality": "silver"}
)
def datacite_parsed():
    return (
        past_takedowns("datacite_items")
        # oxjob #1647 (Jason + Kyle, 6 Nov 2026): DataCite clients (repositories) that hold cultural-heritage collections
        # are not ingested; the list is heritage_feeds.HERITAGE_DATACITE_CLIENTS, generated from the checked unit list.
        # This pipeline has no delete events (datacite_works takes upserts only), so nothing has to bypass the filter; if
        # a delete path is ever added, deletes must bypass it (repo's keep_when), or they never reach datacite_works.
        # Records already in datacite_works leave through CreateSuperLocations' anti-join on
        # openalex.works.oxjob1647_heritage_removed. Revert: empty the list (or revert the commit).
        .filter(_not_heritage_client(F.col("relationships.client.data.id")))
        # oxjob #3342: the archive side of cul.columbia's and usc.dl's own split (see _not_split_heritage).
        .filter(_not_split_heritage(
            F.col("relationships.client.data.id"), F.col("id"), F.col("attributes.url"),
            F.get(F.col("attributes.titles"), 0)["title"],
        ))
        .repartition(2000)
        .withColumn("native_id", F.col("id"))
        .withColumn("native_id_namespace",
            F.when(F.col("type") == "dois", "doi").otherwise(F.col("type")))
        .withColumn("title", F.substring(F.get(F.col("attributes.titles"), 0)["title"], 0, MAX_TITLE_LENGTH))
        .withColumn("normalized_title", normalize_title_udf(F.col("title")))
        .withColumn(
            "authors", F.transform(
                F.filter(
                    "attributes.creators",
                    lambda a: ~(
                        _is_placeholder_or_empty(a["name"])
                        & _is_placeholder_or_empty(a["givenName"])
                        & _is_placeholder_or_empty(a["familyName"])
                    ),
                ),
                lambda author: F.struct(
                    F.substring(_null_if_placeholder(author["givenName"]), 0, MAX_AUTHOR_NAME_LENGTH).alias("given"),
                    F.substring(_null_if_placeholder(author["familyName"]), 0, MAX_AUTHOR_NAME_LENGTH).alias("family"),
                    F.substring(_null_if_placeholder(author["name"]), 0, MAX_AUTHOR_NAME_LENGTH).alias("name"),
                    F.when(
                        F.get(author["nameIdentifiers"]["nameIdentifierScheme"], 0) == "ORCID",
                        F.regexp_extract(
                            F.get(author["nameIdentifiers"], 0)["nameIdentifier"],
                            r"(\d{4}-\d{4}-\d{4}-\d{3}[\dXx])",
                            1,
                        ),
                    ).alias("orcid"),
                    F.transform(
                        author["affiliation"],
                        lambda aff: F.struct(
                            F.substring(aff["name"], 0, MAX_AFFILIATION_STRING_LENGTH).alias("name"),
                            F.lit(None).cast("string").alias("department"),
                            F.when(
                                F.lower(aff["affiliationIdentifierScheme"]) == "ror",
                                aff["affiliationIdentifier"],
                            ).alias("ror_id"),
                        ),
                    ).alias("affiliations"),
                ),
            ),
        )
        # replaced array_union with caoncat+array_distinct to avoid duplicates and improve performane
        # per thread dumps, array_union appears to get stuck for hours - this transform on 20K 100MB tasks can take 3 hours
        .withColumn(
            "ids",
            F.array_distinct(
                F.concat(
                    F.array(F.struct(
                        F.col("id").alias("id"),
                        F.lit("doi").alias("namespace"),
                        F.lit("self").alias("relationship")
                    )),
                    F.filter(
                        F.transform(
                            F.col("attributes.relatedIdentifiers"),
                            lambda ids: F.struct(
                                ids["relatedIdentifier"].alias("id"),
                                F.lower(ids["relatedIdentifierType"]).alias("namespace"),
                                ids["relationType"].alias("relationship")
                            )
                        ),
                        lambda x: ~F.lower(x.namespace).isin("url", "references")
                    ),
                    F.array(F.struct(
                        F.col("relationships.client.data.id").alias("id"),
                        F.lit("datacite_client").alias("namespace"),
                        F.lit("self").alias("relationship")
                    )),
                    _container_issn_ids(),  # oxjob #693
                )
            )
        )
        # Skip UDF usage entirely and pre-build a MapType to use in lookup
        # oxjob #476: raw_type carries the SOURCE-NATIVE type string (for filtering by native type),
        # NOT the OpenAlex-mapped `type`. Primary = resourceTypeGeneral (DataCite's controlled vocab,
        # e.g. 'Software', 'ConferencePaper'); for the generic 'Text' bucket fall back to citeproc
        # ('article-journal'/'book'/'thesis'/...) which is genuinely more specific there. Do NOT fall
        # back to citeproc for Other/Collection/null — citeproc there is the 'article' placeholder.
        # (Was set to citeproc globally in fd8824e, which collapsed Software/Audiovisual/... -> 'article'.)
        .withColumn("raw_type", F.coalesce(
                F.when(~F.col("attributes.types.resourceTypeGeneral").isin("Text", "Other", "Collection"),
                       F.col("attributes.types.resourceTypeGeneral")),
                F.when(F.col("attributes.types.resourceTypeGeneral") == "Text",
                       F.col("attributes.types.citeproc")),
                F.col("attributes.types.resourceTypeGeneral"),
        ))
        # ingest no longer assigns type; the work-type cascade owns it (raw_type kept as evidence)
        .withColumn("type", F.lit(None).cast("string"))
        .withColumn("version", F.lit(None).cast("string"))
        .withColumn(
            "raw_license",
            F.when(
                F.isnull(
                    F.get(
                        F.filter(
                            F.col("attributes.rightslist.rightsUri"),
                            lambda x: x.contains("creativecommons.org"),
                        ),
                        0,
                    )
                ),
                F.get(F.col("attributes.rightslist.rightsUri"), 0),
            ).otherwise(
                F.get(
                    F.filter(
                        F.col("attributes.rightslist.rightsUri"),
                        lambda x: x.contains("creativecommons.org"),
                    ),
                    0,
                )
            ),         # If url with "creativecommons.org" exists, use that one, otherwise grab the first rightsUri
        )
        .withColumn("license", normalize_license_udf(F.col("raw_license")))
        .withColumn("language", F.col("attributes.language"))
        .withColumn(
            "published_date",
            F.coalesce(
                F.to_date(F.expr("array_min(filter(attributes.dates, d -> lower(d.dateType) = 'submitted').date)")),
                F.to_date(F.expr("array_min(attributes.dates.date)")),
                F.least(
                    F.to_date(F.col("attributes.registered")),
                    F.to_date(F.col("attributes.created")),
                )
            ),
        )
        .withColumn("published_date", F.expr(DATACITE_NODATES_PY_SQL))  # oxjob #2091
        .withColumn("published_date", F.expr(DATACITE_PY_AGREE_SQL))  # oxjob #126
        .withColumn("published_date", F.expr(DATACITE_FUTURE_DATE_FIX_SQL))  # oxjob #1865
        .withColumn(
            "published_date",
            F.when(F.year(F.col("published_date")) >= 1900, F.col("published_date")).otherwise(F.lit(None))
        )
        .withColumn("created_date", F.to_date(F.col("attributes.created")))
        .withColumn("updated_date", F.to_date(F.col("attributes.updated")))
        .withColumn("updated_ts", F.to_timestamp(F.col("attributes.updated")))
        .withColumn("_dc_biblio", F.expr(DATACITE_BIBLIO_ITEM_SQL))  # oxjob #3339 (not selected below)
        .withColumn("issue", F.expr(DATACITE_ISSUE_SQL))
        .withColumn("volume", F.expr(DATACITE_VOLUME_SQL))
        .withColumn("first_page", F.expr(DATACITE_FIRST_PAGE_SQL))
        .withColumn("last_page", F.expr(DATACITE_LAST_PAGE_SQL))
        .withColumn("is_retracted", F.lit(None).cast("boolean"))
        .withColumn(
            "abstract", F.substring(
            F.get(
                F.filter(
                    F.col("attributes.descriptions"),
                    lambda x: x.descriptionType == "Abstract",
                ),
                0,
            )["description"], 0, MAX_ABSTRACT_LENGTH)
        )
        .withColumn("source_name", F.lit(None).cast("string"))
        .withColumn("publisher", F.col("attributes.publisher.name"))
        .withColumn(
            "funders",
                F.transform(
                    "attributes.fundingReferences",
                    lambda fun: F.struct(
                        F.regexp_extract(
                            fun["funderIdentifier"], r"https://doi\.org/(.*)", 1
                        ).alias(
                            "doi"
                        ),  # Parse the doi from the doi url
                        # oxjobs #181 (2026-08-28): keep ROR-typed funder ids
                        # (~1.35% of items with fundingReferences carry one;
                        # previously hard-coded NULL). Normalized to the
                        # canonical https://ror.org/<id> form.
                        F.when(
                            (F.upper(F.trim(fun["funderIdentifierType"])) == "ROR")
                            & (
                                F.regexp_extract(
                                    F.trim(fun["funderIdentifier"]),
                                    r"(?i)^(?:https?://ror\.org/)?([0-9a-z]{9})/?$",
                                    1,
                                )
                                != ""
                            ),
                            F.concat(
                                F.lit("https://ror.org/"),
                                F.lower(
                                    F.regexp_extract(
                                        F.trim(fun["funderIdentifier"]),
                                        r"(?i)^(?:https?://ror\.org/)?([0-9a-z]{9})/?$",
                                        1,
                                    )
                                ),
                            ),
                        ).alias("ror"),
                        fun["funderName"].alias("name"),
                        F.array(fun["awardNumber"]).alias("awards"),
                    ),
                ),  
            )
        .withColumn("funders", F.when(F.size(F.col("funders"))==0, None).otherwise(F.col("funders")))
        .withColumn(
            "references",
            F.transform(
                F.filter(
                    F.col("attributes.relatedIdentifiers"),
                    lambda x: F.lower(x.relationType) == "references",
                ),
                lambda ref: F.struct(
                    F.when(
                        ref["relatedIdentifierType"] == "DOI", ref["relatedIdentifier"]
                    )
                    .otherwise(F.lit(None))
                    .alias("doi"),
                    F.lit(None).cast("string").alias("pmid"),
                    F.lit(None).cast("string").alias("arxiv"),
                    F.lit(None).cast("string").alias("title"),
                    F.lit(None).cast("string").alias("authors"),
                    F.lit(None).cast("string").alias("year"),
                    F.when(
                        ref["relatedIdentifierType"] != "DOI", ref["relatedIdentifier"]
                    )
                    .otherwise(F.lit(None))
                    .alias("raw"),
                ),
            ),
        )
        .withColumn("references", F.when(F.size(F.col("references"))==0, None).otherwise(F.col("references")))
        .withColumn(
            "urls",
            F.transform(F.filter(
                F.array(
                    F.array(
                        F.struct(
                            F.col("attributes.url").alias("url"),
                            F.lit("html").alias(
                                "content_type"
                            ),  # url from attributes.url
                        )
                    ),
                    F.transform(
                        F.filter(
                            F.col("attributes.identifiers"),
                            lambda x: F.contains(x.identifier, F.lit(".pdf")),
                        ),
                        lambda url: F.struct(
                            F.regexp_extract(
                                url["identifier"], r"(https?://[^\s]+\.pdf)", 1
                            ).alias(
                                "url"
                            ),  # pdfs from attributes.identifiers
                            F.lit("pdf").alias("content_type"),
                        ),
                    ),
                    F.transform(
                        F.filter(
                            F.col("attributes.identifiers"),
                            lambda x: x.identifierType.isin(
                                ["uri", "URL"]
                            ),  # other htmls from attributes.identifiers with identifierType = uri or URL
                        ),
                        lambda url: F.struct(
                            url["identifier"].alias("url"),
                            F.lit("html").alias("content_type"),
                        )
                    ),
                ),
                lambda x: F.get(x, 0).isNotNull(),
            ), lambda x: F.get(x, 0))
        )
        .withColumn("mesh", F.lit(None).cast("string"))
        .withColumn("is_oa", F.lit(True))
        .select(
        "native_id",
        "native_id_namespace",
        "title",
        "normalized_title",
        "authors",
        "ids",
        "raw_type",
        "type",
        "version",
        "license",
        "language",
        "published_date",
        "created_date",
        "updated_date",
        "issue",
        "volume",
        "first_page",
        "last_page",
        "is_retracted",
        "abstract",
        "source_name",
        "publisher",
        "funders",
        "references",
        "urls",
        "mesh",
        "is_oa",
        "ingested_at",
        "updated_ts"
    )
)

# COMMAND ----------

# oxjob #837: total-order dedup sequence — ties on the lead value alone pick
# refresh-dependent winners.
def _with_total_order_sequence(df, lead_col):
    hash_cols = [c for c, t in df.dtypes if not t.startswith("map") and not c.startswith("_")]
    return df.withColumn("_sequence", F.struct(
        lead_col.alias("lead"),
        F.coalesce(F.col("ingested_at"), F.lit("1970-01-01").cast("timestamp")).alias("harvested_at"),
        F.xxhash64(*[F.col(f"`{c}`") for c in hash_cols]).alias("content_hash"),
    ))

@dlt.table(name="datacite_enriched",
           comment="DataCite data after full parsing and author/feature enrichment.")
def datacite_enriched():
    # Define schema with raw_type for DataCite
    walden_works_with_raw_type_schema = StructType([
        StructField("provenance", StringType(), True), StructField("native_id", StringType(), True),
        StructField("native_id_namespace", StringType(), True), StructField("title", StringType(), True),
        StructField("normalized_title", StringType(), True),
        StructField("authors", ArrayType(StructType([
            StructField("given", StringType(), True), StructField("family", StringType(), True),
            StructField("name", StringType(), True), StructField("orcid", StringType(), True),
            StructField("affiliations", ArrayType(StructType([
                StructField("name", StringType(), True), StructField("department", StringType(), True),
                StructField("ror_id", StringType(), True)])), True),
            StructField("is_corresponding", BooleanType(), True)
        ])), True),
        StructField("ids", ArrayType(StructType([
            StructField("id", StringType(), True), StructField("namespace", StringType(), True),
            StructField("relationship", StringType(), True)])), True),
        StructField("raw_type", StringType(), True), StructField("type", StringType(), True), StructField("version", StringType(), True),
        StructField("license", StringType(), True), StructField("language", StringType(), True),
        StructField("published_date", DateType(), True), StructField("created_date", DateType(), True),
        StructField("updated_date", DateType(), True), StructField("issue", StringType(), True),
        StructField("volume", StringType(), True), StructField("first_page", StringType(), True),
        StructField("last_page", StringType(), True), StructField("is_retracted", BooleanType(), True),
        StructField("abstract", StringType(), True), StructField("source_name", StringType(), True),
        StructField("publisher", StringType(), True),
        StructField("funders", ArrayType(StructType([
            StructField("doi", StringType(), True), StructField("ror", StringType(), True),
            StructField("name", StringType(), True), StructField("awards", ArrayType(StringType(), True), True)
        ])), True),
        StructField("references", ArrayType(StructType([
            StructField("doi", StringType(), True), StructField("pmid", StringType(), True),
            StructField("arxiv", StringType(), True), StructField("title", StringType(), True),
            StructField("authors", StringType(), True), StructField("year", StringType(), True),
            StructField("raw", StringType(), True)
        ])), True),
        StructField("urls", ArrayType(StructType([
            StructField("url", StringType(), True), StructField("content_type", StringType(), True)
        ])), True),
        StructField("mesh", StringType(), True), StructField("is_oa", BooleanType(), True),
        StructField("ingested_at", TimestampType(), True),
        StructField("updated_ts", TimestampType(), True)
    ])

    df_parsed_input = past_takedowns("datacite_parsed")
    df_walden_works_schema = apply_initial_processing(df_parsed_input, "datacite", walden_works_with_raw_type_schema)

    # enrich_with_features_and_author_keys is imported from your openalex.dlt.transform
    # It applies udf_last_name_only (Pandas UDF) and udf_f_generate_inverted_index (Pandas UDF)
    df_enriched = enrich_with_features_and_author_keys(df_walden_works_schema)
    return _with_total_order_sequence(
        apply_final_merge_key_and_filter(df_enriched),
        # pre-#837 parsed rows have no updated_ts; day-granularity fallback keeps the
        # sequence non-null without refreshing datacite_parsed
        F.coalesce(F.col("updated_ts"), F.col("updated_date").cast("timestamp"))
    )

dlt.create_streaming_table(
    name="datacite_works",
    comment="Final datacite works table with unique identifiers and in the Walden schema",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
        "quality": "gold"
    }
)

@dlt.view(name="datacite_enriched_kept")
def datacite_enriched_kept():
    return past_takedowns("datacite_enriched")


dlt.apply_changes(
    target="datacite_works",
    source="datacite_enriched_kept",
    keys=["native_id"],
    sequence_by="_sequence",
    except_column_list=["_sequence", "updated_ts"]
)
