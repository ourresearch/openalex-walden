# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.53-py3-none-any.whl

# COMMAND ----------

# oxjob #2631 (#2571's CiniiBooks lane, Casey's go 30 Nov 2026: skip phase 1, NACSIS-CAT outranks MAG from the first load):
# NII's NACSIS-CAT catalogue records (CC BY 4.0, licensor NII; doi:10.20736/0002000770) for the MAG-only works whose MAG
# record is a CiNii Books page (ci.nii.ac.jp/ncid/<NCID>). Writes openalex.repo.cinii_books_parsed (irdb_parsed's columns,
# change feed on), which Repo.py streams into repo_works through its own CDC flow (repo_works_cinii_books), and
# openalex.works.cinii_books_ncid_mag (NCID -> the MAG record that carries it), which Map_Work_Ids' ncid tier reads.
#
# Input: one staging row per NCID (oxjob 2631 work/shape_rows.py, from NII's books.rdf / serials.rdf dump of 2026-10-01 and
# a per-record fetch of the NCIDs the dump leaves out), as Parquet at `rows_path`. Run once per NII release (about yearly);
# `mode`: 'merge' upserts the rows given (a pilot slice), 'full' also deletes NCIDs the new release no longer has.
# Revert: DELETE FROM openalex.repo.cinii_books_parsed (the CDC flow then deletes the records from repo_works).

import pyspark.sql.functions as F
from pyspark.sql.types import (ArrayType, BooleanType, DateType, LongType, StringType, StructField, StructType,
                               TimestampType)

from openalex.dlt.normalize import normalize_title_udf

dbutils.widgets.text("rows_path", "")
dbutils.widgets.dropdown("mode", "merge", ["merge", "full"])
dbutils.widgets.text("release_date", "2026-10-01")  # NII's file date; becomes updated_date (the CDC sequence's first term)
# the two output tables, as widgets so a rehearsal can write copies (e.g. openalex.oxlane.*)
dbutils.widgets.text("target", "openalex.repo.cinii_books_parsed")
dbutils.widgets.text("ncid_mag_table", "openalex.works.cinii_books_ncid_mag")
ROWS_PATH = dbutils.widgets.get("rows_path")
MODE = dbutils.widgets.get("mode")
RELEASE_DATE = dbutils.widgets.get("release_date")
assert ROWS_PATH, "rows_path is required"

TARGET = dbutils.widgets.get("target")
NCID_MAG = dbutils.widgets.get("ncid_mag_table")
ENDPOINT_ID = "cinii_books"

# COMMAND ----------

# NACSIS-CAT language codes are MARC 3-letter codes (eng, jpn, ger, fre, chi, ...); a record with several languages runs them
# together ('jpneng'), and shape_rows.py keeps the first. 'und' (undetermined) and 'mul' carry no language.
MARC_TO_ISO1 = {
    "eng": "en", "jpn": "ja", "ger": "de", "deu": "de", "fre": "fr", "fra": "fr", "chi": "zh", "zho": "zh", "rus": "ru",
    "spa": "es", "ita": "it", "kor": "ko", "por": "pt", "dut": "nl", "nld": "nl", "ara": "ar", "pol": "pl", "swe": "sv",
    "dan": "da", "nor": "no", "fin": "fi", "cze": "cs", "ces": "cs", "hun": "hu", "gre": "el", "ell": "el", "tur": "tr",
    "lat": "la", "heb": "he", "per": "fa", "fas": "fa", "hin": "hi", "ind": "id", "may": "ms", "msa": "ms", "tha": "th",
    "vie": "vi", "ukr": "uk", "rum": "ro", "ron": "ro", "bul": "bg", "hrv": "hr", "scr": "hr", "srp": "sr", "scc": "sr",
    "slo": "sk", "slk": "sk", "slv": "sl", "est": "et", "lav": "lv", "lit": "lt", "ice": "is", "isl": "is", "cat": "ca",
    "baq": "eu", "eus": "eu", "glg": "gl", "wel": "cy", "cym": "cy", "gle": "ga", "san": "sa", "tib": "bo", "bod": "bo",
    "mon": "mn", "ben": "bn", "tam": "ta", "urd": "ur", "arm": "hy", "hye": "hy", "geo": "ka", "kat": "ka", "alb": "sq",
    "sqi": "sq", "mac": "mk", "mkd": "mk", "bel": "be", "kaz": "kk", "uzb": "uz", "epo": "eo", "afr": "af", "swa": "sw",
    "tgl": "tl", "khm": "km", "lao": "lo", "bur": "my", "mya": "my", "nep": "ne", "sin": "si", "pan": "pa", "mar": "mr",
    "guj": "gu", "tel": "te", "kan": "kn", "mal": "ml", "pus": "ps", "kur": "ku", "aze": "az", "tat": "tt", "yid": "yi",
}
lang_map = F.create_map(*[F.lit(x) for kv in MARC_TO_ISO1.items() for x in kv])

# --- cinii names block (oxjob #2631): start. Tested by notebooks/ingest/tests/test_cinii_books_names.py (plain Python).
# NACSIS-CAT names are authority headings: 'Gilbert, W. S. (William Schwenck)', 'Graun, Johann Gottlieb, 1702 or 3',
# 'Contarini, Ambrogio, 15th cent.', 'Cavour, Camillo Benso, conte di', '渡辺, 信三', corporate bodies such as 'Museum of Modern
# Art (New York, N.Y.)'. Served raw they become catalogue strings on bylines and profile names (#1912, #1944): library
# records reach users as 'Duquesnoy, Jean-Paul' today. So each heading becomes the name it holds: Latin script 'Given Family',
# Han/kana script family first without the comma ('渡辺 信三', as CiNii and #2546 print Japanese names); fuller forms in
# brackets, dates, centuries, fl./b./d., titles and the romanisation ligature marks (U+FE20-FE23) are dropped. Whether a
# heading is a person or a body comes from NII's own authority record (names.rdf type, shape_rows.py's author_kinds) when
# the name links to one; otherwise from its form. A body is kept only when the record names no person.
import re as _re
import unicodedata as _ud

_CJK = _re.compile(r"[぀-ヿ㐀-鿿豈-﫿]")
_PARENS = _re.compile(r"\s*\([^()]*\)")
_LIGATURE = _re.compile(r"[︠-︣]")
_QUALIFIER = _re.compile(r"(?i)^(?:\d|ca\.|b\.|d\.|fl\.|active|approximately|\d+(?:st|nd|rd|th) cent|[a-z]*\s*cent\.?$|"
                         r"lady|lord|sir|dame|mrs?\.?|dr\.?|count|conte|comte|graf|baron|marquis|duke|king|queen|saint|st\.|"
                         r"\w+ of\b)")
_ERA = _re.compile(r"\s+(?:B\.\s?C\.?|A\.\s?D\.?|BCE|CE)$")
_TRAIL_DATE = _re.compile(r"\s*,?\s*(?:b\.|d\.|fl\.|ca\.)?\s*\d{1,4}\??(?:\s*(?:-|or)\s*\d{0,4}\??)*\.?\s*$")


_BODY = _re.compile(r"(?i)\b(?:conference|congress|symposium|workshop|seminar|colloquium|meeting|university|universit\w+|"
                   r"college|institute|institut\w*|society|soci\w+t\w*|association|academy|akademie|museum|library|"
                   r"committee|commission|council|ministry|department|office|bureau|agency|foundation|centre|center|"
                   r"company|corporation|inc\.|ltd\.?|press|verlag|editions?|government|state|united states|nations|great britain|"
                   r"orchestra|orchester|philharmoni\w*|symphony|quartet|quartett|trio|ensemble|choir|chor|band|"
                   r"fund|bank|unit|group|gruppe|team|service|services|organi[sz]ation|temple|nachla\w*|verwaltung|"
                   r"genomics|laboratory|laboratories|museum|gallery|galerie)\b")


def nacsis_name(heading, kind=""):
    """One NACSIS-CAT name heading -> (display name, is_person), or (None, False) when nothing is left. kind is the
    heading's authority record type in NII's names.rdf (Person / Organization / Group / Agent; '' when it links to none):
    Person and Organization/Group decide; Agent (mostly people, some bodies) and '' fall back to the heading's form."""
    if not heading:
        return None, False
    h = _ud.normalize("NFC", _LIGATURE.sub("", heading)).strip()
    h = _ERA.sub("", _PARENS.sub("", h).strip(" ,")).strip(" ,")  # 'Plato B.C.' -> 'Plato'
    if not h:
        return None, False
    head = h.split(",", 1)[0].strip()
    # a personal heading is 'Family, Given', or a one-word Latin-script name ('Homer', 'Voltaire'). A Han/kana heading without
    # a comma (国際交流基金アジアセンター), or one whose first part names a body or runs past three words ('Conference on ...,
    # Dundee, Scot., 1969'), is a corporate body.
    if "," not in h:
        bare = _TRAIL_DATE.sub("", h).strip(" ,.")
        if kind == "Person" or (kind not in ("Organization", "Group") and bare and not _CJK.search(bare)
                                and not _BODY.search(bare) and len(bare.split()) <= 3 and "." not in bare):
            return bare, True  # 'Homer', 'Dante Alighieri', 'Ngũgĩ wa Thiongó'; NII's Person kind when the name is linked
        return bare or None, False
    if kind in ("Organization", "Group") or (kind != "Person" and not _CJK.search(head)
                                             and (_BODY.search(head) or len(head.split()) > 3)):
        return _TRAIL_DATE.sub("", head).strip(" ,.") or None, False
    family, rest = head, h.split(",", 1)[1].strip()
    first = rest.split(",", 1)[0].strip()
    given = "" if (not first or _QUALIFIER.match(first)) else first  # dates, centuries and titles follow the given name
    given = _TRAIL_DATE.sub("", given).strip(" ,")
    if given.endswith(".") and len(given.split()[-1]) > 4:  # a full stop after a word, not an initial or 'Gr.', 'Wm.'

        given = given[:-1]
    family = _TRAIL_DATE.sub("", family).strip(" ,.")
    if not family:
        return None, False
    if _CJK.search(family) or _CJK.search(given):
        return f"{family} {given}".strip(), True
    return f"{given} {family}".strip(), True


def nacsis_byline(headings, kinds=None):
    """A record's name headings (and their authority kinds) -> its byline: persons in order (deduplicated); bodies only
    when there is no person."""
    persons, bodies = [], []
    headings = list(headings or [])
    kinds = list(kinds or []) + [""] * len(headings)
    for h, k in zip(headings, kinds):
        name, is_person = nacsis_name(h, k or "")
        if name:
            (persons if is_person else bodies).append(name)
    out = persons or bodies
    return list(dict.fromkeys(out))
# --- cinii names block (oxjob #2631): end ---

AUTHOR = StructType([
    StructField("given", StringType()), StructField("family", StringType()), StructField("name", StringType()),
    StructField("orcid", StringType()),
    StructField("affiliations", ArrayType(StructType([
        StructField("name", StringType()), StructField("department", StringType()), StructField("ror_id", StringType())]))),
    StructField("is_corresponding", StringType()),
])
ID = StructType([StructField("id", StringType()), StructField("namespace", StringType()), StructField("relationship", StringType())])

byline_udf = F.udf(lambda names, kinds: nacsis_byline(names, kinds), ArrayType(StringType()))

rows = spark.read.parquet(ROWS_PATH)
parsed = (
    rows
    .withColumn("ncid", F.upper(F.col("native_id")))
    .select(
        F.concat(F.lit("ncid:"), F.col("ncid")).alias("native_id"),
        F.lit("ncid").alias("native_id_namespace"),
        F.col("title"),
        normalize_title_udf(F.col("title")).alias("normalized_title"),
        # the names the headings hold (nacsis_byline, block above); empty when shape_rows.py left the byline to MAG (a
        # kanji/kana authority name on a non-CJK-language book)
        F.transform(byline_udf(F.col("author_names"), F.col("author_kinds")), lambda n: F.struct(
            F.lit(None).cast("string").alias("given"), F.lit(None).cast("string").alias("family"), n.alias("name"),
            F.lit(None).cast("string").alias("orcid"), F.array().cast(AUTHOR["affiliations"].dataType).alias("affiliations"),
            F.lit(None).cast("string").alias("is_corresponding"))).cast(ArrayType(AUTHOR)).alias("authors"),
        F.concat(
            F.array(F.struct(F.col("ncid").alias("id"), F.lit("ncid").alias("namespace"), F.lit("self").alias("relationship"))),
            F.transform(F.coalesce(F.col("isbns"), F.array().cast("array<string>")),
                        lambda i: F.struct(i.alias("id"), F.lit("isbn").alias("namespace"), F.lit(None).cast("string").alias("relationship"))),
            F.transform(F.coalesce(F.col("lccns"), F.array().cast("array<string>")),
                        lambda i: F.struct(i.alias("id"), F.lit("lccn").alias("namespace"), F.lit(None).cast("string").alias("relationship"))),
        ).cast(ArrayType(ID)).alias("ids"),
        F.col("raw_native_type"),  # 'book' or 'doctoral thesis'; CreateLocationsWithTypes decides type from it
        F.lit(None).cast("string").alias("type"),
        F.lit(None).cast("string").alias("version"),  # a catalogue record holds no copy of the text
        F.lit(None).cast("string").alias("license"),
        lang_map[F.col("language_marc")].alias("language"),
        F.when(F.col("published_year").between(1500, 2030), F.make_date(F.col("published_year"), F.lit(1), F.lit(1))).alias("published_date"),
        F.lit(None).cast("date").alias("created_date"),
        F.lit(RELEASE_DATE).cast("date").alias("updated_date"),
        *[F.lit(None).cast("string").alias(c) for c in ["issue", "volume", "first_page", "last_page"]],
        F.lit(False).alias("is_retracted"),
        F.lit(None).cast("string").alias("abstract"),
        F.lit(None).cast("string").alias("source_name"),  # the source comes from the publisher (ebook-platform tier, #1528)
        F.col("publisher"),
        F.array().cast("array<struct<doi:string,ror:string,name:string,awards:array<string>>>").alias("funders"),
        F.array().cast("array<struct<doi:string,pmid:string,arxiv:string,title:string,authors:string,year:string,raw:string>>").alias("references"),
        F.array(F.struct(F.col("landing_page_url").alias("url"), F.lit("html").alias("content_type"))).alias("urls"),
        F.lit(None).cast("string").alias("mesh"),
        F.lit(False).alias("is_oa"),  # a catalogue page is never an open copy (#1151)
        F.lit(ENDPOINT_ID).alias("endpoint_id"),
        F.current_timestamp().alias("ingested_at"),
    )
    .dropDuplicates(["native_id"])
)
parsed.createOrReplaceTempView("cinii_books_new")
print(f"{parsed.count():,} rows from {ROWS_PATH}")

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET}
COMMENT 'oxjob #2631: NACSIS-CAT (CiNii Books) records, CC BY 4.0 licensor NII, for MAG-only works whose MAG record is a CiNii Books page. Written by notebooks/ingest/CiniiBooks.py; streamed into repo_works by Repo.py (repo_works_cinii_books).'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
AS SELECT * FROM cinii_books_new WHERE FALSE
""")
spark.sql(f"""
MERGE INTO {TARGET} t
USING cinii_books_new s ON t.native_id = s.native_id
WHEN MATCHED AND (t.updated_date < s.updated_date OR xxhash64(t.title, t.publisher, t.published_date, t.language, t.raw_native_type,
                  to_json(t.authors), to_json(t.ids)) <> xxhash64(s.title, s.publisher, s.published_date, s.language,
                  s.raw_native_type, to_json(s.authors), to_json(s.ids)))
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""" + ("WHEN NOT MATCHED BY SOURCE THEN DELETE" if MODE == "full" else ""))
print(spark.sql(f"SELECT count(*) AS n FROM {TARGET}").first().n, "rows in", TARGET)

# COMMAND ----------

# NCID -> the MAG record whose URLs carry it (MAG is frozen, so this changes only if mag_works does). Map_Work_Ids' ncid tier
# joins it to the registry: a cinii_books record binds to the work that holds this MAG record, when exactly one work does.
spark.sql(f"""
CREATE OR REPLACE TABLE {NCID_MAG}
COMMENT 'oxjob #2631: NCID -> MAG native_id for MAG records with a CiNii Books URL (ci.nii.ac.jp/ncid/<NCID>). Built by notebooks/ingest/CiniiBooks.py.'
AS
SELECT DISTINCT upper(regexp_extract(u.url, '(?i)/ncid/([A-Za-z]{{2}}[0-9]{{7}}[0-9Xx])', 1)) AS ncid, m.native_id AS mag_native_id
FROM openalex.mag.mag_works m LATERAL VIEW explode(m.urls) x AS u
WHERE u.url RLIKE '(?i)ci\\\\.nii\\\\.ac\\\\.jp/ncid/[A-Za-z]{{2}}[0-9]{{7}}[0-9Xx]'
""")
print(spark.sql(f"SELECT count(*) AS n, count(DISTINCT ncid) AS ncids FROM {NCID_MAG}").first())
