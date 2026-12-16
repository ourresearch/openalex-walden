# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.58-py3-none-any.whl

# COMMAND ----------

# oxjob #2619: NDL's article index (雑誌記事索引, "zassaku"), made by the National Diet Library (Japan's national library):
# ~15.6M records of articles in Japanese domestic journals and magazines, NDL-made data, free for any reuse (CC BY 4.0 in
# NDL Search's provider list). Jason's go 29 Nov 2026: take all journals, with the trade and general magazines marked.
# Writes openalex.repo.ndl_parsed (irdb_parsed's columns plus NDL's own fields in ndl_* columns, change feed on), which Repo.py
# streams into repo_works through its own CDC flow (repo_works_ndl).
#
# Input: NDL OAI-PMH records (dcndl, NDL's RDF/XML) in gzip files of <record> elements under `input_path`:
#   s3://openalex-ingest/ndl/zassaku/20261107/  NDL Search's monthly full files of 7 Nov 2026, kept to set zassaku by
#                                               oxjob #2619 work/fullharvest.py (26,408 files, 15,594,987 records)
# Later: daily OAI-PMH increments (set=zassaku, from= yesterday, ~5K records a day) written to the same prefix in the same form;
# deleted records (header status="deleted") delete their row.
#
# One row per NDL record, its latest datestamp: native_id the OAI identifier (oai:ndlsearch.ndl.go.jp:R000000004-I<id>,
# the form Map_Work_Ids' lb.sql scopes on), namespace pmh, raw type 'article', version publishedVersion (NDL indexes the
# published article; as #2619's matcher test fed the model), not open (the location is NDL Search's catalogue page; a scan in
# NDL Digital Collections is kept in ndl_dl_pids, not published), language from dcterms:language. The issue is NDL's issue
# number, else its running whole number (通号, dcndl:issue) when NDL gives no other. ids carry the record itself and its
# journal's ISSNs: the record's own, those NDL's journal list gives the journal (ndl_journals), and those any other record of
# the same journal carries (NDL leaves the ISSN off ~28% of records). CreateLocationsWithSources files each record under the
# one live journal those ISSNs name (its NDL tier); a record with none falls to the journal-name match like any other.
#
# Journal labels (ndl_journal_label: scholarly / professional / general; ndl_mark_not_scholarly) come from `journals_table`:
# NDL's list of the 26,980 journals it has indexed, labelled by Jev (#2619, 30 Nov and 3 Dec 2026; Nick's exception to his
# no-LLM rule for this job), stored once, not re-asked here. Only records of journals whose label is in `labels` (default
# scholarly) are written: professional and general magazines (trade, practitioner and news periodicals) and journals without a
# label are left out (Jason, 17 Dec 2026: "load only the scholarly journals"; oxjobs RULINGS.md § 3), and a stored record whose
# journal has left `labels` is deleted like a record NDL deleted.
#
# Fails before writing when a record lacks an identifier or datestamp, when more than max_bad of a run's records cannot be
# shaped (no title, an unparsed date), when more than max_new records are new (the first load passes the whole index), or, in
# mode full, when more than delete_cap stored records are missing from the input, or when more than delete_cap stored records
# would be deleted (NDL's deletions plus records whose journal is now left out).
#
# Revert: pause the NDL job; DELETE FROM openalex.repo.ndl_parsed; let a Repo pipeline update carry the deletes into repo_works
# (repo_works_ndl must still be deployed); let the next End 2 End drop the locations and the works minted only for them; only
# then revert the walden commits (Repo.py flow, the CreateLocationsWithSources NDL tier, this notebook).

import gzip
import re
import xml.etree.ElementTree as ET

import pyspark.sql.functions as F
from pyspark.sql.types import ArrayType

from openalex.dlt.normalize import normalize_title_udf

dbutils.widgets.text("input_path", "s3://openalex-ingest/ndl/zassaku/20261107/")
dbutils.widgets.text("file_glob", "*.xml.gz")  # a rehearsal can take a slice, e.g. 000[0-4]?.xml.gz (500 files)
dbutils.widgets.dropdown("mode", "merge", ["merge", "full"])  # full: also delete stored records the input no longer has
dbutils.widgets.text("target", "openalex.repo.ndl_parsed")  # a rehearsal writes a copy (openalex.transient.oxjob2619_*)
dbutils.widgets.text("journals_table", "openalex.repo.ndl_journals")
dbutils.widgets.text("staging_table", "openalex.transient.ndl_parsed_staging")  # this run's parse, replaced each run
dbutils.widgets.dropdown("dry_run", "true", ["true", "false"])  # true: parse and report, write nothing but the staging table
dbutils.widgets.text("max_new", "200000")  # the first load passes 16000000; a daily increment is ~5K
dbutils.widgets.text("delete_cap", "1000")
dbutils.widgets.text("max_bad", "0.02")  # share of records that may be dropped as unshapeable
dbutils.widgets.text("labels", "scholarly")  # journal labels to index, comma-separated; other labels and unlabelled journals are left out
INPUT_PATH = dbutils.widgets.get("input_path")
FILE_GLOB = dbutils.widgets.get("file_glob")
MODE = dbutils.widgets.get("mode")
TARGET = dbutils.widgets.get("target")
JOURNALS = dbutils.widgets.get("journals_table")
STAGING = dbutils.widgets.get("staging_table")
DRY_RUN = dbutils.widgets.get("dry_run") == "true"
MAX_NEW = int(dbutils.widgets.get("max_new"))
DELETE_CAP = int(dbutils.widgets.get("delete_cap"))
MAX_BAD = float(dbutils.widgets.get("max_bad"))
LABELS = [x.strip() for x in dbutils.widgets.get("labels").split(",") if x.strip()]

# COMMAND ----------

# --- ndl rows block (oxjob #2619): start. Plain Python, no Spark: tests/test_ndl_rows.py runs it.
NS = {
    "oai": "http://www.openarchives.org/OAI/2.0/", "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#",
    "rdfs": "http://www.w3.org/2000/01/rdf-schema#", "dc": "http://purl.org/dc/elements/1.1/",
    "dcterms": "http://purl.org/dc/terms/", "dcndl": "http://ndl.go.jp/dcndl/terms/", "foaf": "http://xmlns.com/foaf/0.1/",
}
_RES = "{%s}resource" % NS["rdf"]
_DT = "{%s}datatype" % NS["rdf"]
_LABEL = "{%s}label" % NS["rdfs"]
_RECORD = "{%s}record" % NS["oai"]
ENDPOINT_ID = "ndl_zassaku"
LANDING = "https://ndlsearch.ndl.go.jp/books/"
_FULLWIDTH = str.maketrans("０１２３４５６７８９", "0123456789")
# a role word NDL sometimes leaves after a name ('山田 太郎 監修' = supervised by). Only words of two or more characters: a
# one-character role (著 author, 訳, 編, 文, 画 ...) is also a given name ('吉田 文', Yoshida Aya), so '吉田 著' stays as written
_ROLE = re.compile(r"\s+(?:編著|共著|監修|監訳|写真)$")
# NDL's dcterms:language codes (ISO 639-2, bibliographic) -> ISO 639-1; 98.9% jpn in the pilot week
LANG = {
    "jpn": "ja", "eng": "en", "chi": "zh", "zho": "zh", "kor": "ko", "ger": "de", "deu": "de", "fre": "fr", "fra": "fr",
    "rus": "ru", "spa": "es", "ita": "it", "por": "pt", "dut": "nl", "nld": "nl", "ara": "ar", "vie": "vi", "tha": "th",
    "ind": "id", "may": "ms", "msa": "ms", "mon": "mn", "lat": "la", "gre": "el", "ell": "el", "pol": "pl", "tur": "tr",
}


class ShapeError(Exception):
    """The input is not what this notebook was written for: stop before writing."""


def _txt(e):
    return (e.text or "").strip() if e is not None else ""


def _val(e):
    """A dcndl literal is plain text or an rdf:Description holding rdf:value (+ dcndl:transcription, the kana reading)."""
    v = e.find("rdf:Description/rdf:value", NS)
    return _txt(v) if v is not None else _txt(e)


def ndl_pages(page_range):
    """'p213～217', 'p.12-15', '45-52', 'p巻頭1～3' -> ('213', '217'); a range with one number -> (n, None); none -> (None, None)."""
    n = re.findall(r"\d+", (page_range or "").translate(_FULLWIDTH))
    first = (n[0].lstrip("0") or "0") if n else None
    last = (n[1].lstrip("0") or "0") if len(n) > 1 else None
    return first, last


def ndl_date(issued, max_year):
    """dcterms:issued (W3CDTF: '1987-04', '2013', '2013-12-15') -> 'YYYY-MM-DD'; an out-of-range month or day falls back to
    the 1st; a year outside 1800..max_year, or no year, -> None."""
    m = re.match(r"\s*(\d{4})(?:-(\d{1,2}))?(?:-(\d{1,2}))?", issued or "")
    if not m or not 1800 <= int(m.group(1)) <= max_year:
        return None
    mo = int(m.group(2)) if m.group(2) and 1 <= int(m.group(2)) <= 12 else 1
    d = int(m.group(3)) if m.group(3) and mo == int(m.group(2) or 0) and 1 <= int(m.group(3)) <= 28 else 1
    return f"{m.group(1)}-{mo:02d}-{d:02d}"


def ndl_journal_name(pub_name):
    """'京都府立医科大学雑誌 = Journal of ... / 京都府立医科大学雑誌編集委員会 編' -> '京都府立医科大学雑誌' (the title proper)."""
    return re.split(r"\s+[=/]\s+", pub_name or "")[0].strip() or None


def ndl_publisher(names):
    """'京都 : 京都府立医科大学 ; 1926-2026' -> '京都府立医科大学' (the place before ' : ' and the years after ' ; ' dropped)."""
    for p in names:
        p = re.sub(r"^[^:：]*[:：]\s*", "", p).split(";")[0].strip()
        if p:
            return p
    return None


def ndl_issn(s):
    """'00236012' or '0023-6012' -> '0023-6012'; anything else -> None."""
    m = re.fullmatch(r"(\d{4})-?(\d{3}[\dXx])", (s or "").strip())
    return f"{m.group(1)}-{m.group(2).upper()}" if m else None


def ndl_author(name):
    """A foaf:name as NDL writes it ('高橋 克徳', family name first, as OpenAlex's CiNii copies print Japanese names;
    'Jason Durkee') -> the name with a trailing role word dropped; None when nothing is left."""
    name = _ROLE.sub("", re.sub(r"\s+", " ", name or "").strip()).strip()
    return name or None


def ndl_row(rec, max_year):
    """One OAI <record> Element -> a row dict (COLUMNS), or None for a record outside the article index. A deleted record
    gives a row with ndl_deleted true and only its identifiers. Raises ShapeError on a record with no identifier or
    datestamp."""
    h = rec.find("oai:header", NS)
    oai_id = _txt(h.find("oai:identifier", NS)) if h is not None else ""
    datestamp = _txt(h.find("oai:datestamp", NS)) if h is not None else ""
    if not oai_id or not re.match(r"\d{4}-\d{2}-\d{2}", datestamp):
        raise ShapeError(f"record without an identifier or datestamp: {oai_id!r} {datestamp!r}")
    sets = [_txt(s) for s in h.findall("oai:setSpec", NS)]
    row = {c: None for c in COLUMNS}
    row.update(native_id=oai_id, native_id_namespace="pmh", ndl_datestamp=datestamp, updated_date=datestamp[:10],
               ndl_deleted=h.get("status") == "deleted")
    if row["ndl_deleted"]:
        return row
    if "zassaku" not in sets:
        return None
    ndl_id = oai_id.rsplit(":", 1)[-1]
    rdf = rec.find("oai:metadata/rdf:RDF", NS)
    if rdf is None:
        raise ShapeError(f"{oai_id}: live record without rdf:RDF metadata")
    o = {k: [] for k in ("title", "alt", "creators", "publishers", "issued", "ndlc", "descriptions", "language",
                         "material", "pub_name", "volume", "number", "issue", "page_range", "issn", "journal_bib",
                         "dl_pid", "access")}
    for br in rdf.findall("dcndl:BibResource", NS):
        for e in br:
            ns, tag = e.tag[1:].split("}")
            if ns == NS["dcterms"] and tag == "title":
                o["title"].append(_txt(e))
            elif tag == "alternative":
                o["alt"].append(_val(e))
            elif ns == NS["dcterms"] and tag == "creator":
                o["creators"] += [_txt(n) for n in e.findall("foaf:Agent/foaf:name", NS)]
            elif ns == NS["dcterms"] and tag == "publisher":
                o["publishers"] += [_txt(n) for n in e.findall("foaf:Agent/foaf:name", NS)]
            elif tag == "issued":
                o["issued"].append(_txt(e))
            elif ns == NS["dcterms"] and tag == "subject" and "/ndlc/" in (e.get(_RES) or ""):
                o["ndlc"].append(e.get(_RES).rsplit("/", 1)[-1])
            elif ns == NS["dcterms"] and tag == "description":
                o["descriptions"].append(_txt(e))
            elif ns == NS["dcterms"] and tag == "language":
                o["language"].append(_txt(e).lower())
            elif tag == "materialType":
                o["material"].append(e.get(_LABEL) or (e.get(_RES) or "").rsplit("/", 1)[-1])
            elif tag == "publicationName":
                o["pub_name"].append(_txt(e))
            elif tag == "publicationVolume":
                o["volume"].append(_txt(e))
            elif tag == "number":
                o["number"].append(_txt(e))
            elif ns == NS["dcndl"] and tag == "issue":
                o["issue"].append(_txt(e))
            elif tag == "pageRange":
                o["page_range"].append(_txt(e))
            elif tag == "isPartOf":
                r = e.get(_RES) or ""
                if "/issn" in r:  # .../issn/<n> and .../issnl/<n>
                    o["issn"].append(r.rsplit("/", 1)[-1])
                elif "id.ndl.go.jp/bib/" in r:
                    o["journal_bib"].append(r.rsplit("/", 1)[-1])
                elif "dl.ndl.go.jp" in r:
                    o["dl_pid"].append(r)
            elif tag == "accessRights":
                o["access"].append(_txt(e))
    o = {k: list(dict.fromkeys(x for x in v if x)) for k, v in o.items()}  # dedupe, keep order
    first, last = ndl_pages(o["page_range"][0] if o["page_range"] else None)
    names = [n for n in map(ndl_author, o["creators"]) if n]
    issns = list(dict.fromkeys(i for i in map(ndl_issn, o["issn"]) if i))
    number = o["number"][0] if o["number"] else None
    running = o["issue"][0] if o["issue"] else None
    row.update(
        title=o["title"][0] if o["title"] else None,
        authors=[{"given": None, "family": None, "name": n, "orcid": None, "affiliations": [], "is_corresponding": None}
                 for n in dict.fromkeys(names)],
        ids=[{"id": oai_id, "namespace": "pmh", "relationship": "self"}],  # ISSNs are added in Spark (journal-level fill)
        raw_native_type="article", version="publishedVersion", is_retracted=False, is_oa=False,
        language=LANG.get(o["language"][0]) if o["language"] else None,
        published_date=ndl_date(o["issued"][0] if o["issued"] else None, max_year),
        volume=o["volume"][0] if o["volume"] else None,
        issue=number or running,  # NDL's issue number, else its running whole number (通号)
        first_page=first, last_page=last,
        source_name=ndl_journal_name(o["pub_name"][0] if o["pub_name"] else None),
        publisher=ndl_publisher(o["publishers"]),
        funders=[], references=[], urls=[{"url": LANDING + ndl_id, "content_type": "html"}],
        endpoint_id=ENDPOINT_ID,
        ndl_id=ndl_id, ndl_journal_bib=o["journal_bib"][0] if o["journal_bib"] else None, ndl_issns=issns,
        ndl_journal_name=o["pub_name"][0] if o["pub_name"] else None, ndl_alt_titles=o["alt"],
        ndl_issued=o["issued"][0] if o["issued"] else None, ndl_number=number, ndl_running_number=running,
        ndl_page_range=o["page_range"][0] if o["page_range"] else None, ndl_ndlc=o["ndlc"],
        ndl_classification=[re.split(r"[:：]", d, 1)[-1].replace("記事分類", "", 1).strip()
                            for d in o["descriptions"] if d.startswith("記事分類")],
        ndl_material_types=o["material"], ndl_dl_pids=o["dl_pid"], ndl_access_rights=o["access"],
    )
    row["ndl_classification"] = [c for c in row["ndl_classification"] if c]
    row["created_date"] = row["published_date"]
    return row


def ndl_file_rows(data, max_year):
    """The bytes of one input file (gzip or plain XML holding <record> elements) -> its rows (ndl_row, Nones dropped)."""
    if data[:2] == b"\x1f\x8b":
        data = gzip.decompress(data)
    root = ET.fromstring(data)
    return [r for r in (ndl_row(rec, max_year) for rec in root.iter(_RECORD)) if r is not None]


SCHEMA = """
  native_id STRING, native_id_namespace STRING, title STRING,
  authors ARRAY<STRUCT<given:STRING,family:STRING,name:STRING,orcid:STRING,affiliations:ARRAY<STRUCT<name:STRING,department:STRING,ror_id:STRING>>,is_corresponding:STRING>>,
  ids ARRAY<STRUCT<id:STRING,namespace:STRING,relationship:STRING>>, raw_native_type STRING, type STRING, version STRING,
  license STRING, language STRING, published_date STRING, created_date STRING, updated_date STRING, issue STRING,
  volume STRING, first_page STRING, last_page STRING, is_retracted BOOLEAN, abstract STRING, source_name STRING,
  publisher STRING, funders ARRAY<STRUCT<doi:STRING,ror:STRING,name:STRING,awards:ARRAY<STRING>>>,
  references ARRAY<STRUCT<doi:STRING,pmid:STRING,arxiv:STRING,title:STRING,authors:STRING,year:STRING,raw:STRING>>,
  urls ARRAY<STRUCT<url:STRING,content_type:STRING>>, mesh STRING, is_oa BOOLEAN, endpoint_id STRING,
  ndl_id STRING, ndl_datestamp STRING, ndl_deleted BOOLEAN, ndl_journal_bib STRING, ndl_issns ARRAY<STRING>,
  ndl_journal_name STRING, ndl_alt_titles ARRAY<STRING>, ndl_issued STRING, ndl_number STRING, ndl_running_number STRING,
  ndl_page_range STRING, ndl_ndlc ARRAY<STRING>, ndl_classification ARRAY<STRING>, ndl_material_types ARRAY<STRING>,
  ndl_dl_pids ARRAY<STRING>, ndl_access_rights ARRAY<STRING>
"""


def ddl_columns(ddl):
    """Column names of a DDL list, in order: a comma inside <...> is not a column break."""
    names, depth, start = [], 0, 0
    for i, ch in enumerate(ddl + ","):
        depth += (ch == "<") - (ch == ">")
        if ch == "," and depth == 0:
            names.append(ddl[start:i].split()[0])
            start = i + 1
    return names


COLUMNS = ddl_columns(SCHEMA)
# --- ndl rows block (oxjob #2619): end ---

# COMMAND ----------

import datetime

from pyspark.sql.window import Window

MAX_YEAR = datetime.date.today().year + 1
ROW_TYPE = spark.createDataFrame([], SCHEMA).schema


def _parse(content):
    return [tuple(r[c] for c in COLUMNS) for r in ndl_file_rows(bytes(content), MAX_YEAR)]


parse_udf = F.udf(_parse, ArrayType(ROW_TYPE))

files = (spark.read.format("binaryFile").option("pathGlobFilter", FILE_GLOB).load(INPUT_PATH)
         .select("path", "content"))
n_files = files.count()
if n_files == 0:
    raise ShapeError(f"no files match {FILE_GLOB} under {INPUT_PATH}")
raw = (files.select("path", F.explode(parse_udf("content")).alias("r")).select("path", "r.*")
       # one row per record: its latest datestamp across the input (a later increment file supersedes the full file)
       .withColumn("_rn", F.row_number().over(
           Window.partitionBy("native_id")
           .orderBy(F.col("ndl_datestamp").desc(), F.col("path").desc())))
       .filter("_rn = 1").drop("_rn", "path"))
# parsed once into a staging table (serverless cannot cache), read back by every step below; written in a dry run too
raw.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(STAGING)
raw = spark.table(STAGING)
n_raw = raw.count()
print(f"{n_files:,} files, {n_raw:,} records ({raw.filter('ndl_deleted').count():,} deleted)")

# COMMAND ----------

# ISSNs: the record's own, the journal's from NDL's journal list, and any other record of the same journal carries
# (stored rows included, so an increment record of an ISSN-less record's journal gets them too).
journals = spark.table(JOURNALS).select(
    F.col("ndl_bib").alias("ndl_journal_bib"), F.col("label").alias("ndl_journal_label"),
    F.col("mark_not_scholarly").cast("boolean").alias("ndl_mark_not_scholarly"),
    F.coalesce(F.col("issns"), F.array().cast("array<string>")).alias("_list_issns"))
_stored_issns = (spark.table(TARGET).select("ndl_journal_bib", "ndl_issns")
                 if spark.catalog.tableExists(TARGET) else spark.createDataFrame([], "ndl_journal_bib STRING, ndl_issns ARRAY<STRING>"))
sibling = (raw.filter("NOT ndl_deleted").select("ndl_journal_bib", "ndl_issns").unionByName(_stored_issns)
           .filter("ndl_journal_bib IS NOT NULL").select("ndl_journal_bib", F.explode("ndl_issns").alias("i"))
           .groupBy("ndl_journal_bib").agg(F.collect_set("i").alias("_sibling_issns")))
live = (raw.filter("NOT ndl_deleted")
        .join(journals, "ndl_journal_bib", "left").join(sibling, "ndl_journal_bib", "left")
        .withColumn("_issns", F.array_sort(F.array_distinct(F.filter(F.concat(
            F.col("ndl_issns"), F.coalesce("_list_issns", F.array().cast("array<string>")),
            F.coalesce("_sibling_issns", F.array().cast("array<string>"))),
            lambda i: i.rlike(r"^\d{4}-\d{3}[\dX]$")))))
        .withColumn("ids", F.concat("ids", F.transform("_issns", lambda i: F.struct(
            i.alias("id"), F.lit("issn").alias("namespace"), F.lit(None).cast("string").alias("relationship")))))
        .drop("_list_issns", "_sibling_issns", "_issns"))

bad = live.filter("title IS NULL OR length(trim(title)) = 0 OR published_date IS NULL")
n_live, n_bad = live.count(), bad.count()
print(f"{n_live:,} live records; {n_bad:,} unshapeable (no title or no date): {n_bad / max(n_live, 1):.3%}")
display(bad.select("native_id", "title", "ndl_issued", "ndl_journal_name").limit(20))
if n_bad > MAX_BAD * n_live:
    raise ShapeError(f"{n_bad:,} of {n_live:,} records unshapeable (max_bad {MAX_BAD:.1%}). Nothing written")

parsed = live.subtract(bad).select(
    "native_id", "native_id_namespace", "title", normalize_title_udf(F.col("title")).alias("normalized_title"), "authors",
    "ids", "raw_native_type", "type", "version", "license", "language",
    F.to_date("published_date").alias("published_date"), F.to_date("created_date").alias("created_date"),
    F.to_date("updated_date").alias("updated_date"),  # NDL's datestamp: the CDC sequence's first term
    "issue", "volume", "first_page", "last_page", "is_retracted", "abstract", "source_name", "publisher", "funders",
    "references", "urls", "mesh", "is_oa", "endpoint_id", F.current_timestamp().alias("ingested_at"),
    *[c for c in COLUMNS if c.startswith("ndl_") and c != "ndl_deleted"], "ndl_journal_label", "ndl_mark_not_scholarly",
)
# Only journals labelled in LABELS are indexed; the rest are left out, and deleted if stored (a journal relabelled since).
_keep = F.coalesce(F.col("ndl_journal_label").isin(LABELS), F.lit(False))
left_out = parsed.filter(~_keep)
parsed = parsed.filter(_keep)
parsed.createOrReplaceTempView("ndl_new")
left_out.createOrReplaceTempView("ndl_left_out")
display(spark.sql("SELECT coalesce(ndl_journal_label, '(no label)') AS left_out_label, count(*) n FROM ndl_left_out GROUP BY 1 ORDER BY 2 DESC"))
deleted = (raw.filter("ndl_deleted").select("native_id", "ndl_datestamp")
           .unionByName(left_out.select("native_id", "ndl_datestamp")))
deleted.createOrReplaceTempView("ndl_deleted")

display(spark.sql("""SELECT coalesce(ndl_journal_label, '(no label)') AS label, count(*) n,
  count_if(exists(ids, x -> x.namespace = 'issn')) with_issn, count_if(size(ndl_issns) > 0) own_issn,
  count_if(size(authors) > 0) with_authors, count(first_page) with_first_page, count(volume) with_volume,
  count(issue) with_issue, count_if(ndl_number IS NULL AND ndl_running_number IS NOT NULL) issue_from_running,
  count_if(language = 'ja') ja, count_if(length(title) < 5) title_lt5, count_if(size(ndl_alt_titles) > 0) with_alt_title,
  min(published_date) first, max(published_date) last
  FROM ndl_new GROUP BY 1 ORDER BY 2 DESC"""))

# COMMAND ----------

# What Walden's own rules will do with these records before any is written. repo_filters drops a title shorter than
# MIN_TITLE_LENGTH characters (巻頭言 'foreword', 編集後記 'editor's note': 1.1% of 178,390 records in a 300-file desk check).
# Every other record keys on its own NDL id in Repo.py (repo_enriched_ndl), so none is parked or pooled by a short title key.
from openalex.dlt.repo_filters import MIN_TITLE_LENGTH

display(spark.sql(f"""SELECT coalesce(ndl_journal_label, '(no label)') AS label, count(*) n,
  count_if(length(trim(title)) < {MIN_TITLE_LENGTH}) dropped_by_title_minimum
  FROM ndl_new GROUP BY 1 ORDER BY 2 DESC"""))

# COMMAND ----------

if DRY_RUN:
    dbutils.notebook.exit(f"dry run: {n_raw:,} records from {n_files:,} files shaped, nothing written")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET}
COMMENT 'oxjob #2619: NDL article index (雑誌記事索引) records, NDL-made data (CC BY 4.0), one row per NDL record (latest datestamp). Written by notebooks/ingest/NDL.py; streamed into repo_works by Repo.py (repo_works_ndl). ndl_* columns are NDL''s own fields and the journal labels, kept and not published.'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
AS SELECT * FROM ndl_new WHERE FALSE
""")
stored = spark.table(TARGET).count()
new = spark.sql(f"SELECT count(*) FROM ndl_new s LEFT ANTI JOIN {TARGET} t USING (native_id)").first()[0]
print(f"{new:,} new records (stored before this run: {stored:,})")
if new > MAX_NEW:
    raise ShapeError(f"{new:,} new records in one run (max_new {MAX_NEW:,}): pass max_new for a planned load. Nothing written")
gone = 0
if MODE == "full":
    gone = spark.sql(f"SELECT count(*) FROM {TARGET} t LEFT ANTI JOIN ndl_new s USING (native_id)").first()[0]
    print(f"{gone:,} stored records missing from the input")
    if gone > DELETE_CAP:
        raise ShapeError(f"{gone:,} stored records missing from the input (delete_cap {DELETE_CAP:,}). Nothing written")

dropping = spark.sql(f"SELECT count(*) FROM {TARGET} t LEFT SEMI JOIN ndl_deleted d USING (native_id)").first()[0]
print(f"{dropping:,} stored records to delete (deleted by NDL, or their journal is left out)")
if dropping > DELETE_CAP:
    raise ShapeError(f"{dropping:,} stored records to delete (delete_cap {DELETE_CAP:,}). Nothing written")

CONTENT = [c for c in spark.table("ndl_new").columns if c not in ("updated_date", "ingested_at", "ndl_datestamp")]
_t = ", ".join(f"t.`{c}`" for c in CONTENT)
_s = ", ".join(f"s.`{c}`" for c in CONTENT)
# a newer datestamp, or the same one with different content (a parser change re-run on the same files), replaces the row;
# an older file re-read changes nothing. Then deleted records (OAI status deleted, as new as the stored row or newer) go.
spark.sql(f"""
MERGE INTO {TARGET} t
USING ndl_new s ON t.native_id = s.native_id
WHEN MATCHED AND (s.ndl_datestamp > t.ndl_datestamp
  OR (s.ndl_datestamp = t.ndl_datestamp AND to_json(struct({_t})) <> to_json(struct({_s}))))
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""" + ("WHEN NOT MATCHED BY SOURCE THEN DELETE" if MODE == "full" else ""))
if deleted.count():
    spark.sql(f"""
    MERGE INTO {TARGET} t USING ndl_deleted d ON t.native_id = d.native_id
    WHEN MATCHED AND d.ndl_datestamp >= t.ndl_datestamp THEN DELETE
    """)
display(spark.sql(f"""SELECT coalesce(ndl_journal_label, '(no label)') AS label, count(*) n, max(updated_date) last_change
  FROM {TARGET} GROUP BY 1 ORDER BY 2 DESC"""))
display(spark.sql(f"DESCRIBE HISTORY {TARGET} LIMIT 2").select("version", "timestamp", "operation", "operationMetrics"))
