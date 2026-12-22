# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.60-py3-none-any.whl

# COMMAND ----------

import dlt
import re
from datetime import datetime

from pyspark.sql.functions import *
from pyspark.sql.types import *
import xml.etree.ElementTree as ET

import unicodedata
from functools import reduce
import pandas as pd

from openalex.dlt.normalize import walden_works_schema
from openalex.dlt.pdf_license import pdf_license
from openalex.dlt.transform import apply_initial_processing, apply_final_merge_key_and_filter, enrich_with_features_and_author_keys

# COMMAND ----------

MAX_TITLE_LENGTH = 5000
MAX_ABSTRACT_LENGTH = 10000
MAX_AUTHOR_NAME_LENGTH = 500
MAX_AFFILIATION_STRING_LENGTH = 1000
MAX_FULLTEXT_LENGTH = 200000

# define the schema for extracted fields
fields_schema = StructType([
    StructField("title", StringType(), True),
    StructField("language", StringType(), True),
    StructField("abstract", StringType(), True),
    StructField("authors", ArrayType(
        StructType([
            StructField("given", StringType(), True),
            StructField("family", StringType(), True),
            StructField("name", StringType(), True),
            StructField("orcid", StringType(), True),
            StructField("affiliations", ArrayType(
                StructType([
                    StructField("name", StringType(), True),
                    StructField("department", StringType(), True),
                    StructField("ror_id", StringType(), True)
                ])
            )),
            StructField("is_corresponding", BooleanType(), True)
        ])
    ), True),
    StructField("source_name", StringType(), True),
    StructField("volume", StringType(), True),
    StructField("issue", StringType(), True),
    StructField("first_page", StringType(), True),
    StructField("last_page", StringType(), True),
    StructField("publisher", StringType(), True),
    StructField("published_date", DateType(), True),
    StructField("references", ArrayType(
        StructType([
            StructField("raw", StringType(), True)
        ])
    ), True),
    StructField("funders", ArrayType(
        StructType([
            StructField("doi", StringType(), True),
            StructField("ror", StringType(), True),
            StructField("name", StringType(), True),
            StructField("awards", ArrayType(StringType()), True)
        ])
    ), True),
    StructField("fulltext", StringType(), True)
])

# COMMAND ----------

def clean_xml(xml_content):
    """Remove characters that are invalid in XML 1.0."""
    if not xml_content:
        return None
    # XML 1.0 valid: #x9 | #xA | #xD | #x20-#xD7FF | #xE000-#xFFFD | #x10000-#x10FFFF
    return re.sub('[^\\x09\\x0A\\x0D\\u0020-\\uD7FF\\uE000-\\uFFFD\\U00010000-\\U0010FFFF]', '', xml_content)

# TEI elements that sit inside running text (a citation <ref>, a funder or grant <rs>, highlighting): their edges are
# not word boundaries, so 'disease<ref>1</ref>' and '(Smith 2010;</ref><ref>Lee 2012)' read as before. In 295 GROBID
# 0.8/0.9 files (26 Nov 2026) only <ref> and <rs> occurred inside running text; the rest are TEI's other inline
# elements, listed so a future GROBID that emits them doesn't split words.
TEI_INLINE = {
    "ref", "rs", "hi", "emph", "ptr", "lb", "pb", "sup", "sub", "num", "measure", "unit", "quantity", "foreign", "term",
    "mentioned", "q", "said", "seg", "c", "w", "pc", "g", "orig", "reg", "abbr", "expan", "choice", "sic", "corr",
    "add", "del", "unclear", "gap", "anchor",
}

def tei_text(element):
    """Text of a TEI element, with a space at the edge of every element that is not inline (oxjob #2655).

    GROBID writes adjacent units with nothing between them (<s>One.</s><s>Two.</s>, <head>Introduction</head><p>Over),
    and ''.join(itertext()) glued them into one search token ('One.Two', 'IntroductionOver'): the first word of almost
    every sentence, paragraph and caption could not be found by full-text search. Sentences, paragraphs, headings,
    captions, table cells, notes, formulas and each field of a reference are units; whitespace is collapsed after.
    """
    parts = []

    def walk(el):
        if not isinstance(el.tag, str):
            return  # a comment or processing instruction: no text, as in itertext() (its tail is the parent's)
        unit = el.tag.rsplit("}", 1)[-1] not in TEI_INLINE
        if unit:
            parts.append(" ")
        if el.text:
            parts.append(el.text)
        for child in el:
            walk(child)
            if child.tail:
                parts.append(child.tail)
        if unit:
            parts.append(" ")

    walk(element)
    return " ".join("".join(parts).split())

def _safe_extract(fn, default=None):
    """Run a field extraction function, returning default on failure. Re-raises MemoryError."""
    try:
        return fn()
    except MemoryError:
        raise
    except Exception as e:
        import logging
        logging.warning(f"Field extraction failed: {type(e).__name__}: {e}")
        return default

def extract_fields(xml_content):
    """Extract multiple fields from the XML."""
    empty_result = {
        "title": None,
        "language": None,
        "abstract": None,
        "authors": [],
        "source_name": None,
        "volume": None,
        "issue": None,
        "first_page": None,
        "last_page": None,
        "publisher": None,
        "published_date": pd.NaT,
        "references": [],
        "funders": [],
        "fulltext": None
    }

    xml_content = clean_xml(xml_content)
    if not xml_content:
        return empty_result

    # Let XML parsing raise — if this fails, the record is truly unparseable
    root = ET.fromstring(xml_content)
    ns = {"tei": "http://www.tei-c.org/ns/1.0"}

    # title
    def _title():
        title_element = root.find(".//tei:titleStmt/tei:title", namespaces=ns)
        if title_element is not None and title_element.text:
            return title_element.text.strip()
        return None
    title = _safe_extract(_title)

    # language
    def _language():
        tei_header = root.find(".//tei:teiHeader", namespaces=ns)
        if tei_header is not None:
            return tei_header.attrib.get("{http://www.w3.org/XML/1998/namespace}lang", None)
        return None
    language = _safe_extract(_language)

    # abstract
    def _abstract():
        abstract_element = root.find(".//tei:profileDesc/tei:abstract", namespaces=ns)
        if abstract_element is not None:
            # oxjob #2689: a space between GROBID's sentences, paragraphs and headings, as the full text (#2655);
            # ''.join(itertext()) served 'response.Starting' and 'IntroductionOver' as one search token
            return tei_text(abstract_element)
        return None
    abstract = _safe_extract(_abstract)

    # authors
    def _authors():
        authors = []
        # scope to teiHeader: document authors only, not bibliography authors in back/listBibl
        header = root.find(".//tei:teiHeader", namespaces=ns)
        author_elements = header.findall(".//tei:author", namespaces=ns) if header is not None else []
        for author in author_elements:
            given_name = author.find(".//tei:persName/tei:forename[@type='first']", namespaces=ns)
            family_name = author.find(".//tei:persName/tei:surname", namespaces=ns)
            orcid = author.find(".//tei:idno[@type='ORCID']", namespaces=ns)

            affiliations = []
            affiliation_elements = author.findall(".//tei:affiliation", namespaces=ns)
            for affiliation in affiliation_elements:
                name = affiliation.find(".//tei:note[@type='raw_affiliation']", namespaces=ns)
                # text outside child elements: skips the <label> marker, keeps the affiliation string
                raw_name = None
                if name is not None:
                    raw_name = ((name.text or "") + "".join(c.tail or "" for c in name)).strip() or None
                affiliations.append({
                    "name": raw_name,
                    "department": None,
                    "ror_id": None
                })

            authors.append({
                "given": given_name.text.strip() if given_name is not None else None,
                "family": family_name.text.strip() if family_name is not None else None,
                "name": None,
                "orcid": orcid.text.strip() if orcid is not None else None,
                "affiliations": affiliations,
                "is_corresponding": author.attrib.get("role") == "corresp"
            })
        # corresp is a doc-level signal: True/False only when the TEI marks at
        # least one corresponding author; otherwise unknown (None) for all
        if not any(a["is_corresponding"] for a in authors):
            for a in authors:
                a["is_corresponding"] = None
        return authors
    authors = _safe_extract(_authors, default=[])

    # source_name
    def _source_name():
        source_element = root.find(".//tei:biblStruct/tei:monogr/tei:title", namespaces=ns)
        if source_element is not None:
            return source_element.text.strip()
        return None
    source_name = _safe_extract(_source_name)

    # publisher
    def _publisher():
        publisher_element = root.find(".//tei:imprint/tei:publisher", namespaces=ns)
        if publisher_element is not None and publisher_element.text:
            return publisher_element.text.strip()
        return None
    publisher = _safe_extract(_publisher)

    # issue
    def _issue():
        issue_element = root.find(".//tei:biblScope[@unit='issue']", namespaces=ns)
        if issue_element is not None:
            return issue_element.text.strip()
        return None
    issue = _safe_extract(_issue)

    # volume
    def _volume():
        volume_element = root.find(".//tei:biblScope[@unit='volume']", namespaces=ns)
        if volume_element is not None:
            return volume_element.text.strip()
        return None
    volume = _safe_extract(_volume)

    # first_page and last_page
    def _pages():
        extent_element = root.find(".//tei:sourceDesc/tei:biblStruct/tei:monogr/tei:imprint/tei:extent/tei:measure[@unit='page']", namespaces=ns)
        if extent_element is not None:
            return extent_element.attrib.get("from", None), extent_element.attrib.get("to", None)
        return None, None
    first_page, last_page = _safe_extract(_pages, default=(None, None))

    # references
    def _references():
        references = []
        reference_elements = root.findall(".//tei:listBibl/tei:biblStruct", namespaces=ns)
        for ref in reference_elements:
            raw = ref.find(".//tei:note[@type='raw_reference']", namespaces=ns)
            references.append({
                "raw": raw.text.strip() if raw is not None else None
            })
        return references
    references = _safe_extract(_references, default=[])

    # funders
    def _funders():
        funders = []
        # GROBID links header funders to separate funding records by xml:id.
        funding_by_id = {
            org.get("{http://www.w3.org/XML/1998/namespace}id"): org
            for org in root.findall(
                ".//tei:listOrg[@type='funding']/tei:org[@type='funding']", namespaces=ns
            )
            if org.get("{http://www.w3.org/XML/1998/namespace}id")
        }
        funder_elements = root.findall(".//tei:funder", namespaces=ns)
        for funder in funder_elements:
            org_name = funder.find(".//tei:orgName", namespaces=ns)

            awards = []
            award_elements = funder.findall(".//tei:idno[@type='award']", namespaces=ns)
            award_elements += funder.findall(".//tei:idno[@type='grant-number']", namespaces=ns)
            for ref in funder.get("ref", "").split():
                funding = funding_by_id.get(ref[1:]) if ref.startswith("#") else None
                if funding is not None:
                    award_elements += funding.findall("./tei:idno[@type='grant-number']", namespaces=ns)
            for award in award_elements:
                value = ''.join(award.itertext()).strip()
                if value and value not in awards:
                    awards.append(value)

            funders.append({
                "doi": None,
                "ror": None,
                "name": org_name.text.strip() if org_name is not None else None,
                "awards": awards if awards else None
            })
        return funders
    funders = _safe_extract(_funders, default=[])

    # fulltext
    def _fulltext():
        text_element = root.find(".//tei:text", namespaces=ns)
        if text_element is not None:
            fulltext = tei_text(text_element)

            if fulltext:
                fulltext = re.sub(r'<[^>]+>', '', fulltext)
                fulltext = ' '.join(fulltext.split())
                if len(fulltext) > MAX_FULLTEXT_LENGTH:
                    fulltext = fulltext[:MAX_FULLTEXT_LENGTH]
                return fulltext
        return None
    fulltext = _safe_extract(_fulltext)

    return {
        "title": title,
        "language": language,
        "abstract": abstract,
        "authors": authors,
        "source_name": source_name,
        "volume": volume,
        "issue": issue,
        "first_page": first_page,
        "last_page": last_page,
        "publisher": publisher,
        "published_date": pd.NaT,
        "references": references,
        "funders": funders,
        "fulltext": fulltext
    }

@pandas_udf(fields_schema)
def extract_fields_udf(xml_series: pd.Series) -> pd.DataFrame:
    results = [extract_fields(xml) for xml in xml_series]
    return pd.DataFrame(results)

@pandas_udf(StringType())
def pdf_license_udf(xml_series: pd.Series, doi_series: pd.Series) -> pd.Series:
    # the licence the paper states for itself; a licence word about anything else in the text gives none (oxjob #3362)
    return pd.Series([pdf_license(xml, doi) for xml, doi in zip(xml_series, doi_series)], dtype=object)

# COMMAND ----------

def _invalid_pdf_filter():
    # source_pdf_ids classified as invalid by scan_pdf_bytes (HTML stored as PDF, error text, R2-missing, etc.;
    # notebooks/scraping/create_invalid_pdfs.py, oxjob #185) or by #981's R2 scan, one row per file.
    # _damaged_copy: every label of the file says the harvester got a real PDF that our stored copy damaged
    # (decoded as text, cut off). That record keeps the publisher's link as a shell, without the file or a
    # parse; any other label means no PDF was fetched, and the record stays out. Oxjob #981.
    # Defensive read: if the table doesn't exist yet (first deploy / fresh env),
    # fall back to an empty filter so the pipeline still runs.
    try:
        return (
            spark.read.table("openalex.pdf.invalid_pdfs")
            .groupBy("source_pdf_id")
            .agg(expr("bool_and(label IN ('UTF8_DECODED', 'NO_EOF'))").alias("_damaged_copy"))
        )
    except Exception:
        return spark.createDataFrame([], "source_pdf_id STRING, _damaged_copy BOOLEAN")


def _byte_copy_map():
    # A PDF moved out of openalex-pdfs as a byte copy of a file we keep (archived_files.kept_key): rows name the kept
    # file instead. Restoring the copy (restored_at) ends the swap. Oxjob #1959.
    return (
        spark.read.table("openalex.pdf.archived_files")
        .where("source_bucket = 'openalex-pdfs' AND kept_key IS NOT NULL AND restored_at IS NULL")
        .groupBy(regexp_replace("key", r"\.pdf$", "").alias("_copy_pdf_id"))
        .agg(min(regexp_replace("kept_key", r"\.pdf$", "")).alias("_kept_pdf_id"))
    )


def _invalid_grobids_filter():
    # Filter source for grobid_raw + pdf_backfill — grobid_uuids classified as
    # invalid by classify_grobid_xmls (empty TEI envelopes + [BAD_INPUT_DATA] /
    # [NO_BLOCKS] / [TIMEOUT] / [NO_GROBID_RESPONSES] error wrappers).
    # See notebooks/scraping/create_invalid_grobids.py and oxjob #202.
    # Defensive read: empty filter if table doesn't exist yet.
    try:
        return spark.read.table("openalex.pdf.invalid_grobids").select("grobid_uuid")
    except Exception:
        return spark.createDataFrame([], "grobid_uuid STRING")


def _front_matter_url(column):
    # A real file that is not the work: Springer's bfm: endpoint serves a book's
    # table of contents / preface. Such rows pass as shells (no extraction) and
    # do NOT attest OA. Keep byte-identical with the mirror in
    # CreateSuperLocations (pdf_url selection requires is_oa). Oxjob #757.
    # Taylor & Francis's type=googlepdf book link redirects to the book's Google
    # preview (preview.pdf: blurb, front matter and a first chapter, 15-74 pages):
    # 30 of 30 sampled were previews, CC-licensed books included. Oxjob #1152.
    # Bristol University Press's /previewpdf/ link (its "Preview PDF" button) serves the first two pages of an
    # article or chapter, not the work: on 22 Dec 2026 each of the 368 files we held (one per work) gave at most
    # 6,485 characters of text, and none of the 347 on works of 4 pages or more more than 1,500 a page (median 19
    # pages). ZD 30796: W7169771169, pages 1-2 of a 24-page article on sale on its page. Only this host: Elgar's
    # /previewpdf/ link sometimes serves a whole free chapter. Oxjob #3883. Revert: drop this term.
    return expr(
        f"(lower({column}) LIKE '%link.springer.com/content/pdf/bfm%'"
        f" OR lower({column}) LIKE '%api.taylorfrancis.com/content/books/%type=googlepdf%'"
        f" OR lower({column}) LIKE '%bristoluniversitypressdigital.com/previewpdf/%')"
    )


def _prelims_of_another_work():
    # Emerald's old Insight link to a book's prelims (www.emerald.com/insight/content/doi/<prelims DOI>/full/pdf
    # ?title=prelims) is the book's front matter: half title, series page, contents, list of contributors. Crossref
    # registers it as its own item (type `other`, title "Prelims", roman-numbered pages, part of the book). Filed under
    # the book's DOI, or under a library catalogue record of the book, the file opened the whole book (bronze) though
    # every chapter is paywalled (ZD 30158: W2591246646, 9 chapters closed). RULINGS § 3: one open part does not make
    # the book open. Such a row no longer attests OA (and so supplies no pdf_url); its parse is kept. A row filed under
    # the prelims DOI itself (the Prelims work, 880 rows on 22 Dec 2026) is the whole of that work and stays open, and
    # so does a row whose file states a licence (13: the copyright page of an open access book, cc-by or other-oa).
    # Bar, 22 Dec 2026: 30 of 30 random rows are Crossref "Prelims" (pp. i-ix to i-xxxvii), each part of the book it is
    # filed under (28) or on a catalogue record (2). 1,155 rows (1,063 under another DOI, 92 under a catalogue record
    # only, none of them open by itself); about 1,000 works read closed, the rest stay open on another copy. The rows
    # held on 22 Dec 2026 were set is_oa false by a one-off UPDATE of openalex.pdf.pdf_works (snapshot and revert:
    # openalex.oxlane.oxjob1152_emerald_prelims_pdf_rows_20261222). Oxjob #1152.
    # Revert: drop this function and its term in pdf_combined.
    return expr(
        "coalesce(lower(native_id) LIKE '%emerald.com/insight/content/doi/%/full/pdf?title=prelims%'"
        " AND nullif(trim(license), '') IS NULL"
        " AND NOT coalesce(exists(ids, x -> x.namespace = 'doi'"
        " AND contains(lower(native_id), concat('/content/doi/', lower(x.id), '/full/pdf'))), false), false)"
    )


@dlt.view
def grobid_raw():
    invalid_grobids = _invalid_grobids_filter().withColumnRenamed("grobid_uuid", "_invalid_grobid_uuid")
    # Structural xml_content quality flag: the bad-cohort patterns the classifier
    # flags (empty `<body/>` TEI + `[BAD_INPUT_DATA]`/`[NO_BLOCKS]`/`[TIMEOUT]`/
    # `[NO_GROBID_RESPONSES]` markers + non-TEI bodies), plus grobid_uuids listed
    # in openalex.pdf.invalid_grobids. Predicates mirror
    # notebooks/scraping/classify_grobid_xmls.py (#202).
    # Bad-parse rows are NOT dropped: a real fetched PDF that grobid could not
    # parse still attests the file (pdf_url + is_oa), so it passes as a shell
    # with xml_content nulled — empty extraction, no docs.parsed-pdf reference
    # (#202 deleted those XMLs from R2). A damaged copy of a real PDF passes the
    # same way, also without its docs.pdf reference (#981). Only junk FILES
    # (invalid_pdfs) and non-success rows (no proven file, e.g. 404) are excluded. Oxjob #789.
    xml_ok = expr("""
        xml_content IS NOT NULL
        AND xml_content NOT LIKE '%[BAD_INPUT_DATA]%'
        AND xml_content NOT LIKE '%[NO_BLOCKS]%'
        AND xml_content NOT LIKE '%[TIMEOUT]%'
        AND xml_content NOT LIKE '%[NO_GROBID_RESPONSES]%'
        AND xml_content NOT LIKE '%<body/>%'
        AND LOWER(SUBSTRING(xml_content, 1, 200)) LIKE '%<tei%'
    """)
    return (
        spark.readStream
        .format("delta")
        # a takedown deletes a file's rows here by hand; without this the stream stops on that commit. Safe because
        # every writer of this table only appends (a skipped commit's inserts would be lost). Oxjob #1452.
        .option("skipChangeCommits", "true")
        .table("openalex.pdf.grobid_processing_results")
        .where("source_pdf_id IS NOT NULL")
        .where("status LIKE 'success%'")
        .join(_invalid_pdf_filter(), on="source_pdf_id", how="left")
        .where(col("_damaged_copy").isNull() | col("_damaged_copy"))
        .withColumn("_damaged_copy", coalesce(col("_damaged_copy"), lit(False)))
        .join(_byte_copy_map(), col("source_pdf_id") == col("_copy_pdf_id"), how="left")
        .withColumn("source_pdf_id", coalesce(col("_kept_pdf_id"), col("source_pdf_id")))
        .drop("_copy_pdf_id", "_kept_pdf_id")
        .join(invalid_grobids, col("id") == col("_invalid_grobid_uuid"), how="left")
        .withColumn(
            "xml_content",
            when(xml_ok & col("_invalid_grobid_uuid").isNull() & ~col("_damaged_copy") & ~_front_matter_url("url"),
                 col("xml_content"))
            .otherwise(lit(None).cast("string"))
        )
        .drop("_invalid_grobid_uuid")
        .withColumn("native_id",
            when(
                col("native_id").startswith("https://doi.org/"),
                expr("substring(native_id, length('https://doi.org/') + 1)")
            )
            .otherwise(col("native_id"))
        )  # just in case, as some native_id came in as https://doi.org/ before and it affects matching
        .withColumn("ingested_at", current_timestamp())
    )

@dlt.table
def pdf_parse():
   df = dlt.read_stream("grobid_raw")
   parsed_df = (
       df
       .withColumn("fields", extract_fields_udf(col("xml_content")))
       .withColumn("license", pdf_license_udf(col("xml_content"), when(lower(col("native_id_namespace")) == "doi", col("native_id"))))
   )

   version_column = when(
        (col("native_id_namespace") == "pmh") &
        (
            lower(col("xml_content")).contains("accepted version") |
            lower(col("xml_content")).contains("manuscript")
        ),
        "acceptedVersion"
    ).when(
        (col("native_id_namespace") == "pmh"),
        "submittedVersion"
    ).when(
        (col("native_id_namespace") == "doi") &
        (
            lower(col("native_id")).contains("arxiv") |
            lower(col("native_id")).contains("zenodo")
        ),
        "acceptedVersion"
    ).when(
        (col("native_id_namespace") == "doi"),
        "publishedVersion"
    ).otherwise(None)

   return parsed_df.select(
       col("url").alias("native_id"),
       lit("url").alias("native_id_namespace"),
       expr("""
           filter(
               array(
                   struct(url AS id, 'url' AS namespace, 'self' AS relationship),
                   struct(native_id AS id, native_id_namespace AS namespace, 'None' AS relationship),
                   struct(concat(source_pdf_id, '.pdf') AS id, 'docs.pdf' AS namespace, CAST(NULL AS STRING) AS relationship),
                   struct(concat(id, '.xml.gz') AS id, 'docs.parsed-pdf' AS namespace, CAST(NULL AS STRING) AS relationship)
               ),
               -- shells (null xml) carry no parse reference; a damaged copy carries no file reference (#981)
               x -> NOT (x.namespace = 'docs.parsed-pdf' AND xml_content IS NULL)
                    AND NOT (x.namespace = 'docs.pdf' AND _damaged_copy)
           )
       """).alias("ids"),
       substring(col("fields.title"), 0, MAX_TITLE_LENGTH).alias("title"),
       expr(f"""
           transform(fields.authors, a -> struct(
               substring(a.given, 0, {MAX_AUTHOR_NAME_LENGTH}) as given,
               substring(a.family, 0, {MAX_AUTHOR_NAME_LENGTH}) as family,
               substring(a.name, 0, {MAX_AUTHOR_NAME_LENGTH}) as name,
               a.orcid as orcid,
               transform(
                   a.affiliations,
                   aff -> struct(
                       substring(aff.name, 0, {MAX_AFFILIATION_STRING_LENGTH}) as name,
                       aff.department as department,
                       aff.ror_id as ror_id
                   )
               ) as affiliations,
               a.is_corresponding as is_corresponding
           ))
       """).alias("authors"),
       col("fields.language").alias("language"),
       substring(col("fields.abstract"), 0, MAX_ABSTRACT_LENGTH).alias("abstract"),
       col("fields.source_name").alias("source_name"),
       col("fields.volume").alias("volume"),
       col("fields.issue").alias("issue"),
       col("fields.first_page").alias("first_page"),
       col("fields.last_page").alias("last_page"),
       col("fields.publisher").alias("publisher"),
       col("fields.references").alias("references"),
       col("fields.funders").alias("funders"),
       col("created_date").alias("created_date"),
       current_timestamp().alias("updated_date"),
       lit(True).alias("is_oa"),
       version_column.alias("version"),
       col("license").alias("license"),
       col("fields.fulltext").alias("fulltext"),
       col("ingested_at")
   )

# COMMAND ----------

@dlt.view
def pdf_backfill():
    # Extract source_pdf_id and grobid_uuid from the ids array for anti-joins
    # against openalex.pdf.invalid_pdfs (#185) and openalex.pdf.invalid_grobids (#202).
    # The backfill table doesn't expose these as top-level columns, so we recover
    # them from the ids struct: docs.pdf.id = '<source_pdf_id>.pdf';
    # docs.parsed-pdf.id = '<grobid_uuid>.xml.gz'. Strip suffixes.
    base = (
        spark.readStream
            .format("delta")
            .option("readChangeFeed", "true")
            .table("openalex.pdf.pdf_works_grobid_backfill")
            .drop("urls")
            .drop("_change_type", "_commit_version", "_commit_timestamp")
            .withColumn("created_date", to_timestamp(col("created_date")))
            .withColumn("ingested_at", current_timestamp())
            # match pdf_parse's author struct (strict unionByName in pdf_combined);
            # backfill predates GROBID corresp capture, so the signal is unknown
            .withColumn("authors", expr("""
                transform(authors, a -> struct(
                    a.given as given,
                    a.family as family,
                    a.name as name,
                    a.orcid as orcid,
                    a.affiliations as affiliations,
                    cast(null as boolean) as is_corresponding
                ))
            """))
            .withColumn(
                "_source_pdf_id_for_filter",
                expr("regexp_replace(element_at(filter(ids, x -> x.namespace = 'docs.pdf'), 1).id, '\\\\.pdf$', '')")
            )
            .withColumn(
                "_grobid_uuid_for_filter",
                expr("regexp_replace(element_at(filter(ids, x -> x.namespace = 'docs.parsed-pdf'), 1).id, '\\\\.xml\\\\.gz$', '')")
            )
    )
    invalid_pdfs = _invalid_pdf_filter().withColumnRenamed("source_pdf_id", "_invalid_source_pdf_id")
    invalid_grobids = _invalid_grobids_filter().withColumnRenamed("grobid_uuid", "_invalid_grobid_uuid")
    damaged = col("_damaged_copy")
    # a damaged copy of a real PDF keeps the link and nothing read from the file, as grobid_raw's shells (#981)
    shell_fields = {c: when(damaged, lit(None).cast(base.schema[c].dataType)).otherwise(col(c))
                    for c in ("title", "language", "abstract", "source_name", "volume", "issue", "first_page",
                              "last_page", "publisher", "license", "fulltext")}
    shell_fields.update({c: when(damaged, expr(f"filter({c}, x -> false)")).otherwise(col(c))
                         for c in ("authors", "references", "funders")})
    return (
        base.join(invalid_pdfs, base._source_pdf_id_for_filter == invalid_pdfs._invalid_source_pdf_id, "left")
            .where(damaged.isNull() | damaged)
            .withColumn("_damaged_copy", coalesce(damaged, lit(False)))
            .withColumns(shell_fields)
            # invalid-grobid rows stay (the FILE is real) but shed the parse
            # reference — same shell semantics as grobid_raw (oxjob #789)
            .join(invalid_grobids, base._grobid_uuid_for_filter == invalid_grobids._invalid_grobid_uuid, "left")
            .join(_byte_copy_map(), base._source_pdf_id_for_filter == col("_copy_pdf_id"), "left")
            .withColumn("ids", expr("""transform(ids, x -> CASE WHEN x.namespace = 'docs.pdf' AND _kept_pdf_id IS NOT NULL
                THEN struct(concat(_kept_pdf_id, '.pdf') AS id, x.namespace AS namespace, x.relationship AS relationship)
                ELSE x END)"""))
            .withColumn(
                "ids",
                when(damaged, expr("filter(ids, x -> x.namespace NOT IN ('docs.pdf', 'docs.parsed-pdf'))"))
                .when(
                    col("_invalid_grobid_uuid").isNotNull(),
                    expr("filter(ids, x -> x.namespace != 'docs.parsed-pdf')")
                ).otherwise(col("ids"))
            )
            .drop("_source_pdf_id_for_filter", "_grobid_uuid_for_filter", "_invalid_grobid_uuid",
                  "_invalid_source_pdf_id", "_damaged_copy", "_copy_pdf_id", "_kept_pdf_id")
    )

def _removed_pdf_urls():
    # PDF URLs where a fresh taxicab fetch found no file: the URL now resolves to a
    # host-verified paywall/abstract shape or a 404 (openalex.pdf.pdf_removed, oxjob #1105).
    # The row keeps its parse but no longer attests OA. Blocks, errors and interstitials
    # never enter that table, so a bot block cannot strip OA from a real file (oxjob #994).
    # Defensive read: empty set if the table is absent.
    try:
        return (
            spark.read.table("openalex.pdf.pdf_removed")
                .select(col("pdf_url").alias("native_id"), lit(True).alias("_pdf_removed"))
                .dropDuplicates(["native_id"])
        )
    except Exception:
        return spark.createDataFrame([], "native_id STRING, _pdf_removed BOOLEAN")


def _corrected_licenses():
    # Licences re-read from stored parses that pdf_license can't give back on a full refresh: the backfill's rows (their
    # stored licence came from matching words anywhere in the text) and the files a model read differently. One row per
    # PDF URL and parse; license NULL = the paper states none. Oxjob #3362.
    # No fallback on purpose: a refresh that silently skipped this table would bring the old licences back.
    return spark.read.table("openalex.pdf.pdf_corrected_licenses").select(
        col("native_id"), col("grobid_uuid").alias("_grobid_uuid"), col("license").alias("_corrected_license"), lit(True).alias("_corrected"))


def _junk_reference(x):
    # A GROBID "reference" that isn't one (oxjob #2188): no letters, a section heading, a link label, a
    # table-of-contents line (unless what precedes the dot leaders is a dated reference), or a publisher's note /
    # author bio / e-mail line. Judged 99%+ junk per class (two-model panel, 12 Nov 2026); the same rules as
    # oxjobs working/junk-entries-in-reference-lists/work/10_rules_v2.sql, which #2000's matcher input filter reads.
    t = f"trim(coalesce({x}, ''))"
    letters = f"length(regexp_replace({t}, '[^\\\\p{{L}}]', ''))"
    tn = f"lower(trim(regexp_replace({t}, '[^\\\\p{{L}}\\\\p{{N}}]+', ' ')))"
    year = "(?<![0-9])(1[5-9][0-9]{2}|20[0-2][0-9])(?![0-9])"
    initials = "\\\\p{Lu}[\\\\p{L}''-]+,?\\\\s+(\\\\p{Lu}\\\\.\\\\s?-?){1,3}"
    n_years = f"size(regexp_extract_all({t}, '{year}', 0))"
    n_initials = f"size(regexp_extract_all({t}, '{initials}', 0))"
    leaders = "(\\\\.\\\\s*){6,}|(…\\\\s*){3,}|(·\\\\s*){6,}"
    toc_head = f"regexp_extract({t}, '^(.*?)({leaders})', 1)"
    return f"""(
      {letters} = 0
      OR {tn} RLIKE '^(([0-9]+|[ivx]+|[a-z])\\\\s)?(references?|referencias?|referências|referências bibliográficas|referencias bibliográficas|referencias bibliograficas|references cited|reference list|list of references|references and notes|notes and references|bibliographic references|bibliography|bibliographie|bibliografia|bibliografía|bibliograficas|bibliográficas|bibliografía consultada|bibliographies|literatur|literaturverzeichnis|literatura|literature|literature cited|literatuur|literatuurlijst|works cited|other works cited|cited literature|sources|primary sources|secondary sources|archival sources|other sources|online sources|internet sources|web sources|electronic sources|notes|endnotes|footnotes|fuentes|quellen|daftar|daftar pustaka|daftar rujukan|daftar isi|pustaka|lähteet|kirjallisuus|sisällys|kaynakça|kaynaklar|çevrimiçi kaynaklar|internet kaynakları|litteratur|litteraturliste|referenser|källförteckning|källor|kilder|kildeliste|heimildaskrá|heimildir|riferimenti|riferimenti bibliografici|bibliografie|źródła|zdroje|список литературы|литература|список использованной литературы|spisok literatury|література|список літератури|参考文献|引用文献|外国語文献|日本語文献|欧文文献|문헌|참고문헌|sitography|sitografia|webgrafia|webography|further reading|suggested reading|appendix|annex|index|índice|indice|sommaire|inhaltsverzeichnis|contents|table of contents|books|articles|websites|legislation|cases|statutes)$'
      OR {tn} RLIKE '^((google scholar|crossref|cross ref|pubmed|pubmed central|pmc free article|pmc|cas|web of science|wos|isi|scopus|medline|full text|free full text|publisher full text|view article|view at publisher|publisher site|find this article|search google scholar|open url|openurl|link|links|article|abstract|pdf|html|doi|ref|google|ads|nasa ads|inspire|mathscinet|zbmath|chemport|jstor|europe pmc|semantic scholar|n a|na|none|null|nil|unknown|tbd|xxx)\\\\s*)+$'
      OR ({t} RLIKE '{leaders}'
          AND NOT ({toc_head} RLIKE '{year}'
                   AND ({toc_head} RLIKE '{initials}' OR {toc_head} RLIKE '(?i)https?:|www\\\\.|retrieved|accessed|available')))
      OR (({tn} RLIKE '^(disclaimer publisher s note|publisher s note|author biograph)'
           OR {t} RLIKE '(?i)^\\\\s*(e-?\\\\s?mail|email address)[^:]{{0,20}}:\\\\s*\\\\S*[\\\\w.+-]+@[\\\\w-]+\\\\.[\\\\w.]+'
           OR ({t} RLIKE '[\\\\w.+-]+@[\\\\w-]+\\\\.[A-Za-z]{{2,}}' AND NOT {t} RLIKE '@/' AND {letters} < 40 AND {n_years} = 0))
          AND NOT ({n_years} >= 1 AND {n_initials} >= 1))
    )"""


# MDPI's "Disclaimer/Publisher's Note" glued onto the last reference is cut off; the note on its own is junk above.
_REFERENCES_TRIMMED = (
    "transform(references, r -> named_struct('raw', "
    "regexp_replace(r.raw, '(?is)(?<=\\\\S)\\\\s*Disclaimer/Publisher.s Note:.*$', '')))"
)
# Junk entries drop out; a list left with none becomes NULL, so another list of the work can win (oxjob #1700's
# lesson); a list GROBID found empty stays as it was.
CLEAN_REFERENCES = (
    f"CASE WHEN size(references) > 0 AND NOT exists({_REFERENCES_TRIMMED}, r -> NOT {_junk_reference('r.raw')}) "
    f"THEN NULL ELSE filter({_REFERENCES_TRIMMED}, r -> NOT {_junk_reference('r.raw')}) END"
)


@dlt.table
def pdf_combined():
    return (
        # skipChangeCommits: as in grobid_raw, a takedown's delete in pdf_parse must not stop the stream (oxjob #1452)
        spark.readStream.option("skipChangeCommits", "true").table("LIVE.pdf_parse")
        .unionByName(dlt.read_stream("pdf_backfill"))
        .join(_removed_pdf_urls(), "native_id", "left")
        .withColumn("_grobid_uuid", expr("regexp_replace(try_element_at(filter(ids, x -> x.namespace = 'docs.parsed-pdf'), 1).id, '\\\\.xml\\\\.gz$', '')"))
        .join(_corrected_licenses(), ["native_id", "_grobid_uuid"], "left")
        .withColumn("license", when(col("_corrected"), col("_corrected_license")).otherwise(col("license")))
        .withColumn(
            "is_oa",
            col("is_oa") & ~_front_matter_url("native_id") & ~_prelims_of_another_work()
            & ~coalesce(col("_pdf_removed"), lit(False)),
        )
        .withColumn("references", expr(CLEAN_REFERENCES))
        .drop("_pdf_removed", "_grobid_uuid", "_corrected_license", "_corrected")
    )

# COMMAND ----------

@dlt.table(name="pdf_enriched",
           comment="PDF data after full parsing and author/feature enrichment.")
def pdf_enriched():
    #pdf_combined = dlt.read_stream("pdf_combined")
    df_parsed_input = (
        spark.readStream
            .option("readChangeFeed", "true")
            .table("LIVE.pdf_combined")
            # figure out how to handle deletes at some point
            .filter(col("_change_type").isin("insert", "update_postimage"))
            .drop("_change_type", "_commit_version", "_commit_timestamp", "fulltext")
    )

    df_walden_works_schema = apply_initial_processing(df_parsed_input, "pdf", walden_works_schema)
    df_enriched = enrich_with_features_and_author_keys(df_walden_works_schema)
    # sequencing rank for pdf_works apply_changes: a parsed row must outrank a
    # shell for the same url regardless of processing order — full-refresh
    # initial snapshots process in arbitrary file order with near-tied
    # current_timestamp values, so time alone would coin-flip (oxjob #789)
    # GROBID gives PMH-keyed PDFs no usable title, so under oxjob #880's key rule (title-derived
    # or NULL) has_key would drop every one of them -- 33.1M rows, and ~14M/week of new ones
    # since 09-03. They attach to their repository record by the PMH id downstream.
    # Under #880, DOI-less PDFs have no key because PDF never sets normalized_title; the 09-15 refresh dropped 2,278,933 rows for this reason.
    # Keep every PDF row as before #880; PDF rows attach downstream by URL (see the union's commented-out title filter).
    return apply_final_merge_key_and_filter(
        df_enriched,
        keep_when=expr("true"),
    ).withColumn(
        "_has_parse", expr("exists(ids, x -> x.namespace = 'docs.parsed-pdf')")
    )

# @dlt.view(name="pdf_enriched_append_only")
# def pdf_enriched_append()
#     return spark.readStream.option("skipChangeCommits", "true").table("pdf_enriched")

dlt.create_streaming_table(
    name="pdf_works",
    comment="Final PDF works table with unique identifiers and in the Walden schema",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
        "quality": "gold"
    }
)

dlt.apply_changes(
    target="pdf_works",
    source="pdf_enriched",
    keys=["native_id"],
    # created_date = real parse time: a newer PARSE deterministically beats an
    # older one even on a full refresh, where the initial snapshot processes in
    # arbitrary order and updated_date (processing time) near-ties (oxjob #789)
    sequence_by=struct("_has_parse", "created_date", "updated_date"),
    # ranking column stays in pdf_enriched only — adding it to pdf_works broke
    # the union's CDF stream checkpoint (schema-change boundary, oxjob #789)
    except_column_list=["_has_parse"],
)
