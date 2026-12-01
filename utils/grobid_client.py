"""One GROBID call per stored PDF, and the rows it leaves in `openalex.pdf.grobid_processing_results` (oxjob #2747).

Parse PDFs (notebooks/parsing/parse_pdfs.ipynb) parses everything fetched in the last 3 days once a night, at 00:30 UTC.
The Preprint Fast Lane parses each new preprint right after fetching it, so a paper announced at 01:00 UTC is parsed
before the 03:00 UTC End 2 End and gets its reference list the same day. Both must write the same rows.

shortcut: parse_pdfs.ipynb still carries its own copy of `parse_pdf` (`process_pdf_single`) and of the invalid-XML rule
(`write_results_to_table`). Point it at this module once the fast lane has run a few nights; until then a change to
either copy goes in both. The invalid-XML rule also lives in notebooks/ingest/PDF.py (grobid_raw's filter) and
notebooks/elastic/d1_antijoin_grobid.py.
"""
from collections import Counter
import random
import re
import time
from datetime import datetime

GROBID_URL = "http://grobid-api-load-balancer-1880850154.us-east-1.elb.amazonaws.com/parse"
# Must outwait every layer below us: wrapper budget 170 s < gunicorn 210 s < ALB idle 240 s.
CONNECT_TIMEOUT = 10
READ_TIMEOUT = 270
# A row that ends a pdf's parsing: usable or invalid TEI, or a permanent failure (400 not a PDF, 404 file missing,
# 413 too large, 422 unparseable). Everything else (503/504/429, connection errors, timeouts) is transient: Parse PDFs
# retries it, up to 3 attempts in 7 days.
TERMINAL_ERROR = re.compile(r"^HTTP error:? ?(400|404|413|422)\b")
COLUMNS = ["id", "status", "source_pdf_id", "url", "native_id", "native_id_namespace", "s3_key", "s3_path",
           "xml_content", "error_message", "created_date"]


def origin_headers(dbutils):
    """The secret header the GROBID load balancer asks for (#1782); none when the scope is missing."""
    try:
        return {"X-OpenAlex-Origin-Key": dbutils.secrets.get("openalex-harvest", "origin-key")}
    except Exception:
        return {}


def make_session(pool_size):
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util import Retry
    s = requests.Session()
    # 429/503/504 and read timeouts belong to one layer only, parse_pdf's own loop, which backs off and records an
    # outcome; a hung parse would otherwise hold a thread for several 270 s reads
    retry = Retry(total=3, read=0, backoff_factor=1, status_forcelist=[502], allowed_methods=["GET", "POST"])
    adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size * 2, max_retries=retry)
    s.mount("http://", adapter)
    s.mount("https://", adapter)
    return s


def _row(pdf, **fields):
    """A grobid_processing_results row for `pdf`: its link and ids, then `fields`."""
    return {**dict.fromkeys(COLUMNS), "source_pdf_id": pdf["source_pdf_id"], "url": pdf["url"],
            "native_id": pdf["native_id"], "native_id_namespace": pdf["native_id_namespace"],
            "created_date": datetime.now(), **fields}


def error_row(pdf, message):
    return _row(pdf, status="failed", error_message=message)


def parse_pdf(session, headers, pdf, max_retries=1, sleep=time.sleep):
    """POST one stored PDF to GROBID. `pdf`: source_pdf_id (the R2 file id), url, native_id, native_id_namespace.

    Returns a grobid_processing_results row as a dict, never raises. The GROBID wrapper makes up to 5 attempts of its
    own, so this layer adds only one more pass for a saturated pool."""
    body = {"pdf_uuid": pdf["source_pdf_id"], "url": pdf["url"], "native_id": pdf["native_id"],
            "native_id_namespace": pdf["native_id_namespace"]}
    last_error = None
    for attempt in range(max_retries + 1):
        if attempt:
            sleep(min(2 ** attempt + random.uniform(0, 1), 60))
        try:
            r = session.post(GROBID_URL, json=body, headers=headers, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT))
        except Exception as e:
            last_error = f"{'Connection error: ' if 'Connection' in type(e).__name__ else ''}{e}"
            continue
        if r.status_code in (429, 503, 504):
            last_error = f"HTTP error {r.status_code}: {r.text[:200]}"
            continue
        if r.status_code >= 400:
            try:
                err = r.json().get("error")
            except Exception:
                err = None
            return error_row(pdf, f"HTTP error {r.status_code}: {err if err is not None else r.text[:200]}")
        try:
            result = r.json()
        except Exception as e:
            last_error = f"unreadable GROBID response: {e}"
            continue
        # source_pdf_id as GROBID reports it, as Parse PDFs writes it
        return _row(pdf, id=result.get("id"), status=result.get("status") or "success",
                    source_pdf_id=result.get("source_pdf_id"), s3_key=result.get("s3_key"),
                    s3_path=result.get("s3_path"), xml_content=result.get("xml_content"))
    return error_row(pdf, f"Retries exhausted after {max_retries} attempts: {last_error}")


def is_terminal(row):
    """True for a row that ends the pdf's parsing (Parse PDFs' IS_TERMINAL): success, or a permanent HTTP failure."""
    return (row["status"] or "").startswith("success") or bool(TERMINAL_ERROR.match(row["error_message"] or ""))


def mark_invalid_xml(df):
    """Relabel structurally bad GROBID output (empty <body/>, error-wrapper markers, non-TEI) as success_invalid_xml
    with no XML, so it never reaches pdf_works but still counts as parsed. Same predicates as Parse PDFs'
    write_results_to_table, PDF.py's grobid_raw and d1_antijoin_grobid.py (#202)."""
    from pyspark.sql import functions as F
    x = F.col("xml_content")
    bad = F.col("status").startswith("success") & (
        x.isNull() | x.like("%[BAD_INPUT_DATA]%") | x.like("%[NO_BLOCKS]%") | x.like("%[TIMEOUT]%")
        | x.like("%[NO_GROBID_RESPONSES]%") | x.like("%<body/>%") | ~F.lower(F.substring(x, 1, 200)).like("%<tei%"))
    return (df.withColumn("_bad", bad)
            .withColumn("error_message", F.when(F.col("_bad"), F.lit("invalid_xml_content")).otherwise(F.col("error_message")))
            .withColumn("status", F.when(F.col("_bad"), F.lit("success_invalid_xml")).otherwise(F.col("status")))
            .withColumn("xml_content", F.when(F.col("_bad"), F.lit(None).cast("string")).otherwise(x))
            .drop("_bad"))


def results_schema():
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType
    return StructType([StructField(c, TimestampType() if c == "created_date" else StringType(), True) for c in COLUMNS])


def append_results(spark, rows):
    """Append grobid_processing_results rows (dicts from parse_pdf) through the invalid-XML rule. Returns {status: n}
    as GROBID answered (rows the rule relabels success_invalid_xml are counted as success)."""
    if rows:
        df = spark.createDataFrame([[r[c] for c in COLUMNS] for r in rows], results_schema())
        mark_invalid_xml(df).write.format("delta").mode("append").saveAsTable("openalex.pdf.grobid_processing_results")
    return Counter(r["status"] for r in rows)
