# Databricks notebook source
# MAGIC %md
# MAGIC ### Link the scanned PDFs we store: a scan with no text layer still is the work's file (oxjob #3867)
# MAGIC
# MAGIC GROBID answers "422 [NO_BLOCKS]" for a scan without a text layer. That parse counts as failed, and only a
# MAGIC `success*` row of `openalex.pdf.grobid_processing_results` reaches `pdf_works`, so the work showed no PDF although we
# MAGIC hold it (972,739 open works on 23 Dec 2026, linked then in one go; about 1,500 new files a day since). A real PDF that
# MAGIC can't be parsed still counts as the copy's file (#789). Once a day this:
# MAGIC
# MAGIC 1. lists the image-only files whose own copy is live and shows no PDF, on a work that shows none;
# MAGIC 2. reads each new one from R2: whole, and something on its first or last page (`utils/scanned_pdf.py`), one row per
# MAGIC    file in `openalex.pdf.scanned_pdf_checks`;
# MAGIC 3. appends one `success_invalid_xml` row per copy; the next PDFWork run makes it a row with link and file, no text.
# MAGIC
# MAGIC By default only open copies, so no copy or work changes its open status. `closed_copies=true` also takes repository
# MAGIC copies that read closed, and opens them, as every other repository PDF we can read opens its copy (PDF.py). Their
# MAGIC books and theses of 30 pages or fewer are held: most are a cover, one chapter or a form (without the hold 92% of
# MAGIC files were the right item, with it 156 of 160 on a fresh draw). Closed DOI copies stay out: a publisher's scanned
# MAGIC first-page preview looks like the article.
# MAGIC
# MAGIC Every row written is listed first in `openalex.works.oxjob3867_manifest` (`run_tag` = `daily-<date>`, or
# MAGIC `closed-<date>` for a copy that read closed), and a file, link or copy listed there is never written again.
# MAGIC **Revert** a tag: oxjobs `working/scanned-pdfs-we-hold-never-shown/work/4_revert.sql` with its `run_tag`.
# MAGIC
# MAGIC `dry_run=true` does 1 and 2 and prints what 3 would write; `max_files` is how many files one run may read.

# COMMAND ----------

# MAGIC %pip install --quiet pypdfium2==4.30.0 pillow==11.0.0

# COMMAND ----------

import io
import json
import os
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import boto3
from botocore.config import Config
from PIL import Image

sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "..")))
from utils.scanned_pdf import check  # noqa: E402

dbutils.widgets.text("dry_run", "false")
dbutils.widgets.text("closed_copies", "false")
dbutils.widgets.text("max_files", "50000")
DRY_RUN = dbutils.widgets.get("dry_run").strip().lower() != "false"
CLOSED_COPIES = dbutils.widgets.get("closed_copies").strip().lower() == "true"
MAX_FILES = int(dbutils.widgets.get("max_files"))  # read per run; the rest waits for the next day
MAX_BYTES = 150_000_000   # a larger file is not read, and not linked
THREADS = 16
NOTE = "image_only_scan (oxjob #3867)"  # marks our rows in grobid_processing_results; the revert and metric.sql read it
TODAY = f"{datetime.now(timezone.utc):%Y-%m-%d}"
CHECKS = "openalex.pdf.scanned_pdf_checks"
MANIFEST = "openalex.works.oxjob3867_manifest"

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {CHECKS} (source_pdf_id STRING, verdict STRING, size BIGINT, pages INT,
  text_chars INT, ink_first DOUBLE, ink_last DOUBLE, checked_at TIMESTAMP)
  COMMENT 'oxjob #3867: stored PDFs GROBID calls image-only, read from R2. verdict scan = whole and readable. Written by notebooks/parsing/link_scanned_pdfs'""")

# A run that stopped between listing and writing leaves rows listed that never reached grobid_processing_results: unlist
# them, so they are taken again. A reverted row did reach pdf_works, so it stays listed; the 3 days keep it so if a full
# refresh of PDFWork later drops it there.
if not DRY_RUN:
    spark.sql(f"""DELETE FROM {MANIFEST} m WHERE run_tag RLIKE '^(daily|closed)-' AND listed_at > current_timestamp() - INTERVAL 3 DAYS
      AND NOT EXISTS (SELECT 1 FROM openalex.pdf.grobid_processing_results g WHERE g.error_message = '{NOTE}' AND g.id = m.id)
      AND NOT EXISTS (SELECT 1 FROM openalex.pdf.pdf_works p WHERE p.native_id = m.url)""")

# COMMAND ----------

def step(view, sql):
    """Run once and keep: a CTE read several times would repeat its joins over the big tables."""
    spark.sql(sql.replace("__MANIFEST__", MANIFEST).replace("__CLOSED__", str(CLOSED_COPIES))).localCheckpoint().createOrReplaceTempView(view)


# Image-only files (never parsed, and the latest parse says so) on a copy that is live and shows no PDF. Raw
# strings: the SQL reads as it would in a query editor.
step("copies", r"""
WITH scan AS (
  SELECT source_pdf_id, max_by(url, created_date) url, max_by(native_id, created_date) native_id,
    max_by(native_id_namespace, created_date) ns, max(created_date) parsed_at
  FROM openalex.pdf.grobid_processing_results GROUP BY 1
  HAVING NOT bool_or(status LIKE 'success%') AND max_by(error_message, created_date) LIKE '%NO_BLOCKS%'),
s AS (
  SELECT source_pdf_id, trim(url) url, ns, parsed_at, regexp_extract(url, '^https?://([^/:]+)', 1) host,
    CASE WHEN ns = 'doi' THEN lower(regexp_replace(native_id, '^https?://(dx\\.)?doi\\.org/', '')) ELSE native_id END nid
  FROM scan WHERE ns IN ('doi', 'pmh') AND url IS NOT NULL),
fresh AS (  -- one anti-join each: an OR over the three would compare every pair
  SELECT s.* FROM s
  LEFT ANTI JOIN __MANIFEST__ a ON a.source_pdf_id = s.source_pdf_id
  LEFT ANTI JOIN __MANIFEST__ b ON b.url = s.url
  LEFT ANTI JOIN __MANIFEST__ c ON c.native_id = s.nid AND c.native_id_namespace = s.ns
  WHERE host <> 'etd.adm.unipi.it'               -- Pisa's theses: one PDF per part, we hold a part
    AND url NOT LIKE '%/jpegs/00000001.tif.pdf'  -- SLUB Dresden: the first image of a book
),
copy AS (  -- exactly one live copy, without a PDF
  SELECT k.ns, k.nid, bool_and(coalesce(m.is_oa, false)) copy_open, max(m.work_id) work_id, max(m.provenance) provenance, max(m.version) version
  FROM (SELECT DISTINCT ns, nid FROM fresh) k JOIN openalex.works.locations_mapped m
    ON m.native_id = k.nid AND ((k.ns = 'pmh' AND m.provenance LIKE 'repo%') OR (k.ns = 'doi' AND m.provenance IN ('crossref', 'datacite')))
  GROUP BY 1, 2 HAVING count(*) = 1 AND bool_and(m.pdf_url IS NULL))
SELECT f.*, copy.copy_open, copy.work_id, copy.provenance, copy.version, o.is_xpac, o.type
FROM fresh f JOIN copy USING (ns, nid) JOIN openalex.works.openalex_works o ON o.id = copy.work_id
WHERE ((copy.copy_open AND o.open_access.is_oa) OR (__CLOSED__ AND NOT copy.copy_open AND ns = 'pmh'))
  AND NOT exists(o.locations, x -> x.pdf_url IS NOT NULL)
  -- Japanese repositories: 94 of 101 'theses' were the exam summary, 15 pages or less
  AND NOT (coalesce(o.type, '') = 'dissertation' AND f.host RLIKE '\\.jp$')
""")

# The link and the file are free to use: not in pdf_works, not removed, not junk, not moved out, and the link is on this
# record only (one link on several records says nothing about which of them it belongs to).
step("free", r"""
SELECT c.* FROM copies c
LEFT ANTI JOIN (SELECT p.native_id FROM openalex.pdf.pdf_works p LEFT SEMI JOIN copies ON copies.url = p.native_id) taken ON taken.native_id = c.url
LEFT ANTI JOIN openalex.pdf.pdf_removed removed ON removed.pdf_url = c.url
LEFT ANTI JOIN openalex.pdf.invalid_pdfs junk ON junk.source_pdf_id = c.source_pdf_id
LEFT ANTI JOIN (SELECT regexp_replace(key, '\\.pdf$', '') id FROM openalex.pdf.archived_files
                WHERE source_bucket = 'openalex-pdfs' AND restored_at IS NULL) moved ON moved.id = c.source_pdf_id
LEFT ANTI JOIN (SELECT regexp_replace(key, '\\.pdf$', '') id FROM openalex.pdf.closed_pdfs
                WHERE kind = 'pdf' AND moved_back_at IS NULL) private ON private.id = c.source_pdf_id
LEFT ANTI JOIN (SELECT g.url FROM openalex.pdf.grobid_processing_results g LEFT SEMI JOIN copies ON copies.url = g.url
                GROUP BY 1 HAVING count(DISTINCT lower(regexp_replace(g.native_id, '^https?://(dx\\.)?doi\\.org/', ''))) > 1) shared ON shared.url = c.url
""")

# A repository's file-only row says submittedVersion and outranks a version that was only inferred, so a copy that reads
# accepted or published now would fall back: it is held, unless its record declares a version or a feed that wins anyway
# gives it. Same predicates as repo_declared_version and version_priority in CreateSuperLocations.
step("today", r"""
WITH unsure AS (SELECT DISTINCT nid FROM free WHERE ns = 'pmh' AND version IN ('acceptedVersion', 'publishedVersion')
  AND NOT nid RLIKE '^oai:(pubmedcentral\\.nih\\.gov|europepmc\\.org|irdb\\.nii\\.ac\\.jp|doaj\\.org/article|cairn\\.info|revues\\.org|books\\.openedition\\.org):'),
types AS (SELECT native_id, raw_native_types t FROM openalex.repo.repo_parsed
  UNION ALL SELECT `ns0:header`.`ns0:identifier`, `ns0:metadata`.`ns1:dc`.`dc:type` FROM openalex.repo.repo_reparse_items
  UNION ALL SELECT native_id, raw_native_types FROM openalex.repo.repo_backfill_declared_types),
declared AS (SELECT /*+ BROADCAST(u) */ DISTINCT u.nid FROM types JOIN unsure u ON u.nid = types.native_id WHERE exists(t, x -> lower(trim(x)) RLIKE
  '^(info:eu-repo/semantics/)?(submittedversion|draft|acceptedversion|publishedversion|updatedversion)$|^submitted[ _]version$|^(smur|ao|am|aam|vor|cvor|evor)$|purl\\.org/coar/version/c_|^(author )?accepted (manuscript|version)$|^am - accepted manuscript$|^(published|publisher(&apos;|\')?s?) ?version$|^published_version$|^vor - version of record$|^(info:eu-repo/semantics/)?peer[ -]?reviewed$')),
hold AS (SELECT nid FROM unsure LEFT ANTI JOIN declared USING (nid))
SELECT free.source_pdf_id, free.url, free.nid native_id, free.ns native_id_namespace, free.work_id, free.is_xpac, free.type, free.copy_open, free.provenance, free.parsed_at
FROM free LEFT ANTI JOIN hold ON free.ns = 'pmh' AND hold.nid = free.nid
""")

# A file is read once; one that wasn't in the bucket, or that the renderer couldn't open, is tried again after 30 days.
to_read = [r[0] for r in spark.sql(f"""
  SELECT source_pdf_id FROM today LEFT ANTI JOIN (SELECT source_pdf_id FROM {CHECKS}
    WHERE verdict <> 'error' AND NOT (verdict IN ('missing', 'unreadable') AND checked_at < current_timestamp() - INTERVAL 30 DAYS)) k USING (source_pdf_id)
  GROUP BY 1 ORDER BY max(parsed_at) DESC""").collect()]
counts = {v: spark.table(v).count() for v in ("copies", "free", "today")}
print(f"image-only files on copies without a PDF (closed copies too: {CLOSED_COPIES}): {counts}; {len(to_read):,} not read yet")

# COMMAND ----------

r2 = boto3.client("s3", region_name="auto", endpoint_url=dbutils.secrets.get("cloudflare", "r2-endpoint"),
                  aws_access_key_id=dbutils.secrets.get("cloudflare", "r2-access-key-id"),
                  aws_secret_access_key=dbutils.secrets.get("cloudflare", "r2-secret-access-key"),
                  config=Config(max_pool_connections=THREADS, connect_timeout=10, read_timeout=60,
                                retries={"max_attempts": 8, "mode": "standard"}))


def read(pdf_id):
    row = dict.fromkeys(("size", "pages", "text_chars", "ink_first", "ink_last"))
    try:
        found = r2.get_object(Bucket="openalex-pdfs", Key=f"{pdf_id}.pdf")
        row["size"] = found["ContentLength"]
        if row["size"] > MAX_BYTES:
            found["Body"].close()
            verdict = "too big"
        else:
            verdict, facts = check(found["Body"].read())
            row.update(facts)
    except r2.exceptions.NoSuchKey:
        verdict = "missing"
    except Exception as e:  # noqa: BLE001  one file never stops the run; too many do, below
        print(pdf_id, type(e).__name__, str(e)[:200])
        verdict = "error"
    return {"source_pdf_id": pdf_id, "verdict": verdict, **row}


# A renderer that can't start would call every file unreadable
probe = io.BytesIO()
Image.new("L", (600, 800), 0).save(probe, "PDF")
assert check(probe.getvalue())[0] == "scan", "the renderer fails on a plain page"

verdicts = Counter()
to_read = to_read[:MAX_FILES]
with ThreadPoolExecutor(THREADS) as pool:
    for i in range(0, len(to_read), 2000):
        rows = list(pool.map(read, to_read[i:i + 2000]))
        verdicts.update(r["verdict"] for r in rows)
        (spark.createDataFrame(rows, "source_pdf_id string, verdict string, size long, pages int, text_chars int, ink_first double, ink_last double")
            .selectExpr("*", "current_timestamp() AS checked_at").write.mode("append").saveAsTable(CHECKS))
        print(f"{min(i + 2000, len(to_read)):,} of {len(to_read):,} read: {dict(verdicts)}")
errors = verdicts["error"] + verdicts["unreadable"]
if errors > 20 and errors > len(to_read) // 10:
    raise Exception(f"{errors:,} of {len(to_read):,} files could not be read: nothing is linked today")

# COMMAND ----------

# One file per copy (the newest), and a link two copies would share is dropped for both. The latest look at a file counts.
shells = spark.sql(f"""
  WITH good AS (SELECT source_pdf_id, max_by(pages, checked_at) pages FROM {CHECKS} GROUP BY 1 HAVING max_by(verdict, checked_at) = 'scan'),
  one AS (SELECT t.* FROM today t JOIN good ON good.source_pdf_id = t.source_pdf_id
    WHERE t.copy_open OR NOT coalesce(t.type IN ('book', 'dissertation') AND good.pages <= 30, false)
    QUALIFY row_number() OVER (PARTITION BY native_id_namespace, native_id ORDER BY parsed_at DESC, startswith(url, 'https://') DESC, url, source_pdf_id) = 1)
  SELECT uuid() id, * FROM one QUALIFY count(*) OVER (PARTITION BY url) = 1""").localCheckpoint()
n, urls, files, works, closed = shells.selectExpr("count(*)", "count(DISTINCT url)", "count(DISTINCT source_pdf_id)",
    "count(DISTINCT work_id)", "count_if(NOT copy_open)").first()
assert n == urls == files, f"{n} rows, {urls} links, {files} files: a link or a file twice"
if n and not DRY_RUN:
    shells.createOrReplaceTempView("shells")
    # listed first, then written: the revert finds every row
    spark.sql(f"""INSERT INTO {MANIFEST} (id, source_pdf_id, url, native_id, native_id_namespace, work_id, is_xpac, provenance, created_date, run_tag, listed_at)
      SELECT id, source_pdf_id, url, native_id, native_id_namespace, work_id, is_xpac, provenance, parsed_at,
        concat(if(copy_open, 'daily-', 'closed-'), '{TODAY}'), current_timestamp() FROM shells""")
    spark.sql(f"""INSERT INTO openalex.pdf.grobid_processing_results (id, status, source_pdf_id, url, native_id, native_id_namespace, error_message, created_date)
      SELECT id, 'success_invalid_xml', source_pdf_id, url, native_id, native_id_namespace, '{NOTE}', parsed_at FROM shells""")

# COMMAND ----------

# Silence would look like success: GROBID or Parse PDFs rewording the answer ends the inflow without an error.
week = spark.sql("""SELECT count(DISTINCT source_pdf_id) FROM openalex.pdf.grobid_processing_results
  WHERE created_date >= current_timestamp() - INTERVAL 7 DAYS AND error_message LIKE '%NO_BLOCKS%'""").first()[0]
assert week, "no image-only parse in 7 days: did GROBID's answer (422 [NO_BLOCKS]) change?"
dbutils.notebook.exit(json.dumps({"dry_run": DRY_RUN, "date": TODAY, "files": counts, "read": dict(verdicts), "linked_files": n, "on_closed_copies": closed, "works": works, "image_only_7d": week}))
