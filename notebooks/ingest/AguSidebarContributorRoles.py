# Databricks notebook source
# MAGIC %md
# MAGIC # CRediT roles from the first-page sidebar of AGU PDFs (oxjob #2075, ZD 28567)
# MAGIC
# MAGIC AGU journals (DOI 10.1029) print their "Author Contributions" list in CRediT terms in a narrow column on page 1,
# MAGIC running on into page 2. GROBID drops that column, so `FulltextContributorRoles` sees no statement, or a piece of one.
# MAGIC This notebook reads the column from the stored PDF (`utils/agu_sidebar.py`) and passes the statement to the same
# MAGIC parser (`utils/credit_statements.py`): only CRediT terms count, and every name must fit one author of the byline.
# MAGIC
# MAGIC Second task of the job "Fulltext Contributor Roles" (01:00 UTC), before the End 2 End reads the roles. Writes ONLY:
# MAGIC - `openalex.works.agu_sidebar_statements`: one row per PDF read (statement NULL = the PDF prints none, or it is cut
# MAGIC   short), so a PDF is read once. A PDF that can't be parsed is tried 3 times; one that can't be fetched, 14.
# MAGIC - `openalex.works.agu_sidebar_contributor_roles`: rebuilt each run (seconds) from the statements of the PDFs the works
# MAGIC   have today, against today's bylines; same columns as `fulltext_contributor_roles`. A statement counts only when the
# MAGIC   PDF prints the work's own DOI.
# MAGIC
# MAGIC FinishWorkAuthorships (work_contributor_roles; in CreateWorksEnriched until 16 Dec 2026, oxjob #2198) uses it after Crossref and PubMed Central and before
# MAGIC `fulltext_contributor_roles`: the sidebar is the whole list as printed, the GROBID text often holds part of it.
# MAGIC Revert: take the table out of FinishWorkAuthorships' `by_work` CTE, then drop the task from the job (the next night
# MAGIC rebuilds the served roles from the GROBID text reads, which this never touches).

# COMMAND ----------

# MAGIC %pip install pymupdf==1.28.2 boto3==1.40.0
# MAGIC %restart_python

# COMMAND ----------

import os
import sys
import time

REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
sys.path.insert(0, REPO_ROOT)
from utils import agu_sidebar, credit_statements  # noqa: E402
from utils.content_files import primary_pair_sql  # noqa: E402

import pandas as pd  # noqa: E402
import pymupdf  # noqa: E402,F401 - missing on the cluster: fail here, not in every row

dbutils.widgets.text("target", "openalex.works.agu_sidebar_contributor_roles", "roles table, replaced each run")
dbutils.widgets.text("statements", "openalex.works.agu_sidebar_statements", "statements table")
dbutils.widgets.text("max_pdfs", "60000", "stop before reading more PDFs than this")
TARGET = dbutils.widgets.get("target").strip()
STATEMENTS = dbutils.widgets.get("statements").strip()
MAX_PDFS = int(dbutils.widgets.get("max_pdfs"))
FIRST_YEAR = 2019
T0 = time.time()

# the modules' source goes to the executors with the task: the repo checkout is not on their path
SIDEBAR_CODE = open(agu_sidebar.__file__).read()
R2 = dict(endpoint_url="https://a452eddbbe06eb7d02f4879cee70d29c.r2.cloudflarestorage.com", region_name="auto",
          aws_access_key_id=dbutils.secrets.get(scope="cloudflare", key="r2-access-key-id"),
          aws_secret_access_key=dbutils.secrets.get(scope="cloudflare", key="r2-secret-access-key"))

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {STATEMENTS} (
  work_id BIGINT, pdf_uuid STRING COMMENT 'R2 openalex-pdfs/<pdf_uuid>.pdf',
  statement STRING COMMENT 'the Author Contributions list as printed; NULL = none, or cut short',
  pdf_doi STRING COMMENT 'the AGU DOI the PDF prints', error STRING,
  reader_version STRING, read_at TIMESTAMP)
COMMENT 'oxjob #2075: Author Contributions lists read from the first-page sidebar of AGU PDFs, one row per read'""")

# COMMAND ----------

# Each AGU work's stored PDF today (the one the content API serves), and those not read yet
agu = f"SELECT id FROM openalex.works.openalex_works WHERE lower(doi) LIKE 'https://doi.org/10.1029/%' AND publication_year >= {FIRST_YEAR}"
current = spark.sql(f"""SELECT work_id, pdf_uuid FROM ({primary_pair_sql(f"AND work_id IN ({agu})")})
                        WHERE pdf_uuid IS NOT NULL""").localCheckpoint()
current.createOrReplaceTempView("current_pdfs")
todo = spark.sql(f"""
SELECT work_id, pdf_uuid FROM current_pdfs LEFT ANTI JOIN (
  SELECT work_id, pdf_uuid FROM {STATEMENTS} WHERE reader_version = '{agu_sidebar.READER_VERSION}'
  GROUP BY ALL HAVING count_if(error IS NULL) > 0 OR count_if(error LIKE 'read %') >= 3 OR count(*) >= 14) USING (work_id, pdf_uuid)
LIMIT {MAX_PDFS}""").localCheckpoint()
n_current, n_todo = current.count(), todo.count()
print(f"{n_current:,} AGU works with a PDF, {n_todo:,} PDFs to read ({time.time() - T0:.0f} s)")


def read_pdfs(batches):
    import types
    from concurrent.futures import ThreadPoolExecutor
    import boto3
    from botocore.config import Config
    reader = types.ModuleType("agu_sidebar")
    exec(compile(SIDEBAR_CODE, "agu_sidebar.py", "exec"), reader.__dict__)
    s3 = boto3.client("s3", config=Config(retries={"max_attempts": 4, "mode": "standard"}, read_timeout=60), **R2)

    def fetch(uuid):
        try:
            body = s3.get_object(Bucket="openalex-pdfs", Key=f"{uuid}.pdf")["Body"].read()
            return (body, None) if body else (None, "fetch empty")
        except Exception as e:  # noqa: BLE001 - kept as a row, tried again next run
            return None, f"fetch {type(e).__name__}: {str(e)[:100]}"

    with ThreadPoolExecutor(4) as pool:
        for batch in batches:
            recs = batch.to_dict("records")
            for a in range(0, len(recs), 4):  # 4 PDFs in memory at a time; parsed one by one (PyMuPDF has no threads)
                part, rows = recs[a:a + 4], []
                for rec, (body, err) in zip(part, pool.map(fetch, [r["pdf_uuid"] for r in part])):
                    text = doi = None
                    if body:
                        try:
                            text, doi = reader.read(body)
                        except Exception as e:  # noqa: BLE001
                            err = f"read {type(e).__name__}: {str(e)[:100]}"
                    rows.append({"work_id": rec["work_id"], "pdf_uuid": rec["pdf_uuid"], "statement": text,
                                 "pdf_doi": doi, "error": err})
                yield pd.DataFrame(rows, columns=["work_id", "pdf_uuid", "statement", "pdf_doi", "error"])


if n_todo:
    reads = (todo.repartition(min(256, n_todo // 100 + 1))
             .mapInPandas(read_pdfs, "work_id bigint, pdf_uuid string, statement string, pdf_doi string, error string"))
    reads.createOrReplaceTempView("sidebar_reads")
    spark.sql(f"""INSERT INTO {STATEMENTS}
      SELECT work_id, pdf_uuid, statement, pdf_doi, error, '{agu_sidebar.READER_VERSION}', current_timestamp() FROM sidebar_reads""")
    s = spark.sql(f"""SELECT count(*) AS n, count(error) AS bad, count(statement) AS found FROM {STATEMENTS}
      WHERE read_at >= timestamp_seconds({int(T0)})""").first()
    print(f"{s.n:,} PDFs read, {s.found:,} with a whole statement, {s.bad:,} failed ({(time.time() - T0) / 60:.1f} min)")
    if s.n >= 20 and s.bad > 0.2 * s.n:
        raise RuntimeError(f"{s.bad:,} of {s.n:,} PDFs could not be read: the roles table is unchanged")

# COMMAND ----------

# The statements of today's PDFs against today's bylines: ~20K short texts, so on the driver
rows = spark.sql(f"""
WITH st AS (
  SELECT work_id, pdf_uuid, max_by(struct(statement, pdf_doi), read_at) AS r, max(read_at) AS read_at
  FROM {STATEMENTS} JOIN current_pdfs USING (work_id, pdf_uuid)
  WHERE error IS NULL AND reader_version = '{agu_sidebar.READER_VERSION}' GROUP BY ALL)
SELECT st.work_id, st.pdf_uuid, st.r.statement, st.read_at, transform(w.authorships, a -> a.raw_author_name) AS byline,
       coalesce(st.r.pdf_doi = substring(lower(w.doi), 17), false) AS own_doi
FROM st JOIN openalex.works.openalex_works w ON w.id = st.work_id WHERE st.r.statement IS NOT NULL""").collect()
out, statuses = [], {}
for r in rows:
    byline = [b or "" for b in (r.byline or [])]
    res = credit_statements.parse(r.statement, byline) if r.own_doi else None
    status = res.status if res else "another DOI on the PDF"
    statuses[status] = statuses.get(status, 0) + 1
    if status == "ok" and res.roles:
        authors = [(int(i), None, None, byline[i], None, None, list(v)) for i, v in sorted(res.roles.items())]
        out.append((r.work_id, authors, len(authors), res.layout,
                    f"{credit_statements.PARSER_VERSION} on {agu_sidebar.READER_VERSION}", f"agu-sidebar:{r.pdf_uuid}", r.read_at))
print(f"{len(rows):,} statements: {statuses}")
assert len({o[0] for o in out}) == len(out), "a work twice"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET} (
  work_id BIGINT NOT NULL,
  authors ARRAY<STRUCT<position: INT, given: STRING, family: STRING, name: STRING, orcid: STRING, sequence: STRING,
                       roles: ARRAY<STRING>>> COMMENT 'byline seats with roles; name = the raw_author_name read',
  n_authors_with_roles INT, layout STRING, parser_version STRING,
  fulltext_key STRING COMMENT 'agu-sidebar:<pdf uuid>', fulltext_updated_at TIMESTAMP COMMENT 'when the PDF was read',
  updated_at TIMESTAMP)
COMMENT 'oxjob #2075: per-author CRediT roles read from the first-page sidebar of AGU PDFs; replaced each run'""")
n_old = spark.table(TARGET).count()
if len(out) < 0.95 * n_old:
    raise RuntimeError(f"{len(out):,} works with roles, {n_old:,} before: a source is broken; {TARGET} is unchanged")
(spark.createDataFrame(out, """work_id bigint, authors array<struct<position:int, given:string, family:string, name:string,
    orcid:string, sequence:string, roles:array<string>>>, n_authors_with_roles int, layout string, parser_version string,
    fulltext_key string, fulltext_updated_at timestamp""").createOrReplaceTempView("sidebar_roles"))
spark.sql(f"INSERT OVERWRITE {TARGET} SELECT *, current_timestamp() FROM sidebar_roles")
print(f"{TARGET}: {n_old:,} -> {len(out):,} works in {(time.time() - T0) / 60:.1f} min")
