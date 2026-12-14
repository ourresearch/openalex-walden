# Databricks notebook source
# MAGIC %md
# MAGIC # CRediT roles from the first-page sidebar of AGU PDFs (oxjob #2075, ZD 28567)
# MAGIC
# MAGIC AGU journals (DOI 10.1029) print their "Author Contributions" list in CRediT terms in a narrow column on page 1,
# MAGIC running on into page 2. GROBID drops that column, so `FulltextContributorRoles` sees no statement, or a piece of one.
# MAGIC This notebook reads the column from the stored PDF (`utils/agu_sidebar.py`) and passes the statement to the same
# MAGIC parser (`utils/credit_statements.py`): only CRediT terms count, and every name must fit one author of the byline.
# MAGIC
# MAGIC Runs after `FulltextContributorRoles` in the job "Fulltext Contributor Roles". Writes ONLY:
# MAGIC - `openalex.works.agu_sidebar_statements`: one row per PDF read (statement NULL = the PDF prints none, or it is cut
# MAGIC   short), so a PDF is read once; one that failed is tried again, up to 3 times.
# MAGIC - `openalex.works.fulltext_contributor_roles`: the roles of every statement on hand, parsed again each run (seconds)
# MAGIC   against today's byline. They replace a read of the GROBID text: the sidebar is the whole list as printed. Rows have
# MAGIC   `fulltext_key` = 'agu-sidebar:<pdf uuid>'. CreateWorksEnriched still puts Crossref and PubMed Central first.
# MAGIC
# MAGIC Revert: drop the task, `DELETE FROM openalex.works.fulltext_contributor_roles WHERE fulltext_key LIKE
# MAGIC 'agu-sidebar:%'`, then run FulltextContributorRoles with mode = all.

# COMMAND ----------

# MAGIC %pip install pymupdf==1.28.2 boto3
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

dbutils.widgets.text("target", "openalex.works.fulltext_contributor_roles", "roles table to merge into")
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
  statement STRING COMMENT 'the Author Contributions list as printed; NULL = none, or cut short', error STRING,
  reader_version STRING, read_at TIMESTAMP)
COMMENT 'oxjob #2075: Author Contributions lists read from the first-page sidebar of AGU PDFs, one row per read'""")

# COMMAND ----------

# AGU works whose stored PDF (the one the content API serves) has not been read
agu = f"SELECT id FROM openalex.works.openalex_works WHERE lower(doi) LIKE 'https://doi.org/10.1029/%' AND publication_year >= {FIRST_YEAR}"
todo = spark.sql(f"""
WITH pdfs AS ({primary_pair_sql(f"AND work_id IN ({agu})")}),
done AS (
  SELECT work_id, pdf_uuid FROM {STATEMENTS} WHERE reader_version = '{agu_sidebar.READER_VERSION}'
  GROUP BY ALL HAVING count_if(error IS NULL) > 0 OR count(*) >= 3)
SELECT work_id, pdf_uuid FROM pdfs LEFT ANTI JOIN done USING (work_id, pdf_uuid) WHERE pdf_uuid IS NOT NULL
LIMIT {MAX_PDFS}""").localCheckpoint()
n_todo = todo.count()
print(f"{n_todo:,} PDFs to read ({time.time() - T0:.0f} s)")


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
            return s3.get_object(Bucket="openalex-pdfs", Key=f"{uuid}.pdf")["Body"].read(), None
        except Exception as e:  # noqa: BLE001 - kept as a row, tried again next run
            return None, f"fetch {type(e).__name__}: {str(e)[:100]}"

    with ThreadPoolExecutor(4) as pool:
        for batch in batches:
            recs = batch.to_dict("records")
            for a in range(0, len(recs), 8):  # 8 PDFs in memory at a time; parsed one by one (PyMuPDF has no threads)
                part, rows = recs[a:a + 8], []
                for rec, (body, err) in zip(part, pool.map(fetch, [r["pdf_uuid"] for r in part])):
                    text = None
                    if body:
                        try:
                            text = reader.statement(body)
                        except Exception as e:  # noqa: BLE001
                            err = f"read {type(e).__name__}: {str(e)[:100]}"
                    rows.append({"work_id": rec["work_id"], "pdf_uuid": rec["pdf_uuid"], "statement": text, "error": err})
                yield pd.DataFrame(rows, columns=["work_id", "pdf_uuid", "statement", "error"])


if n_todo:
    reads = (todo.repartition(min(256, n_todo // 100 + 1))
             .mapInPandas(read_pdfs, "work_id bigint, pdf_uuid string, statement string, error string"))
    reads.createOrReplaceTempView("sidebar_reads")
    spark.sql(f"""INSERT INTO {STATEMENTS}
      SELECT work_id, pdf_uuid, statement, error, '{agu_sidebar.READER_VERSION}', current_timestamp() FROM sidebar_reads""")
    s = spark.sql(f"""SELECT count(*) AS n, count(error) AS bad, count(statement) AS found FROM {STATEMENTS}
      WHERE read_at >= timestamp_seconds({int(T0)})""").first()
    print(f"{s.n:,} PDFs read, {s.found:,} with a whole statement, {s.bad:,} failed ({(time.time() - T0) / 60:.1f} min)")
    if s.n >= 100 and s.bad > 0.2 * s.n:
        raise RuntimeError(f"{s.bad:,} of {s.n:,} PDFs could not be read: nothing merged")

# COMMAND ----------

# Every statement on hand against today's byline: ~10K short texts, so on the driver
rows = spark.sql(f"""
WITH latest AS (
  SELECT work_id, max_by(struct(statement, pdf_uuid), read_at) AS r, max(read_at) AS read_at
  FROM {STATEMENTS} WHERE error IS NULL GROUP BY work_id)
SELECT l.work_id, l.r.statement, l.r.pdf_uuid, l.read_at, transform(w.authorships, a -> a.raw_author_name) AS byline
FROM latest l JOIN openalex.works.openalex_works w ON w.id = l.work_id WHERE l.r.statement IS NOT NULL""").collect()
out, statuses = [], {}
for r in rows:
    byline = [b or "" for b in (r.byline or [])]
    res = credit_statements.parse(r.statement, byline)
    statuses[res.status] = statuses.get(res.status, 0) + 1
    if res.status == "ok" and res.roles:
        authors = [(int(i), None, None, byline[i], None, None, list(v)) for i, v in sorted(res.roles.items())]
        out.append((r.work_id, authors, len(authors), res.layout, agu_sidebar.READER_VERSION, f"agu-sidebar:{r.pdf_uuid}", r.read_at))
print(f"{len(rows):,} statements: {statuses}")

if out:
    (spark.createDataFrame(out, """work_id bigint, authors array<struct<position:int, given:string, family:string, name:string,
        orcid:string, sequence:string, roles:array<string>>>, n_authors_with_roles int, layout string, parser_version string,
        fulltext_key string, fulltext_updated_at timestamp""").createOrReplaceTempView("sidebar_roles"))
    m = spark.sql(f"""
MERGE INTO {TARGET} AS t USING sidebar_roles AS s ON t.work_id = s.work_id
WHEN MATCHED AND (t.fulltext_key IS DISTINCT FROM s.fulltext_key OR to_json(t.authors) IS DISTINCT FROM to_json(s.authors)) THEN UPDATE SET
  t.authors = s.authors, t.n_authors_with_roles = s.n_authors_with_roles, t.layout = s.layout, t.parser_version = s.parser_version,
  t.fulltext_key = s.fulltext_key, t.fulltext_updated_at = s.fulltext_updated_at, t.updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT
  (work_id, authors, n_authors_with_roles, layout, parser_version, fulltext_key, fulltext_updated_at, updated_at)
  VALUES (s.work_id, s.authors, s.n_authors_with_roles, s.layout, s.parser_version, s.fulltext_key, s.fulltext_updated_at,
          current_timestamp())""").first()
    print(f"merged into {TARGET}: {m.asDict()}")
print(f"done in {(time.time() - T0) / 60:.1f} min")
