# Databricks notebook source
# MAGIC %md
# MAGIC ### arXiv LaTeX source, as reported (oxjob #3581)
# MAGIC
# MAGIC Reads arXiv's bulk source tars (`s3://arxiv/src/arXiv_src_YYMM_NNN.tar`, requester pays, ~500 MB each, listed in
# MAGIC `src/arXiv_src_manifest.xml`; key in secret scope `oxjob3581`) one tar per Spark task, streamed. For each paper
# MAGIC (`utils/arxiv_latex.py`): every .tex/.ltx file's text, the author-block commands of its front matter in document
# MAGIC order (`\author`, `\email`, `\affiliation`, `\thanks`, `\orcid`, ...), and the emails and ORCID iDs found there.
# MAGIC Nothing is tied to OpenAlex authors here.
# MAGIC
# MAGIC - `openalex_restricted.author_emails.oxjob3581_arxiv_latex`: one row per paper per read, plus a `__done__` row per
# MAGIC   tar read to the end (a `__failed__` row when it broke). **Internal only** (it holds addresses): never add it, or
# MAGIC   any email field, to anything End 2 End syncs (ES, PostgreSQL, S3, snapshot). Addresses on #3157's delete list
# MAGIC   (`seat_emails_suppress`) are dropped and replaced by [removed] in every text kept.
# MAGIC - `openalex.authors.oxjob3581_arxiv_latex_front`: the newest read of each paper without addresses (commands with
# MAGIC   every address masked, number of addresses, ORCID iDs).
# MAGIC - `openalex.authors.oxjob3581_arxiv_latex_tars`: per tar, what was read.
# MAGIC
# MAGIC A run reads only tars not yet read to the end by this reader version with the manifest's md5 (arXiv adds tars about
# MAGIC monthly and seldom rebuilds old ones). Terms: arXiv cannot grant rights to redistribute articles; we keep the
# MAGIC LaTeX internal. Revert: `DROP TABLE` the three tables; delete `jobs/arxiv_latex.yaml` and its include line.

# COMMAND ----------

import json
import os
import sys
import time
import xml.etree.ElementTree as ET

T0 = time.time()
REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if not os.path.exists(os.path.join(REPO_ROOT, "utils", "arxiv_latex.py")):
    for cand in ("/Workspace/Repos", "/Workspace/Shared"):
        for dirpath, dirnames, filenames in os.walk(cand):
            if "arxiv_latex.py" in filenames and dirpath.endswith("utils"):
                REPO_ROOT = os.path.dirname(dirpath)
                break
sys.path.insert(0, REPO_ROOT)
from utils import arxiv_latex  # noqa: E402,F401  (fails fast on the driver if the module is missing)

import boto3  # noqa: E402

dbutils.widgets.text("only_tars", "", "comma-separated tar keys to read (a pilot); empty: every tar not yet read")
dbutils.widgets.text("tar_limit", "0", "> 0: read at most this many tars, newest months first")
dbutils.widgets.text("max_minutes", "240", "stop starting new chunks after this long")
dbutils.widgets.text("chunk_tars", "640", "tars per chunk (one append each)")
G = dbutils.widgets.get
ONLY = {t.strip() for t in G("only_tars").split(",") if t.strip()}
LIMIT, MAX_MINUTES, CHUNK = int(G("tar_limit")), float(G("max_minutes")), int(G("chunk_tars"))

RAW = "openalex_restricted.author_emails.oxjob3581_arxiv_latex"
FRONT = "openalex.authors.oxjob3581_arxiv_latex_front"
TARS = "openalex.authors.oxjob3581_arxiv_latex_tars"
SUPPRESS = "openalex_restricted.author_emails.seat_emails_suppress"
VERSION = "latex-v1"
CMD_T = "array<struct<file:string, pos:int, cmd:string, opt:string, arg:string>>"
SCHEMA = (f"arxiv_id string, item_name string, item_bytes bigint, tar string, tar_md5 string, yymm string, kind string, "
          f"files array<struct<name:string, bytes:bigint, text:string>>, commands {CMD_T}, commands_public {CMD_T}, "
          f"emails array<string>, orcids array<string>, error string, reader_version string, read_at timestamp")
COLS = ["arxiv_id", "item_name", "item_bytes", "tar", "tar_md5", "yymm", "kind", "files", "commands", "commands_public",
        "emails", "orcids", "error", "reader_version", "read_at"]
KEY = (dbutils.secrets.get("oxjob3581", "aws_access_key_id"), dbutils.secrets.get("oxjob3581", "aws_secret_access_key"))

spark.sql(f"""CREATE TABLE IF NOT EXISTS {RAW} ({SCHEMA})
COMMENT 'oxjob #3581: arXiv LaTeX source as reported (s3://arxiv/src): .tex text, front-matter author commands, emails, ORCID iDs; internal only, never served'""")

# COMMAND ----------

s3 = boto3.client("s3", region_name="us-east-1", aws_access_key_id=KEY[0], aws_secret_access_key=KEY[1])
manifest = s3.get_object(Bucket="arxiv", Key="src/arXiv_src_manifest.xml", RequestPayer="requester")["Body"].read()
tars = [{c.tag: c.text for c in f} for f in ET.fromstring(manifest).findall("file")]
done = {(r.tar, r.tar_md5) for r in spark.sql(f"""SELECT DISTINCT tar, tar_md5 FROM {RAW}
  WHERE item_name = '__done__' AND reader_version = '{VERSION}'""").collect()}
month = lambda t: ("19" if t["yymm"] >= "90" else "20") + t["yymm"]
todo = sorted((t for t in tars if (t["filename"], t["md5sum"]) not in done and (not ONLY or t["filename"] in ONLY)),
              key=lambda t: (month(t), int(t["seq_num"])), reverse=True)
if LIMIT:
    todo = todo[:LIMIT]
print(f"manifest: {len(tars):,} tars; read already: {len(done):,}; to read now: {len(todo):,} "
      f"({sum(int(t['size']) for t in todo) / 1e12:.2f} TB)")
if not todo:
    dbutils.notebook.exit(json.dumps({"tars_read": 0}))

# COMMAND ----------

def read_tars(it):
    """Runs on executors: streams each tar and yields one row per paper, then a __done__ (or __failed__) row."""
    import datetime as _dt
    import hashlib as _hl
    import re as _re
    import sys as _sys
    import boto3 as _b3
    from botocore.config import Config as _Cfg
    if REPO_ROOT not in _sys.path:
        _sys.path.insert(0, REPO_ROOT)
    from utils import arxiv_latex as _al

    client = _b3.client("s3", region_name="us-east-1", aws_access_key_id=KEY[0], aws_secret_access_key=KEY[1],
                        config=_Cfg(retries={"max_attempts": 10, "mode": "adaptive"}, read_timeout=300))
    frag_re = _re.compile(r"(?=[._%+-]([a-z0-9][^@]*@.+))")
    now = lambda: _dt.datetime.now(_dt.timezone.utc).replace(tzinfo=None)

    def listed(x):  # as #3157's matcher: the address, and the address without a fragment glued before it
        return any(_hl.sha256(c.rstrip("._-").encode()).hexdigest() in ZS for c in [x] + frag_re.findall(x))

    def row(base, **kw):
        r = dict(base, arxiv_id=None, item_name=None, item_bytes=None, kind=None, files=[], commands=[],
                 commands_public=[], emails=[], orcids=[], error=None, read_at=now())
        r.update(kw)
        return tuple(r[c] for c in COLS)

    for t in it:
        base = {"tar": t["filename"], "tar_md5": t["md5sum"], "yymm": t["yymm"], "reader_version": VERSION}
        n = 0
        try:
            body = client.get_object(Bucket="arxiv", Key=t["filename"], RequestPayer="requester")["Body"]
            for name, size, data in _al.items(body):
                n += 1
                if data is None:
                    yield row(base, arxiv_id=_al.arxiv_id(name), item_name=name, item_bytes=size, kind="too_big",
                              error="item over MAX_ITEM")
                    continue
                try:
                    p = _al.paper(name, data, listed)
                except Exception as e:  # noqa: BLE001 - kept as a row
                    yield row(base, arxiv_id=_al.arxiv_id(name), item_name=name, item_bytes=size, kind="error",
                              error=repr(e)[:300])
                    continue
                pub = [dict(c, opt=_al.mask(c["opt"]), arg=_al.mask(c["arg"])) for c in p["commands"]]
                yield row(base, item_bytes=size, commands_public=pub, **p)
            yield row(base, item_name="__done__", item_bytes=n, kind="marker")
        except Exception as e:  # noqa: BLE001 - the tar is read again next run
            yield row(base, item_name="__failed__", item_bytes=n, kind="marker", error=repr(e)[:300])

# COMMAND ----------

run_start = spark.sql("SELECT current_timestamp() AS t").first().t
n_done = 0
for i in range(0, len(todo), CHUNK):
    if (time.time() - T0) / 60 > MAX_MINUTES:
        print(f"stopping: {MAX_MINUTES} minutes passed")
        break
    ZS = {r.h for r in spark.sql(f"SELECT lower(email_sha256) AS h FROM {SUPPRESS}").collect()}
    chunk = todo[i:i + CHUNK]
    rdd = spark.sparkContext.parallelize(chunk, len(chunk)).mapPartitions(read_tars)
    spark.createDataFrame(rdd, SCHEMA).write.mode("append").saveAsTable(RAW)
    n_done += len(chunk)
    print(f"{n_done:,} of {len(todo):,} tars read, {(time.time() - T0) / 60:.1f} min")

# COMMAND ----------

spark.sql(f"""CREATE OR REPLACE TABLE {FRONT}
COMMENT 'oxjob #3581: newest read of each arXiv paper LaTeX front matter, without email addresses (commands masked); from {RAW}' AS
SELECT arxiv_id, item_name, tar, yymm, kind, item_bytes, size(files) AS n_tex_files,
  aggregate(files, 0L, (a, f) -> a + f.bytes) AS tex_bytes, commands_public AS commands, size(emails) AS n_emails,
  orcids, error, reader_version, read_at
FROM {RAW}
WHERE item_name NOT IN ('__done__', '__failed__')
QUALIFY row_number() OVER (PARTITION BY arxiv_id ORDER BY read_at DESC) = 1""")

spark.sql(f"""CREATE OR REPLACE TABLE {TARS}
COMMENT 'oxjob #3581: per arXiv source tar, the newest read: papers by kind, done or failed; from {RAW}' AS
WITH last AS (SELECT tar, tar_md5, max(read_at) AS last_read FROM {RAW} WHERE item_name IN ('__done__', '__failed__')
  GROUP BY 1, 2)
SELECT r.tar, r.tar_md5, first(r.yymm) AS yymm, max(l.last_read) AS last_read,
  max_by(r.item_name, r.read_at) FILTER (WHERE r.item_name IN ('__done__', '__failed__')) AS outcome,
  max_by(r.error, r.read_at) FILTER (WHERE r.item_name = '__failed__') AS failure,
  count(DISTINCT r.item_name) FILTER (WHERE r.kind <> 'marker') AS papers,
  count(DISTINCT r.item_name) FILTER (WHERE r.kind = 'latex') AS latex,
  count(DISTINCT r.item_name) FILTER (WHERE r.kind = 'pdf_only') AS pdf_only,
  count(DISTINCT r.item_name) FILTER (WHERE r.kind IN ('other', 'too_big', 'error')) AS other_or_error
FROM {RAW} r JOIN last l USING (tar, tar_md5)
GROUP BY 1, 2""")

s = spark.sql(f"""SELECT count(*) AS papers, count_if(kind = 'latex') AS latex, count_if(kind = 'pdf_only') AS pdf_only,
  count_if(kind IN ('other', 'too_big', 'error')) AS other_or_error, count_if(n_emails > 0) AS with_email,
  count_if(size(orcids) > 0) AS with_orcid FROM {FRONT} WHERE read_at >= '{run_start}'""").first().asDict()
f = spark.sql(f"""SELECT count_if(item_name = '__done__') AS tars_done, count_if(item_name = '__failed__') AS tars_failed
  FROM {RAW} WHERE read_at >= '{run_start}'""").first().asDict()
summary = dict(s, **f, tars_left=len(todo) - n_done, minutes=round((time.time() - T0) / 60, 1))
print(summary)
if summary["tars_failed"]:
    raise RuntimeError(f"{summary['tars_failed']} tars failed (read again next run; reasons in {TARS}.failure): {summary}")
dbutils.notebook.exit(json.dumps(summary, default=str))
