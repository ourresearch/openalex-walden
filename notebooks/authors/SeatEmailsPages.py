# Databricks notebook source
# MAGIC %md
# MAGIC ### Author emails printed on stored landing pages, for seat emails (oxjob #3157 source 6)
# MAGIC
# MAGIC ScienceDirect, Atypon and Silverchair article pages print an address beside an author's name. This reads stored pages
# MAGIC (R2 `openalex-html`) of a cohort table (file_key, doi, work_id, seats, h), runs `utils/page_emails.read` on each, which
# MAGIC ties an address to one name of the work's own byline, and appends one row per page to `out_table`. Addresses on the
# MAGIC delete list (`seat_emails_suppress`, sha256) are dropped before the write. `SeatEmails.sql` ties the rows to seats
# MAGIC (`seat_emails_s6`) and writes the next night's cohort, `oxjob3157_page_queue`. **Internal only**: never add this table, or
# MAGIC any email field, to anything End 2 End syncs (ES, PostgreSQL, S3, snapshot).
# MAGIC
# MAGIC Resumes: a page read without error, or failed 3 times, is not read again. Stops before a chunk whose worst case would
# MAGIC pass `max_usd` or `max_minutes`, and fails when a chunk of 10,000+ pages has over 5% errors or ties on under `min_tie`
# MAGIC of its pages. `ctx` = 1 adds the text around each address (a judging slice, in its own table).
# MAGIC Revert: `DELETE FROM openalex_restricted.author_emails.oxjob3157_page_emails WHERE read_at >= <run start>`.

# COMMAND ----------

import math, os, time
T0 = time.time()
for k, v in {"cohort": "openalex_restricted.author_emails.oxjob3157_page_queue",
             "out_table": "openalex_restricted.author_emails.oxjob3157_page_emails", "h_below": "10000", "ctx": "0",
             "max_minutes": "30", "max_usd": "20", "usd_per_hour": "1", "chunk_size": "50000", "threads": "16", "min_tie": "0"}.items():
    dbutils.widgets.text(k, v)
G = dbutils.widgets.get
COHORT, OUT, H, CTX = G("cohort"), G("out_table"), int(G("h_below")), G("ctx") == "1"
MAX_MIN, MAX_USD, USD_H, CHUNK, THREADS = float(G("max_minutes")), float(G("max_usd")), float(G("usd_per_hour")), int(G("chunk_size")), int(G("threads"))
USD_PAGE = 0.36e-6 + 45e3 / 1e9 * 0.045   # one R2 GET + 45 KB through NAT
MIN_TIE = float(G("min_tie"))
CODE = next(open(p).read() for p in (os.path.join(os.getcwd(), "..", "..", "utils", "page_emails.py"), os.path.join(os.getcwd(), "page_emails.py"))
            if os.path.exists(p))   # shipped to the executors with the task
EP = dbutils.secrets.get("meta-tags-r2", "r2-endpoint")
EP = EP if EP.startswith("http") else "https://" + EP
AK, SK = dbutils.secrets.get("meta-tags-r2", "r2-access-key-id"), dbutils.secrets.get("meta-tags-r2", "r2-secret-access-key")
import pandas as pd
from pyspark.sql import functions as F

TIE = "seq bigint, name string, email string, how string" + (", ctx string" if CTX else "")
SCHEMA = (f"file_key string, work_id bigint, doi string, platform string, n_cands int, ties array<struct<{TIE.replace(' ', ':').replace(',:', ', ')}>>, "
          "nbytes int, error string, reader_version string, read_at timestamp")
COLS = ["file_key", "work_id", "doi", "platform", "n_cands", "ties", "nbytes", "error", "reader_version", "read_at"]
spark.sql(f"CREATE TABLE IF NOT EXISTS {OUT} ({SCHEMA}) COMMENT 'oxjob #3157 source 6: author emails printed on stored landing pages, tied to seats; internal only, never served'")


def delete_list():
    return {r.h for r in spark.sql("SELECT lower(email_sha256) AS h FROM openalex_restricted.author_emails.seat_emails_suppress").collect()}


def todo(lo, hi):   # cohort pages of hash range [lo, hi) still to read
    done = spark.sql(f"SELECT file_key FROM {OUT} WHERE file_key IN (SELECT file_key FROM {COHORT}) GROUP BY 1 HAVING count_if(error IS NULL) > 0 OR count(*) >= 3")
    return (spark.table(COHORT).where((F.col("h") >= lo) & (F.col("h") < hi)).join(done, "file_key", "left_anti")
            .select("file_key", "doi", "work_id", "seats"))


n_todo = todo(0, H).count()
print(f"to do: {n_todo:,} pages")
import bs4, lxml  # noqa: E401,F401 - missing on the cluster: fail here, not in 48M error rows

# COMMAND ----------

def make_reader(zs):
    def read_partition(batches):
        import datetime, hashlib, re, signal, types
        from concurrent.futures import ThreadPoolExecutor
        import boto3
        from botocore.config import Config
        P = types.ModuleType("page_emails"); exec(compile(CODE, "page_emails.py", "exec"), P.__dict__)
        s3 = boto3.client("s3", endpoint_url=EP, aws_access_key_id=AK, aws_secret_access_key=SK, region_name="auto",
                          config=Config(retries={"max_attempts": 4, "mode": "standard"}, connect_timeout=10, read_timeout=60,
                                        max_pool_connections=THREADS * 2))
        frag = re.compile(r"(?=[._%+-]([a-z0-9][^@]*@.+))")

        def listed(x):
            return bool(zs) and any(hashlib.sha256(c.rstrip("._-").encode()).hexdigest() in zs for c in [x] + frag.findall(x))

        def clean(text):   # the judging slice's context: no listed address in it either
            return P.ADDR.sub(lambda m: "[removed]" if listed(m.group(0).lower()) else m.group(0), text or "")

        def fetch(key):
            try:
                o = s3.get_object(Bucket="openalex-html", Key=key)
                if o.get("ContentLength", 0) > P.MAX_GZ:
                    return None, "page too big"
                b = o["Body"].read()
                return (b, None) if b else (None, "fetch empty")
            except Exception as e:  # noqa: BLE001 - kept as a row, read again next run, up to 3 tries
                code = (getattr(e, "response", None) or {}).get("Error", {}).get("Code", "")
                return None, f"fetch {type(e).__name__} {code}".strip()

        def alarm(*_):
            raise TimeoutError("page took over 30 s")
        signal.signal(signal.SIGALRM, alarm)
        with ThreadPoolExecutor(THREADS) as pool:
            for pdf in batches:
                recs = pdf.to_dict("records")
                for a in range(0, len(recs), 2 * THREADS):
                    part, rows = recs[a:a + 2 * THREADS], []
                    for r, (body, err) in zip(part, pool.map(fetch, [x["file_key"] for x in part])):
                        row = {"file_key": r["file_key"], "work_id": r["work_id"], "doi": r["doi"], "platform": None, "n_cands": None,
                               "ties": [], "nbytes": len(body) if body else None, "error": err, "reader_version": P.VERSION,
                               "read_at": datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)}
                        if body:
                            try:
                                signal.alarm(30)
                                seats = list(r["seats"])
                                x = P.read(body, [s["name"] for s in seats], ctx=CTX)
                                row["platform"], row["n_cands"] = x["platform"], x["n_cands"]
                                row["ties"] = [{"seq": int(seats[t["pos"]]["seq"]), "name": seats[t["pos"]]["name"], "email": t["email"],
                                                "how": t["how"], **({"ctx": clean(t["ctx"])} if CTX else {})} for t in x["ties"] if not listed(t["email"])]
                            except Exception as e:  # noqa: BLE001
                                row["error"] = type(e).__name__   # never the message: it could quote the page
                            finally:
                                signal.alarm(0)
                        rows.append(row)
                    out = pd.DataFrame(rows, columns=COLS).astype(object).where(lambda d: d.notna(), None)
                    out["n_cands"] = out["n_cands"].astype("Int32"); out["nbytes"] = out["nbytes"].astype("Int32")
                    yield out
    return read_partition


n_chunks = max(1, min(H, math.ceil(n_todo / CHUNK)))
spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "1000")
spent = lambda n: (time.time() - T0) / 3600 * USD_H + n * USD_PAGE   # cluster + fetches of this run
n_done, worst_min = 0, min(30.0, MAX_MIN / 2)
for c in range(n_chunks):
    mins = (time.time() - T0) / 60
    worst_usd = worst_min / 60 * USD_H + CHUNK * 1.1 * USD_PAGE
    if n_todo == 0 or mins + worst_min > MAX_MIN or spent(n_done) + worst_usd > MAX_USD:
        print(f"stopping before chunk {c + 1}/{n_chunks}: {mins:.0f} min, ${spent(n_done):.0f} used; the next run resumes"); break
    t = time.time()
    part = todo(c * H // n_chunks, (c + 1) * H // n_chunks)
    (part.repartition(max(spark.sparkContext.defaultParallelism * 3, 8)).mapInPandas(make_reader(delete_list()), schema=SCHEMA)
         .write.mode("append").saveAsTable(OUT))
    k = spark.sql(f"""SELECT count(*) n, count_if(error IS NOT NULL) bad, count_if(size(ties) > 0) tie FROM {OUT}
      WHERE read_at >= timestamp_seconds({int(t) - 5})""").first()
    if k.n >= 10000 and (k.bad > 0.05 * k.n or k.tie < MIN_TIE * k.n):
        raise RuntimeError(f"chunk {c + 1}: {k.n:,} pages, {k.bad:,} failed, {k.tie:,} with a tie: stopping")
    n_done = min(n_todo, (c + 1) * n_todo // n_chunks)
    worst_min = max(5.0, 2 * (time.time() - t) / 60)
    print(f"chunk {c + 1}/{n_chunks}: {(time.time() - t):.0f}s; {n_done:,} pages, {n_done / (time.time() - T0):.0f}/s, ${spent(n_done):.0f}; "
          f"ETA {(n_todo - n_done) / max(n_done / (time.time() - T0), 1e-9) / 60:.0f} min", flush=True)

s = spark.sql(f"""SELECT count(*) n, count_if(error IS NOT NULL) failed, count_if(size(ties) > 0) with_tie, count_if(platform = 'other') other,
  min(read_at) a, max(read_at) b FROM {OUT} WHERE read_at >= timestamp_seconds({int(T0) - 5})""").first()
msg = f"{s.n:,} pages read, {s.failed:,} failed, {s.with_tie:,} with a tie, {s.other:,} other platform, first row {s.a}, last {s.b}, ${spent(n_done):.0f}, {(time.time() - T0) / 60:.0f} min"
print(msg)
if s.n >= 1000 and s.failed > 0.2 * s.n:
    raise RuntimeError("over 20% failed: " + msg)
dbutils.notebook.exit(msg)
