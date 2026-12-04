# Databricks notebook source
# MAGIC %md
# MAGIC # arXiv PDF sweep (oxjob #1987)
# MAGIC
# MAGIC Every arXiv record should have its PDF. TaxiCab fetches a repository record only while its `ingested_at` is inside
# MAGIC the lookback window and never re-queues a miss, so on 3 Nov 2026 ~1.84M of 3.23M arXiv records had never been
# MAGIC fetched, and ~72K PDF fetches had stored an HTML page. This sweep has no time window: each run takes arXiv records
# MAGIC (`oai:arXiv.org:*` in `repo_works`) that are at least `min_age_hours` old and have **no stored PDF** in
# MAGIC `taxicab_results`, and fetches the paper's latest version
# MAGIC
# MAGIC 1. from arXiv's public bulk mirror on Google Cloud (`gs://arxiv-dataset`, listed on arXiv's bulk-data page; no
# MAGIC    load on arxiv.org), or, when the mirror does not have it yet (it lags ~1-2 weeks),
# MAGIC 2. from `https://arxiv.org/pdf/<id>`, one request every `arxiv_pace_seconds` (arXiv's guidance for automated
# MAGIC    access), at most `arxiv_limit` per run.
# MAGIC
# MAGIC A PDF is stored exactly as TaxiCab stores one (R2 `openalex-pdfs/<uuid4>.pdf`, same object metadata; a file we
# MAGIC already hold with the same bytes is reused, `utils/pdf_store.py`, #2023) and gets a `taxicab_results` row (`content_type='pdf'`, `url='https://arxiv.org/pdf/<id>'`, `resolved_url` = where the bytes
# MAGIC came from), so the 00:30 UTC Parse PDFs run parses it and the PDF reaches the work through the usual path.
# MAGIC A miss is written as a row too (no `s3_path`, `error` set), and a record is retried after `retry_days`.
# MAGIC
# MAGIC **Fast-lane mode (`ids_from=oai`, the Preprint Fast Lane job, oxjob #2747).** arXiv announces at 01:00 UTC; the
# MAGIC records reach `repo_works` only after the 10:00 UTC harvest, so this sweep fetched a new paper's PDF in the evening
# MAGIC and its references were served the next day. In this mode the run takes the day's identifiers straight from
# MAGIC arXiv's OAI-PMH (asking again every 2 minutes until the day is listed, then again whenever it runs out of papers or
# MAGIC every 10 minutes, because arXiv lists a day's records over a few hours), skips the mirror (it lags 1-2 weeks), stops
# MAGIC fetching at `stop_at_utc`, and with `parse=true` sends each stored PDF to GROBID at once (`utils/grobid_client.py`),
# MAGIC so the 03:00 UTC End 2 End files the reference list the day the paper is announced. arXiv lists some papers a few
# MAGIC minutes before arxiv.org serves their PDF, and arxiv.org's CDN then keeps serving the 404, so a 404 is asked again
# MAGIC at export.arxiv.org (which doesn't cache 404s) 2, 6, 14 and 30 minutes later. Its misses are written as `arxiv_fast_lane: ...`, which the 20:00 UTC sweep does not count as its own recent miss, so it
# MAGIC retries them the same day; anything it stored but could not parse is parsed by the next Parse PDFs run as before.
# MAGIC
# MAGIC Revert: pause the job. Rows it wrote carry `resolved_url` from the mirror or `error LIKE 'arxiv_sweep%'`
# MAGIC (fast lane: `error LIKE 'arxiv_fast_lane%'`).

# COMMAND ----------

import base64
import datetime
import hashlib
import heapq
import itertools
import json
import os
import random
import re
import sys
import time
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import wait as futures_wait
from urllib.parse import quote

import boto3
import requests
from botocore.config import Config
from pyspark.sql import functions as F
from pyspark.sql import types as T
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

dbutils.widgets.text("max_records", "50000", "Max records per run")
dbutils.widgets.text("min_age_hours", "0", "Only records ingested at least this long ago (0: the day's new papers the same evening, #2747)")
dbutils.widgets.text("retry_days", "7", "Retry a record whose last sweep attempt failed after this many days")
dbutils.widgets.text("no_pdf_retry_days", "90", "Retry after an arxiv.org 404 (arXiv has no PDF: e.g. pre-2007 TeX-only papers) after this many days")
dbutils.widgets.text("arxiv_limit", "3000", "Max fetches from arxiv.org per run (mirror misses)")
dbutils.widgets.text("arxiv_pace_seconds", "3", "Seconds between arxiv.org fetches")
dbutils.widgets.text("dry_run", "false", "true = select and report only")
dbutils.widgets.text("max_fetch_minutes", "165", "Stop fetching from arxiv.org this long after the run starts: inside the 3 h task timeout (#2747)")
dbutils.widgets.text("ids_from", "repo_works", "repo_works: every arXiv record with no stored PDF; oai: the records arXiv's OAI-PMH stamps with oai_day (Preprint Fast Lane, #2747)")
dbutils.widgets.text("oai_day", "", "oai mode: the announcement day, YYYY-MM-DD (empty: today, UTC)")
dbutils.widgets.text("oai_wait_until_utc", "02:15", "oai mode: until this UTC time (HH:MM), ask again every 2 min while OAI-PMH lists no record for the day")
dbutils.widgets.text("stop_at_utc", "", "Stop fetching at this UTC time today, HH:MM (empty: only max_fetch_minutes)")
dbutils.widgets.text("parse", "false", "true = send each stored PDF to GROBID right away (fast lane); false = Parse PDFs parses it at 00:30 UTC")

MAX_RECORDS = int(dbutils.widgets.get("max_records"))
MIN_AGE_HOURS = int(dbutils.widgets.get("min_age_hours"))
RETRY_DAYS = int(dbutils.widgets.get("retry_days"))
NO_PDF_RETRY_DAYS = int(dbutils.widgets.get("no_pdf_retry_days"))
ARXIV_LIMIT = int(dbutils.widgets.get("arxiv_limit"))
ARXIV_PACE = float(dbutils.widgets.get("arxiv_pace_seconds"))
DRY_RUN = dbutils.widgets.get("dry_run").strip().lower() == "true"
# oxjob #2747: the 20:00 UTC run takes the day's new papers, and Parse PDFs starts at 00:30 UTC. Rows are written every
# FLUSH_EVERY results and fetching stops MAX_FETCH_MINUTES after the start, so a slow night still hands Parse PDFs
# what it fetched, and a crash keeps the rows written before it.
MAX_FETCH_MINUTES = int(dbutils.widgets.get("max_fetch_minutes"))
FLUSH_EVERY = 500
RUN_T0 = time.time()
IDS_FROM = dbutils.widgets.get("ids_from").strip().lower()
assert IDS_FROM in ("repo_works", "oai"), f"ids_from must be repo_works or oai, not {IDS_FROM!r}"
OAI_DAY = dbutils.widgets.get("oai_day").strip() or datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
OAI_WAIT_UNTIL = dbutils.widgets.get("oai_wait_until_utc").strip()
STOP_AT = dbutils.widgets.get("stop_at_utc").strip()
PARSE = dbutils.widgets.get("parse").strip().lower() == "true"
PARSE_THREADS = 8  # GROBID calls in flight; one PDF arrives every 3 s and a parse takes ~5-30 s
PARSE_DRAIN_SECONDS = 150  # at the end, wait this long for parses still running; the rest go to Parse PDFs
# A fast-lane miss must not hold a new paper back from the 20:00 UTC sweep, which skips its own misses for retry_days.
MISS_PREFIX = "arxiv_fast_lane" if IDS_FROM == "oai" else "arxiv_sweep"


def utc_today_at(hhmm):
    h, m = (int(x) for x in hhmm.split(":"))
    return datetime.datetime.now(datetime.timezone.utc).replace(hour=h, minute=m, second=0, microsecond=0)


FETCH_DEADLINE = RUN_T0 + MAX_FETCH_MINUTES * 60
if STOP_AT:
    FETCH_DEADLINE = min(FETCH_DEADLINE, utc_today_at(STOP_AT).timestamp())
print(f"ids_from={IDS_FROM}" + (f" (day {OAI_DAY})" if IDS_FROM == "oai" else "") + f", parse={PARSE}, "
      f"fetching until {datetime.datetime.fromtimestamp(FETCH_DEADLINE, datetime.timezone.utc):%Y-%m-%d %H:%M} UTC")

MIRROR = "https://storage.googleapis.com/arxiv-dataset/"
LIST_API = "https://storage.googleapis.com/storage/v1/b/arxiv-dataset/o"
USER_AGENT = "OpenAlex arXiv PDF sweep (https://openalex.org; team@ourresearch.org)"
PDF_BUCKET = "openalex-pdfs"

# COMMAND ----------

# MAGIC %md ## Records to fetch

# COMMAND ----------

stored = (
    spark.table("openalex.taxicab.taxicab_results")
    .filter(F.col("native_id").startswith("oai:arXiv.org:")
            & F.col("content_type").contains("pdf") & (F.col("status_code") == 200) & F.col("s3_path").isNotNull())
    .select("native_id").distinct()
)
recent_misses = (
    spark.table("openalex.taxicab.taxicab_results")
    .filter(F.col("native_id").startswith("oai:arXiv.org:") & F.col("error").startswith("arxiv_sweep")
            & ((F.col("processed_date") >= F.expr(f"current_timestamp() - INTERVAL {RETRY_DAYS} DAYS"))
               # arxiv.org 404 = arXiv has no PDF for the paper ("No PDF available" on its abs page): 2,117 pre-2007
               # papers on 3 Nov 2026. Retrying them weekly would spend most of the arxiv.org cap on them.
               | (F.col("error").startswith("arxiv_sweep: arxiv.org 404")
                  & (F.col("processed_date") >= F.expr(f"current_timestamp() - INTERVAL {NO_PDF_RETRY_DAYS} DAYS")))))
    .select("native_id").distinct()
)
session = requests.Session()
session.headers["User-Agent"] = USER_AGENT
session.mount("https://", HTTPAdapter(pool_maxsize=32, max_retries=Retry(
    total=5, backoff_factor=1.5, status_forcelist=[429, 500, 502, 503, 504], allowed_methods=["GET"])))
OAI = "https://oaipmh.arxiv.org/oai"
# arXiv lists a day's records over a few hours, not at once: on 2 Dec 2026 ~1,270 were listed at 02:16 UTC and ~2,460
# at 03:32, still growing ~16 a minute (oxjob #2747). So the run starts as soon as any record is listed and asks again
# whenever it runs out of papers (at most every 2 min) or every OAI_TOPUP_SECONDS.
OAI_MIN_RECORDS = 1
OAI_TOPUP_SECONDS = 600
# arXiv lists some papers on OAI-PMH before arxiv.org serves their PDF: on 4 Dec 2026 the lane's first ask got a 404 for
# 118 of 983 papers, spread over the whole run, and every one sampled later was served (oxjob #2747). arxiv.org's CDN
# keeps serving a 404 it has seen (one was still served from cache 12+ minutes later), while export.arxiv.org doesn't
# cache 404s: one of those papers' PDF was in export's cache from ~01:31 UTC, two minutes after the lane's 404. So in
# fast-lane mode a 404 is asked again at export.arxiv.org after each wait in RETRY_404_WAITS (2, 6, 14 and 30 min after
# the first) before it is written as a miss. Retries join the back of the queue, behind papers already listed.
RETRY_404_WAITS = (120, 240, 480, 960)
EXPORT_PDF = "https://export.arxiv.org/pdf/"
# OAI-PMH answers pass through a CDN that keeps an answer for hours: on 2 Dec 2026 an ask at 00:40 UTC got
# noRecordsMatch and the same URL still returned that answer at 03:30, so the lane, asking one URL from 01:05 to 02:15,
# found nothing while the harvester's own URL listed the day. OAI-PMH takes its arguments in any order and each order is
# its own cache key, so every ask uses the next order (from a random start), and an answer more than OAI_STALE_SECONDS
# old is asked again.
OAI_ARG_ORDERS = list(itertools.permutations(("verb", "metadataPrefix", "from", "until")))
oai_asks = itertools.count(random.randrange(len(OAI_ARG_ORDERS)))
OAI_STALE_SECONDS = 300


def oai_list(day):
    """arXiv ids whose OAI-PMH record is stamped `day` (new papers and updated ones), as listed right now."""
    for attempt in range(3):
        args = {"verb": "ListIdentifiers", "metadataPrefix": "oai_dc", "from": day, "until": day}
        params = {k: args[k] for k in OAI_ARG_ORDERS[next(oai_asks) % len(OAI_ARG_ORDERS)]}
        r = session.get(OAI, params=params, timeout=120)
        r.raise_for_status()
        answered = re.search(r"<responseDate>([^<]+)</responseDate>", r.text)
        age = (datetime.datetime.now(datetime.timezone.utc)
               - datetime.datetime.fromisoformat(answered.group(1).replace("Z", "+00:00"))).total_seconds() if answered else 0
        if age > OAI_STALE_SECONDS and attempt < 2:
            print(f"OAI-PMH gave a cached answer ({age / 60:.0f} min old); asking in another argument order")
            continue
        ids = re.findall(r"<identifier>oai:arXiv.org:([^<]+)</identifier>", r.text)
        token = re.search(r"<resumptionToken[^>]*>([^<]+)</resumptionToken>", r.text)
        while token:  # arXiv lists a whole day on one page today; follow a resumptionToken if that changes
            time.sleep(ARXIV_PACE)
            r = session.get(OAI, params={"verb": "ListIdentifiers", "resumptionToken": token.group(1)}, timeout=120)
            r.raise_for_status()
            ids += re.findall(r"<identifier>oai:arXiv.org:([^<]+)</identifier>", r.text)
            token = re.search(r"<resumptionToken[^>]*>([^<]+)</resumptionToken>", r.text)
        return ids


def oai_day_ids(day):
    """The day's ids as first listed: asks again every 2 minutes while fewer than OAI_MIN_RECORDS are listed, until
    OAI_WAIT_UNTIL (UTC); then takes what is there."""
    wait_until = utc_today_at(OAI_WAIT_UNTIL) if OAI_WAIT_UNTIL else None
    while True:
        ids = oai_list(day)
        now = datetime.datetime.now(datetime.timezone.utc)
        if len(ids) >= OAI_MIN_RECORDS or not wait_until or now >= wait_until:
            print(f"OAI-PMH lists {len(ids):,} records stamped {day} ({now:%H:%M:%S} UTC)")
            return ids
        print(f"OAI-PMH lists {len(ids):,} records stamped {day} at {now:%H:%M:%S} UTC; asking again in 2 min")
        time.sleep(120)


if IDS_FROM == "oai":
    # read taxicab_results now, while arXiv may still be listing the day, not after
    stored, recent_misses = stored.cache(), recent_misses.cache()
    print(f"{stored.count():,} arXiv records with a stored PDF, {recent_misses.count():,} recent sweep misses")
    oai_seen = set(oai_day_ids(OAI_DAY))
    oai_last_ask = time.time()
    source = spark.createDataFrame([(f"oai:arXiv.org:{i}",) for i in oai_seen], "native_id string")
else:
    source = (
        spark.table("openalex.repo.repo_works")
        .filter(F.col("native_id").startswith("oai:arXiv.org:")
                & (F.col("ingested_at") <= F.expr(f"current_timestamp() - INTERVAL {MIN_AGE_HOURS} HOURS")))
        .select("native_id").distinct()
    )


def pick(source):
    """(native_id, arxiv_id) of the records in `source` with no stored PDF and no recent sweep miss, newest first."""
    candidates = (
        source
        .join(stored, "native_id", "left_anti")
        .join(recent_misses, "native_id", "left_anti")
        .withColumn("arxiv_id", F.expr("substring(native_id, 15)"))
        # newest first: they matter most and the old backlog was backfilled (#1987). Old-style ids ("hep-th/9901001")
        # sort after new-style ones ("2511.01234"); as plain text they sorted first and took the arxiv.org cap on 3 Nov.
        .orderBy(F.col("arxiv_id").contains("/").asc(), F.desc("arxiv_id"))
        .limit(MAX_RECORDS)
    )
    return [(r.native_id, r.arxiv_id) for r in candidates.collect()]


todo = pick(source)
print(f"{len(todo):,} arXiv records with no stored PDF (cap {MAX_RECORDS:,}); "
      f"first {[a for _, a in todo[:5]]}, last {[a for _, a in todo[-5:]]}")
# fast lane: a day already listed whose first records we hold keeps going, since arXiv lists the rest over hours
if DRY_RUN or not (todo or (IDS_FROM == "oai" and oai_seen)):
    dbutils.notebook.exit(f"dry_run={DRY_RUN}, candidates={len(todo)}, "
                          f"first={[a for _, a in todo[:5]]}, last={[a for _, a in todo[-5:]]}")

# COMMAND ----------

# MAGIC %md ## Fetch, check, store

# COMMAND ----------

s3 = boto3.client(
    "s3",
    endpoint_url=dbutils.secrets.get("cloudflare", "r2-endpoint"),
    aws_access_key_id=dbutils.secrets.get("cloudflare", "r2-access-key-id"),
    aws_secret_access_key=dbutils.secrets.get("cloudflare", "r2-secret-access-key"),
    region_name="auto",
    config=Config(max_pool_connections=32, retries={"max_attempts": 6}),
)
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "..")))
from utils.pdf_store import md5_table, store_pdf  # noqa: E402

pdf_md5 = md5_table(dbutils)
reused = []

schema = T.StructType([
    T.StructField("taxicab_id", T.StringType()), T.StructField("url", T.StringType()),
    T.StructField("resolved_url", T.StringType()), T.StructField("status_code", T.IntegerType()),
    T.StructField("content_type", T.StringType()), T.StructField("native_id", T.StringType()),
    T.StructField("native_id_namespace", T.StringType()), T.StructField("s3_path", T.StringType()),
    T.StructField("is_soft_block", T.BooleanType()), T.StructField("created_date", T.TimestampType()),
    T.StructField("processed_date", T.TimestampType()), T.StructField("error", T.StringType()),
])
written = {"rows": 0, "stored": 0}


def flush(rows):
    """Append the pending taxicab_results rows (stored PDFs and misses) and empty the list."""
    if rows:
        spark.createDataFrame(rows, schema).write.mode("append").format("delta").saveAsTable("openalex.taxicab.taxicab_results")
        written["rows"] += len(rows)
        written["stored"] += sum(1 for r in rows if r[7])
        rows.clear()


# Fast lane: store() sends each new PDF to GROBID at once; parse rows are written after each flush of their
# taxicab_results rows.
parsing, parse_counts = [], Counter()
if PARSE:
    from utils.grobid_client import append_results, is_terminal, make_session, origin_headers, parse_pdf  # noqa: E402
    grobid_session, grobid_headers = make_session(PARSE_THREADS), origin_headers(dbutils)
    parse_pool = ThreadPoolExecutor(max_workers=PARSE_THREADS)


def write_parses(wait_seconds=0):
    """Append finished parses to grobid_processing_results. Only rows that end a pdf's parsing (success or a permanent
    failure) are written: a transient failure is left for the next Parse PDFs run, which then has all its retries."""
    if not parsing:
        return
    done, pending = futures_wait(parsing, timeout=wait_seconds)
    parsing[:] = pending
    results = [f.result() for f in done]
    parse_counts.update(append_results(spark, [r for r in results if is_terminal(r)]))
    parse_counts["transient (left to Parse PDFs)"] += sum(1 for r in results if not is_terminal(r))


def mirror_object(arxiv_id):
    """(object name, md5) of the paper's highest version in the mirror, or None."""
    if "/" in arxiv_id:  # old style: hep-th/9901001 -> arxiv/hep-th/pdf/9901/9901001v<N>.pdf
        archive, num = arxiv_id.split("/", 1)
        prefix = f"arxiv/{archive}/pdf/{num[:4]}/{num}v"
    else:                # 2503.09516 -> arxiv/arxiv/pdf/2503/2503.09516v<N>.pdf
        prefix = f"arxiv/arxiv/pdf/{arxiv_id[:4]}/{arxiv_id}v"
    r = session.get(LIST_API, params={"prefix": prefix, "fields": "items(name,md5Hash)"}, timeout=60)
    r.raise_for_status()
    best = None
    for it in r.json().get("items", []):
        m = re.search(r"v(\d+)\.pdf$", it["name"])
        if m and (best is None or int(m.group(1)) > best[0]):
            best = (int(m.group(1)), it["name"], it.get("md5Hash"))
    return (best[1], best[2]) if best else None


def is_pdf(body):
    return len(body) >= 100 and body[:1024].lstrip().startswith(b"%PDF-")


def store(native_id, arxiv_id, body, source_url):
    url = f"https://arxiv.org/pdf/{arxiv_id}"
    now = datetime.datetime.utcnow()
    pdf_uuid, was_reused = store_pdf(s3, pdf_md5, body, {
        "url": quote(url), "resolved_url": quote(source_url), "created_date": now.isoformat(),
        "content_type": "pdf", "native_id": native_id, "native_id_namespace": "pmh", "source": "arxiv_pdf_sweep"})
    if was_reused:  # bytes we already held keep their earlier parse, as in Parse PDFs
        reused.append(pdf_uuid)
    elif PARSE:
        parsing.append(parse_pool.submit(parse_pdf, grobid_session, grobid_headers, {
            "source_pdf_id": pdf_uuid, "url": url, "native_id": native_id, "native_id_namespace": "pmh"}))
    return (pdf_uuid, url, source_url, 200, "pdf", native_id, "pmh", f"s3://{PDF_BUCKET}/{pdf_uuid}.pdf", False, now, now, None)


def miss(native_id, arxiv_id, why, status=None):
    now = datetime.datetime.utcnow()
    return (None, f"https://arxiv.org/pdf/{arxiv_id}", None, status, None, native_id, "pmh", None, False, now, now,
            f"{MISS_PREFIX}: {why}"[:500])


def from_mirror(item):
    native_id, arxiv_id = item
    try:
        hit = mirror_object(arxiv_id)
        if not hit:
            return ("not_in_mirror", item)
        name, md5 = hit
        r = session.get(MIRROR + name, timeout=300)
        r.raise_for_status()
        body = r.content
        if md5 and base64.b64encode(hashlib.md5(body).digest()).decode() != md5:
            return ("row", miss(native_id, arxiv_id, "mirror md5 mismatch"))
        if not is_pdf(body):
            return ("row", miss(native_id, arxiv_id, "mirror object is not a PDF"))
        return ("row", store(native_id, arxiv_id, body, MIRROR + name))
    except Exception as e:
        return ("row", miss(native_id, arxiv_id, f"mirror {type(e).__name__}: {e}"))


t0 = time.time()
rows, mirror_misses = [], []
if IDS_FROM == "oai":
    mirror_misses = list(todo)  # the day's new papers: the mirror lags 1-2 weeks, so don't ask it
else:
    with ThreadPoolExecutor(max_workers=16) as ex:
        for kind, val in ex.map(from_mirror, todo):
            (mirror_misses if kind == "not_in_mirror" else rows).append(val)
    print(f"mirror: {sum(1 for r in rows if r[7]):,} stored, {sum(1 for r in rows if not r[7]):,} failed, "
          f"{len(mirror_misses):,} not in the mirror ({time.time() - t0:.0f}s)")
    flush(rows)

# arxiv.org, paced, newest first (the mirror lags; these are mostly the last couple of weeks)
queue, tried = deque(mirror_misses), 0
# fast lane, papers that got a 404: `pending` holds each one not yet stored or written as a miss (arxiv_id -> native_id,
# time of its first 404, tries so far), `later` the ones waiting to be asked again, a heap of (due time, arxiv_id)
later, pending, recovered, gave_up = [], {}, [], 0
while True:
    while later and later[0][0] <= time.time():  # a 404 whose wait is over joins the back of the queue
        arxiv_id = heapq.heappop(later)[1]
        queue.append((pending[arxiv_id][0], arxiv_id))
    if time.time() > FETCH_DEADLINE:
        print(f"stopping at the fetch deadline ({MAX_FETCH_MINUTES}-minute limit or stop_at_utc {STOP_AT or '-'})")
        break
    if tried >= ARXIV_LIMIT:
        break
    # fast lane: arXiv is still listing the day, so ask again when out of papers (at most every 2 min) or every 10 min
    if IDS_FROM == "oai" and (not queue or time.time() - oai_last_ask > OAI_TOPUP_SECONDS):
        if not queue:
            time.sleep(max(0.0, min(oai_last_ask + 120, FETCH_DEADLINE, later[0][0] if later else FETCH_DEADLINE)
                           - time.time()))
            if time.time() > FETCH_DEADLINE:
                continue
            if later and later[0][0] <= time.time() < oai_last_ask + 120:
                continue  # a 404's wait ended before the next OAI ask is due: the loop's top queues it
        oai_last_ask = time.time()
        try:
            listed = oai_list(OAI_DAY)
        except Exception as e:  # a failed ask must not lose the PDFs fetched so far; the next ask may work
            print(f"OAI-PMH ask failed: {type(e).__name__}: {e}")
            listed = []
        fresh = [i for i in set(listed) if i not in oai_seen]
        oai_seen.update(fresh)
        added = pick(spark.createDataFrame([(f"oai:arXiv.org:{i}",) for i in fresh], "native_id string")) if fresh else []
        queue.extend(added)
        print(f"{datetime.datetime.now(datetime.timezone.utc):%H:%M:%S} UTC: OAI-PMH lists {len(listed):,} records stamped "
              f"{OAI_DAY}, {len(fresh):,} new to this run, {len(added):,} to fetch; {len(queue):,} queued")
    if not queue:
        if IDS_FROM == "oai":
            continue
        break
    native_id, arxiv_id = queue.popleft()
    tried += 1
    started = time.time()
    retry = pending.get(arxiv_id)  # (native_id, first 404 at, tries so far) for a paper being asked again
    host = "export.arxiv.org" if retry else "arxiv.org"
    try:
        r = session.get((EXPORT_PDF if retry else "https://arxiv.org/pdf/") + arxiv_id, timeout=120)
        if r.status_code == 200 and is_pdf(r.content):
            rows.append(store(native_id, arxiv_id, r.content, r.url))
            if retry:
                recovered.append(time.time() - pending.pop(arxiv_id)[1])
        elif IDS_FROM == "oai" and r.status_code == 404 and (retry[2] if retry else 0) < len(RETRY_404_WAITS):
            tries = retry[2] if retry else 0
            pending[arxiv_id] = (native_id, retry[1] if retry else time.time(), tries + 1)
            heapq.heappush(later, (time.time() + RETRY_404_WAITS[tries], arxiv_id))
        else:
            gave_up += pending.pop(arxiv_id, None) is not None
            rows.append(miss(native_id, arxiv_id, f"{host} {r.status_code} {r.headers.get('content-type', '')}"
                             + (f" ({retry[2] + 1} tries)" if retry else ""), r.status_code))
    except Exception as e:
        gave_up += pending.pop(arxiv_id, None) is not None
        rows.append(miss(native_id, arxiv_id,
                         f"{host} {type(e).__name__}: {e}" + (f" ({retry[2] + 1} tries)" if retry else "")))
    if len(rows) >= FLUSH_EVERY:
        flush(rows)
        write_parses()  # a crash keeps the parses written so far
    time.sleep(max(0.0, ARXIV_PACE - (time.time() - started)))
for arxiv_id, (native_id, _, tries) in pending.items():  # no PDF yet when the run stopped: a miss, as without retries
    rows.append(miss(native_id, arxiv_id, f"404, no PDF when the run stopped ({tries} {'try' if tries == 1 else 'tries'})",
                     404))
print(f"arxiv.org: tried {tried:,} (cap {ARXIV_LIMIT:,}); {len(queue):,} left for the next run")
if IDS_FROM == "oai":
    w = sorted(round(s / 60, 1) for s in recovered)
    print(f"404s: {len(recovered) + gave_up + len(pending):,} papers; stored on a later try {len(recovered):,}"
          + (f" (minutes after the first 404: min {w[0]}, median {w[len(w) // 2]}, max {w[-1]})" if w else "")
          + f"; gave up {gave_up:,}; no PDF yet when the run stopped {len(pending):,}")

# COMMAND ----------

# MAGIC %md ## Write `taxicab_results` rows (stored PDFs and misses)

# COMMAND ----------

flush(rows)
write_parses(wait_seconds=PARSE_DRAIN_SECONDS)
print(f"Wrote {written['rows']:,} rows: {written['stored']:,} PDFs stored ({len(reused):,} of them a file we already held), "
      f"{written['rows'] - written['stored']:,} misses ({time.time() - t0:.0f}s)")
if PARSE:
    left = len(parsing)
    parse_pool.shutdown(wait=False, cancel_futures=True)
    print(f"GROBID: {dict(parse_counts)}; {left:,} still running at the end, left to Parse PDFs")
dbutils.notebook.exit(json.dumps({
    "ids_from": IDS_FROM, "oai_day": OAI_DAY if IDS_FROM == "oai" else None, "candidates": len(todo),
    "oai_listed": len(oai_seen) if IDS_FROM == "oai" else None,
    "arxiv_tried": tried, "rows": written["rows"], "stored": written["stored"], "reused": len(reused),
    "parsed": dict(parse_counts), "finished_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S")}))
