# Databricks notebook source
# MAGIC %md
# MAGIC # PMC pmc_fm PDF file names (oxjob #3221)
# MAGIC
# MAGIC A PubMed Central copy's pdf_url came only from a TaxiCab PDF fetch, and PMC answers scripts with a proof-of-work
# MAGIC page, so on 10 Dec 2026 2,076,666 works whose best open copy is PMC had no PDF link (live
# MAGIC `works?filter=best_oa_location.source.id:S2764455111,has_pdf_url:false` = 1,894,096), though PMC's own OAI
# MAGIC pmc_fm record names the article's PDF (`<self-uri content-type="pmc-pdf" xlink:href="...">`) and
# MAGIC `/articles/PMC<n>/pdf/` redirects to that file (bar: 59 of 60, oxjobs #3221 README).
# MAGIC
# MAGIC Each run asks PMC's OAI-PMH service (GetRecord, metadataPrefix=pmc_fm) for the PMC records whose work's best open
# MAGIC copy is the PMC copy with no pdf_url and that have no usable row yet, ONE request at a time at <= 2.9 requests/s
# MAGIC (PMC's copyright page names OAI-PMH as the service for automated retrieval; no article page or PDF is fetched).
# MAGIC Rows go to `openalex.pubmed_central.pmc_fm_pdf_harvest` (any time; nothing reads it at night). At the start and
# MAGIC end of a run, inside the write window (`write_from_utc`-`write_until_utc`, outside End 2 End), new harvest rows are
# MAGIC copied to `openalex.works.pmc_fm_pdf_files`, which CreateSuperLocations reads (newest row per PMC number;
# MAGIC its pdf_url = https://pmc.ncbi.nlm.nih.gov/articles/PMC<n>/pdf/<file>). A record that names no file is retried
# MAGIC after `retry_days`.
# MAGIC
# MAGIC oxjob #3810 (ZD 30656): some records name a pmc-pdf file that PMC does not serve: the same record's
# MAGIC `pmc-prop-has-pdf` says `no`, and `/articles/PMC<n>/pdf/` and the named file answer 404 (American Physiological
# MAGIC Society `ajp*` and American Psychiatric Association `focus` sets, among others). Each ask now keeps that flag
# MAGIC (`has_pdf`), and a record whose flag is `no` gets no `pdf_file`, so CreateSuperLocations (newest row per PMC
# MAGIC number) serves no PDF link for it: the copy stays open at its article page. Records named before the flag was kept
# MAGIC (`has_pdf` null) are asked again first for the sets in `recheck_sets` (`recheck_all` = every one).
# MAGIC
# MAGIC Revert: pause the job. The tables only grow; CreateSuperLocations' #3221 join is reverted on its own (git revert).

# COMMAND ----------

import datetime
import re
import time

import requests
from pyspark.sql import functions as F
from pyspark.sql import types as T
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

dbutils.widgets.text("max_minutes", "350", "Stop fetching after this many minutes")
dbutils.widgets.text("rate_per_second", "2.9", "Requests per second (refused above 3)")
dbutils.widgets.text("max_records", "0", "Max records this run (0 = no cap)")
dbutils.widgets.text("retry_days", "30", "Ask again for a record that named no file after this many days")
dbutils.widgets.text("write_from_utc", "12:00", "Publish to pmc_fm_pdf_files only from this UTC time ...")
dbutils.widgets.text("write_until_utc", "02:30", "... until this one (End 2 End starts 03:00 UTC)")
dbutils.widgets.text("min_first_publish", "100000", "First publish waits for this many named files (data-bugs rule 2b)")
dbutils.widgets.text("usd_per_hour", "0.35", "Estimated cost of one run-hour (single-node m5d.xlarge job cluster, on demand, with DBUs)")
dbutils.widgets.text("cap_usd", "95", "Whole-run cap (oxjobs #3221 README Cost estimate): stop and ask Jason when reached")
dbutils.widgets.text("dry_run", "false", "true = select and report only")
# oxjob #3810: the set_specs values (exact, as the OAI header lists them; ';' between values) where PMC's records say
# pmc-prop-has-pdf=no: the OAI probe of 21 Dec 2026 asked 2+ records of every value and lists each value with a 'no'
# (oxjobs #3810 README, work/oai_haspdf_probe_1221.tsv). "(none)" = records in no set, NIH author manuscripts
# (nihms*.pdf, which PMC builds a PDF for: every probed one said yes) left out. Their records named before has_pdf was
# kept are asked again.
RECHECK_SETS_3810 = (
    "(none);aer,pmc-open;ajpadvan;ajpcell;ajpcell,pmc-open;ajpendo;ajpendo,pmc-open;ajpgi;ajpgi,pmc-open;"
    "ajpheart;ajpheart,pmc-open;ajplung;ajplung,pmc-open;ajpregu;ajpregu,pmc-open;ajprenal;"
    "ajprenal,pmc-open;amaxsurg,pmc-open;amiaci;aryaath,pmc-open;blood;blood,pmc-open;bmj,pmc-open;"
    "canimag,pmc-open;cc;cc,pmc-open;cjlc,pmc-open;dentalresj,pmc-open;develop;develop,pmc-open;edrv;"
    "edrv,pmc-open;endo;endo,pmc-open;fasebj;fasebj,pmc-open;focus;focus,pmc-open;ijbiosci,pmc-open;"
    "ijcpd,pmc-open;ijhs,pmc-open;ijmedsci,pmc-open;ijpharsci,pmc-open;ijprevmed,pmc-open;"
    "intjstemcells,pmc-open;iranbiomedj,pmc-open;ircmj,pmc-open;jap;jap,pmc-open;jbiocyt,pmc-open;jcem;"
    "jcem,pmc-open;jclinneo,pmc-open;jcp,pmc-open;jexbio;jexbio,pmc-open;jioh,pmc-open;jleub;"
    "jleub,pmc-open;jmedsigs,pmc-open;jmothchild,pmc-open;jn;jn,pmc-open;joces;jpedneuro,pmc-open;"
    "jpharmpunc,pmc-open;matsocmed,pmc-open;meajoph,pmc-open;medarch,pmc-open;mend;mend,pmc-open;"
    "micropubbio,pmc-open;mmr,pmc-open;msmbr,pmc-open;njmaxsurg,pmc-open;nrr,pmc-open;oncres,pmc-open;"
    "physiolgenomics;physiolgenomics,pmc-open;physiology;physrev;renfail;tct;wjps,pmc-open"
)
dbutils.widgets.text("recheck_sets", "", "Ask again: named records with no has_pdf yet whose set_specs is one of these (';' list; empty = RECHECK_SETS_3810)")
dbutils.widgets.text("recheck_all", "false", "true = ask again every named record with no has_pdf yet (~2.2M, ~9 days)")

MAX_MINUTES = float(dbutils.widgets.get("max_minutes"))
RATE = float(dbutils.widgets.get("rate_per_second"))
MAX_RECORDS = int(dbutils.widgets.get("max_records"))
RETRY_DAYS = int(dbutils.widgets.get("retry_days"))
WRITE_FROM = dbutils.widgets.get("write_from_utc").strip()
WRITE_UNTIL = dbutils.widgets.get("write_until_utc").strip()
MIN_FIRST_PUBLISH = int(dbutils.widgets.get("min_first_publish"))
USD_PER_HOUR = float(dbutils.widgets.get("usd_per_hour"))
CAP_USD = float(dbutils.widgets.get("cap_usd"))
DRY_RUN = dbutils.widgets.get("dry_run").strip().lower() == "true"
RECHECK_SETS = sorted({x.strip() for x in (dbutils.widgets.get("recheck_sets").strip() or RECHECK_SETS_3810).split(";")
                       if x.strip()})
RECHECK_ALL = dbutils.widgets.get("recheck_all").strip().lower() == "true"
if RATE > 3.0:
    raise ValueError("rate_per_second above 3 refused (one polite client)")

OAI = "https://pmc.ncbi.nlm.nih.gov/api/oai/v1/mh/"
USER_AGENT = "OpenAlex PMC pmc_fm sweep (https://openalex.org; team@ourresearch.org)"
HARVEST = "openalex.pubmed_central.pmc_fm_pdf_harvest"
FILES = "openalex.works.pmc_fm_pdf_files"  # created empty by CreateSuperLocations too
COLUMNS = """pmc_n BIGINT, http_status INT, oai_error STRING, pdf_file STRING, n_pmc_pdf INT, self_uris STRING,
             set_specs STRING, harvested_at TIMESTAMP, harvest STRING, has_pdf STRING"""
COLUMN_NAMES = "pmc_n, http_status, oai_error, pdf_file, n_pmc_pdf, self_uris, set_specs, harvested_at, harvest, has_pdf"
H_COLUMN_NAMES = ", ".join("h." + c.strip() for c in COLUMN_NAMES.split(","))
for t in (HARVEST, FILES):
    spark.sql(f"CREATE TABLE IF NOT EXISTS {t} ({COLUMNS}) COMMENT 'oxjob #3221: PMC OAI pmc_fm pmc-pdf file per PMC number'")
    # oxjob #3810: the record's pmc-prop-has-pdf ('yes' / 'no'; null = asked before 21 Dec 2026). Tables made by #3221
    # (or by CreateSuperLocations' empty-table cell) lack it; CreateSuperLocations reads only pmc_n, pdf_file, harvested_at.
    if "has_pdf" not in spark.table(t).columns:
        spark.sql(f"ALTER TABLE {t} ADD COLUMNS (has_pdf STRING COMMENT 'oxjob #3810: pmc-prop-has-pdf of the record')")
# whole-run spend: one row per run (oxjobs rule #2931: a running total over every run and restart, stop at the cap)
RUNS = "openalex.pubmed_central.pmc_fm_pdf_sweep_runs"
spark.sql(f"""CREATE TABLE IF NOT EXISTS {RUNS} (run_label STRING, started_at TIMESTAMP, ended_at TIMESTAMP,
              records INT, est_usd DOUBLE) COMMENT 'oxjob #3221: PMC pmc_fm sweep runs and their estimated cost'""")
spent = spark.sql(f"SELECT coalesce(sum(est_usd), 0) AS s FROM {RUNS}").collect()[0].s
print(f"spent so far (estimated): ${spent:.2f} of the ${CAP_USD:.2f} cap")
if spent >= CAP_USD and not DRY_RUN:
    dbutils.notebook.exit(f"STOPPED at the cap: ${spent:.2f} >= ${CAP_USD:.2f}; ask Jason before raising cap_usd (oxjobs #3221)")
RUN_STARTED = datetime.datetime.utcnow()
RUN_T0 = time.time()  # max_minutes counts from here, candidate scan included
RUN_SCHEMA = "run_label STRING, started_at TIMESTAMP, ended_at TIMESTAMP, records INT, est_usd DOUBLE"
run_label = "oai_getrecord_pmc_fm/sweep-" + RUN_STARTED.strftime("%Y%m%dT%H%M")
# reserve the whole run's cost up front (a run that dies keeps its reserve: the total never undercounts); the end of
# the run appends the difference, so the sum is the run's real estimate
reserve = round(MAX_MINUTES / 60 * USD_PER_HOUR, 4)
if not DRY_RUN:
    spark.createDataFrame([(run_label, RUN_STARTED, None, 0, reserve)], RUN_SCHEMA).write.mode("append").format("delta").saveAsTable(RUNS)
SCHEMA = T.StructType([
    T.StructField("pmc_n", T.LongType()), T.StructField("http_status", T.IntegerType()),
    T.StructField("oai_error", T.StringType()), T.StructField("pdf_file", T.StringType()),
    T.StructField("n_pmc_pdf", T.IntegerType()), T.StructField("self_uris", T.StringType()),
    T.StructField("set_specs", T.StringType()), T.StructField("harvested_at", T.TimestampType()),
    T.StructField("harvest", T.StringType()), T.StructField("has_pdf", T.StringType()),
])


def in_write_window(now=None):
    now = (now or datetime.datetime.utcnow()).strftime("%H:%M")
    if WRITE_FROM <= WRITE_UNTIL:
        return WRITE_FROM <= now < WRITE_UNTIL
    return now >= WRITE_FROM or now < WRITE_UNTIL


def publish():
    if DRY_RUN or not in_write_window():
        print("publish skipped (dry run or outside the write window)")
        return
    if spark.table(FILES).limit(1).count() == 0:
        named = spark.table(HARVEST).filter(F.col("pdf_file").isNotNull()).select("pmc_n").distinct().count()
        if named < MIN_FIRST_PUBLISH:
            print(f"first publish waits: {named:,} named files < {MIN_FIRST_PUBLISH:,}")
            return
    n = spark.sql(f"""
        INSERT INTO {FILES} ({COLUMN_NAMES})
        SELECT {H_COLUMN_NAMES} FROM {HARVEST} h
        LEFT ANTI JOIN {FILES} f ON f.pmc_n = h.pmc_n AND f.harvested_at = h.harvested_at
    """).collect()
    print(f"published to {FILES}: {n}")


publish()

# COMMAND ----------

# MAGIC %md ## Records to ask for

# COMMAND ----------

PMH_PREFIX = "oai:pubmedcentral.nih.gov:"
class_records = (
    spark.table("openalex.works.openalex_works")
    .filter(F.col("best_oa_location.native_id").startswith(PMH_PREFIX) & F.col("best_oa_location.pdf_url").isNull())
    .select(F.regexp_extract("best_oa_location.native_id", r"^oai:pubmedcentral\.nih\.gov:([0-9]+)$", 1).alias("d"))
    .filter(F.col("d") != "")
    .select(F.col("d").cast("long").alias("pmc_n"))
    .distinct()
)
latest = (
    spark.table(HARVEST).unionByName(spark.table(FILES))
    .groupBy("pmc_n").agg(F.max_by("pdf_file", "harvested_at").alias("pdf_file"),
                          F.max_by("http_status", "harvested_at").alias("status"), F.max("harvested_at").alias("at"),
                          F.max_by("has_pdf", "harvested_at").alias("has_pdf"),
                          F.max_by("set_specs", "harvested_at").alias("set_specs"))
)
# settled: a file is named, or PMC answered (200) within retry_days that it names none; errors are asked again next run
settled = latest.filter(F.col("pdf_file").isNotNull()
                        | ((F.col("status") == 200)
                           & (F.col("at") >= F.expr(f"current_timestamp() - INTERVAL {RETRY_DAYS} DAYS")))).select("pmc_n")
new_asks = class_records.join(settled, "pmc_n", "left_anti").withColumn("pri", F.lit(1))
# oxjob #3810: records whose newest row names a file but was asked before has_pdf was kept are asked again, so a file
# PMC does not serve (has_pdf 'no') leaves pdf_file at the next publish; a 'yes' answer re-writes the same file (no
# change). Order: the listed sets (pri 0), then new articles (1), then records in no set (2, "(none)": ~39K once the
# author manuscripts are left out), then every other named record when recheck_all (3).
exact_sets = [x for x in RECHECK_SETS if x != "(none)"]
set_value = F.coalesce(F.col("set_specs"), F.lit(""))
in_sets = set_value.isin(exact_sets) if exact_sets else F.lit(False)
in_none = ((set_value == "") & ~F.lower(F.col("pdf_file")).startswith("nihms")) if "(none)" in RECHECK_SETS else F.lit(False)
recheck = (latest.filter(F.col("pdf_file").isNotNull() & F.col("has_pdf").isNull())
           .select("pmc_n", F.when(in_sets, F.lit(0)).when(in_none, F.lit(2))
                   .otherwise(F.lit(3) if RECHECK_ALL else F.lit(None).cast("int")).alias("pri"))
           .filter(F.col("pri").isNotNull()))
print(f"recheck: all={RECHECK_ALL}, sets={RECHECK_SETS}")
candidates = (new_asks.unionByName(recheck).groupBy("pmc_n").agg(F.min("pri").alias("pri"))
              .orderBy("pri", F.xxhash64("pmc_n", F.lit(3221))).select("pmc_n", "pri"))
if MAX_RECORDS:
    candidates = candidates.limit(MAX_RECORDS)
picked = candidates.collect()
todo = [r.pmc_n for r in picked]
rechecking = {r.pmc_n for r in picked if r.pri != 1}
print(f"{len(todo):,} PMC records to ask for ({len(rechecking):,} asked again for has_pdf); first {todo[:5]}")
if DRY_RUN or not todo:
    if not DRY_RUN:
        used = round((datetime.datetime.utcnow() - RUN_STARTED).total_seconds() / 3600 * USD_PER_HOUR, 4)
        spark.createDataFrame([(run_label, RUN_STARTED, datetime.datetime.utcnow(), 0, round(used - reserve, 4))],
                              RUN_SCHEMA).write.mode("append").format("delta").saveAsTable(RUNS)
    dbutils.notebook.exit(f"dry_run={DRY_RUN}, candidates={len(todo)}, first={todo[:5]}")

# COMMAND ----------

# MAGIC %md ## Ask PMC's OAI service, one record at a time

# COMMAND ----------

SELF_URI = re.compile(r"<self-uri\b([^>]*)>", re.S)
ATTR = re.compile(r'([\w:-]+)\s*=\s*"([^"]*)"')
SETSPEC = re.compile(r"<setSpec>([^<]*)</setSpec>")
# oxjob #3810: <custom-meta><meta-name>pmc-prop-has-pdf</meta-name><meta-value>no</meta-value></custom-meta>
HAS_PDF = r"<meta-name>\s*pmc-prop-has-pdf\s*</meta-name>\s*<meta-value>\s*([^<]*?)\s*</meta-value>"
OAIERR = re.compile(r'<error\s+code="([^"]+)"')
session = requests.Session()
session.headers["User-Agent"] = USER_AGENT
session.mount("https://", HTTPAdapter(max_retries=Retry(
    total=6, backoff_factor=10, status_forcelist=[429, 500, 502, 503, 504], allowed_methods=["GET"])))
deadline = RUN_T0 + min(MAX_MINUTES * 60, max(0.0, (CAP_USD - spent) / USD_PER_HOUR * 3600))
gap = 1.0 / RATE
rows, written, last = [], 0, 0.0


def flush():
    global rows, written
    if rows:
        spark.createDataFrame(rows, SCHEMA).write.mode("append").format("delta").saveAsTable(HARVEST)
        written += len(rows)
        rows = []


for n in todo:
    if time.time() > deadline:
        break
    wait = last + gap - time.time()
    if wait > 0:
        time.sleep(wait)
    last = time.time()
    try:
        r = session.get(OAI, params={"verb": "GetRecord", "identifier": f"{PMH_PREFIX}{n}", "metadataPrefix": "pmc_fm"},
                        timeout=60)
        status, body = r.status_code, r.text
    except requests.RequestException as e:
        status, body = -1, str(e)[:200]
    uris, pdf = [], []
    for m in SELF_URI.finditer(body if status == 200 else ""):
        a = dict(ATTR.findall(m.group(1)))
        uris.append(f"{a.get('content-type', '')}={a.get('xlink:href', '')}")
        if a.get("content-type") == "pmc-pdf" and a.get("xlink:href"):
            pdf.append(a["xlink:href"])
    err = OAIERR.search(body) if status == 200 else None
    if n in rechecking and (status != 200 or err):
        continue  # oxjob #3810: a failed re-ask writes nothing, so the record keeps its file and is asked again next run
    # oxjob #3810: 'yes' / 'no' as the record says; 'absent' when PMC answered without the flag (kept as before)
    hp = re.search(HAS_PDF, body, re.S) if status == 200 and not err else None
    has_pdf = (hp.group(1).lower() or "absent") if hp else ("absent" if status == 200 and not err else None)
    rows.append((int(n), int(status), err.group(1) if err else (None if status == 200 else f"http{status}"),
                 pdf[0] if pdf and has_pdf != "no" else None, len(pdf), " | ".join(uris)[:2000] or None,
                 ",".join(SETSPEC.findall(body)) or None, datetime.datetime.utcnow(), run_label, has_pdf))
    if len(rows) >= 2000:
        flush()
flush()
ended = datetime.datetime.utcnow()
est = round((ended - RUN_STARTED).total_seconds() / 3600 * USD_PER_HOUR, 4)
spark.createDataFrame([(run_label, RUN_STARTED, ended, written, round(est - reserve, 4))], RUN_SCHEMA
                      ).write.mode("append").format("delta").saveAsTable(RUNS)
print(f"{written:,} records asked for this run ({run_label}), ~${est:.2f}; total ~${spent + est:.2f} of ${CAP_USD:.2f}")
publish()
