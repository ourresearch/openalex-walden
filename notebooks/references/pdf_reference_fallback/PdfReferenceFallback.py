"""PDF Reference Fallback (oxjob #2354): reference lists for PDFs whose GROBID parse found none.

GROBID's segmentation model misses reference lists printed under non-English headings (DAFTAR PUSTAKA, Список
литературы, 参考文献 ...), so the parse comes back with an empty listBibl and the work shows no references. For such a
parse this job cuts the text after the last bibliography heading (fallback.py, the region finder) and has Claude Haiku
5.5 split that region into one string per reference; every string must be found in the PDF's own text or it is dropped
(llm_split_v3.py: v3, frozen 28 Nov 2026 after the job's pre-registered tests). The strings go into
openalex.pdf.pdf_works.references (raw only); the next End 2 End files them and the nightly matcher links them.
The 29 Nov 2026 backfill wrote 1,074,431 rows this way; this job keeps new and re-parsed PDFs covered.

Each run:
  1. Window: pdf_works' change feed from the last good run's version + 1 up to the last version written before
     openalex.works.work_reference_lists_current was rebuilt (so "the work holds a list" reads a night that saw them).
  2. Candidates: the current pdf_works row of each url changed in the window, when it has a parse and an empty list;
     plus parses an earlier run left as error or deferred.
  3. The cache (openalex.pdf.pdf_reference_fallback, one row per parse tried, latest wins) decides: a parse that fired
     before gets its list again with no model call (a full refresh of PDF_Ingest_DLT, or a row re-emitted with an empty
     list); a parse tried before with no list is skipped; a new parse is tried when its work holds no reference list
     and the parse is under 21 days old (older parses need a full scan of the 6 TB TEI table).
  4. New parses: the region UDF over their TEI (openalex.pdf.pdf_reference_fallback_region, region_udf.sql), then Haiku
     on each region up to --max-usd (the rest wait as 'deferred'). Statuses: fire | no_region | no_fire | model_stop |
     held_long (a string of 1,000+ chars: judged 29 Nov, body text crept in) | held_guard (the text guard dropped over
     30% of the model's strings: mostly right-to-left lists) | error (tried again next run) | deferred.
  5. One MERGE into pdf_works: rows whose current parse is the cached one and whose list is still empty take the list.
     Rows written go to openalex.pdf.pdf_reference_fallback_writes (revert: revert_run.sql). A run row goes to
     openalex.pdf.pdf_reference_fallback_runs only when the run finishes, so a failed run is simply repeated.

    argv: [--dry-run 0|1] [--max-usd 60] [--max-apply 400000] [--concurrency 48] [--max-age-days 21]
          [--from-version N] [--to-version N] [--limit N]
Revert: pause the job (YAML), then revert_run.sql for each run id to undo (or all runs).
"""
import asyncio, json, os, sys, threading, time, uuid
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
sys.path.insert(0, HERE)
import llm_split_v3 as v3  # noqa: E402  (imports fallback.py from the same folder)


def arg(k, d):
    return next((sys.argv[i + 1] for i, x in enumerate(sys.argv) if x == k and i + 1 < len(sys.argv)), d)


DRY = arg("--dry-run", "0") in ("1", "true", "True")
MAX_USD = float(arg("--max-usd", 60))
MAX_APPLY = int(arg("--max-apply", 400000))
CONC = int(arg("--concurrency", 48))
MAX_AGE = int(arg("--max-age-days", 21))
FROM_V = arg("--from-version", None)
TO_V = arg("--to-version", None)
LIMIT = int(arg("--limit", 0))

P = "openalex.pdf"
WORKS = f"{P}.pdf_works"
CACHE = f"{P}.pdf_reference_fallback"
RUNS = f"{P}.pdf_reference_fallback_runs"
WRITES = f"{P}.pdf_reference_fallback_writes"
CAND = f"{P}.pdf_reference_fallback_cand"      # this run's candidates with their cache state (overwritten each run)
TODO = f"{P}.pdf_reference_fallback_todo"      # this run's new parses and regions (overwritten each run)
APPLY = f"{P}.pdf_reference_fallback_apply"    # this run's write set (overwritten each run)
MODEL = f"{P}.pdf_reference_fallback_model_rows"  # this run's model results, dry runs too (overwritten each run)
REGION_UDF = f"{P}.pdf_reference_fallback_region"
LISTS = "openalex.works.work_reference_lists_current"
FINAL = ("no_region", "no_fire", "model_stop", "held_long", "held_guard", "held_work")
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6] + ("-dry" if DRY else "")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

spark = SparkSession.builder.getOrCreate()


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def one(sql):
    return spark.sql(sql).first()


PID = "regexp_replace(filter(ids, x -> x.namespace = 'docs.parsed-pdf')[0].id, '\\\\.xml\\\\.gz$', '')"
EMPTY = "(references IS NULL OR size(references) = 0)"

# ---- tables (idempotent) ----
spark.sql(f"""CREATE TABLE IF NOT EXISTS {CACHE} (pid STRING, native_id STRING, status STRING, refs ARRAY<STRING>,
  n_model INT, n_unfound INT, version STRING, run_id STRING, created_at TIMESTAMP)
  COMMENT 'oxjob #2354: one row per GROBID parse tried by the PDF reference fallback; latest row per pid wins'""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {RUNS} (run_id STRING, started_at TIMESTAMP, finished_at TIMESTAMP,
  from_version BIGINT, to_version BIGINT, changed BIGINT, candidates BIGINT, reapplied BIGINT, new_parses BIGINT,
  old_skipped BIGINT, regions BIGINT, called BIGINT, fired BIGINT, deferred BIGINT, errors BIGINT, written BIGINT,
  usd DOUBLE, dry_run BOOLEAN, status STRING, note STRING)
  COMMENT 'oxjob #2354: one row per finished PDF reference fallback run'""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {WRITES} (run_id STRING, native_id STRING, pid STRING,
  new_references ARRAY<STRUCT<doi: STRING, pmid: STRING, arxiv: STRING, title: STRING, authors: STRING, year: STRING,
  raw: STRING>>, old_is_null BOOLEAN, written_at TIMESTAMP)
  COMMENT 'oxjob #2354: pdf_works rows each fallback run wrote (revert_run.sql reads it)'""")

t0 = time.time()
started = datetime.now(timezone.utc)
log(f"run {RUN_ID} dry_run={DRY} max_usd={MAX_USD} max_apply={MAX_APPLY}")

# ---- 1. window ----
if FROM_V is None:
    last = one(f"SELECT max(to_version) AS v FROM {RUNS} WHERE NOT dry_run AND status = 'ok'")["v"]
    if last is None:
        raise SystemExit("no finished run yet: pass --from-version for the first run")
    from_v = int(last) + 1
else:
    from_v = int(FROM_V)
hist_lists = spark.sql(f"DESCRIBE HISTORY {LISTS} LIMIT 50").where(
    "operation NOT IN ('OPTIMIZE', 'VACUUM START', 'VACUUM END', 'ANALYZE')").orderBy("version", ascending=False).first()
lists_ts = hist_lists["timestamp"]
if TO_V is not None:
    to_v = int(TO_V)
else:
    r = spark.sql(f"DESCRIBE HISTORY {WORKS} LIMIT 500").where(f"timestamp <= '{lists_ts}'").agg({"version": "max"}).first()
    to_v = int(r[0])
log(f"window: pdf_works versions {from_v}..{to_v} (reference lists rebuilt {lists_ts})")

# ---- 2. candidates ----
if to_v >= from_v:
    spark.sql(f"""CREATE OR REPLACE TEMP VIEW changed AS
      SELECT DISTINCT native_id FROM table_changes('{WORKS}', {from_v}, {to_v})
      WHERE _change_type IN ('insert', 'update_postimage')""")
else:
    spark.sql("CREATE OR REPLACE TEMP VIEW changed AS SELECT CAST(NULL AS STRING) AS native_id WHERE false")
n_changed = one("SELECT count(*) AS n FROM changed")["n"]
spark.sql(f"""CREATE OR REPLACE TEMP VIEW latest AS
  SELECT pid, native_id, status, refs FROM (
    SELECT *, row_number() OVER (PARTITION BY pid ORDER BY created_at DESC) AS rn FROM {CACHE}) WHERE rn = 1""")
# Materialized: the cache gains this run's rows below, and a view would then read them back as "cached".
spark.sql(f"""CREATE OR REPLACE TABLE {CAND} AS
  WITH cand AS (
    SELECT p.native_id, {PID} AS pid, p.created_date, p.references IS NULL AS old_is_null, p.ids
    FROM {WORKS} p
    WHERE {EMPTY} AND exists(p.ids, x -> x.namespace = 'docs.parsed-pdf')
      AND (p.native_id IN (SELECT native_id FROM changed)
           OR p.native_id IN (SELECT native_id FROM latest WHERE status IN ('error', 'deferred')))
  )
  SELECT c.*, l.status AS cached_status, l.refs AS cached_refs FROM cand c LEFT JOIN latest l ON l.pid = c.pid""")
spark.sql(f"CREATE OR REPLACE TEMP VIEW cand_cached AS SELECT * FROM {CAND}")
counts = one(f"""SELECT count(*) AS candidates,
    count_if(cached_status = 'fire') AS reapply,
    count_if(cached_status IS NULL OR cached_status IN ('error', 'deferred')) AS untried,
    count_if((cached_status IS NULL OR cached_status IN ('error', 'deferred'))
             AND created_date < date_sub(current_date(), {MAX_AGE})) AS old
  FROM cand_cached""").asDict()
log(f"changed urls {n_changed:,}; candidates {counts}")

# ---- 3. new parses: the work each attaches to (as CreateSuperLocations attaches PDF rows) and whether it holds a list
spark.sql(f"""CREATE OR REPLACE TEMP VIEW new_parses AS
  WITH n AS (
    SELECT * FROM cand_cached
    WHERE (cached_status IS NULL OR cached_status IN ('error', 'deferred'))
      AND created_date >= date_sub(current_date(), {MAX_AGE})
  ), ids AS (
    SELECT n.native_id, x.namespace, lower(x.id) AS id FROM n LATERAL VIEW explode(n.ids) t AS x
    WHERE x.namespace IN ('doi', 'pmh')
  ), lm AS (
    SELECT lower(native_id) AS id, CASE WHEN provenance = 'crossref' THEN 'doi' ELSE 'pmh' END AS namespace,
           max(work_id) AS work_id
    FROM openalex.works.locations_mapped
    WHERE provenance IN ('crossref', 'repo') AND work_id IS NOT NULL
      AND lower(native_id) IN (SELECT id FROM ids)
    GROUP BY 1, 2
  ), w AS (
    SELECT ids.native_id, max(lm.work_id) AS work_id,
           max(CASE WHEN l.citing_work_id IS NOT NULL THEN 1 ELSE 0 END) = 1 AS work_has_list
    FROM ids LEFT JOIN lm ON lm.id = ids.id AND lm.namespace = ids.namespace
    LEFT JOIN (SELECT DISTINCT citing_work_id FROM {LISTS}) l ON l.citing_work_id = lm.work_id
    GROUP BY ids.native_id
  )
  SELECT n.native_id, n.pid, n.created_date, w.work_id
  FROM n JOIN w ON w.native_id = n.native_id
  WHERE w.work_id IS NOT NULL AND NOT w.work_has_list""")
lim = f" LIMIT {LIMIT}" if LIMIT else ""
min_created = one("SELECT min(created_date) AS d FROM new_parses")["d"]
if min_created is not None:
    spark.sql(f"""CREATE OR REPLACE TABLE {TODO} AS
      SELECT n.native_id, n.pid, n.work_id, {REGION_UDF}(g.xml_content) AS region
      FROM (SELECT * FROM new_parses{lim}) n
      LEFT JOIN openalex.pdf.grobid_processing_results g
        ON g.id = n.pid AND g.created_date >= date_sub(DATE'{min_created}', 1)""")
else:
    spark.sql(f"CREATE OR REPLACE TABLE {TODO} (native_id STRING, pid STRING, work_id BIGINT, region STRING)")
tc = one(f"SELECT count(*) AS n, count(region) AS regions FROM {TODO}").asDict()
log(f"new parses {tc['n']:,} (work holds no list, parse under {MAX_AGE} days); regions {tc['regions']:,} "
    f"({time.time() - t0:.0f}s)")

# ---- 4. Haiku on each region ----
key = None
try:
    from databricks.sdk.runtime import dbutils  # serverless and classic
    key = dbutils.secrets.get("anthropic", "api_key")
except Exception:  # noqa: BLE001
    from pyspark.dbutils import DBUtils
    key = DBUtils(spark).secrets.get("anthropic", "api_key")
import anthropic  # noqa: E402

regions = [(r["pid"], r["native_id"], r["region"]) for r in
           spark.sql(f"SELECT pid, native_id, region FROM {TODO} WHERE region IS NOT NULL").toLocalIterator()]
results = []
tot = {"usd": 0.0, "called": 0, "err": 0, "deferred": 0}


def judge_status(region, raw):
    refs, dropped = v3.finish(region, raw)
    if not refs:
        return "no_fire", [], len(raw), dropped
    if any(len(r) >= 1000 for r in refs):
        return "held_long", refs, len(raw), dropped
    if raw and dropped / len(raw) > 0.3:
        return "held_guard", refs, len(raw), dropped
    return "fire", refs, len(raw), dropped


async def split_all():
    client = anthropic.AsyncAnthropic(api_key=key, max_retries=6, timeout=300.0)
    sem = asyncio.Semaphore(CONC)
    t1 = time.time()

    async def go(pid, nid, region):
        rec = {"pid": pid, "native_id": nid, "status": None, "refs": [], "n_model": None, "n_unfound": None}
        async with sem:
            if tot["usd"] >= MAX_USD:
                rec["status"] = "deferred"
                tot["deferred"] += 1
                results.append(rec)
                return
            try:
                raw, usage, st = await v3.split(client, region)
                tot["usd"] += usage.input_tokens * v3.PRICE[0] / 1e6 + usage.output_tokens * v3.PRICE[1] / 1e6
                tot["called"] += 1
                if raw is None:
                    rec["status"] = "model_stop"
                else:
                    rec["status"], rec["refs"], rec["n_model"], rec["n_unfound"] = judge_status(region, raw)
            except Exception as e:  # noqa: BLE001 - tried again next run, never recorded as "no list"
                rec["status"] = "error"
                tot["err"] += 1
                if tot["err"] <= 5:
                    log("error:", repr(e)[:300])
        results.append(rec)
        if len(results) % 2000 == 0:
            log(f"  {len(results):,}/{len(regions):,} ({len(results) / (time.time() - t1):.1f}/s, ${tot['usd']:.2f}, "
                f"errors {tot['err']})")

    await asyncio.gather(*(go(*r) for r in regions))


box = {}


def runner():
    try:
        asyncio.run(split_all())
    except Exception as e:  # noqa: BLE001
        box["e"] = e


th = threading.Thread(target=runner)  # the Databricks driver may already run an event loop
th.start()
th.join()
if "e" in box:
    raise box["e"]
log(f"model: {tot['called']:,} calls, ${tot['usd']:.2f}, errors {tot['err']}, deferred {tot['deferred']}")

# ---- cache rows: every new parse tried (regions with their status; parses with no region) ----
schema = T.StructType([T.StructField("pid", T.StringType()), T.StructField("native_id", T.StringType()),
                       T.StructField("status", T.StringType()), T.StructField("refs", T.ArrayType(T.StringType())),
                       T.StructField("n_model", T.IntegerType()), T.StructField("n_unfound", T.IntegerType())])
spark.createDataFrame([(r["pid"], r["native_id"], r["status"], r["refs"], r["n_model"], r["n_unfound"])
                       for r in results], schema).createOrReplaceTempView("model_rows")
spark.sql(f"CREATE OR REPLACE TABLE {MODEL} AS SELECT * FROM model_rows")
spark.sql(f"CREATE OR REPLACE TEMP VIEW model_rows AS SELECT * FROM {MODEL}")
if not DRY:
    spark.sql(f"""INSERT INTO {CACHE}
      SELECT pid, native_id, status, refs, n_model, n_unfound, '{v3.VERSION}', '{RUN_ID}', current_timestamp()
      FROM model_rows
      UNION ALL
      SELECT pid, native_id, 'no_region', array(), NULL, NULL, '{v3.VERSION}', '{RUN_ID}', current_timestamp()
      FROM {TODO} WHERE region IS NULL""")

# ---- 5. the write set: parses that fired before (no model call) + this run's fires ----
def ref_structs(col):
    """pdf_works' 7-field reference struct, raw only (as the 29 Nov backfill wrote it)."""
    return (f"transform({col}, r -> named_struct('doi', CAST(NULL AS STRING), 'pmid', CAST(NULL AS STRING), "
            "'arxiv', CAST(NULL AS STRING), 'title', CAST(NULL AS STRING), 'authors', CAST(NULL AS STRING), "
            "'year', CAST(NULL AS STRING), 'raw', r))")


spark.sql(f"""CREATE OR REPLACE TABLE {APPLY} AS
  SELECT c.native_id, c.pid, c.old_is_null, {ref_structs('c.cached_refs')} AS new_references, 'cache' AS source
  FROM cand_cached c WHERE c.cached_status = 'fire'
  UNION ALL
  SELECT m.native_id, m.pid, c.old_is_null, {ref_structs('m.refs')}, 'model'
  FROM model_rows m JOIN cand_cached c ON c.native_id = m.native_id AND c.pid = m.pid
  WHERE m.status = 'fire'""")
ap = one(f"""SELECT count(*) AS n, count_if(source = 'cache') AS cache, count_if(source = 'model') AS model,
  coalesce(sum(size(new_references)), 0) AS strings FROM {APPLY}""").asDict()
log(f"write set: {ap}")
if ap["n"] > MAX_APPLY:
    raise SystemExit(f"write set {ap['n']:,} rows is over --max-apply {MAX_APPLY:,}: nothing written. A run this big "
                     "(a full refresh of PDF_Ingest_DLT?) re-stamps works past the nightly Guardrails line: pre-clear "
                     "the night (preclear_e2e.py), then run once with a higher --max-apply.")
written = 0
if not DRY and ap["n"]:
    spark.sql(f"""MERGE INTO {WORKS} t USING {APPLY} s ON t.native_id = s.native_id
      WHEN MATCHED AND (t.references IS NULL OR size(t.references) = 0)
        AND exists(t.ids, x -> x.namespace = 'docs.parsed-pdf' AND x.id = concat(s.pid, '.xml.gz'))
      THEN UPDATE SET t.references = s.new_references, t.updated_date = current_date()""")
    spark.sql(f"""INSERT INTO {WRITES}
      SELECT '{RUN_ID}', s.native_id, s.pid, s.new_references, s.old_is_null, current_timestamp()
      FROM {APPLY} s JOIN {WORKS} t ON t.native_id = s.native_id AND t.references <=> s.new_references""")
    written = one(f"SELECT count(*) AS n FROM {WRITES} WHERE run_id = '{RUN_ID}'")["n"]
log(f"written {written:,} pdf_works rows ({time.time() - t0:.0f}s)")

fired = sum(1 for r in results if r["status"] == "fire")
note = json.dumps({"statuses": {s: sum(1 for r in results if r["status"] == s)
                                for s in sorted({r["status"] for r in results})}, "write_set": ap,
                   "lists_rebuilt": str(lists_ts)})
spark.sql(f"""INSERT INTO {RUNS} VALUES ('{RUN_ID}', TIMESTAMP'{started.strftime('%Y-%m-%d %H:%M:%S')}',
  current_timestamp(), {from_v}, {to_v}, {n_changed}, {counts['candidates']}, {counts['reapply']}, {tc['n']},
  {counts['old']}, {tc['regions']}, {tot['called']}, {fired}, {tot['deferred']}, {tot['err']}, {written},
  {tot['usd']:.4f}, {str(DRY).lower()}, 'ok', '{note.replace("'", "")}')""")
log(f"done: {note}")
