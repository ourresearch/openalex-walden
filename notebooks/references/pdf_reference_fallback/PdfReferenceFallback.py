"""PDF Reference Fallback (oxjob #2354): reference lists for PDFs whose GROBID parse found none.

GROBID's segmentation model misses reference lists printed under non-English headings (DAFTAR PUSTAKA, Список
литературы, 参考文献 ...), so the parse comes back with an empty listBibl and the work shows no references. For such a
parse this job cuts the text after the last bibliography heading (fallback.py, the region finder) and has Claude Haiku
5.5 split that region into one string per reference; every string must be found in the PDF's own text or it is dropped
(llm_split_v3.py: v3, frozen 28 Nov 2026 after the job's pre-registered tests). The strings go into
openalex.pdf.pdf_works.references (raw only); the next End 2 End files them and the nightly matcher links them.
The 29 Nov 2026 backfill wrote 1,074,431 rows this way; this job keeps new and re-parsed PDFs covered.

Each run reads the current state, so nothing depends on a watermark and a missed or failed run loses nothing:
  1. Candidates: every pdf_works row with a parse and an empty list.
  2. The cache (openalex.pdf.pdf_reference_fallback: one row per parse tried, latest wins) decides:
     - the parse fired before: its list is written again, no model call (a row re-ingested with an empty list, a full
       refresh of PDF_Ingest_DLT, a run that died after its model calls);
     - the parse was tried with a final outcome (no_region, no_fire, model_stop, held_*): skipped;
     - otherwise the parse is new. It is tried when it is under --max-age-days old (parse date) and its work (by its
       DOI / repository id, as CreateSuperLocations attaches PDF rows) holds no reference list, or holds only the list
       an earlier parse of the same url got from this job (a re-parse). A new parse that fails those tests now (no work
       yet, a list that the coming night will drop) stays untried and is looked at again next run.
  3. New parses, oldest first: the region UDF over their TEI (openalex.pdf.pdf_reference_fallback_region,
     region_udf.sql); a parse whose TEI isn't found stays untried. Then Haiku on each region, in chunks whose results go
     to the cache as they finish, until --max-usd (a soft cap: it stops sending once reached; calls in flight finish).
     Statuses: fire | no_region | no_fire | model_stop | held_long (a string of 1,000+ chars: judged 29 Nov, body text
     crept in) | held_guard (the text guard dropped over 30% of the model's strings: mostly right-to-left lists). API
     errors are not cached (tried again next run); a run whose calls fail (auth, outage) stops and fails.
  4. One MERGE into pdf_works: rows whose current parse is the cached one and whose list is still empty take the list.
     The rows that MERGE changed (from its commit's change feed) go to openalex.pdf.pdf_reference_fallback_writes;
     revert_run.sql undoes a run. A run whose ledger step died is completed by the next run.

    argv: [--dry-run 0|1] [--max-usd 60] [--max-apply 400000] [--concurrency 48] [--max-age-days 21] [--limit N]
    A dry run writes nothing to pdf_works or the cache; it calls the model for at most $5 (results in _model_rows).
Revert: pause the job (YAML), then revert_run.sql for a run id (or all runs).
"""
import asyncio, json, os, re, sys, threading, time, uuid
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
sys.path.insert(0, HERE)
import llm_split_v3 as v3  # noqa: E402  (imports fallback.py from the same folder)


def arg(k, d):
    return next((sys.argv[i + 1] for i, x in enumerate(sys.argv) if x == k and i + 1 < len(sys.argv)), d)


DRY = arg("--dry-run", "0") in ("1", "true", "True")
MAX_USD = float(arg("--max-usd", 60))
if DRY:
    MAX_USD = min(MAX_USD, 5.0)
MAX_APPLY = int(arg("--max-apply", 400000))
CONC = int(arg("--concurrency", 48))
MAX_AGE = int(arg("--max-age-days", 21))
LIMIT = int(arg("--limit", 0))
CHUNK = 2000

P = "openalex.pdf"
WORKS = f"{P}.pdf_works"
CACHE = f"{P}.pdf_reference_fallback"
RUNS = f"{P}.pdf_reference_fallback_runs"
WRITES = f"{P}.pdf_reference_fallback_writes"
CAND = f"{P}.pdf_reference_fallback_cand"           # this run's candidates with their cache state (overwritten)
TODO = f"{P}.pdf_reference_fallback_todo"           # this run's new parses and their regions (overwritten)
MODEL = f"{P}.pdf_reference_fallback_model_rows"    # this run's model results, dry runs too (overwritten)
APPLY = f"{P}.pdf_reference_fallback_apply"         # this run's write set (overwritten)
REGION_UDF = f"{P}.pdf_reference_fallback_region"
LISTS = "openalex.works.work_reference_lists_current"
RETRY = ("error", "deferred")                       # statuses a later run tries again (older runs wrote them)
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6] + ("-dry" if DRY else "")
# The MERGE's matched predicate names the source columns fallback_pid and run_tag, so this job's commits (and the run
# that made each) can be found in pdf_works' history; DLT's own MERGEs never name them.
RUN_TAG = re.compile(r"run_tag#\d+ = (\d{8}T\d{6}Z-[0-9a-f]{6})")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

spark = SparkSession.builder.getOrCreate()


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def one(sql):
    return spark.sql(sql).first()


def pid_of(ids):
    return f"regexp_replace(filter({ids}, x -> x.namespace = 'docs.parsed-pdf')[0].id, '\\\\.xml\\\\.gz$', '')"


def ref_structs(col):
    """pdf_works' 7-field reference struct, raw only (as the 29 Nov backfill wrote it)."""
    return (f"transform({col}, r -> named_struct('doi', CAST(NULL AS STRING), 'pmid', CAST(NULL AS STRING), "
            "'arxiv', CAST(NULL AS STRING), 'title', CAST(NULL AS STRING), 'authors', CAST(NULL AS STRING), "
            "'year', CAST(NULL AS STRING), 'raw', r))")


# ---- tables (idempotent) ----
spark.sql(f"""CREATE TABLE IF NOT EXISTS {CACHE} (pid STRING, native_id STRING, status STRING, refs ARRAY<STRING>,
  n_model INT, n_unfound INT, version STRING, run_id STRING, created_at TIMESTAMP)
  COMMENT 'oxjob #2354: one row per GROBID parse tried by the PDF reference fallback; latest row per pid wins'""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {RUNS} (run_id STRING, started_at TIMESTAMP, finished_at TIMESTAMP,
  candidates BIGINT, reapplied BIGINT, new_parses BIGINT, regions BIGINT, called BIGINT, fired BIGINT, untried BIGINT,
  errors BIGINT, written BIGINT, merge_version BIGINT, usd DOUBLE, dry_run BOOLEAN, note STRING)
  COMMENT 'oxjob #2354: one row per finished PDF reference fallback run'""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {WRITES} (run_id STRING, merge_version BIGINT, native_id STRING, pid STRING,
  new_references ARRAY<STRUCT<doi: STRING, pmid: STRING, arxiv: STRING, title: STRING, authors: STRING, year: STRING,
  raw: STRING>>, old_is_null BOOLEAN, written_at TIMESTAMP)
  COMMENT 'oxjob #2354: pdf_works rows each fallback MERGE changed, from its commit change feed (revert_run.sql)'""")

t0 = time.time()
started = datetime.now(timezone.utc)
log(f"run {RUN_ID} dry_run={DRY} max_usd={MAX_USD} max_apply={MAX_APPLY} max_age={MAX_AGE}")


def record_writes():
    """Ledger every MERGE of this job in pdf_works' recent history that has no ledger rows yet, under the run that made
    it (idempotent: a run that died between its MERGE and this step is completed by the next run)."""
    hist = spark.sql(f"DESCRIBE HISTORY {WORKS} LIMIT 300").where("operation = 'MERGE'").collect()
    done = {r["v"] for r in spark.sql(f"SELECT DISTINCT merge_version AS v FROM {WRITES}").collect()}
    n = 0
    for h in hist:
        m = RUN_TAG.search((h["operationParameters"] or {}).get("matchedPredicates") or "")
        if not m or "fallback_pid" not in m.string or h["version"] in done:
            continue
        v, run_id = h["version"], m.group(1)
        spark.sql(f"""INSERT INTO {WRITES}
          SELECT '{run_id}', {v}, post.native_id, {pid_of('post.ids')}, post.references, pre.references IS NULL,
                 current_timestamp()
          FROM (SELECT * FROM table_changes('{WORKS}', {v}, {v}) WHERE _change_type = 'update_postimage') post
          JOIN (SELECT * FROM table_changes('{WORKS}', {v}, {v}) WHERE _change_type = 'update_preimage') pre
            ON pre.native_id = post.native_id""")
        n += one(f"SELECT count(*) AS n FROM {WRITES} WHERE merge_version = {v}")["n"]
        log(f"ledger: MERGE version {v} of run {run_id} recorded")
    return n


if not DRY:
    record_writes()

# ---- 1-2. candidates and their cache state ----
# Materialized: the cache gains this run's rows below, and a view would then read them back as "cached".
spark.sql(f"""CREATE OR REPLACE TABLE {CAND} AS
  WITH cand AS (
    SELECT native_id, {pid_of('ids')} AS pid, created_date, references IS NULL AS old_is_null, ids
    FROM {WORKS}
    WHERE (references IS NULL OR size(references) = 0) AND exists(ids, x -> x.namespace = 'docs.parsed-pdf')
  ), latest AS (
    SELECT pid, status, refs FROM (
      SELECT pid, status, refs, row_number() OVER (PARTITION BY pid ORDER BY created_at DESC, status) AS rn
      FROM {CACHE} WHERE pid IN (SELECT pid FROM cand)) WHERE rn = 1
  ), fired_url AS (
    SELECT DISTINCT native_id FROM {CACHE} WHERE status = 'fire'
  )
  SELECT c.*, l.status AS cached_status, l.refs AS cached_refs, f.native_id IS NOT NULL AS url_fired_before
  FROM cand c LEFT JOIN latest l ON l.pid = c.pid LEFT JOIN fired_url f ON f.native_id = c.native_id""")
counts = one(f"""SELECT count(*) AS candidates, count_if(cached_status = 'fire') AS reapply,
    count_if((cached_status IS NULL OR cached_status IN {RETRY}) AND created_date >= date_sub(current_date(), {MAX_AGE}))
      AS untried_recent
  FROM {CAND}""").asDict()
log(f"candidates {counts} ({time.time() - t0:.0f}s)")
if counts["reapply"] > MAX_APPLY:
    raise SystemExit(f"{counts['reapply']:,} rows would take a cached list again, over --max-apply {MAX_APPLY:,}: "
                     "nothing written. A run this big (a full refresh of PDF_Ingest_DLT?) re-stamps works past the "
                     "nightly Guardrails line: pre-clear the night (preclear_e2e.py), then run with a higher --max-apply.")

# ---- 3. new parses: the work each attaches to and whether it holds a list (other than this job's own) ----
lim = f" LIMIT {LIMIT}" if LIMIT else ""
spark.sql(f"""CREATE OR REPLACE TEMP VIEW new_parses AS
  WITH n AS (
    SELECT * FROM {CAND}
    WHERE (cached_status IS NULL OR cached_status IN {RETRY}) AND created_date >= date_sub(current_date(), {MAX_AGE})
  ), ids AS (
    SELECT n.native_id, x.namespace, lower(x.id) AS id FROM n LATERAL VIEW explode(n.ids) t AS x
    WHERE x.namespace IN ('doi', 'pmh')
  ), lm AS (
    SELECT lower(native_id) AS id, CASE WHEN provenance = 'crossref' THEN 'doi' ELSE 'pmh' END AS namespace,
           max(work_id) AS work_id
    FROM openalex.works.locations_mapped
    WHERE provenance IN ('crossref', 'repo') AND work_id IS NOT NULL AND lower(native_id) IN (SELECT id FROM ids)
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
  WHERE w.work_id IS NOT NULL AND (NOT w.work_has_list OR n.url_fired_before)""")
spark.sql(f"""CREATE OR REPLACE TABLE {TODO} AS
  SELECT n.native_id, n.pid, n.work_id, n.created_date, g.xml_content IS NOT NULL AS has_xml,
         {REGION_UDF}(g.xml_content) AS region
  FROM (SELECT * FROM new_parses ORDER BY created_date, pid{lim}) n
  LEFT JOIN (
    SELECT id, xml_content FROM openalex.pdf.grobid_processing_results
    WHERE created_date >= date_sub(current_date(), {MAX_AGE + 2}) AND id IN (SELECT pid FROM new_parses)
    QUALIFY row_number() OVER (PARTITION BY id ORDER BY created_date DESC) = 1
  ) g ON g.id = n.pid""")
tc = one(f"SELECT count(*) AS n, count_if(has_xml) AS xml, count(region) AS regions FROM {TODO}").asDict()
log(f"new parses {tc['n']:,} (work holds no list of its own, parse under {MAX_AGE} days); TEI found {tc['xml']:,}; "
    f"regions {tc['regions']:,} ({time.time() - t0:.0f}s)")

# ---- 4. Haiku on each region, oldest parse first, results cached chunk by chunk ----
key = None
try:
    from databricks.sdk.runtime import dbutils  # serverless and classic
    key = dbutils.secrets.get("anthropic", "api_key")
except Exception:  # noqa: BLE001
    from pyspark.dbutils import DBUtils
    key = DBUtils(spark).secrets.get("anthropic", "api_key")
import anthropic  # noqa: E402

schema = T.StructType([T.StructField("pid", T.StringType()), T.StructField("native_id", T.StringType()),
                       T.StructField("status", T.StringType()), T.StructField("refs", T.ArrayType(T.StringType())),
                       T.StructField("n_model", T.IntegerType()), T.StructField("n_unfound", T.IntegerType())])
spark.sql(f"CREATE OR REPLACE TABLE {MODEL} (pid STRING, native_id STRING, status STRING, refs ARRAY<STRING>, "
          "n_model INT, n_unfound INT)")
tot = {"usd": 0.0, "called": 0, "err": 0, "fatal": None, "statuses": {}}


def judge_status(region, raw):
    refs, dropped = v3.finish(region, raw)
    if not refs:
        return "no_fire", [], len(raw), dropped
    if any(len(r) >= 1000 for r in refs):
        return "held_long", refs, len(raw), dropped
    if raw and dropped / len(raw) > 0.3:
        return "held_guard", refs, len(raw), dropped
    return "fire", refs, len(raw), dropped


async def split_chunk(client, chunk, out):
    sem = asyncio.Semaphore(CONC)

    async def go(pid, nid, region):
        async with sem:
            if tot["usd"] >= MAX_USD or tot["fatal"]:
                return  # left untried: a later run takes it
            try:
                raw, usage, st = await v3.split(client, region)
            except (anthropic.AuthenticationError, anthropic.PermissionDeniedError, anthropic.NotFoundError) as e:
                tot["fatal"] = repr(e)[:300]
                return
            except Exception as e:  # noqa: BLE001 - not cached: tried again next run, never recorded as "no list"
                tot["err"] += 1
                if tot["err"] <= 5:
                    log("error:", repr(e)[:300])
                return
            tot["usd"] += usage.input_tokens * v3.PRICE[0] / 1e6 + usage.output_tokens * v3.PRICE[1] / 1e6
            tot["called"] += 1
            if raw is None:
                out.append((pid, nid, "model_stop", [], None, None))
            else:
                out.append((pid, nid) + judge_status(region, raw))

    await asyncio.gather(*(go(*r) for r in chunk))


def run_chunk(client_box, chunk):
    out, box = [], {}

    def runner():
        try:
            if "c" not in client_box:
                client_box["c"] = anthropic.AsyncAnthropic(api_key=key, max_retries=4, timeout=300.0)
            asyncio.run(split_chunk(client_box["c"], chunk, out))
        except Exception as e:  # noqa: BLE001
            box["e"] = e
        finally:
            client_box.pop("c", None)  # a client is bound to the loop that made it

    th = threading.Thread(target=runner)  # the Databricks driver may already run an event loop
    th.start()
    th.join()
    if "e" in box:
        raise box["e"]
    return out


def flush(rows):
    """Append a chunk's results to the cache (live runs) and to this run's model table (all runs)."""
    if not rows:
        return
    spark.createDataFrame(rows, schema).createOrReplaceTempView("chunk_rows")
    spark.sql(f"INSERT INTO {MODEL} SELECT * FROM chunk_rows")
    if not DRY:
        spark.sql(f"""INSERT INTO {CACHE} SELECT pid, native_id, status, refs, n_model, n_unfound, '{v3.VERSION}',
          '{RUN_ID}', current_timestamp() FROM chunk_rows""")
    for r in rows:
        tot["statuses"][r[2]] = tot["statuses"].get(r[2], 0) + 1


client_box, chunk, sent = {}, [], 0
for r in spark.sql(f"SELECT pid, native_id, region FROM {TODO} WHERE region IS NOT NULL "
                   "ORDER BY created_date, pid").toLocalIterator():
    chunk.append((r["pid"], r["native_id"], r["region"]))
    if len(chunk) == CHUNK:
        flush(run_chunk(client_box, chunk))
        sent += len(chunk)
        chunk = []
        log(f"  {sent:,}/{tc['regions']:,} regions, ${tot['usd']:.2f}, errors {tot['err']}, {tot['statuses']}")
        if tot["usd"] >= MAX_USD or tot["fatal"] or (tot["called"] >= 200 and tot["err"] > 0.2 * tot["called"]):
            break
if chunk and tot["usd"] < MAX_USD and not tot["fatal"]:
    flush(run_chunk(client_box, chunk))
if not DRY:  # parses whose TEI holds no bibliography region: final, no model call
    spark.sql(f"""INSERT INTO {CACHE} SELECT pid, native_id, 'no_region', array(), NULL, NULL, '{v3.VERSION}',
      '{RUN_ID}', current_timestamp() FROM {TODO} WHERE has_xml AND region IS NULL""")
log(f"model: {tot['called']:,} calls, ${tot['usd']:.2f}, errors {tot['err']}, statuses {tot['statuses']}")
if tot["fatal"]:
    raise SystemExit(f"model calls refused, run stopped (results so far are cached): {tot['fatal']}")
if tot["called"] >= 200 and tot["err"] > 0.2 * tot["called"]:
    raise SystemExit(f"{tot['err']} of {tot['called'] + tot['err']} model calls failed: run stopped "
                     "(results so far are cached; the rest are tried next run)")

# ---- 5. the write set: parses that fired before (no model call) + this run's fires ----
spark.sql(f"""CREATE OR REPLACE TABLE {APPLY} AS
  SELECT c.native_id, c.pid AS fallback_pid, {ref_structs('c.cached_refs')} AS new_references, 'cache' AS source,
         '{RUN_ID}' AS run_tag
  FROM {CAND} c WHERE c.cached_status = 'fire'
  UNION ALL
  SELECT m.native_id, m.pid, {ref_structs('m.refs')}, 'model', '{RUN_ID}'
  FROM {MODEL} m JOIN {CAND} c ON c.native_id = m.native_id AND c.pid = m.pid
  WHERE m.status = 'fire'""")
ap = one(f"""SELECT count(*) AS n, count(DISTINCT native_id) AS urls, count_if(source = 'cache') AS cache,
  count_if(source = 'model') AS model, coalesce(sum(size(new_references)), 0) AS strings FROM {APPLY}""").asDict()
log(f"write set: {ap}")
if ap["n"] != ap["urls"]:
    raise SystemExit(f"write set holds {ap['n'] - ap['urls']} duplicate urls: nothing written")
if ap["n"] > MAX_APPLY:
    raise SystemExit(f"write set {ap['n']:,} rows is over --max-apply {MAX_APPLY:,}: nothing written (pre-clear first)")
written, merge_version = 0, None
if not DRY and ap["n"]:
    spark.sql(f"""MERGE INTO {WORKS} t USING {APPLY} s ON t.native_id = s.native_id
      WHEN MATCHED AND (t.references IS NULL OR size(t.references) = 0)
        AND {pid_of('t.ids')} = s.fallback_pid AND s.run_tag = '{RUN_ID}'
      THEN UPDATE SET t.references = s.new_references, t.updated_date = current_date()""")
    written = record_writes()
    merge_version = one(f"SELECT max(merge_version) AS v FROM {WRITES} WHERE run_id = '{RUN_ID}'")["v"]
    if merge_version is None:
        last = spark.sql(f"DESCRIBE HISTORY {WORKS} LIMIT 20").where("operation = 'MERGE'").orderBy(
            "version", ascending=False).first()
        updated = int((last["operationMetrics"] or {}).get("numTargetRowsUpdated", 0) or 0) if last else 0
        if updated:
            raise SystemExit(f"the MERGE changed {updated:,} rows (version {last['version']}) but the ledger found no "
                             "commit of this run: fix RUN_TAG before the next run, then record the writes by hand")
log(f"written {written:,} pdf_works rows (MERGE version {merge_version}) ({time.time() - t0:.0f}s)")

untried = tc["regions"] - sum(tot["statuses"].values())
note = json.dumps({"statuses": tot["statuses"], "write_set": ap, "tei_missing": tc["n"] - tc["xml"]})
spark.sql(f"""INSERT INTO {RUNS} VALUES ('{RUN_ID}', TIMESTAMP'{started.strftime('%Y-%m-%d %H:%M:%S')}',
  current_timestamp(), {counts['candidates']}, {counts['reapply']}, {tc['n']}, {tc['regions']}, {tot['called']},
  {tot['statuses'].get('fire', 0)}, {untried}, {tot['err']}, {written}, {merge_version or 'NULL'}, {tot['usd']:.4f},
  {str(DRY).lower()}, '{note.replace("'", "")}')""")
log(f"done: {note}")
