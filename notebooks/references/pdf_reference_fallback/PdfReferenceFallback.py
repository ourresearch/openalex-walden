"""PDF Reference Fallback (oxjob #2354): reference lists for PDFs whose GROBID parse found none.

GROBID's segmentation model misses reference lists printed under non-English headings (DAFTAR PUSTAKA, Список
литературы, 参考文献 ...), so the parse comes back with an empty listBibl and the work shows no references. For such a
parse this job cuts the text after the last bibliography heading (fallback.py, the region finder) and has Claude Haiku
5.5 split that region into one string per reference; every string must be found in the PDF's own text or it is dropped
(llm_split_v3.py: v3, frozen 28 Nov 2026 after the job's pre-registered tests). The strings go into
openalex.pdf.pdf_works.references (raw only); the next End 2 End files them and the nightly matcher links them.
The 29 Nov 2026 backfill wrote 1,074,431 rows this way; this job keeps new and re-parsed PDFs covered.

Each run reads the current state (no watermark), so a parse that can't be tried today is looked at again next run:
  1. Candidates: pdf_works rows with a parse and an empty list whose parse is under --max-age-days old (parse date), or
     whose parse fired before.
  2. The cache (openalex.pdf.pdf_reference_fallback: one row per parse tried, latest wins) decides:
     - the parse fired before for this url: its list is written again, no model call (a row re-ingested with an empty
       list, a full refresh of PDF_Ingest_DLT, a run that died after its model calls); another url sharing that parse
       id is left alone;
     - the parse was tried with a final outcome (no_region, no_fire, model_stop, held_*, reverted): skipped;
     - otherwise the parse is new, and is tried when its work (by its DOI / repository id, as CreateSuperLocations
       attaches PDF rows) holds no reference list. One that can't be tried now (no work yet; a list the coming night
       drops, as after a re-parse of a url this job filled; TEI not found; budget reached; API error) stays untried.
       Parses still untried at --max-age-days are dropped: the run's `aging_out` count says how many regions that is.
  3. New parses, oldest first: the region UDF over their TEI (openalex.pdf.pdf_reference_fallback_region,
     region_udf.sql); then Haiku on each region in chunks, each chunk's results appended to the cache at once, until
     --max-usd (soft: sending stops there; calls in flight finish). Statuses: fire | no_region | no_fire | model_stop |
     held_long (a string of 1,000+ chars: judged 29 Nov, body text crept in) | held_guard (the text guard dropped over
     30% of the model's strings: mostly right-to-left lists). Failed calls are not cached. Refused calls (auth) or
     failures over 20% of attempts stop the model step; the cached lists are still written, then the run fails.
  4. One MERGE into pdf_works: rows whose current parse is the cached one and whose list is still empty take the list.
     The rows it may write are put in openalex.pdf.pdf_reference_fallback_writes first (write-ahead ledger);
     revert_run.sql restores a row only while it still holds that list on that parse.
  More than --max-apply rows to write (a full refresh of PDF_Ingest_DLT leaves ~1M cached lists to write again) fails the
  run before any write, every day, until someone pre-clears the night (preclear_e2e.py) and runs it with a higher cap.

    argv: [--dry-run 0|1] [--max-usd 60] [--max-apply 400000] [--concurrency 48] [--max-age-days 21] [--limit N]
    A dry run writes nothing to pdf_works, the cache, the ledger or the runs table; its scratch tables end in _dry; it
    calls the model for at most $5 (results in pdf_reference_fallback_model_rows_dry).
Revert: pause the job (YAML), then revert_run.sql for a run id (or all runs).
"""
import asyncio, json, os, sys, threading, time, uuid
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
sys.path.insert(0, HERE)
import llm_split_v3 as v3  # noqa: E402  (imports fallback.py from the same folder)


def arg(k, d):
    return next((sys.argv[i + 1] for i, x in enumerate(sys.argv) if x == k and i + 1 < len(sys.argv)), d)


DRY = arg("--dry-run", "0") in ("1", "true", "True")
MAX_USD = min(float(arg("--max-usd", 60)), 5.0) if DRY else float(arg("--max-usd", 60))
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
S = "_dry" if DRY else ""
CAND = f"{P}.pdf_reference_fallback_cand{S}"          # this run's candidates with their cache state
PARSES = f"{P}.pdf_reference_fallback_parses{S}"      # this run's new parses whose work holds no list
TODO = f"{P}.pdf_reference_fallback_todo{S}"          # the same with their TEI region, in model order
MODEL = f"{P}.pdf_reference_fallback_model_rows{S}"   # this run's model results
APPLY = f"{P}.pdf_reference_fallback_apply{S}"        # this run's write set
REGION_UDF = f"{P}.pdf_reference_fallback_region"
LISTS = "openalex.works.work_reference_lists_current"
RETRY = ("error", "deferred")  # statuses a later run tries again
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6] + S

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

spark = SparkSession.builder.getOrCreate()


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def one(sql):
    return spark.sql(sql).first()


def pid_of(ids):
    # get(): NULL, not an error, on rows with no parse (Spark may evaluate this before the filter that drops them)
    return f"regexp_replace(get(filter({ids}, x -> x.namespace = 'docs.parsed-pdf'), 0).id, '\\\\.xml\\\\.gz$', '')"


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
  aging_out BIGINT, errors BIGINT, written BIGINT, usd DOUBLE, status STRING, note STRING)
  COMMENT 'oxjob #2354: one row per PDF reference fallback run that reached its write step'""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {WRITES} (run_id STRING, native_id STRING, pid STRING,
  new_references ARRAY<STRUCT<doi: STRING, pmid: STRING, arxiv: STRING, title: STRING, authors: STRING, year: STRING,
  raw: STRING>>, old_is_null BOOLEAN, written_at TIMESTAMP)
  COMMENT 'oxjob #2354: pdf_works rows each fallback run may have written (written before its MERGE; revert_run.sql)'""")

t0 = time.time()
started = datetime.now(timezone.utc)
log(f"run {RUN_ID} dry_run={DRY} max_usd={MAX_USD} max_apply={MAX_APPLY} max_age={MAX_AGE}")

# ---- 1-2. candidates and their cache state ----
spark.sql(f"""CREATE OR REPLACE TABLE {CAND} AS
  WITH fired AS (SELECT DISTINCT pid, native_id FROM {CACHE} WHERE status = 'fire'),
  cand AS (
    SELECT native_id, {pid_of('ids')} AS pid, created_date, references IS NULL AS old_is_null, ids
    FROM {WORKS}
    WHERE (references IS NULL OR size(references) = 0) AND exists(ids, x -> x.namespace = 'docs.parsed-pdf')
      AND (created_date >= date_sub(current_date(), {MAX_AGE}) OR {pid_of('ids')} IN (SELECT pid FROM fired))
  ), latest AS (
    SELECT pid, status, refs FROM (
      SELECT pid, status, refs, row_number() OVER (PARTITION BY pid ORDER BY created_at DESC, status) AS rn
      FROM {CACHE} WHERE pid IN (SELECT pid FROM cand)) WHERE rn = 1
  )
  -- a cached list is written again only on the url it was made for: other urls can share a parse id
  SELECT c.*, l.status AS cached_status, l.refs AS cached_refs, f.pid IS NOT NULL AS fired_here
  FROM cand c LEFT JOIN latest l ON l.pid = c.pid LEFT JOIN fired f ON f.pid = c.pid AND f.native_id = c.native_id""")
counts = one(f"""SELECT count(*) AS candidates, count_if(cached_status = 'fire' AND fired_here) AS reapply,
    count_if((cached_status IS NULL OR cached_status IN {RETRY}) AND created_date >= date_sub(current_date(), {MAX_AGE}))
      AS untried_recent
  FROM {CAND}""").asDict()
log(f"candidates {counts} ({time.time() - t0:.0f}s)")
if counts["reapply"] > MAX_APPLY:
    raise SystemExit(f"{counts['reapply']:,} rows would take a cached list again, over --max-apply {MAX_APPLY:,}: "
                     "nothing written. A run this big (a full refresh of PDF_Ingest_DLT?) re-stamps works past the "
                     "nightly Guardrails line: pre-clear the night (preclear_e2e.py), then run with a higher --max-apply.")

# ---- 3. new parses whose work holds no reference list, their TEI and region, in model order ----
lim = f" LIMIT {LIMIT}" if LIMIT else ""
spark.sql(f"""CREATE OR REPLACE TABLE {PARSES} AS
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
  SELECT n.native_id, n.pid, w.work_id, n.created_date
  FROM n JOIN w ON w.native_id = n.native_id
  WHERE w.work_id IS NOT NULL AND NOT w.work_has_list
  ORDER BY n.created_date, n.pid{lim}""")
spark.sql(f"""CREATE OR REPLACE TABLE {TODO} AS
  SELECT n.*, g.xml_content IS NOT NULL AS has_xml, {REGION_UDF}(g.xml_content) AS region,
         row_number() OVER (ORDER BY n.created_date, n.pid) AS rn
  FROM {PARSES} n
  LEFT JOIN (
    SELECT id, xml_content FROM openalex.pdf.grobid_processing_results
    WHERE created_date >= date_sub(current_date(), {MAX_AGE + 7}) AND id IN (SELECT pid FROM {PARSES})
    QUALIFY row_number() OVER (PARTITION BY id ORDER BY created_date DESC) = 1
  ) g ON g.id = n.pid""")
tc = one(f"SELECT count(*) AS n, count_if(has_xml) AS xml, count(region) AS regions FROM {TODO}").asDict()
log(f"new parses {tc['n']:,} (work holds no list, parse under {MAX_AGE} days); TEI found {tc['xml']:,}; "
    f"regions {tc['regions']:,} ({time.time() - t0:.0f}s)")
if tc["xml"] >= 1000 and tc["regions"] < 0.005 * tc["xml"]:
    raise SystemExit(f"regions on {tc['regions']} of {tc['xml']:,} TEIs (normally ~7%): did the TEI format change? "
                     "Nothing cached or written.")

# ---- 4. Haiku on each region, oldest parse first, results cached chunk by chunk ----
schema = T.StructType([T.StructField("pid", T.StringType()), T.StructField("native_id", T.StringType()),
                       T.StructField("status", T.StringType()), T.StructField("refs", T.ArrayType(T.StringType())),
                       T.StructField("n_model", T.IntegerType()), T.StructField("n_unfound", T.IntegerType())])
spark.sql(f"CREATE OR REPLACE TABLE {MODEL} (pid STRING, native_id STRING, status STRING, refs ARRAY<STRING>, "
          "n_model INT, n_unfound INT)")
tot = {"usd": 0.0, "called": 0, "err": 0, "stop": None, "statuses": {}}


def judge_status(region, raw):
    refs, dropped = v3.finish(region, raw)
    if not refs:
        return "no_fire", [], len(raw), dropped
    if any(len(r) >= 1000 for r in refs):
        return "held_long", refs, len(raw), dropped
    if raw and dropped / len(raw) > 0.3:
        return "held_guard", refs, len(raw), dropped
    return "fire", refs, len(raw), dropped


def failing():
    attempts = tot["called"] + tot["err"]
    return (attempts >= 50 and tot["err"] > 0.2 * attempts) or (tot["err"] >= 20 and tot["called"] == 0)


async def split_chunk(key, chunk, out):
    import anthropic
    sem = asyncio.Semaphore(CONC)
    async with anthropic.AsyncAnthropic(api_key=key, max_retries=4, timeout=300.0) as client:

        async def go(pid, nid, region):
            async with sem:
                if tot["usd"] >= MAX_USD or tot["stop"]:
                    return  # left untried: a later run takes it
                try:
                    raw, usage, st = await v3.split(client, region)
                except (anthropic.AuthenticationError, anthropic.PermissionDeniedError, anthropic.NotFoundError) as e:
                    tot["stop"] = "refused: " + repr(e)[:300]
                    return
                except Exception as e:  # noqa: BLE001 - not cached: tried again next run, never recorded as "no list"
                    tot["err"] += 1
                    if tot["err"] <= 5:
                        log("error:", repr(e)[:300])
                    if failing():
                        tot["stop"] = f"{tot['err']} of {tot['called'] + tot['err']} model calls failed"
                    return
                tot["usd"] += usage.input_tokens * v3.PRICE[0] / 1e6 + usage.output_tokens * v3.PRICE[1] / 1e6
                tot["called"] += 1
                out.append((pid, nid, "model_stop", [], None, None) if raw is None
                           else (pid, nid) + judge_status(region, raw))

        await asyncio.gather(*(go(*r) for r in chunk))


def run_chunk(key, chunk):
    out, box = [], {}

    def runner():
        try:
            asyncio.run(split_chunk(key, chunk, out))
        except Exception as e:  # noqa: BLE001
            box["e"] = e

    th = threading.Thread(target=runner)  # the Databricks driver may already run an event loop
    th.start()
    th.join()
    if "e" in box:
        tot["stop"] = tot["stop"] or "chunk failed: " + repr(box["e"])[:300]
    return out


def flush(rows):
    """Append a chunk's results to this run's model table and (live runs) to the cache."""
    if not rows:
        return
    spark.createDataFrame(rows, schema).createOrReplaceTempView("chunk_rows")
    spark.sql(f"INSERT INTO {MODEL} SELECT * FROM chunk_rows")
    if not DRY:
        spark.sql(f"""INSERT INTO {CACHE} SELECT pid, native_id, status, refs, n_model, n_unfound, '{v3.VERSION}',
          '{RUN_ID}', current_timestamp() FROM chunk_rows""")
    for r in rows:
        tot["statuses"][r[2]] = tot["statuses"].get(r[2], 0) + 1


if tc["regions"]:
    try:
        from databricks.sdk.runtime import dbutils  # serverless and classic
        key = dbutils.secrets.get("anthropic", "api_key")
    except Exception:  # noqa: BLE001
        from pyspark.dbutils import DBUtils
        key = DBUtils(spark).secrets.get("anthropic", "api_key")
    lo = 0
    while lo < tc["n"] and tot["usd"] < MAX_USD and not tot["stop"]:
        rows = spark.sql(f"SELECT pid, native_id, region FROM {TODO} WHERE region IS NOT NULL "
                         f"AND rn > {lo} AND rn <= {lo + 5 * CHUNK}").collect()
        lo += 5 * CHUNK
        for i in range(0, len(rows), CHUNK):
            if tot["usd"] >= MAX_USD or tot["stop"]:
                break
            flush(run_chunk(key, [(r["pid"], r["native_id"], r["region"]) for r in rows[i:i + CHUNK]]))
            log(f"  ${tot['usd']:.2f}, called {tot['called']:,}, errors {tot['err']}, {tot['statuses']}")
if not DRY:  # parses whose TEI holds no bibliography region: final, no model call
    spark.sql(f"""INSERT INTO {CACHE} SELECT pid, native_id, 'no_region', array(), NULL, NULL, '{v3.VERSION}',
      '{RUN_ID}', current_timestamp() FROM {TODO} WHERE has_xml AND region IS NULL""")
log(f"model: {tot['called']:,} calls, ${tot['usd']:.2f}, errors {tot['err']}, statuses {tot['statuses']}, "
    f"stopped: {tot['stop']}")

# ---- 5. the write set: parses that fired before (no model call) + this run's fires; ledger first, then one MERGE ----
spark.sql(f"""CREATE OR REPLACE TABLE {APPLY} AS
  SELECT c.native_id, c.pid, c.old_is_null, {ref_structs('c.cached_refs')} AS new_references, 'cache' AS source
  FROM {CAND} c WHERE c.cached_status = 'fire' AND c.fired_here
  UNION ALL
  SELECT m.native_id, m.pid, c.old_is_null, {ref_structs('m.refs')}, 'model'
  FROM {MODEL} m JOIN {CAND} c ON c.native_id = m.native_id AND c.pid = m.pid
  WHERE m.status = 'fire'""")
ap = one(f"""SELECT count(*) AS n, count(DISTINCT native_id) AS urls, count_if(source = 'cache') AS cache,
  count_if(source = 'model') AS model, coalesce(sum(size(new_references)), 0) AS strings FROM {APPLY}""").asDict()
log(f"write set: {ap}")
if ap["n"] != ap["urls"]:
    raise SystemExit(f"write set holds {ap['n'] - ap['urls']} duplicate urls: nothing written")
if ap["n"] > MAX_APPLY:
    raise SystemExit(f"write set {ap['n']:,} rows is over --max-apply {MAX_APPLY:,}: nothing written (pre-clear first)")
written = 0
if not DRY and ap["n"]:
    spark.sql(f"""INSERT INTO {WRITES}
      SELECT '{RUN_ID}', native_id, pid, new_references, old_is_null, current_timestamp() FROM {APPLY}""")
    spark.sql(f"""MERGE INTO {WORKS} t USING {APPLY} s ON t.native_id = s.native_id
      WHEN MATCHED AND (t.references IS NULL OR size(t.references) = 0) AND {pid_of('t.ids')} = s.pid
      THEN UPDATE SET t.references = s.new_references, t.updated_date = current_date()""")
    written = one(f"""SELECT count(*) AS n FROM {APPLY} s JOIN {WORKS} t ON t.native_id = s.native_id
      WHERE t.references <=> s.new_references AND {pid_of('t.ids')} = s.pid""")["n"]
log(f"pdf_works rows holding this run's lists: {written:,} ({time.time() - t0:.0f}s)")

untried = tc["regions"] - sum(tot["statuses"].values())
aging_out = one(f"""SELECT count(*) AS n FROM {TODO} t LEFT ANTI JOIN {MODEL} m ON m.pid = t.pid
  WHERE t.region IS NOT NULL AND t.created_date <= date_sub(current_date(), {MAX_AGE - 1})""")["n"]
note = json.dumps({"statuses": tot["statuses"], "write_set": ap, "tei_missing": tc["n"] - tc["xml"],
                   "stopped": tot["stop"]})
if not DRY:
    spark.sql(f"""INSERT INTO {RUNS} VALUES ('{RUN_ID}', TIMESTAMP'{started.strftime('%Y-%m-%d %H:%M:%S')}',
      current_timestamp(), {counts['candidates']}, {counts['reapply']}, {tc['n']}, {tc['regions']}, {tot['called']},
      {tot['statuses'].get('fire', 0)}, {untried}, {aging_out}, {tot['err']}, {written},
      {tot['usd']:.4f}, '{'failed' if tot['stop'] else 'ok'}', '{note.replace("'", "")}')""")
log(f"done: {note}")
if tot["stop"]:
    raise SystemExit(f"model step stopped ({tot['stop']}); cached lists were written; the rest are tried next run")
