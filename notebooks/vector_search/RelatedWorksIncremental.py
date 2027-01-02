# Databricks notebook source
# MAGIC %md
# MAGIC # Related works for new and re-embedded works (nightly, oxjob #1648)
# MAGIC
# MAGIC Gives every work that has a Qwen3 vector but no related works (new works, ~120K a day) its list. It can also recompute
# MAGIC the lists of works whose vector changed since their list was made (re-embedded after a title / abstract / venue change),
# MAGIC up to `reembed_cap` a night, oldest first; that is off (0) because it measured no better than the lists they have. Runs in `jobs/embed_qwen3_nightly.yaml` right after the embed task, so the
# MAGIC next Walden End 2 End (`CreateWorksEnriched` reads `openalex.works.work_related_works`) serves the lists.
# MAGIC
# MAGIC In-run (oxjob #2937): Walden End 2 End also runs that job after Works_Base (task Vectors) with `works_table` =
# MAGIC `openalex_works_base`, tonight's build (type, retraction, title and venue as the table it publishes), so tonight's new
# MAGIC works are served with their lists on their first day; the 15:00 UTC run then finds them done.
# MAGIC
# MAGIC Same method and policy as the 27 Oct backfill (policy v1.2): the 10 nearest works by cosine on the Qwen3 vector; never
# MAGIC paratext / erratum / retraction / peer-review / book-review / libguides / supplementary-materials or a retracted work;
# MAGIC never the work's own title and no title twice; paper-like works get paper-like works only; other works at most 3 from
# MAGIC their own venue. Lists can be shorter than 10 or empty.
# MAGIC
# MAGIC How (IVF, no GPU, no external index): `openalex.vector_search.work_vectors_ivf` holds every work's vector (float16)
# MAGIC tagged with one of 131,072 lists (k-means centroids in the volume, from the backfill; `BuildRelatedWorksIvf`).
# MAGIC 1. Queries: the night's works; each gets its 64 nearest lists (`nprobe`) from the centroids, on the driver.
# MAGIC 2. Their vectors are appended to the vector table first (so tonight's new works can find each other).
# MAGIC 3. One scan of the vector table (`mapInArrow`): each list's rows are scored exactly against the queries that probe it.
# MAGIC    A random `exact_sample` of queries is also scored against every row: the exact top 10 gives tonight's recall@10.
# MAGIC 4. The best 64 per query, checked against `openalex_works` as it is now (live, type, retracted, title, venue),
# MAGIC    then policy v1.2 -> 10. Fails before writing if recall@10 < `min_recall`.
# MAGIC 5. MERGE into `work_related_works` (`mode=write`); `mode=dry_run` stops at the staging table.
# MAGIC
# MAGIC Each work whose list lands takes one `updated_date` stamp in the next End 2 End (related_works is in the content hash).
# MAGIC Idempotent: a failed run is re-run; the vector append skips rows already there.

# COMMAND ----------

dbutils.widgets.text("mode", "write")               # write | dry_run
dbutils.widgets.text("reembed_cap", "0")            # re-embedded works per night (new works are never capped). 0 by default:
                                                    # on 300 re-embedded works (29 Oct, blind paired judge) the list from the new
                                                    # vector graded 1.96 vs 1.99 for the list they have (diff -0.02, 95% -0.09 to
                                                    # +0.04): every list would change and re-stamp for no measurable gain
dbutils.widgets.text("max_queries", "3000000")      # guardrail: refuse an absurd night before scanning (cap_queries: a cap)
dbutils.widgets.text("cap_queries", "false")        # oxjob #2937: true = take max_queries new works (with an abstract first, then newest) and
                                                    # leave the rest for the next run, instead of refusing. The job passes true:
                                                    # the in-run task must end in time, and the 15:00 UTC run refused night 12-06's
                                                    # 3.26M-work bulk night outright (3,260,001 > 3M) and then every night after it
dbutils.widgets.text("nprobe", "64")                # lists searched per work. 32 until 21 Dec 2026 (oxjob #2937): night 12-21's 728K new works
                                                    # were 90% Airiti (short Chinese titles, no abstract), whose neighbours lie in more
                                                    # lists: recall 0.8395, nothing written. On the stored samples of nights 12-16 to
                                                    # 12-21, 32 -> 64 lists: Airiti 0.826 -> 0.885, title only 0.859 -> 0.905, with an
                                                    # abstract 0.934 -> 0.960
dbutils.widgets.text("exact_sample", "200")         # queries also searched exactly, for tonight's recall@10
dbutils.widgets.text("min_recall", "0.85")          # recall counting ties (step 5). Dry run 29 Oct: 0.927 on 2,000 (backfill r2 GPU, 8-bit codes: 0.823);
                                                    # a 200-query sample moves ~0.015, so 0.85 trips only on a real fault
dbutils.widgets.text("append_vectors", "true")
dbutils.widgets.text("works_table", "openalex.works.openalex_works")   # oxjob #2937: the End 2 End's task Vectors
                                                    # passes openalex.works.openalex_works_base (tonight's build)
dbutils.widgets.text("redo_table", "")              # oxjob #3901: recompute only these works (a table with a work_id column), where their
                                                    # vector is newer than their list, and no new works. Their old vectors leave the
                                                    # vector table, so they also stop being found under their old subject
dbutils.widgets.text("staging_suffix", "")          # oxjob #3901: a redo or test run keeps its own staging tables, so it can't collide with the nightly
dbutils.widgets.text("check_sample", "0")           # tests only: recompute this many backfill works (never written) and
                                                    # report how many of their 10 match the backfill's list

MODE = dbutils.widgets.get("mode")
assert MODE in ("write", "dry_run"), MODE
REEMBED_CAP = int(dbutils.widgets.get("reembed_cap"))
MAX_QUERIES = int(dbutils.widgets.get("max_queries"))
CAP_QUERIES = dbutils.widgets.get("cap_queries").strip() == "true"
# oxjob #2937: under the cap, works with an abstract go first, then the newest. Night 12-08 (1,222,318 new works, cap 750K)
# took the newest ids, mostly title-only records, and left 280,877 of 442,858 new works with an abstract for the next run.
NEW_CAP = f"ORDER BY COALESCE(w.has_abstract, false) DESC, ev.work_id DESC LIMIT {MAX_QUERIES}" if CAP_QUERIES else ""
NPROBE = int(dbutils.widgets.get("nprobe"))
N_EXACT = int(dbutils.widgets.get("exact_sample"))
MIN_RECALL = float(dbutils.widgets.get("min_recall"))
APPEND = dbutils.widgets.get("append_vectors").lower() == "true"
N_CHECK = int(dbutils.widgets.get("check_sample"))
REDO = dbutils.widgets.get("redo_table").strip()
SUFFIX = dbutils.widgets.get("staging_suffix").strip()
assert not REDO or (REDO.count(".") == 2 and " " not in REDO and SUFFIX), "redo_table: catalog.schema.table, with a staging_suffix"
REDO_SEMI = f"LEFT SEMI JOIN {REDO} x ON CAST(x.work_id AS BIGINT) = ev.work_id" if REDO else ""
if REDO:
    REEMBED_CAP, NEW_CAP = MAX_QUERIES + 1, "LIMIT 0"     # one over the cap, so the guardrail below refuses a table that is too big
BACKFILL_ALGO, BACKFILL_VEC_AT = "qwen3-knn-v1.2", "2026-10-27 16:20:00"   # the 27 Oct backfill and its vectors' time

E = "openalex.vector_search.work_embeddings_qwen3"
W = dbutils.widgets.get("works_table").strip()
assert W.count(".") == 2 and " " not in W, W
R = "openalex.works.work_related_works"
B = "openalex.vector_search.work_vectors_ivf"
QT = "openalex.vector_search.related_works_nightly_queries" + SUFFIX
PARTS = "openalex.vector_search.related_works_nightly_parts" + SUFFIX
OUT = "openalex.vector_search.related_works_nightly_out" + SUFFIX
LOG = "openalex.vector_search.related_works_nightly_log"
VOL = "/Volumes/openalex/vector_search/related_works_ivf"
ALGO = "qwen3-knn-v1.2-ivf-nightly"
D, NLIST, LISTS_PER_GROUP, K_LIST, POOL, K_EXACT, KEEP, VENUE_CAP = 1024, 131072, 128, 48, 64, 16, 10, 3
PAPERLIKE = ['article', 'review', 'book-chapter', 'book', 'preprint', 'dissertation', 'conference-paper', 'conference-abstract',
             'letter', 'editorial', 'report', 'data-paper', 'software-paper', 'standard', 'reference-entry']
JUNK = ['paratext', 'erratum', 'retraction', 'peer-review', 'book-review', 'libguides', 'supplementary-materials']
# the backfill export's title key (q_full_export.sql): Unicode letters and digits only, lower case; empty -> NULL (never equal)
TITLE_H = r"""CAST(CASE WHEN length(regexp_replace(lower({t}), '[^\\p{{L}}\\p{{N}}]+', '')) > 0
  THEN xxhash64(regexp_replace(lower({t}), '[^\\p{{L}}\\p{{N}}]+', '')) END AS STRING)"""   # string: pandas keeps it exact

import json, os, time, uuid
from concurrent.futures import ThreadPoolExecutor
import numpy as np
import pandas as pd
from pyspark.sql import functions as F

RUN_ID = time.strftime("%Y%m%dT%H%M%S", time.gmtime()) + "-" + uuid.uuid4().hex[:6]
RUN = f"{VOL}/runs/{RUN_ID}"
os.makedirs(RUN, exist_ok=True)
stats = {"run_id": RUN_ID, "mode": MODE, "nprobe": NPROBE, "reembed_cap": REEMBED_CAP, "works_table": W,
         "max_queries": MAX_QUERIES, "cap_queries": CAP_QUERIES, "redo_table": REDO}
T0 = time.time()
def step(msg):
    print(f"+{time.time() - T0:7.0f}s {msg}", flush=True)
step(f"run {RUN_ID} mode={MODE} reembed_cap={REEMBED_CAP:,} nprobe={NPROBE} exact_sample={N_EXACT}")

# COMMAND ----------

# 1. Queries: works with a vector and no list, then re-embedded works (vector newer than their list), capped, oldest first.
@F.pandas_udf("binary")
def fp16b(s: pd.Series) -> pd.Series:
    return pd.Series([None if x is None else np.asarray(x, dtype=np.float16).tobytes() for x in s])
spark.udf.register("rw_fp16b", fp16b)

# Pick the ids first from (work_id, embedded_at) only; then read just those vectors, from files embedded since the oldest
# pick (data skipping on embedded_at), never the whole 1.9 TB table.
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW rw_pick AS
WITH ev AS (SELECT CAST(work_id AS BIGINT) AS work_id, embedded_at FROM {E}),
new AS (
  SELECT ev.work_id, ev.embedded_at, 'new' AS reason
  FROM ev JOIN {W} w ON w.id = ev.work_id
  LEFT ANTI JOIN {R} r ON r.work_id = ev.work_id
  {NEW_CAP}
),
re AS (
  SELECT ev.work_id, ev.embedded_at, 'reembed' AS reason
  FROM ev JOIN {R} r ON r.work_id = ev.work_id
  JOIN {W} w ON w.id = ev.work_id
  {REDO_SEMI}
  WHERE ev.embedded_at > r.computed_at
  ORDER BY ev.embedded_at, ev.work_id
  LIMIT {REEMBED_CAP}
)
SELECT * FROM new UNION ALL SELECT * FROM re
""")
spark.sql("CACHE TABLE rw_pick_c AS SELECT * FROM rw_pick")
lo = spark.sql("SELECT MIN(embedded_at) m, COUNT(*) n FROM rw_pick_c").first()
step(f"picked {lo.n:,} ids; oldest vector {lo.m}")
lo_ts = (lo.m or __import__("datetime").datetime(2100, 1, 1)).strftime("%Y-%m-%d %H:%M:%S.%f")
# check rows (tests): backfill works whose vector is the one the backfill used, read from the vector table's own copy
# (16 list groups only, so partition pruning keeps the read small); staged, never appended or written
check_sql = "" if N_CHECK <= 0 else f"""
  UNION ALL
  SELECT * FROM (
    SELECT b.work_id, 'check' AS reason, b.vec_at AS embedded_at, b.v
    FROM {B} b JOIN {R} r ON r.work_id = b.work_id
    WHERE b.lg IN ({",".join(str(x) for x in range(0, 1024, 64))}) AND b.vec_at = TIMESTAMP '{BACKFILL_VEC_AT}'
      AND r.algorithm = '{BACKFILL_ALGO}' AND pmod(xxhash64(b.work_id, 1648), 1000) < 2
    ORDER BY xxhash64(b.work_id, 16481) LIMIT {N_CHECK})"""
spark.sql(f"""
CREATE OR REPLACE TABLE {QT} AS
WITH q AS (
  SELECT p.work_id, p.reason, p.embedded_at, rw_fp16b(e.embedding) AS v
  FROM rw_pick_c p
  JOIN (SELECT CAST(work_id AS BIGINT) AS work_id, embedding, embedded_at FROM {E}
        WHERE embedded_at >= TIMESTAMP '{lo_ts}') e ON e.work_id = p.work_id AND e.embedded_at = p.embedded_at
  {check_sql}
)
SELECT CAST(ROW_NUMBER() OVER (ORDER BY q.reason, q.work_id) - 1 AS INT) AS qi, q.work_id, q.reason, q.embedded_at, q.v,
       w.type, COALESCE(w.is_retracted, false) AS is_retracted
FROM q JOIN {W} w ON w.id = q.work_id
""")
cnt = {r.reason: r.n for r in spark.sql(f"SELECT reason, COUNT(*) n FROM {QT} GROUP BY 1").collect()}
NQ = sum(cnt.values())
stats.update({"n_new": cnt.get("new", 0), "n_reembed": cnt.get("reembed", 0), "n_check": cnt.get("check", 0), "n_queries": NQ})
step(f"queries: {NQ:,} ({cnt})")
if CAP_QUERIES and cnt.get("new", 0) >= MAX_QUERIES:
    step(f"capped at {MAX_QUERIES:,} new works (with an abstract first, then newest); the rest wait for the next run")
if (REDO or not CAP_QUERIES) and NQ > MAX_QUERIES:
    raise RuntimeError(f"{NQ:,} queries > max_queries={MAX_QUERIES:,}: refusing unattended; re-run with a larger max_queries if intended")

# COMMAND ----------

def finish(note):
    stats["note"] = note
    stats["minutes"] = round((time.time() - T0) / 60, 1)
    row = spark.createDataFrame([(RUN_ID, MODE, json.dumps(stats))], "run_id string, mode string, stats string") \
        .withColumn("logged_at", F.current_timestamp())
    row.write.mode("append").saveAsTable(LOG)
    step(f"logged: {note}")

if NQ == 0:
    finish("no queries")
    dbutils.notebook.exit("no queries")

# COMMAND ----------

# 2. Probe lists on the driver: each query's NPROBE nearest centroids (inner product; vectors and centroids are unit length).
qp = spark.table(QT).select("qi", "work_id", "v", "type").toPandas().sort_values("qi")
assert (qp.qi.values == np.arange(NQ)).all()
Q16 = np.frombuffer(b"".join(qp.v.values), dtype=np.float16).reshape(NQ, D)
qwid = qp.work_id.values.astype(np.int64)
qpaper = qp.type.isin(PAPERLIKE).values
cent = np.load(f"{VOL}/centroids.npy")
assert cent.shape == (NLIST, D)
probes = np.empty((NQ, NPROBE), dtype=np.int32)
def nearest_lists(sc):
    p = np.argpartition(-sc, NPROBE - 1, axis=1)[:, :NPROBE]
    o = np.argsort(-np.take_along_axis(sc, p, axis=1), axis=1)
    return np.take_along_axis(p, o, axis=1)                      # column 0 = the nearest list (where the work is filed)
# the picking runs on all cores (numpy releases the GIL); this step took 22 of night 12-21's 34 min, mostly picking on one (oxjob #2937)
with ThreadPoolExecutor(os.cpu_count()) as ex:
    for i in range(0, NQ, 4096):
        sc = np.asarray(Q16[i:i + 4096], dtype=np.float32) @ cent.T
        probes[i:i + 4096] = np.concatenate(list(ex.map(nearest_lists, np.array_split(sc, os.cpu_count()))))
del sc
flat_l = probes.ravel()
flat_q = np.repeat(np.arange(NQ, dtype=np.int32), NPROBE)
o = np.argsort(flat_l, kind="stable")
qix = flat_q[o]
ptr = np.searchsorted(flat_l[o], np.arange(NLIST + 1)).astype(np.int64)
rng = np.random.default_rng(int(RUN_ID[:8]))
S = np.sort(rng.choice(NQ, min(N_EXACT, NQ), replace=False)).astype(np.int64)
for name, arr in (("q", Q16), ("qwid", qwid), ("qpaper", qpaper), ("qix", qix), ("ptr", ptr), ("s", S)):
    np.save(f"{RUN}/{name}.npy", arr)
step(f"probes done; {len(S)} exact-sample queries; files in {RUN}")

# COMMAND ----------

# 3. File tonight's vectors in the table before the scan (skip rows already filed: re-runs are idempotent).
if APPEND:
    spark.createDataFrame(pd.DataFrame({"qi": np.arange(NQ, dtype=np.int32), "list_id": probes[:, 0]})) \
        .createOrReplaceTempView("rw_home")
    before = spark.table(B).count()
    spark.sql(f"""
INSERT INTO {B} (lg, list_id, work_id, v, type, is_retracted, vec_at)
SELECT CAST(h.list_id DIV {LISTS_PER_GROUP} AS INT), CAST(h.list_id AS INT), q.work_id, q.v, q.type, q.is_retracted, q.embedded_at
FROM (SELECT * FROM {QT} WHERE reason <> 'check') q JOIN rw_home h ON h.qi = q.qi
LEFT ANTI JOIN {B} b ON b.work_id = q.work_id AND b.vec_at = q.embedded_at
DISTRIBUTE BY CAST(h.list_id DIV {LISTS_PER_GROUP} AS INT)""")
    stats["appended"] = spark.table(B).count() - before
    step(f"vectors appended: {stats['appended']:,}")
    # oxjob #3901: a recomputed work's older vectors go, so no list finds it under the text it had before
    gone = spark.sql(f"""MERGE INTO {B} b USING (SELECT work_id, embedded_at FROM {QT} WHERE reason = 'reembed') q
      ON b.work_id = q.work_id AND b.vec_at < q.embedded_at WHEN MATCHED THEN DELETE""").first()
    stats["old_vectors_deleted"] = int(gone.num_deleted_rows)
    step(f"older vectors of recomputed works deleted: {stats['old_vectors_deleted']:,}")
    # compact the nightly small files now and then (only files under 64 MB: the big list-ordered files stay as they are)
    nfiles = spark.sql(f"DESCRIBE DETAIL {B}").first().numFiles
    if nfiles > 12 * 1024:
        spark.conf.set("spark.databricks.delta.optimize.minFileSize", str(64 * 1024 * 1024))
        spark.conf.set("spark.databricks.delta.optimize.maxFileSize", str(256 * 1024 * 1024))
        spark.sql(f"OPTIMIZE {B}")
        step(f"compacted {nfiles:,} files -> {spark.sql(f'DESCRIBE DETAIL {B}').first().numFiles:,}")

# COMMAND ----------

# 4. One scan of the vector table. Per list: exact scores against the queries that probe it, best K_LIST per query.
#    Exact sample: every row against the sampled queries, best K_EXACT. Candidate-only rules are applied here (type,
#    retracted, paper-like for paper-like queries, not itself) so they never use up slots; the rest after.
import pyarrow as pa
import pyarrow.compute as pc

RUN_DIR, JUNK_A, PAPER_A = RUN, JUNK, PAPERLIKE

def scan(batches):
    import numpy as np, pyarrow as pa, pyarrow.compute as pc
    try:
        from threadpoolctl import threadpool_limits
        threadpool_limits(1)
    except Exception:
        pass
    Q = np.load(f"{RUN_DIR}/q.npy", mmap_mode="r")
    qwid = np.load(f"{RUN_DIR}/qwid.npy"); qpaper = np.load(f"{RUN_DIR}/qpaper.npy")
    qix = np.load(f"{RUN_DIR}/qix.npy"); ptr = np.load(f"{RUN_DIR}/ptr.npy"); S = np.load(f"{RUN_DIR}/s.npy")
    Qs = np.asarray(Q[S], dtype=np.float32); s_paper = qpaper[S]; s_wid = qwid[S]
    junk_set, paper_set = pa.array(JUNK_A), pa.array(PAPER_A)
    out_q, out_c, out_s = [], [], []
    ex_s = np.full((len(S), K_EXACT), -np.inf, np.float32); ex_c = np.full((len(S), K_EXACT), -1, np.int64)
    for b in batches:
        n = b.num_rows
        if n == 0:
            continue
        lid = b.column("list_id").to_numpy(zero_copy_only=False)
        wid = b.column("work_id").to_numpy(zero_copy_only=False)
        col = b.column("v")
        off = np.frombuffer(col.buffers()[1], dtype=np.int32)[col.offset: col.offset + n + 1]
        assert col.null_count == 0 and (np.diff(off) == 2 * D).all(), "vector not 2048 bytes"
        V16 = np.frombuffer(col.buffers()[2], dtype=np.uint8)[off[0]: off[-1]].view(np.float16).reshape(n, D)
        ty = b.column("type")
        bad = (pc.fill_null(pc.is_in(ty, value_set=junk_set), False).to_numpy(zero_copy_only=False)
               | pc.fill_null(b.column("is_retracted"), False).to_numpy(zero_copy_only=False))
        paper = pc.fill_null(pc.is_in(ty, value_set=paper_set), False).to_numpy(zero_copy_only=False)
        order = np.argsort(lid, kind="stable")
        ls = lid[order]
        starts = np.flatnonzero(np.r_[True, ls[1:] != ls[:-1]])
        for a, e in zip(starts, np.r_[starts[1:], n]):
            l = ls[a]
            qs = qix[ptr[l]:ptr[l + 1]]
            if len(qs) == 0:
                continue
            rows = order[a:e]
            rows = rows[~bad[rows]]
            if len(rows) == 0:
                continue
            sc = V16[rows].astype(np.float32) @ np.asarray(Q[qs], dtype=np.float32).T      # (rows, queries)
            pq = qpaper[qs]
            if pq.any():
                sc[np.ix_(~paper[rows], pq)] = -np.inf
            sc[wid[rows][:, None] == qwid[qs][None, :]] = -np.inf
            k = min(K_LIST, len(rows))
            idx = np.argpartition(-sc, k - 1, axis=0)[:k] if len(rows) > k else np.repeat(np.arange(len(rows))[:, None], len(qs), 1)
            ts = np.take_along_axis(sc, idx, axis=0)
            keep = np.isfinite(ts)
            out_q.append(np.broadcast_to(qs[None, :], idx.shape)[keep]); out_c.append(wid[rows][idx][keep]); out_s.append(ts[keep])
        if len(S):
            sc = V16.astype(np.float32) @ Qs.T                                              # (rows, sample)
            sc[bad] = -np.inf
            if s_paper.any():
                sc[np.ix_(~paper, s_paper)] = -np.inf
            sc[wid[:, None] == s_wid[None, :]] = -np.inf
            k = min(K_EXACT, n)
            idx = np.argpartition(-sc, k - 1, axis=0)[:k] if n > k else np.repeat(np.arange(n)[:, None], len(S), 1)
            cs = np.concatenate([ex_s, np.take_along_axis(sc, idx, axis=0).T], 1)
            cc = np.concatenate([ex_c, wid[idx].T], 1)
            o = np.argsort(-cs, axis=1)[:, :K_EXACT]
            ex_s = np.take_along_axis(cs, o, 1); ex_c = np.take_along_axis(cc, o, 1)
    if out_q:
        q = np.concatenate(out_q).astype(np.int32); c = np.concatenate(out_c); s = np.concatenate(out_s).astype(np.float32)
        o = np.lexsort((-s, q)); q, c, s = q[o], c[o], s[o]
        first = np.r_[0, np.flatnonzero(q[1:] != q[:-1]) + 1]
        rank = np.arange(len(q)) - np.repeat(first, np.diff(np.r_[first, len(q)]))
        m = rank < POOL
        yield pa.RecordBatch.from_arrays([pa.array(np.zeros(m.sum(), np.int8)), pa.array(q[m]), pa.array(c[m]), pa.array(s[m])],
                                         names=["kind", "qi", "cand", "score"])
    if len(S):
        keep = np.isfinite(ex_s)
        yield pa.RecordBatch.from_arrays([pa.array(np.ones(keep.sum(), np.int8)),
                                          pa.array(np.broadcast_to(np.arange(len(S), dtype=np.int32)[:, None], ex_s.shape)[keep]),
                                          pa.array(ex_c[keep]), pa.array(ex_s[keep])],
                                         names=["kind", "qi", "cand", "score"])

t = time.time()
(spark.table(B).select("list_id", "work_id", "v", "type", "is_retracted")
 .mapInArrow(scan, "kind tinyint, qi int, cand bigint, score float")
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(PARTS))
stats["scan_min"] = round((time.time() - t) / 60, 1)
step(f"scan done in {stats['scan_min']} min")

# COMMAND ----------

# 5. Recall@10 on the exact sample: the scan's top 10 (same candidate rules, before title / venue rules) vs exact top 10.
#    kind=1 rows carry the sample's position in S as qi.
#    The gate reads recall10 counting ties (oxjob #2194, 13 Nov 2026; the usual ANN-benchmark definition): a scan
#    candidate is a hit when it scores at least the exact 10th score (less 1e-4 for float sums in a different order).
#    Works with the same text have the same vector, so when 16 back covers or tables of contents tie at 1.0 the exact
#    top 10 is an arbitrary 10 of them, and the old count (same ids only) scored a perfect scan 0. That stopped the
#    12 and 13 Nov runs (0.8395, 0.834 on J-STAGE back issues) while recall counting ties was 0.903 on 13 Nov.
#    recall10_ids keeps the old count in the log.
spark.createDataFrame(pd.DataFrame({"si": np.arange(len(S), dtype=np.int32), "qi": S.astype(np.int32)})) \
    .createOrReplaceTempView("rw_smap")
rec = spark.sql(f"""
WITH ivf AS (SELECT qi, cand, s FROM (SELECT qi, cand, MAX(score) s FROM {PARTS} WHERE kind = 0 GROUP BY qi, cand)
             QUALIFY ROW_NUMBER() OVER (PARTITION BY qi ORDER BY s DESC) <= 10),
ex AS (SELECT m.qi, x.cand, x.s FROM (SELECT qi AS si, cand, MAX(score) s FROM {PARTS} WHERE kind = 1 GROUP BY qi, cand) x
       JOIN rw_smap m ON m.si = x.si
       QUALIFY ROW_NUMBER() OVER (PARTITION BY m.qi ORDER BY x.s DESC) <= 10),
ex_last AS (SELECT qi, MIN(s) s_last, COUNT(*) n_ex FROM ex GROUP BY qi),
by_ids AS (SELECT COUNT(ivf.cand) hits FROM ex LEFT JOIN ivf ON ivf.qi = ex.qi AND ivf.cand = ex.cand),
by_ties AS (SELECT SUM(LEAST(t.n_ex, h.n)) hits
            FROM ex_last t JOIN (SELECT i.qi, COUNT(*) n FROM ivf i JOIN ex_last l ON l.qi = i.qi
                                 WHERE i.s >= l.s_last - 1e-4 GROUP BY i.qi) h ON h.qi = t.qi)
SELECT (SELECT COUNT(*) FROM ex_last) n,
       (SELECT hits FROM by_ids) / (10 * (SELECT COUNT(*) FROM ex_last)) recall10_ids,
       COALESCE((SELECT hits FROM by_ties), 0) / (10 * (SELECT COUNT(*) FROM ex_last)) recall10
""")
r = rec.first()
stats["recall10"] = None if r.recall10 is None else round(float(r.recall10), 4)
stats["recall10_ids"] = None if r.recall10_ids is None else round(float(r.recall10_ids), 4)
stats["recall_n"] = int(r.n)
step(f"recall@10 = {stats['recall10']} counting ties ({stats['recall10_ids']} same ids) on {r.n} sampled queries (bar {MIN_RECALL})")

# COMMAND ----------

# 6. Policy v1.2 on the best POOL per query, with candidates as they are now in openalex_works (gone = dropped).
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW rw_pool AS
SELECT p.qi, p.cand, p.score, q.work_id AS q_work_id, qw.type AS q_type, {TITLE_H.format(t='qw.title')} AS q_title_h,
       qw.primary_location.source.id AS q_venue,
       cw.type AS c_type, COALESCE(cw.is_retracted, false) AS c_retracted, {TITLE_H.format(t='cw.title')} AS c_title_h,
       cw.primary_location.source.id AS c_venue
FROM (SELECT qi, cand, s AS score FROM (SELECT qi, cand, MAX(score) s FROM {PARTS} WHERE kind = 0 GROUP BY qi, cand)
      QUALIFY ROW_NUMBER() OVER (PARTITION BY qi ORDER BY s DESC) <= {POOL}) p
JOIN {QT} q ON q.qi = p.qi
JOIN {W} qw ON qw.id = q.work_id
JOIN {W} cw ON cw.id = p.cand AND LENGTH(TRIM(cw.title)) > 0   -- titled works only, as served (oxjob #3901)
""")

PAPER_SET, JUNK_SET = frozenset(PAPERLIKE), frozenset(JUNK)

def policy(pdf: pd.DataFrame) -> pd.DataFrame:
    pdf = pdf.sort_values("score", ascending=False, kind="stable")
    src = pdf.iloc[0]
    q_paper = src.q_type in PAPER_SET
    q_title = None if pd.isna(src.q_title_h) else src.q_title_h
    q_venue = None if pd.isna(src.q_venue) else src.q_venue
    ids, scores, seen, same_venue = [], [], set(), 0
    for r in pdf.itertuples(index=False):
        if r.cand == r.q_work_id or r.c_type in JUNK_SET or r.c_retracted:
            continue
        if q_paper and r.c_type not in PAPER_SET:
            continue
        t = None if pd.isna(r.c_title_h) else r.c_title_h
        if t is not None:
            if t == q_title or t in seen:
                continue
            seen.add(t)
        if not q_paper and q_venue is not None and r.c_venue == q_venue:
            same_venue += 1
            if same_venue > VENUE_CAP:
                continue
        ids.append(f"https://openalex.org/W{int(r.cand)}"); scores.append(float(r.score))
        if len(ids) == KEEP:
            break
    return pd.DataFrame({"work_id": [int(src.q_work_id)], "related_works": [ids], "scores": [scores]})

lists = (spark.table("rw_pool").groupBy("qi")
         .applyInPandas(policy, "work_id bigint, related_works array<string>, scores array<float>"))
# queries whose pool emptied out entirely still get a row (an empty list), so they are not re-queried every night
(spark.table(QT).select("work_id", "reason").join(lists, "work_id", "left")
 .select("work_id", F.coalesce("related_works", F.array().cast("array<string>")).alias("related_works"),
         F.coalesce("scores", F.array().cast("array<float>")).alias("scores"),
         F.lit(ALGO).alias("algorithm"), F.current_timestamp().alias("computed_at"), "reason")
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(OUT))
o = spark.sql(f"""SELECT COUNT(*) n, COUNT(DISTINCT work_id) d, COUNT_IF(size(related_works) > 0) nonempty,
  COUNT_IF(size(related_works) = 10) full10, ROUND(AVG(size(related_works)), 2) avg_len FROM {OUT}""").first()
stats.update({"out_rows": o.n, "out_nonempty": o.nonempty, "out_full10": o.full10, "out_avg_len": float(o.avg_len or 0)})
step(f"lists: {o.n:,} rows ({o.d:,} distinct), {o.nonempty:,} non-empty, {o.full10:,} with 10, mean length {o.avg_len}")
assert o.n == o.d == NQ, "one row per query expected"
if N_CHECK > 0:
    c = spark.sql(f"""SELECT COUNT(*) n, AVG(size(array_intersect(o.related_works, r.related_works))) overlap,
      AVG(size(r.related_works)) backfill_len, AVG(size(o.related_works)) new_len
      FROM {OUT} o JOIN {R} r ON r.work_id = o.work_id WHERE o.reason = 'check'""").first()
    stats.update({"check_n": c.n, "check_overlap": round(float(c.overlap or 0), 3), "check_backfill_len": round(float(c.backfill_len or 0), 3),
                  "check_new_len": round(float(c.new_len or 0), 3)})
    step(f"check vs backfill on {c.n} works: {stats['check_overlap']} of the backfill's {stats['check_backfill_len']} also listed "
         f"(new length {stats['check_new_len']})")

# COMMAND ----------

# 7. Write (only if tonight's recall passed).
if stats["recall10"] is not None and stats["recall_n"] >= min(50, NQ) and stats["recall10"] < MIN_RECALL:
    finish(f"STOP: recall@10 {stats['recall10']} < {MIN_RECALL}; nothing written to {R}")
    raise RuntimeError(f"recall@10 {stats['recall10']} below {MIN_RECALL}: lists not written")
if MODE == "write":
    m = spark.sql(f"""
MERGE INTO {R} t USING (SELECT * FROM {OUT} WHERE reason <> 'check') s ON t.work_id = s.work_id
WHEN MATCHED THEN UPDATE SET t.related_works = s.related_works, t.scores = s.scores, t.algorithm = s.algorithm,
     t.computed_at = s.computed_at
WHEN NOT MATCHED THEN INSERT (work_id, related_works, scores, algorithm, computed_at)
     VALUES (s.work_id, s.related_works, s.scores, s.algorithm, s.computed_at)""").first()
    stats["merge"] = m.asDict() if m is not None else None
    step(f"merged into {R}: {stats['merge']}")
finish("ok" if MODE == "write" else "dry run: lists in staging only")

# COMMAND ----------

# 8. Keep the volume small: drop run folders older than 7 days.
import shutil
cut = time.strftime("%Y%m%d", time.gmtime(time.time() - 7 * 86400))
for d in os.listdir(f"{VOL}/runs"):
    if d[:8] < cut:
        shutil.rmtree(f"{VOL}/runs/{d}", ignore_errors=True)
