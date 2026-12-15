# Databricks notebook source
# MAGIC %md
# MAGIC # Match Locations To Works 2/6: embedding neighbours on GPUs (oxjob #1668)
# MAGIC
# MAGIC Exact kNN of the night's seed vectors (`location_work_match_seed_vecs`) against every work vector in
# MAGIC `openalex.vector_search.work_embeddings_qwen3`, inside Databricks (no Elasticsearch). Reads the GPU-ready fp16 export
# MAGIC (`ExportVectorShards`, daily after the 15:00 UTC embedding job) when it is at least as new as the table's last data change;
# MAGIC otherwise reads the table itself (same exact search, slower). One pass over the corpus: each task
# MAGIC keeps the top K of its corpus slice per query (fp16 matmul selects, fp32 dot scores); a query's global top K is the top K of
# MAGIC the task tops, written to `location_work_match_knn_raw` (+ `knn_q`, query index -> seed). `sql/knn_rank.sql` (features task)
# MAGIC keeps the works that existed before the run and ranks 1-10. Runs on the job's GPU cluster (1-GPU workers, two tasks per
# MAGIC GPU), alongside the candidate lookup. Checked 2026-10-24 against SQL (max |diff| 1.7e-7) and Elasticsearch (90% of its top 10).
# MAGIC
# MAGIC `knn_search = approximate` (oxjob #2198): when the export build also has its lists (`PlaceVectorLists`), each query is compared
# MAGIC only with the vectors of its `nprobe` nearest lists (8,192 of 131,072, ~6% of the corpus), same output; a build without lists,
# MAGIC or `knn_search = exact`, gets the exact search above. The task value `corpus` says which ran. Night 12-14 test (123,122 queries,
# MAGIC 16 GPUs): 180 s vs 439 s exact; 99.74% of the exact top 10, 2,064 of 2,065 embedding-only binds.

# COMMAND ----------

import datetime as dt
import json
import os
import time

import numpy as np
import pyarrow as pa

dbutils.widgets.text("night", "")
dbutils.widgets.text("parts", "80")
dbutils.widgets.text("volume_dir", "/Volumes/openalex/works/data/location_work_match")
dbutils.widgets.text("vectors_dir", "/Volumes/openalex/works/data/location_work_match/vectors")
dbutils.widgets.text("knn_search", "approximate")
dbutils.widgets.text("nprobe", "8192")
dbutils.widgets.text("table_prefix", "openalex.works.location_work_match_")
NIGHT = dbutils.widgets.get("night").strip()   # set only for a standalone run; in the job the prepare task names the night
if not NIGHT:
    NIGHT = dbutils.jobs.taskValues.get(taskKey="prepare", key="night", debugValue="")
PARTS = int(dbutils.widgets.get("parts"))
T = dbutils.widgets.get("table_prefix").strip()
SEARCH, NPROBE = dbutils.widgets.get("knn_search").strip(), int(dbutils.widgets.get("nprobe"))
assert SEARCH in ("approximate", "exact"), SEARCH
K, DIM, BLOCK, RCH, LPG = 20, 1024, 32768, 4096, 128
# GPU memory per task (two tasks share one 22 GiB A10G): the queries in fp32 (nq x 4 KiB) stay on the GPU, and each
# selection step allocates a QCH x BLOCK fp16 matrix (plus topk's temporary of the same size). Night 2026-12-08: 1,616,126
# queries = 6.2 GiB per task, and QCH 32768 (2 GiB a step) ran out of memory on 4 of 4 attempts (oxjob #1642). So the chunk
# shrinks when queries are many (same results: each query row is selected on its own), and past QGROUP queries the search
# runs in query groups, one corpus pass each (each pass keeps one group's queries on the GPU).
QGROUP = 1_700_000         # queries per pass: 6.5 GiB fp32 per task
QCH_SMALL_NQ = 600_000     # up to this many queries in a pass, QCH 32768; above it, 8192 (0.5 GiB a step)
DIR = f"{dbutils.widgets.get('volume_dir').rstrip('/')}/knn_{NIGHT}"
QPATH = f"{DIR}/q.npy"
VEC_ROOT = dbutils.widgets.get("vectors_dir").rstrip("/")
SRC = "openalex.vector_search.work_embeddings_qwen3"
T0 = time.time()


def log(msg):
    print(f"{dt.datetime.utcnow():%Y-%m-%d %H:%M:%S} UTC  {msg}", flush=True)

# COMMAND ----------

os.makedirs(DIR, exist_ok=True)
pdf = spark.table(f"{T}seed_vecs").where(f"size(embedding) = {DIM}").select("seed_id", "embedding").toPandas()
Q = np.stack(pdf.embedding.values).astype(np.float32)
Q /= np.linalg.norm(Q, axis=1, keepdims=True)
np.save(QPATH, Q)
spark.createDataFrame(pdf[["seed_id"]].assign(qi=np.arange(len(pdf), dtype=np.int32))).write.mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable(f"{T}knn_q")
NQ = len(pdf)
log(f"{NQ:,} queries")
del Q, pdf

# COMMAND ----------


def _searcher():
    """Per-task GPU state: the queries (fp32, halved per chunk for the fp16 selection) and the running top K. `add(c16, ids)`
    folds one corpus block (unit vectors, fp16 on the GPU) in; `result()` yields the task tops as Arrow batches.
    Holds only this pass's query group, rows QLO..QHI of q.npy; `qi` stays the global query index."""
    # set before torch first touches CUDA in this worker (a reused worker keeps its earlier setting): less fragmentation
    os.environ.setdefault("PYTORCH_CUDA_ALLOC_CONF", "expandable_segments:True")
    import torch
    from pyspark import TaskContext
    gpu = TaskContext.get().resources().get("gpu")
    dev = torch.device(f"cuda:{gpu.addresses[0]}" if gpu else "cuda:0")
    torch.backends.cuda.matmul.allow_fp16_reduced_precision_reduction = False
    q32 = torch.from_numpy(np.ascontiguousarray(np.load(QPATH)[QLO:QHI])).to(dev)
    nq = q32.shape[0]
    QCH = 32768 if nq <= QCH_SMALL_NQ else 8192
    top_s = torch.full((nq, K), -2.0, device=dev)
    top_i = torch.full((nq, K), -1, dtype=torch.int64, device=dev)

    def add(c16, ids):
        c32 = c16.float()
        k = min(K, c16.shape[0])
        for q0 in range(0, nq, QCH):
            q1 = min(nq, q0 + QCH)
            j = (q32[q0:q1].half() @ c16.T).topk(k, dim=1).indices
            s = torch.cat([(q32[r0:min(q1, r0 + RCH)].unsqueeze(1) * c32[j[r0 - q0:min(q1, r0 + RCH) - q0]]).sum(-1)
                           for r0 in range(q0, q1, RCH)])
            cs, ci = torch.cat([top_s[q0:q1], s], 1), torch.cat([top_i[q0:q1], ids[j]], 1)
            ts, tj = cs.topk(K, dim=1)
            top_s[q0:q1], top_i[q0:q1] = ts, ci.gather(1, tj)

    def result():
        yield from _tops(top_s, top_i)
    return add, result, dev


def _tops(top_s, top_i):
    """A task's running top K per query (rows QLO.. of q.npy) as Arrow batches of (qi, wid, cos)."""
    import torch
    nq = top_s.shape[0]
    qi = torch.arange(QLO, QLO + nq, dtype=torch.int32, device=top_s.device).unsqueeze(1).expand(nq, K)
    keep = top_i >= 0
    qa, wid, cos = qi[keep].cpu().numpy(), top_i[keep].cpu().numpy(), top_s[keep].cpu().numpy()
    for i in range(0, len(qa), 2_000_000):
        yield pa.RecordBatch.from_arrays([pa.array(qa[i:i + 2_000_000]), pa.array(wid[i:i + 2_000_000]),
                                          pa.array(cos[i:i + 2_000_000])], names=["qi", "wid", "cos"])


def knn_table(batches):
    """Corpus = the table's rows (array<float>), normalised on the GPU."""
    import torch
    add, result, dev = _searcher()
    wids, embs, n = [], [], 0

    def flush():
        c = torch.nn.functional.normalize(torch.from_numpy(np.concatenate(embs)).to(dev), dim=1).half()
        add(c, torch.from_numpy(np.concatenate(wids)).to(dev))
    for b in batches:
        wids.append(b.column(0).to_numpy())
        embs.append(b.column(1).flatten().to_numpy().reshape(-1, DIM))
        n += b.num_rows
        if n >= BLOCK:
            flush(); wids, embs, n = [], [], 0
    if n:
        flush()
    yield from result()


def knn_export(batches):
    """Corpus = the export's parts (unit-normalised fp16 + int64 ids), read straight into GPU blocks."""
    import torch
    add, result, dev = _searcher()
    for b in batches:
        for part in b.column(0).to_pylist():
            V = np.load(f"{BUILD_DIR}/part-{part:05d}.vec.npy")
            I = np.load(f"{BUILD_DIR}/part-{part:05d}.ids.npy")
            for s0 in range(0, len(I), BLOCK):
                add(torch.from_numpy(V[s0:s0 + BLOCK]).to(dev), torch.from_numpy(I[s0:s0 + BLOCK]).to(dev))
    yield from result()


def knn_lists(batches):
    """Corpus = the build's lists (PlaceVectorLists), one task = a set of list groups. A query probes a list when the list's
    centre scores at least the query's NPROBE-th best centre (TAU, fp16 like here), so it meets ~6% of the vectors. Within a
    list every score is fp32: a list gathers near-duplicates, and an fp16 shortlist of K tied at ~1.0 dropped the best of them
    (test of night 12-14: 7 copies at cos 1.0000 lost to copies at 0.9999). BLOCK-row slices, list by list."""
    os.environ.setdefault("PYTORCH_CUDA_ALLOC_CONF", "expandable_segments:True")
    import torch
    from pyspark import TaskContext
    gpu = TaskContext.get().resources().get("gpu")
    dev = torch.device(f"cuda:{gpu.addresses[0]}" if gpu else "cuda:0")
    torch.backends.cuda.matmul.allow_fp16_reduced_precision_reduction = False
    torch.backends.cuda.matmul.allow_tf32 = False
    lgs = [g for b in batches for row in b.column(0).to_pylist() for g in row]
    q32 = torch.from_numpy(np.ascontiguousarray(np.load(QPATH, mmap_mode="r")[QLO:QHI])).to(dev)
    nq = q32.shape[0]
    QB = 8192 if nq <= QCH_SMALL_NQ else 2048   # queries per step: a QB x BLOCK fp32 matrix (1 GiB / 0.25 GiB)
    tau = torch.from_numpy(np.load(TAU_PATH)).to(dev)
    cent = np.load(f"{IVF_DIR}/centroids.npy", mmap_mode="r")
    top_s = torch.full((nq, K), -2.0, device=dev)
    top_i = torch.full((nq, K), -1, dtype=torch.int64, device=dev)
    for g in lgs:
        L0 = g * LPG
        cg = torch.from_numpy(np.ascontiguousarray(cent[L0:L0 + LPG])).to(dev).half()
        qs, ls = [], []
        for s in range(0, nq, 262144):
            r, c = ((q32[s:s + 262144].half() @ cg.T) >= tau[s:s + 262144].unsqueeze(1)).nonzero(as_tuple=True)
            qs.append(r + s)
            ls.append(c)
        qs, ls = torch.cat(qs), torch.cat(ls)
        if not len(qs):
            continue
        order = torch.argsort(ls, stable=True)
        qs, ls = qs[order], ls[order]
        qoff = np.r_[0, np.cumsum(torch.bincount(ls, minlength=LPG).cpu().numpy())]
        ids = np.fromfile(f"{IVF_DIR}/lg-{g:05d}.ids.bin", dtype=np.int64)
        voff = np.searchsorted(np.fromfile(f"{IVF_DIR}/lg-{g:05d}.list.bin", dtype=np.int32) - L0, np.arange(LPG + 1))
        vec = np.memmap(f"{IVF_DIR}/lg-{g:05d}.vec.bin", dtype=np.float16, mode="r", shape=(len(ids), DIM))
        for j in range(LPG):
            qj = qs[qoff[j]:qoff[j + 1]]
            if not len(qj):
                continue   # no query probes this list: its vectors are never read
            for v0 in range(voff[j], voff[j + 1], BLOCK):
                v1 = min(voff[j + 1], v0 + BLOCK)
                c32 = torch.from_numpy(np.ascontiguousarray(vec[v0:v1])).to(dev).float()
                wids, k = torch.from_numpy(ids[v0:v1]).to(dev), min(K, v1 - v0)
                for q0 in range(0, len(qj), QB):
                    qb = qj[q0:q0 + QB]
                    s, sel = (q32[qb] @ c32.T).topk(k, dim=1)
                    ts, tj = torch.cat([top_s[qb], s], 1).topk(K, dim=1)
                    top_s[qb], top_i[qb] = ts, torch.cat([top_i[qb], wids[sel]], 1).gather(1, tj)
    yield from _tops(top_s, top_i)


def probe_thresholds():
    """This pass's TAU on the driver's GPU: each query's NPROBE-th best centre score, fp16 as the tasks compare it."""
    import torch
    torch.backends.cuda.matmul.allow_fp16_reduced_precision_reduction = False
    dev = torch.device("cuda:0")
    C16 = torch.from_numpy(np.load(f"{IVF_DIR}/centroids.npy")).half().to(dev)
    Q = np.load(QPATH, mmap_mode="r")
    tau = np.empty(QHI - QLO, dtype=np.float16)
    for s in range(QLO, QHI, 8192):
        q = torch.from_numpy(np.ascontiguousarray(Q[s:min(QHI, s + 8192)])).to(dev).half()
        tau[s - QLO:s - QLO + len(q)] = (q @ C16.T).topk(NPROBE, dim=1).values[:, -1].cpu().numpy()
    np.save(TAU_PATH, tau)
    del C16
    torch.cuda.empty_cache()


def group_bins():
    """The build's list groups in PARTS tasks of about equal vectors (largest first, each to the lightest task)."""
    bins, load = [[] for _ in range(PARTS)], [0] * PARTS
    for grp in sorted(ivf["groups"], key=lambda x: -x["n"]):
        i = load.index(min(load))
        bins[i].append(grp["lg"])
        load[i] += grp["n"]
    bins = [b for b in bins if b]
    return spark.createDataFrame(spark.sparkContext.parallelize([(b,) for b in bins], len(bins)), "lgs ARRAY<INT>")


def current_export():
    """The export's manifest when it is at least as new as the table's last data change, else (None, reason)."""
    try:
        cur = json.load(open(f"{VEC_ROOT}/current.json"))
    except Exception as e:
        return None, f"no export ({e!r})"
    # LIQUID TAGGING is automatic clustering's metadata-only commit (no rows); counted, it sent nights to the table read (#2198)
    last = spark.sql(f"""SELECT max(version) AS v FROM (DESCRIBE HISTORY {SRC})
      WHERE operation NOT IN ('OPTIMIZE', 'VACUUM START', 'VACUUM END', 'SET TBLPROPERTIES', 'ANALYZE',
                              'LIQUID TAGGING')""").collect()[0].v
    if cur["version"] < last:
        return None, f"export at v{cur['version']} but the table changed at v{last}"
    return json.load(open(f"{VEC_ROOT}/{cur['build']}/manifest.json")), "ok"


t = time.time()
manifest, why = current_export()
IVF_DIR, ivf = None, None
if manifest:
    BUILD_DIR = f"{VEC_ROOT}/{manifest['build']}"
    corpus = f"export {manifest['build']} ({manifest['rows']:,} vectors)"
    if SEARCH == "approximate":
        try:
            ivf = json.load(open(f"{BUILD_DIR}/ivf/manifest.json"))
        except FileNotFoundError:
            corpus += ", exact: the build has no lists"
        else:
            assert ivf["rows"] == manifest["rows"], (ivf["rows"], manifest["rows"])
            IVF_DIR = f"{BUILD_DIR}/ivf"
            corpus = f"lists of export {manifest['build']} ({ivf['rows']:,} vectors, {ivf['lists']:,} lists), nprobe {NPROBE}"
else:
    corpus = f"table {SRC} ({why})"
log(f"corpus: {corpus}")
GROUPS = [(lo, min(NQ, lo + QGROUP)) for lo in range(0, NQ, QGROUP)] or [(0, 0)]
for g, (QLO, QHI) in enumerate(GROUPS):   # the UDFs below pickle QLO / QHI as they are now, so each pass sees its own group
    if IVF_DIR:
        TAU_PATH = f"{DIR}/tau_{g}.npy"
        probe_thresholds()
        raw = group_bins().mapInArrow(knn_lists, "qi INT, wid BIGINT, cos FLOAT")
    elif manifest:
        parts = spark.createDataFrame([(p["part"],) for p in manifest["parts"]], "part INT").repartition(PARTS)
        raw = parts.mapInArrow(knn_export, "qi INT, wid BIGINT, cos FLOAT")
    else:
        raw = spark.sql(f"""
          SELECT CAST(work_id AS BIGINT) AS wid, transform(embedding, x -> CAST(x AS FLOAT)) AS emb
          FROM {SRC} WHERE size(embedding) = {DIM}""").coalesce(PARTS).mapInArrow(knn_table, "qi INT, wid BIGINT, cos FLOAT")
    raw.write.mode("overwrite" if g == 0 else "append").saveAsTable(f"{T}knn_raw")
    log(f"pass {g + 1}/{len(GROUPS)}: queries {QLO:,}-{QHI:,}, {time.time() - t:.0f}s so far")
log(f"search {time.time() - t:.0f}s")
dbutils.jobs.taskValues.set(key="corpus", value=corpus[:300])

# COMMAND ----------

dbutils.jobs.taskValues.set(key="seconds", value=round(time.time() - T0, 1))
