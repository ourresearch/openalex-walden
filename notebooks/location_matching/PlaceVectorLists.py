# Databricks notebook source
# MAGIC %md
# MAGIC # Location work match vectors 2/2: vectors grouped by list, for the approximate kNN (oxjob #2198)
# MAGIC
# MAGIC Puts every vector of one export build (`ExportVectorShards`) in its nearest of 131,072 list centres and writes the build again,
# MAGIC grouped: `<build>/ivf/lg-NNNNN.{vec,ids,list}.bin` (list group lg = list DIV 128; rows sorted by list inside a group;
# MAGIC fp16 n x 1024, int64 work ids, int32 lists) + `centroids.npy` + `manifest.json` (written last: the build's lists are complete).
# MAGIC `KnnSearch` then compares each query with the vectors of its 2,048 nearest lists only (~1.6% of the corpus) instead of all of
# MAGIC them; it searches exactly when a build has no lists. The centres are #1648's related-works clustering (27 Oct), copied to
# MAGIC this volume so a change there cannot move ours. Replay of night 12-08 at 2,048 lists: 99.5% of the exact top 10, bound
# MAGIC works 99.3-100%.

# COMMAND ----------

import json
import os
import shutil
import time

import numpy as np
import pyarrow as pa

for name, default in [("vectors_dir", "/Volumes/openalex/works/data/location_work_match/vectors"), ("build", ""),
                      ("centroids", "/Volumes/openalex/works/data/location_work_match/ivf/centroids_131072.npy"),
                      ("tasks", "64")]:
    dbutils.widgets.text(name, default)
ROOT = dbutils.widgets.get("vectors_dir").rstrip("/")
BUILD = dbutils.widgets.get("build").strip() or json.load(open(f"{ROOT}/current.json"))["build"]
NT = int(dbutils.widgets.get("tasks"))
OUT = f"{ROOT}/{BUILD}/ivf"
LPG, D = 128, 1024
man = json.load(open(f"{ROOT}/{BUILD}/manifest.json"))
T0 = time.time()
if os.path.exists(f"{OUT}/manifest.json"):
    dbutils.notebook.exit(f"{BUILD} already has its lists")
os.makedirs(OUT, exist_ok=True)
shutil.copyfile(dbutils.widgets.get("centroids"), f"{OUT}/centroids.npy")
NLIST = np.load(f"{OUT}/centroids.npy", mmap_mode="r").shape[0]
NLG = NLIST // LPG
print(BUILD, f"{man['rows']:,} vectors in {len(man['parts'])} parts, {NLIST:,} lists")

# COMMAND ----------


def place(batches):
    """Each export part -> rows (lg, list, wid, v): v = the fp16 vector's 2,048 bytes, list = its nearest centre (fp16 scores)."""
    import torch
    from pyspark import TaskContext
    gpu = TaskContext.get().resources().get("gpu")
    dev = torch.device(f"cuda:{gpu.addresses[0]}" if gpu else "cuda:0")
    C = torch.from_numpy(np.load(f"{OUT}/centroids.npy")).half().to(dev)
    for b in batches:
        for part in b.column(0).to_pylist():
            V = np.load(f"{ROOT}/{BUILD}/part-{part:05d}.vec.npy", mmap_mode="r")
            I = np.load(f"{ROOT}/{BUILD}/part-{part:05d}.ids.npy").astype(np.int64)
            for s in range(0, len(I), 32768):   # 32,768 rows: 64 MiB of vectors; scored 4,096 at a time (1 GiB on the GPU)
                e = min(len(I), s + 32768)
                v = np.ascontiguousarray(V[s:e])
                lst = np.concatenate([(torch.from_numpy(v[r:r + 4096]).to(dev) @ C.T).argmax(1).int().cpu().numpy()
                                      for r in range(0, e - s, 4096)])
                n = e - s
                offs = pa.py_buffer(np.arange(0, (n + 1) * D * 2, D * 2, dtype=np.int32).tobytes())
                varr = pa.Array.from_buffers(pa.binary(), n, [None, offs, pa.py_buffer(v.view(np.uint8).tobytes())])
                yield pa.RecordBatch.from_arrays([pa.array(lst // LPG), pa.array(lst), pa.array(I[s:e]), varr],
                                                 names=["lg", "list_id", "wid", "v"])


def bin_u8(arr):
    """The bytes of a binary Arrow array (every value 2,048 bytes) as one uint8 numpy array."""
    offs = np.frombuffer(arr.buffers()[1], dtype=np.int64 if pa.types.is_large_binary(arr.type) else np.int32)
    o0, o1 = offs[arr.offset], offs[arr.offset + len(arr)]
    return np.frombuffer(arr.buffers()[2], dtype=np.uint8)[o0:o1]


def write_groups(batches):
    """One shuffle partition (whole list groups, sorted by group, list, work) -> lg-NNNNN.{vec,ids,list}.bin, streamed to local
    disk batch by batch (a group can hold several GB), then copied to the volume. Yields (lg, rows) per group."""
    os.makedirs("/local_disk0/tmp", exist_ok=True)
    cur, fh, n = None, None, 0

    def close():
        for f in fh.values():
            f.close()
        for suf in ("vec", "ids", "list"):
            shutil.copyfile(f"/local_disk0/tmp/lg-{cur:05d}.{suf}.bin", f"{OUT}/lg-{cur:05d}.{suf}.bin")
            os.remove(f"/local_disk0/tmp/lg-{cur:05d}.{suf}.bin")
        return pa.RecordBatch.from_arrays([pa.array([cur], pa.int32()), pa.array([n], pa.int64())], names=["lg", "n"])

    for b in batches:
        lg = b.column(0).to_numpy()
        starts = np.flatnonzero(np.r_[True, lg[1:] != lg[:-1]])
        for s, e in zip(starts, np.r_[starts[1:], len(lg)]):
            if int(lg[s]) != cur:
                if cur is not None:
                    yield close()
                cur, n = int(lg[s]), 0
                fh = {suf: open(f"/local_disk0/tmp/lg-{cur:05d}.{suf}.bin", "wb") for suf in ("vec", "ids", "list")}
            sub = b.slice(s, e - s)
            fh["ids"].write(np.ascontiguousarray(sub.column(2).to_numpy(), dtype=np.int64).tobytes())
            fh["list"].write(np.ascontiguousarray(sub.column(1).to_numpy(), dtype=np.int32).tobytes())
            fh["vec"].write(bin_u8(sub.column(3)).tobytes())
            n += e - s
    if cur is not None:
        yield close()


# COMMAND ----------

parts = spark.createDataFrame([(p["part"],) for p in man["parts"]], "part INT").repartition(NT)
groups = (parts.mapInArrow(place, "lg INT, list_id INT, wid BIGINT, v BINARY")
          .repartition(NLG, "lg").sortWithinPartitions("lg", "list_id", "wid")
          .mapInArrow(write_groups, "lg INT, n BIGINT")).collect()
sizes = {r.lg: r.n for r in groups}
rows = sum(sizes.values())
assert len(sizes) == len(groups), "a list group was written twice"
assert rows == man["rows"], (rows, man["rows"])
manifest = {"build": BUILD, "rows": rows, "lists": NLIST, "lists_per_group": LPG, "centroids": dbutils.widgets.get("centroids"),
            "groups": [{"lg": g, "n": sizes[g]} for g in sorted(sizes)], "seconds": round(time.time() - T0)}
with open(f"{OUT}/manifest.json", "w") as f:
    json.dump(manifest, f)
print(f"{len(sizes)} list groups, {rows:,} vectors (largest group {max(sizes.values()):,}), {manifest['seconds']}s")
dbutils.notebook.exit(json.dumps({k: manifest[k] for k in ("build", "rows", "seconds")}))
