# Databricks notebook source
# MAGIC %md
# MAGIC # Set the knn GPU pools' ready machines (oxjob #2198)
# MAGIC
# MAGIC Two pools (g5.2xlarge workers, a g5.4xlarge driver, zone us-east-1f) that Map Work Ids' knn cluster takes its machines
# MAGIC from (Casey, 4 Dec, after one trial night: 18 + 1 ready in 7 min). End 2 End's `Warm_Knn_Pools` asks them for ready
# MAGIC machines ~20 min before the search; KnnSearch sets them back to 0 once its cluster has grown; `Cool_Knn_Pools` (after
# MAGIC Map_Work_Ids) and the daily `Knn Pools Reset` set 0 too. Released machines stop after the pools' 2-minute idle timeout.
# MAGIC `observe_minutes` > 0 times the arrival, then releases them (the 3 Dec trial).

# COMMAND ----------

import json
import os
import sys
import time

sys.path.insert(0, os.getcwd())
import lwm  # noqa: E402

# COMMAND ----------

for name, default in [("workers_pool", ""), ("driver_pool", ""), ("workers", "0"), ("driver", "0"), ("observe_minutes", "0"),
                      ("never_fail", "0")]:
    dbutils.widgets.text(name, default)
pools = {dbutils.widgets.get("workers_pool"): int(dbutils.widgets.get("workers")),
         dbutils.widgets.get("driver_pool"): int(dbutils.widgets.get("driver"))}
observe = int(dbutils.widgets.get("observe_minutes"))


def run():
    for p, n in pools.items():
        lwm.set_pool_ready(p, n)
    if observe > 0:
        return watch()


def watch():
    w, t0, seen, last = lwm.client(), time.time(), [], {}
    try:
        while time.time() - t0 < observe * 60:
            s = {p: w.instance_pools.get(p).stats for p in pools}
            last = {p: ((x.idle_count or 0) if x else 0) for p, x in s.items()}
            seen.append([round(time.time() - t0)] + [last[p] for p in pools])
            if all(last[p] >= n for p, n in pools.items()):
                break
            time.sleep(30)
    finally:
        for p in pools:
            lwm.set_pool_ready(p, 0)
    first = {p: next((r[0] for r in seen if r[1 + i] >= 1), None) for i, p in enumerate(pools)}
    full = {p: next((r[0] for r in seen if r[1 + i] >= n), None) for i, (p, n) in enumerate(pools.items())}
    return {"asked": list(pools.values()), "got": [last.get(p) for p in pools], "first_s": list(first.values()),
            "full_s": list(full.values()), "timeline": seen[-40:]}


# End 2 End's steps pass never_fail=1: a trial must not mark the night failed (the daily reset job still fails loudly)
try:
    out = run()
except Exception as e:
    if dbutils.widgets.get("never_fail") != "1":
        raise
    out = {"error": repr(e)[:500]}
if out:
    lwm.log(json.dumps(out)[:2000])
    dbutils.notebook.exit(json.dumps(out)[:4000])
