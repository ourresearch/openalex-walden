# Databricks notebook source
# MAGIC %md
# MAGIC # Set the knn GPU pools' ready machines (oxjob #2198)
# MAGIC
# MAGIC Two pools (g5.2xlarge workers, a g5.4xlarge driver, zone us-east-1f) that Map Work Ids' knn cluster takes its machines
# MAGIC from. End 2 End's `Warm_Knn_Pools` (beside Locations_with_Sources) asks them for ready machines, then, with `hold_minutes`
# MAGIC > 0, sets them back to 0 as soon as the knn cluster has taken the workers, or after hold_minutes. KnnSearch and the daily
# MAGIC `Knn Pools Reset` set 0 too. Released machines stop after the pools' 2-minute idle timeout.

# COMMAND ----------

import json
import os
import sys
import time

sys.path.insert(0, os.getcwd())
import lwm  # noqa: E402

# COMMAND ----------

for name, default in [("workers_pool", ""), ("driver_pool", ""), ("workers", "0"), ("driver", "0"), ("hold_minutes", "0"),
                      ("never_fail", "0")]:
    dbutils.widgets.text(name, default)
WP, DP = dbutils.widgets.get("workers_pool"), dbutils.widgets.get("driver_pool")
pools = {WP: int(dbutils.widgets.get("workers")), DP: int(dbutils.widgets.get("driver"))}
hold = int(dbutils.widgets.get("hold_minutes"))


def run():
    for p, n in pools.items():
        lwm.set_pool_ready(p, n)
    if hold > 0:
        return hold_then_release()


def hold_then_release():
    """Wait until the knn cluster has taken the ready workers (the pool's machines in use reach the ask), or hold_minutes."""
    w, t0, ready_s, taken_s = lwm.client(), time.time(), None, None
    try:
        while time.time() - t0 < hold * 60:
            st = w.instance_pools.get(WP).stats
            idle, used = ((st.idle_count or 0), (st.used_count or 0)) if st else (0, 0)
            if ready_s is None and idle + used >= pools[WP]:
                ready_s = round(time.time() - t0)
            if used >= pools[WP]:
                taken_s = round(time.time() - t0)
                break
            time.sleep(30)
    finally:
        for p in pools:
            lwm.set_pool_ready(p, 0)
    return {"asked": [pools[WP], pools[DP]], "ready_s": ready_s, "taken_s": taken_s, "released_s": round(time.time() - t0)}


# End 2 End passes never_fail=1: this step must not mark the night failed (the daily reset job still fails loudly)
try:
    out = run()
except Exception as e:
    if dbutils.widgets.get("never_fail") != "1":
        raise
    out = {"error": repr(e)[:500]}
if out:
    lwm.log(json.dumps(out))
    dbutils.notebook.exit(json.dumps(out))
