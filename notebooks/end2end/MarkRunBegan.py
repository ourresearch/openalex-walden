# Databricks notebook source
# oxjob #3749 (review v31): the first task of the End 2 End writes down, under the run's own id, when the run began. A
# repair keeps that id, but its {{job.start_time}} is the repair's own (tested 20 Dec 2026), so only a run's first attempt
# writes, once. Works_Base_Bylines and Publish_Works read it: a run begun before a change of the Language Archive's work
# ids ended publishes nothing, whatever it reruns. Nothing waits on this task; a run with no row here is stopped by any
# such change. Goes with the two checks (oxjob 3749's LAUNCH, After Day 4)
RUNS = "openalex.works.language_archive_runs"
run_id, start_ms, repairs = (dbutils.widgets.get(k) for k in ("job_run_id", "run_start_ms", "repair_count"))
spark.sql(f"CREATE TABLE IF NOT EXISTS {RUNS} (job_run_id STRING, began TIMESTAMP)")
if repairs == "0":
    spark.sql(f"""MERGE INTO {RUNS} t
        USING (SELECT :run_id AS job_run_id, TIMESTAMP_MILLIS(CAST(:start_ms AS BIGINT)) AS began) r
        ON t.job_run_id = r.job_run_id WHEN NOT MATCHED THEN INSERT (job_run_id, began) VALUES (r.job_run_id, r.began)""",
              args={"run_id": run_id, "start_ms": start_ms})
row = spark.sql(f"SELECT began FROM {RUNS} WHERE job_run_id = :run_id", args={"run_id": run_id}).collect()
print(f"run {run_id}, repair {repairs}: began {row[0].began if row else 'not on record: any change of the ids stops it'}")
