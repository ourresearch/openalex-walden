"""Reads the declared review links whose reviewing record is not typed a review, and says which are reviews (oxjob #2481).

CreateWorkReviewLinks step 3c drops such a pair as 'not typed a review' unless openalex.works.review_link_judgments answers
"review". This script asks review_judge.py's question (Claude) for every dropped pair that has no answer yet, or whose records changed
since (card_hash), and stores the answers; the next Work Links run admits them. Runs beside RecheckReviews (jobs/review_recheck.yaml),
which it doesn't depend on. A failed call stores nothing: the pair keeps its last answer, if any, and is asked again next run. A refused
one is stored as no_answer: the pair stays out until its records change.
At most --max-output-tokens a run, thinking included (a normal day has a handful of new pairs); what doesn't fit waits for the next.
Undo: DELETE FROM openalex.works.review_link_judgments (all, or chosen rows); the links leave with the next Work Links run.
    argv: [--dry-run 0] [--max-output-tokens 120000]
"""
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
sys.path.insert(0, HERE)
import review_judge as J  # noqa: E402

import anthropic  # noqa: E402
from pyspark.dbutils import DBUtils  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

spark = SparkSession.builder.getOrCreate()


def arg(k, d):
    return type(d)(next((sys.argv[i + 1] for i, x in enumerate(sys.argv) if x == k and i + 1 < len(sys.argv)), d))


DRY, MAX_OUT = arg("--dry-run", 0), arg("--max-output-tokens", 120000)
T = "openalex.works.review_link_judgments"
spark.sql(J.TABLE_SQL)
have = {(r["origin_work_id"], r["target_work_id"]): r["card_hash"]
        for r in spark.sql(f"SELECT origin_work_id, target_work_id, card_hash FROM {T} WHERE version = {J.VERSION}").collect()}
pairs = [r.asDict() for r in spark.sql(J.PAIRS_SQL).collect()]
by_hand = {(r["origin_work_id"], r["target_work_id"]) for r in spark.sql(f"SELECT origin_work_id, target_work_id FROM {T} WHERE model = 'by hand'").collect()}
todo = [p for p in pairs if (k := (p["origin_work_id"], p["target_work_id"])) not in by_hand and have.get(k) != J.card_hash(p)]
print(f"{len(pairs):,} dropped pairs, {len(todo):,} to read")
todo = [] if DRY else todo
client = anthropic.Anthropic(api_key=DBUtils(spark).secrets.get("anthropic", "api_key"), max_retries=6, timeout=300.0)


def read(p):
    try:
        m = client.messages.create(**J.request(p))
        if m.stop_reason != "end_turn":
            print("no answer", p["origin_work_id"], p["target_work_id"], m.stop_reason)
            a = {"answer": "no_answer", "reason": f"the model stopped: {m.stop_reason}"}  # kept, so it isn't paid for again
        else:
            a = json.loads("".join(b.text for b in m.content if b.type == "text"))
        return (p["origin_work_id"], p["target_work_id"], a["answer"], a["reason"], J.card_hash(p), J.VERSION, m.model), m.usage.output_tokens
    except Exception as e:
        print("failed", p["origin_work_id"], p["target_work_id"], repr(e)[:200])
        return None, 0


got = []
with ThreadPoolExecutor(12) as ex:
    while todo and sum(c for _, c in got) < MAX_OUT:  # checked every 24 reads
        got += ex.map(read, todo[:24])
        todo = todo[24:]
rows = [r for r, _ in got if r]
print(f"{len(rows):,} answers, {sum(c for _, c in got):,} output tokens")
for r in rows:
    print(" ", r[2], f"W{r[0]} -> W{r[1]}", r[3])
if rows:
    spark.createDataFrame(rows, "origin_work_id BIGINT, target_work_id BIGINT, answer STRING, reason STRING, card_hash STRING, version INT, model STRING"
                          ).createOrReplaceTempView("new_rows")
    spark.sql(f"""-- oxjob 2481
MERGE INTO {T} t USING new_rows n ON t.origin_work_id = n.origin_work_id AND t.target_work_id = n.target_work_id
WHEN MATCHED AND NOT (t.model <=> 'by hand') THEN UPDATE SET answer = n.answer, reason = n.reason, card_hash = n.card_hash, version = n.version, model = n.model, judged_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (origin_work_id, target_work_id, answer, reason, card_hash, version, model, judged_at)
  VALUES (n.origin_work_id, n.target_work_id, n.answer, n.reason, n.card_hash, n.version, n.model, current_timestamp())""")
if got and not rows:
    raise RuntimeError("every read failed")
