"""Every AI review is read before it shows: this is where it is read (oxjob #2481, 29 Dec 2026).

CreateWorkReviewLinks step 4 holds back each review whose record names an AI ("review not read yet") until it has a row in
openalex.works.review_screen, and never serves an AI review answered "hold". This script gives those reviews their row: Claude answers
review_screen.py's two questions from the review's record (title, byline, description) beside the works it reviews. A record that
changed since (card_hash) is read again. A new review turns up in a Work Links run (18:00 UTC), is read here at 00:30 UTC
(jobs/review_recheck.yaml), and shows from the next Work Links run.
A failed call stores nothing: the review waits for the next run. A refused one is stored as no_answer, does not show, is printed, and is
asked again the next run. Answers are stored every 100 reads. At most --max-reads model calls a run, never-read reviews first; what
doesn't fit waits. The task fails when over a tenth of its calls failed.
Undo: take the review_screen lines out of CreateWorkReviewLinks step 4 and this task out of jobs/review_recheck.yaml, then
DROP TABLE openalex.works.review_screen.
One review let through by hand: UPDATE openalex.works.review_screen SET verdict = 'show', model = 'by hand', reason = '<why>'
WHERE work_id = <id> (kept until its record changes).
    argv: [--dry-run 0] [--max-reads 400]
"""
import json
import os
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
sys.path.insert(0, HERE)
import review_screen as S  # noqa: E402

import anthropic  # noqa: E402
from pyspark.dbutils import DBUtils  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

spark = SparkSession.builder.getOrCreate()


def arg(k, d):
    return type(d)(next((sys.argv[i + 1] for i, x in enumerate(sys.argv) if x == k and i + 1 < len(sys.argv)), d))


DRY, MAX = arg("--dry-run", 0), arg("--max-reads", 400)
spark.sql(S.TABLE_SQL)
have = {r["work_id"]: r["card_hash"] for r in spark.sql(f"SELECT work_id, card_hash FROM {S.TABLE} WHERE model = 'by hand' OR (version = {S.VERSION} AND verdict <> 'no_answer')").collect()}
reviews = [r.asDict(recursive=True) for r in spark.sql(S.REVIEWS_SQL).collect()]
unread = sorted((p for p in reviews if have.get(p["work_id"]) != S.card_hash(p)), key=lambda p: p["work_id"] in have)  # never read first
print(f"{len(reviews):,} reviews that name an AI, {len(unread):,} to read, {sum(p['work_id'] not in have for p in unread):,} of them never read")
client = anthropic.Anthropic(api_key=DBUtils(spark).secrets.get("anthropic", "api_key"), max_retries=6, timeout=300.0)


def read(p):
    try:
        m = client.messages.create(**S.request(p))
        a = (json.loads("".join(b.text for b in m.content if b.type == "text")) if m.stop_reason == "end_turn" else
             {"made_by_ai": "unsure", "verdict": "no_answer", "hold_reason": "none", "reason": f"the model stopped: {m.stop_reason}"})
        return (p["work_id"], a["made_by_ai"], a["verdict"], a["hold_reason"], a["reason"], S.card_hash(p), S.VERSION, m.model)
    except Exception as e:
        print("failed", p["work_id"], repr(e)[:200])


def store(rows):
    spark.createDataFrame(rows, S.ROW).createOrReplaceTempView("new_rows")
    spark.sql(f"""-- oxjob 2481
MERGE INTO {S.TABLE} t USING new_rows n ON t.work_id = n.work_id
WHEN MATCHED THEN UPDATE SET made_by_ai = n.made_by_ai, verdict = n.verdict, hold_reason = n.hold_reason, reason = n.reason,
  card_hash = n.card_hash, version = n.version, model = n.model, read_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (work_id, made_by_ai, verdict, hold_reason, reason, card_hash, version, model, read_at)
  VALUES (n.work_id, n.made_by_ai, n.verdict, n.hold_reason, n.reason, n.card_hash, n.version, n.model, current_timestamp())""")


if not DRY:
    asked, got = unread[:MAX], []
    for i in range(0, len(asked), 100):
        with ThreadPoolExecutor(12) as ex:
            batch = [r for r in ex.map(read, asked[i:i + 100]) if r]
        if batch:
            store(batch)
        got += batch
    failed = len(asked) - len(got)
    print(f"{len(got):,} read: {dict(Counter((r[1], r[2]) for r in got))}; {failed:,} failed; {len(unread) - len(got):,} wait for the next run")
    for r in got:
        if r[2] != "show" or r[1] != "no":
            print(" ", r[2], f"W{r[0]}", "made by AI: " + r[1], r[3], "|", r[4])
    if failed > max(2, len(asked) / 10):
        raise RuntimeError(f"{failed} of {len(asked)} reads failed; what was read is stored")
