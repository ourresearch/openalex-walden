"""Every AI review is read before it shows: this is where it is read (oxjob #2481, 29 Dec 2026).

CreateWorkReviewLinks step 4 holds back each review whose record names an AI ("review not read yet") until it has a row in
openalex.works.review_screen, and never serves an AI review answered "hold". This script gives those reviews their row: Claude answers
review_screen.py's two questions from the review's record (title, byline, description) beside the works it reviews. A record that
changed since (card_hash) is read again. A review that people signed and whose record says an AI took part gets one more question, who did it
(done_by): one that an AI did shows only once openalex.org marks it "AI review, read with caution" (labeled_at). Each review an AI did gets a last question, of its byline alone: does it name a person (names_person)? Without one it doesn't show. A new review turns up in a Work Links run (18:00 UTC), is read here at 00:30 UTC
(jobs/review_recheck.yaml), and shows from the next Work Links run.
A failed call stores nothing: the review waits for the next run. A refused one is stored as no_answer, does not show, is printed, and is
asked again the next run. Answers are stored every 100 reads. At most --max-reads reviews a run (one or two model calls each), never-read ones first; what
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
have = {r["work_id"]: r for r in spark.sql(f"SELECT work_id, card_hash, made_by_ai, done_by FROM {S.TABLE} WHERE model = 'by hand' OR (version = {S.VERSION} AND verdict <> 'no_answer')").collect()}
reviews = [r.asDict(recursive=True) for r in spark.sql(S.REVIEWS_SQL).collect()]


def current(p):
    r = have.get(p["work_id"])
    return bool(r) and r["card_hash"] == S.card_hash(p) and not (S.needs_who(p, r["made_by_ai"]) and r["done_by"] is None)


unread = sorted((p for p in reviews if not current(p)), key=lambda p: p["work_id"] in have)  # never read first
print(f"{len(reviews):,} reviews that name an AI, {len(unread):,} to read, {sum(p['work_id'] not in have for p in unread):,} of them never read")
client = anthropic.Anthropic(api_key=DBUtils(spark).secrets.get("anthropic", "api_key"), max_retries=6, timeout=300.0)


def read(p):
    try:
        m = client.messages.create(**S.request(p))
        done_by = None
        a = (json.loads("".join(b.text for b in m.content if b.type == "text")) if m.stop_reason == "end_turn" else
             {"made_by_ai": "unsure", "verdict": "no_answer", "hold_reason": "none", "reason": f"the model stopped: {m.stop_reason}"})
        if S.needs_who(p, a["made_by_ai"]):
            try:
                w = json.loads("".join(b.text for b in client.messages.create(**S.who_request(p)).content if b.type == "text"))
                done_by, a["reason"] = w["done_by"], f"{a['reason']} Done by {w['done_by']}: {w['reason']}"
            except Exception as e:  # stored without done_by: the review waits, and is asked again the next run
                print("who did it: no answer", p["work_id"], repr(e)[:200])
        return (p["work_id"], a["made_by_ai"], a["verdict"], a["hold_reason"], a["reason"], S.card_hash(p), S.VERSION, m.model, done_by)
    except Exception as e:
        print("failed", p["work_id"], repr(e)[:200])


def store(rows):
    spark.createDataFrame(rows, S.ROW).createOrReplaceTempView("new_rows")
    spark.sql(f"""-- oxjob 2481
MERGE INTO {S.TABLE} t USING new_rows n ON t.work_id = n.work_id
WHEN MATCHED THEN UPDATE SET made_by_ai = n.made_by_ai, verdict = n.verdict, hold_reason = n.hold_reason, reason = n.reason,
  card_hash = n.card_hash, version = n.version, model = n.model, done_by = n.done_by, names_person = NULL, read_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (work_id, made_by_ai, verdict, hold_reason, reason, card_hash, version, model, done_by, read_at)
  VALUES (n.work_id, n.made_by_ai, n.verdict, n.hold_reason, n.reason, n.card_hash, n.version, n.model, n.done_by, current_timestamp())""")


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
            print(" ", r[2], f"W{r[0]}", "made by AI: " + r[1] + (f", done by: {r[8]}" if r[8] else ""), r[3], "|", r[4])
    # its own pass, so an answer given by hand to the other questions stays; a new reading clears it (store), and a failed call is asked again the next run
    byline = {p["work_id"]: p["authors"] for p in reviews}
    todo = [r["work_id"] for r in spark.sql(f"SELECT work_id FROM {S.TABLE} WHERE made_by_ai = 'yes' AND coalesce(done_by, 'ai') = 'ai' AND names_person IS NULL").collect() if r["work_id"] in byline]

    def named(w):
        try:
            return w, json.loads("".join(b.text for b in client.messages.create(**S.name_request(byline[w])).content if b.type == "text"))["names_person"]
        except Exception as e:
            print("names a person: no answer", w, repr(e)[:200])

    with ThreadPoolExecutor(12) as ex:
        names = [r for r in ex.map(named, todo) if r]
    if names:
        spark.createDataFrame(names, "work_id BIGINT, names_person STRING").createOrReplaceTempView("new_names")
        spark.sql(f"-- oxjob 2481\nMERGE INTO {S.TABLE} t USING new_names n ON t.work_id = n.work_id WHEN MATCHED THEN UPDATE SET names_person = n.names_person")
    print(f"{len(todo)} bylines asked, {len(names)} answered; no person named: {[(f'W{w}', byline[w]) for w, a in names if a == 'no']}")
    if failed > max(2, len(asked) / 10):
        raise RuntimeError(f"{failed} of {len(asked)} reads failed; what was read is stored")
