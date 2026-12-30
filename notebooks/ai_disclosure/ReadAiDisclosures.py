"""AI-use disclosures (oxjob #2788): find the works that say AI was used to make them, and their own statement of it.

Each run:
  1. Queue (queue.sql): texts not gone over yet (full text or abstract of visible works from 2023 on, by text hash) go
     through the patterns; passages that may state AI use land in openalex.works.work_ai_disclosure_queue.
  2. Read, through Claude's Message Batches API (half price): Haiku screens every queued passage, the likeliest classes
     first; a yes it can't stand behind alone goes to a second reader (ai_disclosure.checker). Reads are appended to
     work_ai_disclosure_reads; a batch's ids and reserved dollars are in work_ai_disclosure_batches, so a rerun collects
     the batches a dead run left open (at most the one being sent when it died is paid twice).
  3. Served table (served.sql): openalex.works.work_ai_disclosures, one row per yes. CreateWorksEnriched reads it.

Money: a batch is sent only while (spent this run + what the open batches hold back + its own) <= --max-usd, and the sum over
all runs stays under --max-total-usd; a batch that doesn't fit is cut to what does. The rest waits for the next run. A run
that leaves passages unread because of --max-total-usd still serves what it read, then fails, so the stop is seen. The
first screen batch goes alone: the rest follow once it came back with under 5% errors (else the run fails).
Corrections: a work in openalex.works.work_ai_disclosure_suppressed is never served, whatever a later read says.
An error is never an answer: the passage is read again next run, at most 3 times. A refusal is final: Claude's safety filter
declines some passages from papers on dangerous pathogens (about 600 of 2.46M in the backfill); they stay unread, the work
stays without a disclosure, and they are not tried again (retried together, they tripped the 5% stop on 12 Dec 2026).

    argv: [--max-usd 15] [--max-total-usd 2000] [--days-back 5] [--queue 1] [--strata ft_decl,...] [--max-open 16]
          [--per-batch 15000] [--limit 0] [--max-minutes 600] [--max-change-pct 5]
The served table is swapped in only if it lost no more than --max-change-pct percent of its rows.
Revert: CreateWorksEnriched's has_ai_disclosure / ai_disclosure cells; the tables here feed nothing else.
"""
import json, os, sys, time
from collections import Counter, defaultdict

HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
sys.path.insert(0, HERE)
import ai_disclosure as A  # noqa: E402

import anthropic  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

spark = SparkSession.builder.getOrCreate()
T0 = time.time()


def arg(k, d):
    return type(d)(next((sys.argv[i + 1] for i, x in enumerate(sys.argv) if x == k and i + 1 < len(sys.argv)), d))


MAX_USD, MAX_TOTAL = arg("--max-usd", 15.0), arg("--max-total-usd", 2000.0)
DAYS_BACK, DO_QUEUE, LIMIT = arg("--days-back", 5), arg("--queue", 1), arg("--limit", 0)
MAX_OPEN, PER_BATCH, MAX_MIN = arg("--max-open", 16), arg("--per-batch", 15000), arg("--max-minutes", 600)
MAX_CHANGE = arg("--max-change-pct", 5.0)
PRIORITY = ["ft_decl", "ft_use", "ft_near", "abs_t1", "abs_formal", "abs_t2", "ft_named", "abs_t3"]
STRATA = [s for s in arg("--strata", "").split(",") if s] or PRIORITY
P = "openalex.works.work_ai_disclosure"
QUEUE, READS, BATCHES, SERVED, PLAN = f"{P}_queue", f"{P}_reads", f"{P}_batches", f"{P}s", f"{P}_plan"
VER = A.READER_VERSION
assert all(s in PRIORITY for s in STRATA), STRATA


def log(*a):
    print(time.strftime("%H:%M:%S", time.gmtime()), *a, flush=True)


def sql(q):
    return spark.sql("-- oxjob 2788\n" + q)


def one(q):
    return sql(q).collect()[0]


# ---- 1. queue ----
if DO_QUEUE:
    # back to the last time texts were gone over, and 3 days more: an outage skips nothing
    last = f"(SELECT date(max(scanned_at)) FROM {P}_scanned)" if spark.catalog.tableExists(f"{P}_scanned") else "NULL"
    since = one(f"""SELECT string(least(date_sub(current_date(), {DAYS_BACK}),
      date_sub(coalesce({last}, current_date()), 3))) AS d""")["d"]
    text = open(os.path.join(HERE, "queue.sql")).read().replace("{{since}}", since)
    for st in [s for s in text.split(";\n") if any(x.strip() and not x.strip().startswith("--") for x in s.splitlines())]:
        sql(st)
    log(f"gone over: {one(f'SELECT count(*) AS n FROM {P}_todo')['n']:,} new texts (works changed since {since})")

READ_COLS = ("work_id BIGINT, text_kind STRING, text_hash BIGINT, stratum STRING, role STRING, ai_used BOOLEAN, "
             "did_the_work BOOLEAN, ai_systems ARRAY<STRING>, statement STRING, statement_words INT, statement_why STRING, "
             "confidence STRING, model STRING, reader_version STRING, error STRING, usd DOUBLE, batch_id STRING")
sql(f"""CREATE TABLE IF NOT EXISTS {READS} ({READ_COLS}, read_at TIMESTAMP) CLUSTER BY (work_id)
  COMMENT 'oxjob #2788: every model read of a queued passage (role screen or check); append-only, latest counts'""")
sql(f"""CREATE TABLE IF NOT EXISTS {BATCHES} (batch_id STRING, role STRING, model STRING, effort STRING,
  reader_version STRING, status STRING, items ARRAY<STRUCT<work_id: BIGINT, text_kind: STRING, text_hash: BIGINT>>,
  n INT, n_error INT, reserved_usd DOUBLE, usd DOUBLE, at TIMESTAMP)
  COMMENT 'oxjob #2788: Message Batches events, submitted then collected; a submitted batch with no collected row is open'""")

sql(f"""CREATE TABLE IF NOT EXISTS {P}_suppressed (work_id BIGINT, reason STRING, added_by STRING, added_at TIMESTAMP)
  COMMENT 'oxjob #2788: corrections. A work here never carries has_ai_disclosure, whatever a later read says'""")

# ---- 2. what is left to read ----
Q1 = f"(SELECT * FROM {QUEUE} QUALIFY row_number() OVER (PARTITION BY work_id, text_kind ORDER BY queued_at DESC) = 1)"
OPEN = f"""(SELECT b.* FROM {BATCHES} b WHERE b.status = 'submitted' AND b.reader_version = '{VER}'
  AND NOT EXISTS (SELECT 1 FROM {BATCHES} c WHERE c.batch_id = b.batch_id AND c.status = 'collected'))"""
KEY = "x.work_id = q.work_id AND x.text_kind = q.text_kind AND x.text_hash = q.text_hash"


def left_over(role):
    """Queued passages with no answer for this role, not in an open batch, not refused, not failed 3 times."""
    return f"""LEFT ANTI JOIN (SELECT work_id, text_kind, text_hash FROM {READS} WHERE reader_version = '{VER}' AND role = '{role}'
      GROUP BY 1, 2, 3 HAVING count_if(ai_used IS NOT NULL) > 0 OR count_if(error = 'refusal') > 0 OR count(*) >= 3
      UNION ALL SELECT i.work_id, i.text_kind, i.text_hash FROM (SELECT explode(items) AS i FROM {OPEN} WHERE role = '{role}')) x ON {KEY}"""


order = ", ".join(f"'{s}'" for s in PRIORITY)
strata = ", ".join(f"'{s}'" for s in STRATA)
sql(f"""CREATE OR REPLACE TABLE {PLAN} CLUSTER BY (chunk) AS
  WITH t AS (SELECT q.* FROM {Q1} q {left_over('screen')} WHERE q.stratum IN ({strata})
    {f'ORDER BY array_position(array({order}), q.stratum), xxhash64(q.work_id) LIMIT {LIMIT}' if LIMIT else ''}),
  n AS (SELECT stratum, ceil(count(*) / {PER_BATCH}) AS parts FROM t GROUP BY stratum)
  SELECT t.*, array_position(array({order}), t.stratum) * 10000 + pmod(xxhash64(t.work_id, t.text_kind), n.parts) AS chunk
  FROM t JOIN n USING (stratum)""")
chunks = [(int(r["chunk"]), int(r["n"])) for r in sql(f"SELECT chunk, count(*) AS n FROM {PLAN} GROUP BY chunk ORDER BY chunk").collect()]
log(f"to screen: {sum(n for _, n in chunks):,} passages in {len(chunks)} batches, classes {STRATA}")

TEXT = "work_id, text_kind, text_hash, stratum, publication_year, type, title, source_name, text"
spent_before = float(one(f"SELECT coalesce(sum(usd), 0) AS u FROM {BATCHES} WHERE status = 'collected'")["u"])
log(f"spent by earlier runs ${spent_before:,.2f}; this run at most ${MAX_USD:,.2f}, all runs at most ${MAX_TOTAL:,.2f}")

from pyspark.dbutils import DBUtils  # noqa: E402

client = anthropic.Anthropic(api_key=DBUtils(spark).secrets.get("anthropic", "api_key"), max_retries=8, timeout=900.0)
open_b, waiting, tot = {}, defaultdict(list), Counter()
usd = 0.0


def need_check(rows):
    """Passages whose screen said yes and needs a second reader -> the waiting list of that reader."""
    for r, label in rows:
        c = A.checker(r["stratum"], label)
        if c:
            waiting[c].append(r)


# batches a dead run left open, and yeses it never had checked
for b in sql(f"SELECT batch_id, role, model, effort, reserved_usd FROM {OPEN}").collect():
    rows = sql(f"""SELECT {', '.join('q.' + c for c in TEXT.split(', '))} FROM {QUEUE} q LEFT SEMI JOIN
      (SELECT i.* FROM (SELECT explode(items) AS i FROM {BATCHES} WHERE batch_id = '{b['batch_id']}' AND status = 'submitted')) x
      ON {KEY}""").collect()
    open_b[b["batch_id"]] = dict(role=b["role"], model=b["model"], reserved=b["reserved_usd"],
                                 rows={f"{r['work_id']}_{r['text_kind'][0]}": r.asDict() for r in rows})
for r in sql(f"""SELECT {', '.join('q.' + c for c in TEXT.split(', '))}, s.confidence FROM {Q1} q
    JOIN (SELECT * FROM {READS} WHERE reader_version = '{VER}' AND role = 'screen' AND ai_used
          QUALIFY row_number() OVER (PARTITION BY work_id, text_kind, text_hash ORDER BY read_at DESC) = 1) s
      ON s.work_id = q.work_id AND s.text_kind = q.text_kind AND s.text_hash = q.text_hash
    {left_over('check')} WHERE q.stratum IN ({strata})
      AND NOT (q.stratum IN ('ft_decl', 'abs_formal') AND s.confidence = 'high')""").collect():
    r = r.asDict()
    need_check([(r, {"ai_used": True, "confidence": r.pop("confidence")})])
log(f"carried over: {len(open_b)} open batches, {sum(map(len, waiting.values())):,} yeses waiting for a second reader")


def fits(model):
    """How many reads of this model the money left allows now."""
    held = sum(b["reserved"] for b in open_b.values())
    return int(min(MAX_USD - usd - held, MAX_TOTAL - spent_before - usd - held) / A.RESERVE[model])


def submit(role, model, effort, rows):
    ids = {f"{r['work_id']}_{r['text_kind'][0]}": r for r in rows}
    bid = client.messages.batches.create(
        requests=[{"custom_id": k, "params": A.params(r, model, effort)} for k, r in ids.items()]).id
    reserved = len(ids) * A.RESERVE[model]
    spark.createDataFrame([(bid, role, model, effort, VER, "submitted",
                            [(int(r["work_id"]), r["text_kind"], int(r["text_hash"])) for r in ids.values()], len(ids), None,
                            reserved, None)],
                          "batch_id STRING, role STRING, model STRING, effort STRING, reader_version STRING, status STRING, "
                          "items ARRAY<STRUCT<work_id: BIGINT, text_kind: STRING, text_hash: BIGINT>>, n INT, n_error INT, "
                          "reserved_usd DOUBLE, usd DOUBLE").createOrReplaceTempView("ev")
    sql(f"INSERT INTO {BATCHES} SELECT *, current_timestamp() FROM ev")
    open_b[bid] = dict(role=role, model=model, reserved=reserved, rows=ids)
    log(f"sent {bid}: {role}, {model}, {len(ids):,} passages; {len(open_b)} open, ${usd:,.2f} spent")


def collect(bid):
    global usd
    b = open_b[bid]
    out, yes, n_err, b_usd = [], [], 0, 0.0
    for x in client.messages.batches.results(bid):
        r = b["rows"].get(x.custom_id)
        if r is None:
            continue
        label, err, c = None, None, 0.0
        if x.result.type != "succeeded":
            err = x.result.type
        else:
            m = x.result.message
            c = A.cost(b["model"], m.usage)
            if m.stop_reason != "end_turn":
                err = m.stop_reason
            else:
                try:
                    label = json.loads("".join(p.text for p in m.content if p.type == "text"))
                except ValueError:
                    err = "bad output"
        b_usd += c
        n_err += label is None
        f = A.finish(r, label)
        g = label or {}
        out.append((int(r["work_id"]), r["text_kind"], int(r["text_hash"]), r["stratum"], b["role"], g.get("ai_used"),
                    g.get("did_the_work"), g.get("ai_systems"), f["statement"], f.get("statement_words"), f["statement_why"],
                    g.get("confidence"), b["model"], VER, err, c, bid))
        if label and label["ai_used"]:
            tot[f"{b['role']} yes"] += 1
            if b["role"] == "screen":
                yes.append((r, label))
    spark.createDataFrame(out, READ_COLS).createOrReplaceTempView("rd")
    sql(f"INSERT INTO {READS} SELECT *, current_timestamp() FROM rd")
    sql(f"""INSERT INTO {BATCHES} VALUES ('{bid}', '{b['role']}', '{b['model']}', NULL, '{VER}', 'collected', NULL, {len(out)},
      {n_err}, NULL, {b_usd}, current_timestamp())""")
    usd += b_usd
    tot[f"{b['role']} read"] += len(out)
    tot["errors"] += n_err
    del open_b[bid]
    need_check(yes)
    log(f"got {bid}: {b['role']} {len(out):,}, {n_err} errors, ${b_usd:.2f} (${b_usd / max(len(out), 1):.6f} a read); "
        f"${usd:,.2f} spent; {dict(tot)}")
    if len(out) < len(b["rows"]):
        log(f"WARNING {bid}: {len(b['rows']) - len(out)} passages came back without a result; read again next run")
    if n_err > 0.05 * max(len(out), 1) and len(out) >= 200:
        raise RuntimeError(f"{n_err} of {len(out)} reads failed in {bid}: stopped; open batches are collected next run")


proven, stopped = False, None  # proven: a screen batch of this run came back fine
try:
    while True:
        for bid in list(open_b):
            if client.messages.batches.retrieve(bid).processing_status == "ended":
                role = open_b[bid]["role"]
                collect(bid)
                proven = proven or role == "screen"
        if (time.time() - T0) / 60 > MAX_MIN:
            stopped = "time"  # what is still out is collected by the next run
            break
        stopped = None
        while len(open_b) < MAX_OPEN:
            # second readers first: a full batch, or whatever waits once nothing is left to screen
            screens = bool(chunks) or any(b["role"] == "screen" for b in open_b.values())
            c = next((c for c, w in waiting.items() if len(w) >= 5000 or (w and not screens)), None)
            if c:
                n = min(PER_BATCH, len(waiting[c]), fits(c[0]))
                if n < min(500, len(waiting[c])):
                    stopped = "budget"
                    break
                submit("check", *c, waiting[c][:n])
                waiting[c] = waiting[c][n:]
            elif chunks and (proven or not open_b):
                k, n = chunks[0]
                if fits(A.SCREEN[0]) < n:
                    stopped = "budget"
                    break
                submit("screen", *A.SCREEN, [r.asDict() for r in sql(f"SELECT {TEXT} FROM {PLAN} WHERE chunk = {k}").collect()])
                chunks.pop(0)
            else:
                break
        if not open_b:  # nothing out: done, or the money left fits nothing more
            break
        time.sleep(30)
finally:
    log(f"read: ${usd:,.2f}, {dict(tot)}, stopped by {stopped}; left to screen {sum(n for _, n in chunks):,}, "
        f"waiting for a second reader {sum(map(len, waiting.values())):,}")

# ---- 3. the served table ----
NEW = f"{P}s_new"
sql(open(os.path.join(HERE, "served.sql")).read().replace("{{version}}", VER).replace("{{target}}", NEW))
n_new = one(f"SELECT count(*) AS n FROM {NEW}")["n"]
n_old = one(f"SELECT count(*) AS n FROM {SERVED}")["n"] if spark.catalog.tableExists(SERVED) else 0
lost = one(f"SELECT count(*) AS n FROM {SERVED} o LEFT ANTI JOIN {NEW} n USING (work_id)")["n"] if n_old else 0
log(f"served: {n_old:,} -> {n_new:,} works; {lost:,} no longer a yes")
if n_old and lost > n_old * MAX_CHANGE / 100:
    raise SystemExit(f"{lost:,} of {n_old:,} works would lose their disclosure (over {MAX_CHANGE}%): {SERVED} not replaced")
sql(f"CREATE OR REPLACE TABLE {SERVED} DEEP CLONE {NEW}")
# the cap over all runs, not tonight's, is what held passages back: no later run will read them either, so say it loudly
if stopped == "budget" and MAX_TOTAL - spent_before < MAX_USD:
    raise SystemExit(f"--max-total-usd ${MAX_TOTAL:,.0f} is used up (${spent_before + usd:,.2f} spent): new papers get no AI disclosure "
                     f"until it is raised. Price the next stretch first (oxjob #2788, README Cost estimate).")
log("done")
