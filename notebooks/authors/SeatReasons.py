# Databricks notebook source
# oxjob #2790: why each author seat points to its profile.
# TEMPORARY DIAGNOSTIC: nothing may depend on this. Revisit 2027-03-31 (Nick decides: keep, change or remove).
# To remove it: delete this file and its job, DROP VIEW openalex.authors.seat_provenance, DROP TABLE openalex.authors.seat_reasons.
#
# A seat is one author position on one work, a row of openalex.works.work_authors. Once a day this job lists the seats whose author_id
# changed since it last looked, and writes the reason for each to openalex.authors.seat_reasons, one row per seat, latest reason only.
# It only READS work_authors (Delta can read the table as of an earlier version) and the logs that the matcher, profkit, ORCID Sync and
# the other steps already keep. No writer has to do anything. If it fails or is switched off, no seat and no nightly run is affected.
#
# The changes are taken one period at a time, split where the End 2 End run starts and ends, so a day's move is not credited to the
# night's refresh of the same row. If a seat changes twice in one period, only its last change is seen. Old versions of the table are
# readable for about 7 days: after a longer gap the job starts again at the oldest readable version and says so.
import datetime as dt
import json
import re
import time

WA = "openalex.works.work_authors"
OUT = "openalex.authors.seat_reasons"
LOOKUP = "openalex.authors.seat_provenance"
A = "openalex.authors"
END2END = "616701029470182"
REVISIT = dt.date(2027, 3, 31)
USERS = {"736e2b72-37fd-4cbd-9313-0e68514ab813": "pipeline", "0dd23fea-2866-45fa-9fa2-bdba55b1a0d0": "casey-mini"}  # service principals
MESSAGE = "Temporary diagnostic (oxjob #2790): nothing may depend on this. Revisit 2027-03-31."

DDL = """CREATE TABLE IF NOT EXISTS {out} (
  row_id BIGINT COMMENT 'Delta row id of the seat in work_authors: stays with the seat when its position in the byline changes',
  work_id BIGINT, author_sequence BIGINT COMMENT 'position when the reason was written',
  author_id BIGINT COMMENT 'the profile this reason is for (NULL: the seat was left blank). A reason counts only while the seat still holds it',
  assigned_by STRING COMMENT 'which step or run set author_id, e.g. match:vector, oxjob2437:profkit:oxjob2437-orgs, unexplained:<user>:v<version>',
  assigned_at TIMESTAMP COMMENT 'when, from the log, else the commit',
  commit_version BIGINT COMMENT 'work_authors version that last wrote the row in that period',
  checked_version BIGINT COMMENT 'work_authors version this job had read up to',
  checked_at TIMESTAMP)
CLUSTER BY (work_id) COMMENT '{message} One row per seat whose author_id has a known reason. No row = unknown.'"""

VIEW = """CREATE OR REPLACE VIEW {view} COMMENT '{message} Look up why a seat points to its profile: filter on work_id or author_id.' AS
SELECT wa.work_id, wa.author_sequence, wa.raw_author_name, wa.author_id, c.author_id AS served_author_id,
  CASE WHEN c.author_id <=> wa.author_id THEN r.assigned_by WHEN c.author_id IS NULL THEN 'curation:remove' ELSE 'curation:claim' END AS assigned_by,
  CASE WHEN c.author_id <=> wa.author_id THEN r.assigned_at END AS assigned_at,
  CONCAT(CASE WHEN NOT (c.author_id <=> wa.author_id) THEN 'A user curation sets the served profile; author_id is what the pipeline chose'
       WHEN r.assigned_by IS NULL THEN 'Unknown: set before the logs this reads began'
       WHEN r.k = 'match:orcid' THEN 'Nightly matcher: same ORCID'
       WHEN r.k = 'match:name' THEN 'Nightly matcher: name plus institution, source or other evidence'
       WHEN r.k = 'match:vector' THEN 'Nightly matcher: text embeddings'
       WHEN r.k = 'match:no_match' THEN 'Nightly matcher: no profile fit, so it left the seat blank'
       WHEN r.k = 'match:new_profile' THEN 'Nightly matcher: no profile fit, or several did, so it made a new one'
       WHEN r.k LIKE 'rebind:name:%' THEN 'The byline changed and the seat followed its name (#1893)'
       WHEN r.k LIKE 'rematch:%' THEN 'Blanked so the matcher decides again (#649, #3491)'
       WHEN r.k LIKE 'carry:%' THEN 'Taken from the same seat on a merged-away copy of the work (#2121)'
       WHEN r.k LIKE 'orcid_sync:%' THEN 'ORCID Sync: the ORCID record or printed iD says so (#3346)'
       WHEN r.k = 'uwa:legacy_id' THEN 'New seat, id copied from the old legacy table'
       WHEN r.k = 'uwa:0c_summary_org' THEN 'Summary credited to the service that wrote it (#2535)'
       WHEN r.k = 'uwa:deleted_profile' THEN 'Its profile was deleted: moved to the successor, or blanked (#1949, #1126)'
       WHEN r.k LIKE '%profkit:%' THEN 'A profkit run moved it (the oxjob is in the code; revert: = put back)'
       WHEN r.k LIKE 'unexplained:%' THEN 'No log explains it: the user and work_authors version that wrote it' END,
       CASE WHEN c.author_id <=> wa.author_id AND r.assigned_by LIKE 'inferred:%' THEN ' (worked out later from old logs)' ELSE '' END) AS meaning
FROM (SELECT _metadata.row_id AS rid, work_id, author_sequence, raw_author_name, author_id FROM {wa}) wa
LEFT JOIN (SELECT *, REGEXP_REPLACE(assigned_by, '^inferred:', '') AS k FROM {out}) r ON r.work_id = wa.work_id AND r.row_id = wa.rid AND r.author_id <=> wa.author_id
LEFT JOIN openalex.works.work_authors_curated c ON c.work_id = wa.work_id AND c.author_sequence = wa.author_sequence"""


def ts(x):
    x = x if isinstance(x, dt.datetime) else dt.datetime.fromisoformat(str(x).replace("Z", "+00:00"))
    return x if x.tzinfo else x.replace(tzinfo=dt.timezone.utc)  # Spark hands back UTC times without a zone


def lit(x):
    return "TIMESTAMP'%s'" % ts(x).astimezone(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%fZ")


def periods(history, last, now):
    """[(lo, hi, 'day'|'night')]: versions (lo, hi] of one period each, split at the End 2 End run's first and last write."""
    writes = [h for h in sorted(history, key=lambda h: int(h["version"])) if last < int(h["version"]) <= now]
    nights = {}
    for h in writes:
        job = h.get("job")
        job = (json.loads(job) if isinstance(job, str) else job) or {}
        if h["operation"] in ("MERGE", "DELETE", "WRITE", "UPDATE") and str(job.get("jobId")) == END2END:
            nights.setdefault(str(job.get("jobRunId")), []).append(int(h["version"]))
    out, lo = [], last
    for first, end in sorted((min(v), max(v)) for v in nights.values()):
        if first - 1 > lo:
            out.append((lo, first - 1, "day"))
        out.append((max(lo, first - 1), end, "night"))
        lo = end
    if now > lo:
        out.append((lo, now, "day"))
    return out


def profkit_evidence(sql, t0, t1):
    """profkit logs each run before it moves the seats, and keeps one table per run with every seat it moved."""
    a, b = lit(ts(t0) - dt.timedelta(minutes=30)), lit(t1)
    runs = []
    # a run written by a script of its own logs its per-seat table in `moves` instead (e.g. oxjob3620-unback1)
    for log, name, moves in ((f"{A}.profkit_seatmv_runs", "profkit_seatmv_prestate_", "MAX(moves)"), (f"{A}.oxjob1305_apply_decisions", "oxjob1305_apply_prestate_", "NULL")):
        for r in sql(f"SELECT run_id, {moves} AS moves, MAX(applied_at) applied_at, MAX(reverted_at) reverted_at FROM {log} WHERE applied_at BETWEEN {a} AND {b} OR reverted_at BETWEEN {a} AND {b} GROUP BY run_id"):
            runs.append((r["run_id"], r["applied_at"], r["reverted_at"], name + re.sub(r"[-.]", "_", r["run_id"]).lower(), r["moves"]))
    if not runs:
        return []
    names = ", ".join("'%s'" % n for n in sorted({r[3] for r in runs} | {r[4].split(".")[-1].lower() for r in runs if r[4]}))
    where = {r["table_name"]: "openalex.%s.%s" % (r["table_schema"], r["table_name"]) for r in sql(
        "SELECT table_schema, table_name FROM openalex.information_schema.columns WHERE table_schema IN ('authors', 'transient') "
        f"AND table_name IN ({names}) AND column_name IN ('work_id', 'author_sequence', 'to_author_id', 'winner_id') GROUP BY 1, 2 HAVING COUNT(*) = 3")}
    out = []
    for run, applied, reverted, name, moves in runs:
        old, new = ("from_author_id", "to_author_id") if name.startswith("profkit") else ("author_id", "winner_id")
        if name not in where and moves:
            name = moves.split(".")[-1].lower()
        if name not in where:
            print(f"  no per-seat table for profkit run {run} ({name}): its seats will show as unexplained")
            continue
        rid = re.sub(r"[^a-z0-9._-]+", "-", run.lower())
        m = re.match(r"oxjob(\d+)", rid)
        code = (f"oxjob{m.group(1)}:" if m else "") + "profkit:" + rid
        lo, hi = ts(t0) - dt.timedelta(minutes=30), ts(t1)
        if lo <= ts(applied) <= hi:
            out.append(f"SELECT work_id, CAST(author_sequence AS BIGINT), CAST({new} AS BIGINT), '{code}', {lit(applied)} FROM {where[name]}")
        if reverted and lo <= ts(reverted) <= hi:
            out.append(f"SELECT work_id, CAST(author_sequence AS BIGINT), CAST({old} AS BIGINT), 'revert:{code}', {lit(reverted)} FROM {where[name]}")
    return out


def reasons_sql(sql, history, lo, hi, kind, wa=WA):
    """One row per seat whose author_id differs between versions lo and hi, with its reason."""
    at = {int(h["version"]): h for h in history}
    t0, t1 = at[lo]["timestamp"], at[hi]["timestamp"]
    d0, d1 = ts(t0).date(), ts(t1).date()
    ev = profkit_evidence(sql, t0, t1)
    ev.append(f"SELECT o.work_id, CAST(o.author_sequence AS BIGINT), o.to_author_id, CONCAT('orcid_sync:', o.kind), r.write_ts FROM {A}.orcid_sync_ops o "
              f"JOIN {A}.orcid_sync_runs r ON r.run_id = o.run_id WHERE o.status = 'act' AND r.write_ts BETWEEN {lit(ts(t0) - dt.timedelta(minutes=30))} AND {lit(t1)}")
    if kind == "night":  # the nightly steps' own logs; a night that crosses midnight UTC logs under either date
        day = f"run_date BETWEEN DATE'{d0}' AND DATE'{d1}'"
        since = lit(t0)
        ev += [f"SELECT work_id, CAST(author_sequence AS BIGINT), existing_author_id, CONCAT('match:', match_method), logged_at FROM {A}.author_assignment_log WHERE {day} AND logged_at >= {since} AND match_outcome = 'MATCHED'",
               f"SELECT work_id, CAST(author_sequence AS BIGINT), new_author_id, CONCAT('rebind:name:', COALESCE(rule, 'unknown')), logged_at FROM {A}.author_rebind_log WHERE {day} AND logged_at >= {since} AND applied",
               f"SELECT work_id, CAST(author_sequence AS BIGINT), author_id, CONCAT('carry:merged_work:', COALESCE(class, 'unknown')), logged_at FROM openalex.works.merged_author_carry_log WHERE {day} AND logged_at >= {since} AND applied",
               f"SELECT work_id, CAST(author_sequence AS BIGINT), CAST(NULL AS BIGINT), CONCAT('rematch:', change_class), detected_at FROM {A}.author_rematch_log WHERE {day}"]
        night = f"""
         WHEN so.work_id IS NOT NULL THEN 'uwa:0c_summary_org'
         WHEN un.work_id IS NOT NULL THEN CASE WHEN ch.author_id IS NULL THEN 'match:no_match' ELSE 'match:new_profile' END
         WHEN gone.author_id IS NOT NULL THEN 'uwa:deleted_profile'
         WHEN ch.new_seat THEN 'uwa:legacy_id'"""
        joins = f"""
LEFT JOIN (SELECT DISTINCT work_id FROM {A}.summary_org_seat_log WHERE {day}) so ON so.work_id = ch.work_id
LEFT JOIN (SELECT DISTINCT work_id, CAST(author_sequence AS BIGINT) s FROM {A}.author_assignment_log WHERE {day} AND logged_at >= {since} AND match_outcome <> 'MATCHED') un ON un.work_id = ch.work_id AND un.s = ch.author_sequence
LEFT JOIN (SELECT author_id FROM {A}.deleted_authors UNION SELECT id FROM {A}.merged_author_ids) gone ON gone.author_id = ch.old_author_id"""
    else:
        night, joins = "", ""
    users = "\n  UNION ALL ".join("SELECT %d v, '%s' usr, %s ts" % (int(h["version"]), USERS.get(str(h["userName"]), re.sub(r"@.*|[^A-Za-z0-9@._-]", "", str(h["userName"])).lower()), lit(h["timestamp"]))
                                 for h in history if lo < int(h["version"]) <= hi)
    evs = "\n  UNION ALL ".join(ev)
    return f"""WITH cur AS (SELECT _metadata.row_id rid, _metadata.row_commit_version v, work_id, author_sequence, author_id FROM {wa} VERSION AS OF {hi} WHERE _metadata.row_commit_version > {lo}),
old AS (SELECT _metadata.row_id rid, work_id, author_id FROM {wa} VERSION AS OF {lo}),
ch AS (SELECT cur.*, old.rid IS NULL new_seat, old.author_id old_author_id FROM cur LEFT JOIN old ON old.work_id = cur.work_id AND old.rid = cur.rid
  WHERE CASE WHEN old.rid IS NULL THEN cur.author_id IS NOT NULL ELSE NOT (cur.author_id <=> old.author_id) END),
ev (work_id, s, a, k, t) AS ({evs}),
e AS (SELECT work_id, s, COALESCE(a, -1) a, max_by(k, t) k, MAX(t) t FROM ev GROUP BY 1, 2, 3),
c AS ({users})
SELECT ch.rid AS row_id, ch.work_id, CAST(ch.author_sequence AS BIGINT) author_sequence, ch.author_id,
  CASE WHEN e.k IS NOT NULL THEN e.k{night}
       ELSE CONCAT('unexplained:', COALESCE(c.usr, 'unknown'), ':v', ch.v) END AS assigned_by,
  COALESCE(e.t, c.ts, {lit(t1)}) AS assigned_at, ch.v AS commit_version, CAST({hi} AS BIGINT) AS checked_version, current_timestamp() AS checked_at
FROM ch LEFT JOIN e ON e.work_id = ch.work_id AND e.s = ch.author_sequence AND e.a = COALESCE(ch.author_id, -1) LEFT JOIN c ON c.v = ch.v{joins}"""


def main(sql, wa=WA, out=OUT, start=None):
    if dt.date.today() >= REVISIT:
        print("PAST REVISIT DATE (2027-03-31): Nick decides whether to keep, change or remove this.")
    print(MESSAGE)
    sql(DDL.format(out=out, message=MESSAGE))
    if out == OUT:
        sql(VIEW.format(view=LOOKUP, message=MESSAGE, wa=wa, out=out))
    history = list(sql(f"DESCRIBE HISTORY {wa}"))
    now = max(int(h["version"]) for h in history)
    last = start or int(sql(f"SELECT COALESCE(MAX(checked_version), 0) v FROM {out}")[0]["v"])
    if not last:
        raise SystemExit("no starting version: run the backfill first, or pass start")
    readable = [int(h["version"]) for h in history if ts(h["timestamp"]) > dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=6)]
    if last < min(readable):
        print(f"GAP: last checked version {last} is too old to read; starting at {min(readable)}. Changes in between have no reason.")
        last = min(readable)
    for lo, hi, kind in periods(history, last, now):
        t = time.time()
        sql(f"""MERGE INTO {out} t USING ({reasons_sql(sql, history, lo, hi, kind, wa)}) s ON t.work_id = s.work_id AND t.row_id = s.row_id
WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
        got = sql(f"SELECT COUNT(*) n, COUNT_IF(assigned_by LIKE 'unexplained:%') bad FROM {out} WHERE checked_version = {hi}")[0]
        print(f"{kind} v{lo}-{hi}: {int(got['n']):,} seats, {int(got['bad']):,} unexplained, {time.time() - t:.0f} s", flush=True)


if "dbutils" in globals():
    spark.conf.set("spark.sql.session.timeZone", "UTC")  # noqa: F821
    dbutils.widgets.text("out", OUT)  # noqa: F821  (a test run writes to a table of its own, from a version it names)
    dbutils.widgets.text("start", "")  # noqa: F821
    main(lambda q: [r.asDict(recursive=True) for r in spark.sql(q).collect()], out=dbutils.widgets.get("out"),  # noqa: F821
         start=int(dbutils.widgets.get("start") or 0) or None)  # noqa: F821
