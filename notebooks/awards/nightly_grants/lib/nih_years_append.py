"""AppendNihYears: the day's batch of new NIH year records, appended to the fold list before Nightly Grants binds it (oxjob #2326).

Until 9 Dec each new NIH feed object left that week's new years served as their own awards beside their folded project, outside its
amount and amounts_by_year, until someone re-ran the hand batch (nih-per-year-1130/attach/build-and-gate.sh, load_batch.py). This
runs the same builder and gates every day (nih_fold.years_batch_sql / years_batch_gates) and appends what passes as one batch,
nih-years-<UTC date>. A record joins its project the night after it is first served (the build reads yesterday's served awards).
Most days there is nothing to add and nothing is written.

Fails closed, nothing written, on: a parameter out of range; a production start outside 22:00-23:30 UTC; a Nightly Grants run without
finished_at (an afternoon check run holds it: the job retries 45 min later); more rows than max_rows; any gate; a Nightly that starts,
or 23:40 UTC passing, before the write; the day's batch_id already on the list. One INSERT, then a postcondition.
Undo: the batch lands after 18:00 UTC, so it rides that night whatever happens to it (the Nightly reads a DELETE under 6 hours old as
half a rewrite, DELETE_REWRITE_HOURS). After the night, the one-batch undo per batch_id (rcn-dedupe build_undo.py, as for
nih-years-00), any morning before 18:00 UTC within 7 days; never a RESTORE of the registry tables.
"""
import re
from datetime import datetime, timezone

import nih_fold

PROD = nih_fold.YEARS_RELATIONS["manifest"]
RUNS = "openalex.awards.award_nightly_runs"
DEV = re.compile(r"^openalex_dev\.rohan_lab\.[a-z0-9_]+$")
BATCH_VIEW = "nih_years_batch"
COLUMNS = "loser_id,target_id,evidence_class,batch_id,evidence_json"


def check_params(manifest, max_rows, dry_run, relations=None):
    """(manifest, max_rows int, dry_run bool). Production reads and writes the prod relations only; a dev manifest copy may read
    other dev relations (a frozen state for a proof), never write anywhere but itself."""
    if manifest != PROD and not DEV.match(manifest or ""):
        raise RuntimeError("PARAMS: manifest must be %s or an openalex_dev.rohan_lab dev copy, not %r" % (PROD, manifest))
    if not re.fullmatch(r"[0-9]{1,5}", str(max_rows)) or not 1 <= int(max_rows) <= nih_fold.YEARS_MAX_ROWS:
        raise RuntimeError("PARAMS: max_rows must be an integer in 1..%d, not %r" % (nih_fold.YEARS_MAX_ROWS, max_rows))
    if str(dry_run) not in ("true", "false"):
        raise RuntimeError("PARAMS: dry_run must be 'true' or 'false', not %r" % (dry_run,))
    relations = dict(relations or {})
    if relations and manifest == PROD:
        raise RuntimeError("PARAMS: other relations only with a dev manifest copy")
    for k, v in relations.items():
        if k not in ("awards", "entities", "transitions", "runs") or not DEV.match(v or ""):
            raise RuntimeError("PARAMS: relation %s=%r is not a dev table" % (k, v))
    return manifest, int(max_rows), str(dry_run) == "true", relations


def _n(spark, query):
    return int(spark.sql(query).collect()[0]["n"])


def _open_runs(spark, runs):
    return _n(spark, f"SELECT count(*) n FROM {runs} WHERE finished_at IS NULL")


def in_start_window(now):
    return now.hour == 22 or (now.hour == 23 and now.minute < 30)


def before_write_deadline(now):
    return now.hour == 22 or (now.hour == 23 and now.minute < 40)


def run(spark, manifest=PROD, max_rows=nih_fold.YEARS_MAX_ROWS, dry_run="false", relations=None, clock=None):
    """Build, gate and (unless dry run) append the day's batch. Returns a summary dict; raises (nothing written) on any failure."""
    clock = clock or (lambda: datetime.now(timezone.utc))
    manifest, max_rows, dry, rel = check_params(manifest, max_rows, dry_run, relations)
    prod = manifest == PROD
    runs = rel.get("runs", RUNS)
    src = {k: rel.get(k, nih_fold.YEARS_RELATIONS[k]) for k in ("awards", "entities", "transitions")}
    now = clock()
    if prod and not in_start_window(now):
        raise RuntimeError("OUTSIDE_WINDOW: production runs start 22:00-23:30 UTC only; nothing written")
    if _open_runs(spark, runs):
        raise RuntimeError("NIGHTLY_RUN_IN_PROGRESS: Nightly Grants has a run without finished_at; nothing written")
    batch_id = nih_fold.YEARS_BATCH_PREFIX + now.strftime("%Y%m%d")
    built = spark.sql(nih_fold.years_batch_sql(batch_id, manifest=manifest, **src))
    rows = built.collect()
    out = {"batch_id": batch_id, "manifest": manifest, "rows": len(rows), "written": 0, "dry_run": dry}
    if len(rows) > max_rows:
        raise RuntimeError("FUSE: %d rows today, more than max_rows %d; nothing written. Review the NIH file before raising it"
                           % (len(rows), max_rows))
    if not rows:
        return out
    spark.createDataFrame(rows, built.schema).createOrReplaceTempView(BATCH_VIEW)
    for name, query in nih_fold.years_batch_gates(BATCH_VIEW, manifest=manifest, awards=src["awards"], entities=src["entities"]):
        n = _n(spark, query)
        out["gate_" + name] = n
        if n:
            raise RuntimeError("GATE %s: %d rows; nothing written" % (name, n))
    info = spark.sql(f"""SELECT count(DISTINCT b.target_id) projects,count(o.amount) with_amount,sum(o.amount) amount
      FROM {BATCH_VIEW} b LEFT JOIN {src['awards']} o ON o.id=b.loser_id""").collect()[0]
    out.update(projects=int(info["projects"]), with_amount=int(info["with_amount"]),
               amount=float(info["amount"]) if info["amount"] is not None else 0.0,
               examples=[(int(r["loser_id"]), int(r["target_id"])) for r in sorted(rows, key=lambda r: r["loser_id"])[:10]])
    if dry:
        return out
    now = clock()
    if _open_runs(spark, runs) or (prod and not before_write_deadline(now)):
        raise RuntimeError("LATE_OR_NIGHTLY_STARTED: nothing written")
    if _n(spark, f"SELECT count(*) n FROM {manifest} WHERE batch_id={nih_fold.literal(batch_id)}"):
        raise RuntimeError("BATCH_EXISTS: %s is on the list already; nothing written" % batch_id)
    spark.sql(f"INSERT INTO {manifest} ({COLUMNS},loaded_at) SELECT {COLUMNS},current_timestamp() FROM {BATCH_VIEW}")
    landed = _n(spark, f"""SELECT count(*) n FROM {manifest} m JOIN {BATCH_VIEW} b
      ON m.loser_id=b.loser_id AND m.target_id=b.target_id AND m.batch_id=b.batch_id""")
    if landed != len(rows):
        raise RuntimeError("POSTCONDITION: %d of %d rows landed under %s; read the list back before any retry"
                           % (landed, len(rows), batch_id))
    out["written"] = landed
    return out
