#!/usr/bin/env python3
"""Pre-clear one Walden End 2 End run for a planned change: name how far it may move each check.

Writes one row per flag to `openalex.works.e2e_overrides`, bound to one run: the window opens at the run's 03:00 UTC
start and closes 18 h later (the run plus a same-morning repair). Every capped gate in `walden_end2end` reads the row
through one function, `openalex.works.e2e_cap(flag, metric)` / `e2e_gate(...)` (notebooks/end2end/e2e_gate.sql).

A row raises only the checks it names, to the numbers it names (oxjob #2005, 4 Nov 2026). Every other check keeps its
own line. Until then a capped guardrails_override row raised Check 1 and switched Guardrails' loss checks and the
curation decline gates off. So name every planned change on the same command line:

    --max-changed N   works this run may stamp (Guardrails Check 1; its line is 7.5M)
    --add N           your change's stamps (x1.2), added to the row's cap inside the UPDATE itself, so a raise can't be
                      built on a stale read (a new row starts at the 7.5M line + N). Prefer it to --raise --max-changed
    --max-loss works=N,abstracts=N,...   losses (each check's line is 2M works; citations 5%; curations 10 rows)
    --max-deleted N   works that may disappear (TrackDeletedWorks / delete_works abort above N or above 0.5% of live
                      works, whichever is larger: a row never lowers their line, #2871); also names works=N on the
                      night's guardrails_override row (filed or raised in place for you)
    --add-deleted N   your change's deletions (x1.2), added to the deleted_works row's cap inside the UPDATE itself (a new
                      row starts at N); the night's works_total loss rises to at least the new cap. Prefer it to
                      --raise --max-deleted, for the same reason as --add (#2871, 10 Dec 2026)
    --current-run     a repair of the run in progress: the row stays open until the next run starts

Loss names (short or full): works (works_total), abstracts (both abstract checks), abstracts_any, abstracts_ii,
affiliations, institutions, fulltext, citations (total_citations), missing_author_ids, work_author_curations,
location_curations. Numbers take K/M suffixes (6.5M). A merge of N works can drop each "works with X" count by up to N:
count the losers that carry X and name it, or Guardrails fails that check. Name the night's total with headroom (x1.2).

Rules (they do not bend): whoever pilots the change runs this (Jason, 2026-10-14): for Jason's changes the job session
that owns the change runs it on his yes, `--by jason`, and says so in #bot as its own bot (never #dev, #2117);
Casey runs it for his own. Only for the
flag class that will actually fire. A night has ONE row per flag: the first change files it, every later change raises
it in place with --raise and the night's new totals. `guardrails_override` never authorises a mass delete or an
oversized feed; those have their own flags.

    scripts/preclear_e2e.py --max-changed 12000000 --reason "oxjob #1309 fallback cleanup, 10.9M works" --by jason
    scripts/preclear_e2e.py --max-changed 22M --max-loss abstracts=6M --reason "#1800 stand-in abstracts ..." --by jason
    scripts/preclear_e2e.py --flags guardrails_override,deleted_works_guard_override --max-changed 21.5M \
        --max-deleted 7.5M --max-loss abstracts=7M,affiliations=3M,institutions=3M --reason ... --by casey
    scripts/preclear_e2e.py --raise --max-changed 34M --max-loss abstracts=7.2M --reason "+ #1528 ..." --by jason
    scripts/preclear_e2e.py --raise --add 528K --reason "+ #952 ..." --by jason   # adds to whatever the row holds now
    scripts/preclear_e2e.py --flags deleted_works_guard_override --add-deleted 21K --reason "+ #3117 ..." --by jason
    scripts/preclear_e2e.py --current-run --raise --max-loss works=2.5M --reason ... --by ...  # this morning's repair
    scripts/preclear_e2e.py --night 2026-09-24 --max-changed ... --reason ... --by ...  # CT evening date of a later run
    scripts/preclear_e2e.py --list                                     # rows whose window has not ended
    scripts/preclear_e2e.py --cancel --night 2026-11-09 [--flags keep_replicas]   # close one run's rows (all its flags unless --flags)
    scripts/preclear_e2e.py --cancel --all                             # end every open window, every night
    add --dry-run to print the SQL instead of running it

On a machine with ~/plexus/logs (desk), every write appends one line to ~/plexus/logs/preclear_writes.jsonl: the flag,
the night, opened or raised, the oxjob, the stamp its reason segment carries, and the cap after (#2871: who filed what,
exactly, instead of guessing from times).

Needs the `databricks` CLI authenticated on this machine. Warehouse: $DATABRICKS_SQL_WAREHOUSE_ID
or the serverless default.
"""
import argparse
import fcntl
import json
import os
import re
import subprocess
import sys
import time
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

CT = ZoneInfo("America/Chicago")
TABLE = "openalex.works.e2e_overrides"
FLAGS = (
    "guardrails_override",
    "deleted_works_guard_override",
    "deleted_locations_guard_override",
    "wunpaywall_guard_override",
    "keep_replicas",     # sync_works: a large incremental sync keeps number_of_replicas at 1 instead of dropping to 0 (#1638)
    "hash_rebaseline",   # CreateWorksEnriched: changed works take the new content_hash without a new updated_date (#1386)
)
# The metrics a guardrails_override row may name in max_loss (Guardrails' guardrails_history names, and the curation
# decline gates). Short names a person types -> the metric names the gates read.
LOSS_METRICS = {
    "works": ["works_total"],
    "abstracts": ["works_with_abstract_any", "works_with_abstract_inverted_index"],
    "abstracts_any": ["works_with_abstract_any"],
    "abstracts_ii": ["works_with_abstract_inverted_index"],
    "affiliations": ["works_with_affiliation_strings"],
    "institutions": ["works_with_institution_ids"],
    "fulltext": ["works_with_fulltext"],
    "citations": ["total_citations"],
    "missing_author_ids": ["recent_works_missing_author_ids"],
    "work_author_curations": ["work_author_curations"],
    "location_curations": ["location_curations"],
    "reference_lists_filed": ["reference_lists_filed"],  # a count, not a loss: parse_work_references' 20% re-file line
    "author_orcid_seats": ["author_orcid_seats"],  # Authors job: seats a planned change takes out of author_orcid_seats (CreateAuthorObservedOrcids guard, #1642)
    "work_author_types": ["work_author_types"],  # TypeAuthorSeats: typed seats a planned rule change drops (#2437)
    "work_author_types_added": ["work_author_types_added"],  # a count, not a loss: typed seats a new rule or source adds (#2437)
    "location_matcher_qwen_usd": ["location_matcher_qwen_usd"],  # dollars, not a loss: Map Work Ids' score_qwen cap for a big night (#1642)
}
for _names in list(LOSS_METRICS.values()):
    for _m in _names:
        LOSS_METRICS.setdefault(_m, [_m])
WORKS_LOSS_LINE = 2_000_000          # Guardrails Checks 3-8
STAMPS_LINE = 7_500_000              # Guardrails Check 1
NIGHTLY_UTC_HOUR = 3          # walden_end2end schedule: 0 0 3 * * ? UTC (05:00 until 23 Nov 2026, oxjob #2473)
WINDOW_AFTER_START_H = 18     # a full run is ~12-14 h; 18 h also covers a morning repair run, and ends before the next nightly
DEFAULT_WAREHOUSE = "69a583ace3bdc8d0"
DESK_DEFAULT_WAREHOUSE = "1e51e877ff5308ca"  # X-Large default of desk sessions
PRECLEAR_WAREHOUSE = "9bf7f534241d5365"      # 2X-Small, enough for a few-row read or write


def sql(statement, warehouse):
    body = json.dumps({"warehouse_id": warehouse, "statement": statement, "wait_timeout": "50s"})
    out = subprocess.run(["databricks", "api", "post", "/api/2.0/sql/statements", "--json", body],
                         capture_output=True, text=True)
    try:
        d = json.loads(out.stdout)
    except json.JSONDecodeError:
        sys.exit(f"databricks api failed: {out.stdout[:300]} {out.stderr[:300]}")
    sid = d.get("statement_id")
    for _ in range(60):
        if d.get("status", {}).get("state") in ("SUCCEEDED", "FAILED", "CANCELED", "CLOSED"):
            break
        time.sleep(3)
        o = subprocess.run(["databricks", "api", "get", f"/api/2.0/sql/statements/{sid}"], capture_output=True, text=True)
        try:
            d = json.loads(o.stdout)
        except json.JSONDecodeError:
            continue                    # a flaky poll: ask again
    st = d.get("status", {})
    if st.get("state") in ("PENDING", "RUNNING") and sid:
        # never leave a write queued behind us: it could land after the caller gave up (or after the run starts)
        c = subprocess.run(["databricks", "api", "post", f"/api/2.0/sql/statements/{sid}/cancel"], capture_output=True, text=True)
        sys.exit(f"SQL still {st.get('state')} after ~4 min: cancel {'sent' if c.returncode == 0 else 'FAILED: ' + c.stderr[:200]} "
                 f"(statement {sid}); re-read with --list before trying again")
    if st.get("state") != "SUCCEEDED":
        sys.exit(f"SQL {st.get('state')}: {(st.get('error') or {}).get('message', '')[:400]}")
    cols = [c["name"] for c in d.get("manifest", {}).get("schema", {}).get("columns", [])]
    return cols, d.get("result", {}).get("data_array", []) or []


def run_start(night, current_run):
    """03:00 UTC start of the run this row is for: --current-run = the run that started most recently (a repair);
    --night = the run that follows that CT evening; otherwise the next run."""
    now = datetime.now(timezone.utc)
    today = now.replace(hour=NIGHTLY_UTC_HOUR, minute=0, second=0, microsecond=0)
    if current_run:
        return today if today <= now else today - timedelta(days=1)
    if night:
        d = date.fromisoformat(night) + timedelta(days=1)
        return datetime(d.year, d.month, d.day, NIGHTLY_UTC_HOUR, tzinfo=timezone.utc)
    return today if today > now else today + timedelta(days=1)


def count(s):
    """6000000, 6M, 6.5M, 250K -> int"""
    m = re.fullmatch(r"\s*([0-9][0-9_,]*(?:\.[0-9]+)?)\s*([kKmM]?)\s*", s or "")
    if not m:
        raise argparse.ArgumentTypeError(f"not a count: {s!r} (use 6000000, 6M or 250K)")
    n = float(m.group(1).replace(",", "").replace("_", ""))
    return int(round(n * {"": 1, "k": 1_000, "m": 1_000_000}[m.group(2).lower()]))


def losses(s):
    """'works=4.3M,abstracts=6M' -> {'works_total': 4300000, 'works_with_abstract_any': 6000000, ...}"""
    out = {}
    for part in filter(None, (p.strip() for p in (s or "").split(","))):
        if "=" not in part:
            raise argparse.ArgumentTypeError(f"--max-loss takes name=count pairs, got {part!r}")
        name, n = (x.strip() for x in part.split("=", 1))
        if name not in LOSS_METRICS:
            raise argparse.ArgumentTypeError(f"unknown loss {name!r}; known: {', '.join(sorted(LOSS_METRICS))}")
        for metric in LOSS_METRICS[name]:
            out[metric] = count(n)
    return out


def q(s):
    return "'" + s.replace("'", "''") + "'"


def map_sql(m):
    if not m:
        return "CAST(NULL AS MAP<STRING, BIGINT>)"
    return "map(" + ", ".join(f"{q(k)}, {int(v)}L" for k, v in sorted(m.items())) + ")"


def loss_update_sql(changes, lower):
    """max_loss with only `changes`' keys set, from the row's own value at write time: every other key stays as it is
    now (a loss another writer named since our read is kept), and a raise never lowers a key unless --lower."""
    keys = "array(" + ", ".join(q(k) for k in sorted(changes)) + ")"
    vals = ", ".join(f"{q(k)}, " + (f"{int(v)}L" if lower else f"greatest(coalesce(max_loss[{q(k)}], 0L), {int(v)}L)")
                     for k, v in sorted(changes.items()))
    return (f"map_concat(map_filter(coalesce(max_loss, CAST(map() AS MAP<STRING, BIGINT>)), "
            f"(k, v) -> NOT array_contains({keys}, k)), map({vals}))")


def show_map(m):
    return ", ".join(f"{k} {v:,}" for k, v in sorted(m.items())) if m else "no loss named"


WRITES_LOG = os.path.expanduser("~/plexus/logs/preclear_writes.jsonl")


def log_write(a, flag, kind, start, created, stamp, cap_after):
    """One line per write, for the readers that must know which job filed what (oxjob #2871: the pre-flight gate decides
    #1642's own margin from it). Only where ~/plexus/logs exists (desk); a failure to log never fails the pre-clear."""
    if a.dry_run or not os.path.isdir(os.path.dirname(WRITES_LOG)):
        return
    rec = {"at": datetime.now(CT).isoformat(timespec="seconds"), "stamp": stamp, "flag": flag, "kind": kind,
           "night": (start - timedelta(days=1)).date().isoformat(), "run_start": start.isoformat(),
           "row_created_at": created, "job": job_of(a), "by": a.by, "cap_after": cap_after,
           "add": a.add if flag == "guardrails_override" else a.add_deleted if flag == "deleted_works_guard_override" else None,
           "reason": (a.reason or "")[:300]}
    try:
        with open(WRITES_LOG, "a") as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            f.write(json.dumps(rec) + "\n")
    except OSError as e:
        print(f"NOTE: could not log the write to {WRITES_LOG}: {e}")


def job_of(a):
    return a.job or next(iter(re.findall(r"#(\d+)", a.reason or "")), None)


def checkout_fence(a):
    """One agent session per oxjob (oxjob #2407). On a machine where agent sessions hold oxjob checkouts
    (~/plexus/scripts/checkout.py), refuse a write unless this session holds the checkout of the job the change belongs
    to: --job, else the first #id in --reason. Two sessions raising the same row a minute apart is what this stops.
    Anywhere else it does nothing."""
    here = os.path.expanduser("~/plexus/scripts")
    if not os.path.exists(os.path.join(here, "checkout.py")):
        return
    sys.path.insert(0, here)
    import checkout
    checkout.fence([a.job], "guardrail pre-clear", (a.reason or "")[:160], text=a.reason or "", prefix="NOT WRITTEN")


def outside_review_gate(a):
    """A production data change gets an outside-model review before its first launch (oxjob #2443). On a machine with
    the review gate (~/plexus/scripts/review_gate.py), refuse a new pre-clear from an agent session that ran no outside
    review, unless --review-note says where it was reviewed or why none is needed. Anywhere else it does nothing."""
    here = os.path.expanduser("~/plexus/scripts")
    if not os.path.exists(os.path.join(here, "review_gate.py")):
        return
    sys.path.insert(0, here)
    import review_gate
    refusal = review_gate.gate("preclear", job_of(a), a.review_note)
    if refusal:
        sys.exit(refusal)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--flags", default="guardrails_override", help="comma-separated; default guardrails_override")
    ap.add_argument("--reason", help="what change, how many works, oxjob id")
    ap.add_argument("--by", help="who gave the yes")
    ap.add_argument("--job", help="the oxjob the change belongs to (default: the first #id in --reason)")
    ap.add_argument("--night", help="CT evening date (YYYY-MM-DD) the run belongs to; default = the next 03:00 UTC")
    ap.add_argument("--later-night", action="store_true",
                    help="allow any write (a new row or a raise) to a run after the next one (18 and 22 Nov 2026: lanes meant "
                         "the next run and filed or raised a later one: --night is the CT evening date, not the UTC run date)")
    ap.add_argument("--current-run", action="store_true", help="the run that started at the last 03:00 UTC (a repair)")
    ap.add_argument("--max-changed", type=count, help="guardrails_override: works this run may stamp (Check 1); default the 7.5M line")
    ap.add_argument("--add", type=count,
                    help="guardrails_override: add N stamps to the row's cap in the UPDATE itself (no stale base); a new row "
                         "starts at the 7.5M line + N. Instead of --max-changed")
    ap.add_argument("--max-deleted", type=count, help="deleted_works_guard_override: works that may disappear; also names works=N")
    ap.add_argument("--add-deleted", type=count,
                    help="deleted_works_guard_override: add N deletions to the row's cap in the UPDATE itself (no stale base); "
                         "a new row starts at N; works_total rises to at least the new cap. Instead of --max-deleted")
    ap.add_argument("--max-loss", type=losses, default={}, help="guardrails_override: losses by name, e.g. works=4.3M,abstracts=6M")
    ap.add_argument("--raise", dest="raise_", action="store_true",
                    help="raise the run's existing row in place to these totals, or file it if there is none "
                         "(a night has one row per flag)")
    ap.add_argument("--lower", action="store_true",
                    help="with --raise: let the new cap or a named loss be smaller than the row's (a change pulled out); "
                         "without it a smaller number is refused")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--cancel", action="store_true",
                    help="close the open rows of ONE run (--night or --current-run; only --flags if given); --all for every run")
    ap.add_argument("--all", dest="all_", action="store_true", help="with --cancel: close every open window, every night, every flag")
    ap.add_argument("--dry-run", action="store_true", help="print the SQL writes instead of running them")
    ap.add_argument("--before-start", action="store_true",
                    help="write only before the run starts: every write carries current_timestamp() < the start, so one that "
                         "is queued or slow and would land after it changes nothing (exit 1, NOT WRITTEN). #2871's gate")
    ap.add_argument("--review-note", help="the change's outside review ran in another session, or it needs none (a "
                                          "later wave inside the reviewed scope): say which (oxjob #2443)")
    ap.add_argument("--warehouse", default=None)
    a = ap.parse_args()
    if not (a.list or a.dry_run):
        checkout_fence(a)
    if not (a.list or a.dry_run or a.cancel or a.lower or a.current_run):
        outside_review_gate(a)
    wh = a.warehouse or os.environ.get("DATABRICKS_SQL_WAREHOUSE_ID") or DEFAULT_WAREHOUSE
    # A pre-clear reads and writes a few rows of e2e_overrides. Run straight from a desk shell, it would inherit the
    # shell's X-Large default warehouse; send that case to the 2X-Small one, as the preclear-e2e wrapper does
    # (oxjob #1642, #2365). Any other inherited warehouse, and an explicit --warehouse, are kept.
    if not a.warehouse and wh == DESK_DEFAULT_WAREHOUSE:
        wh = os.environ.get("PRECLEAR_WAREHOUSE_ID", PRECLEAR_WAREHOUSE)

    def write(statement):
        if a.dry_run:
            print(f"[dry run] {statement}")
            return [], []
        return sql(statement, wh)

    _, desc = sql(f"DESCRIBE {TABLE}", wh)
    have = {r[0] for r in desc}
    for col, typ in (("max_changed", "BIGINT"), ("max_loss", "MAP<STRING, BIGINT>")):
        if col not in have and not a.list:
            write(f"ALTER TABLE {TABLE} ADD COLUMNS ({col} {typ})")
            have.add(col) if not a.dry_run else None
    loss_json = "to_json(max_loss)" if "max_loss" in have else "CAST(NULL AS STRING)"

    if a.list:
        # Column order is read by #1642's shepherd (preflight.py): flag | from | until | max_changed | ... | requested_by | created_at
        cols, rows = sql(f"SELECT flag, valid_from, valid_until, max_changed, {loss_json} AS max_loss, reason, requested_by, "
                         f"created_at FROM {TABLE} WHERE valid_until > current_timestamp() ORDER BY valid_from", wh)
        print(" | ".join(cols)) if rows else print("no open windows")
        for r in rows:
            print(" | ".join(str(x) for x in r))
        return
    if a.cancel:
        # 9 Nov 2026 (#2111 / #1642): --cancel used to close EVERY open window whatever --night / --flags said, so closing one
        # mistaken row would also have closed the other nights' pre-clears. It now closes one run's rows unless --all.
        where = "valid_until > current_timestamp()"
        if not a.all_:
            if not (a.night or a.current_run):
                sys.exit("--cancel closes one run's rows: name the run with --night <CT evening date> or --current-run "
                         "(and --flags to close only some flags), or pass --all to close every open window")
            start = run_start(a.night, a.current_run)
            where += f" AND valid_from = TIMESTAMP '{start:%Y-%m-%d %H:%M:%S}'"
            if any(x == "--flags" or x.startswith("--flags=") for x in sys.argv[1:]):
                fl = [f.strip() for f in a.flags.split(",") if f.strip()]
                bad = [f for f in fl if f not in FLAGS]
                if bad:
                    sys.exit(f"unknown flag(s) {bad}; known: {', '.join(FLAGS)}")
                where += " AND flag IN (" + ", ".join(q(f) for f in fl) + ")"
            print(f"closing the open rows of the End 2 End run starting {start:%Y-%m-%d %H:%M} UTC"
                  f" ({(start - timedelta(days=1)):%Y-%m-%d} CT evening)")
        cols, rows = write(f"UPDATE {TABLE} SET valid_until = current_timestamp() WHERE {where}")
        print(f"closed {rows[0][0] if rows else 0} window(s)")
        return

    flags = [f.strip() for f in a.flags.split(",") if f.strip()]
    bad = [f for f in flags if f not in FLAGS]
    if bad:
        sys.exit(f"unknown flag(s) {bad}; known: {', '.join(FLAGS)}")
    if not a.reason or not a.by:
        sys.exit("--reason and --by are required (the reason is what the morning reader sees in Guardrails' output)")
    if a.current_run and a.night:
        sys.exit("--current-run and --night name different runs; give one")
    if a.max_changed is not None and "guardrails_override" not in flags:
        sys.exit("--max-changed caps guardrails_override; add it to --flags")
    # 19 Nov 2026 (#1642): sessions raise night 11-20's one row in turn, each sending a total it computed from its own read.
    # One read the row before three raises landed (10:50-10:56 CT) and sent its total at 11:00: higher than the row, so the
    # lower-cap refusal passed it, and 698,300 stamps vanished from the cap. --add does the sum in the UPDATE.
    if a.add is not None and a.max_changed is not None:
        sys.exit("--add and --max-changed both set the stamp cap; give one (--add for a raise)")
    if a.add is not None and "guardrails_override" not in flags:
        sys.exit("--add raises guardrails_override's cap; add it to --flags")
    if a.add is not None:
        a.raise_ = True    # --add is always raise-or-file: it adds to the night's one row, or files it at the line + N
    if a.max_loss and "guardrails_override" not in flags:
        sys.exit("--max-loss names Guardrails' and the curation gates' losses, which ride guardrails_override; add it to --flags")
    if a.max_deleted is not None and "deleted_works_guard_override" not in flags:
        sys.exit("--max-deleted caps deleted_works_guard_override; add it to --flags")
    # 9 Dec 2026 (#2871): --max-deleted is a total, so a rider's raise that lands between a reader's read and its write is
    # lost (the 19 Nov stamps loss, on the deletions row). --add-deleted does the sum in the UPDATE, like --add.
    if a.add_deleted is not None and a.max_deleted is not None:
        sys.exit("--add-deleted and --max-deleted both set the deletions cap; give one (--add-deleted for a raise)")
    if a.add_deleted is not None and "deleted_works_guard_override" not in flags:
        sys.exit("--add-deleted raises deleted_works_guard_override's cap; add it to --flags")
    if a.add_deleted is not None:
        a.raise_ = True    # raise-or-file, as --add

    loss = dict(a.max_loss)
    implicit = set()          # flags this command files or raises on its own (raise-or-file, never refused)
    works_from_deletions = a.add_deleted is not None   # works_total is set from the row's cap after the add, below
    deleted_total = a.max_deleted
    if a.add_deleted is not None and "guardrails_override" not in flags:
        flags.insert(0, "guardrails_override")
        implicit.add("guardrails_override")
    if a.max_deleted is not None:
        # Works deleted are works_total lost: the same number, named once, on the night's guardrails_override row too
        # (a deletion-only row would pass the deletion guard and then fail Guardrails' works-count check).
        if "guardrails_override" not in flags:
            flags.insert(0, "guardrails_override")
            implicit.add("guardrails_override")
        if "works_total" not in loss:
            loss["works_total"] = a.max_deleted
            works_from_deletions = True
        if a.max_deleted > WORKS_LOSS_LINE:
            unnamed = [m for m in ("works_with_abstract_any", "works_with_abstract_inverted_index",
                                   "works_with_affiliation_strings", "works_with_institution_ids", "works_with_fulltext")
                       if m not in loss]
            if unnamed:
                print(f"NOTE: a merge of {a.max_deleted:,} works can drop each of {', '.join(unnamed)} by up to that many. "
                      "Count the losers that carry each and name the ones over 2M (--max-loss), or Guardrails fails them.")

    start = run_start(a.night, a.current_run)
    nxt = run_start(None, False)
    if start > nxt and not a.later_night:
        # A row for a run after the next one is almost always a date slip (18 Nov 2026: #1199 filed '+10K on 10,771,000' as
        # a NEW 10.78M row on the 20 Nov run; #891's raise for the next run went to the one after). Filing early on purpose
        # is fine: say so with --later-night.
        _, later = sql(f"SELECT max_changed FROM {TABLE} WHERE valid_from = TIMESTAMP '{start:%Y-%m-%d %H:%M:%S}' "
                       f"AND valid_until > current_timestamp() AND flag IN ({', '.join(q(f) for f in flags)})", wh)
        # 22 Nov 2026: three lanes raised the 24 Nov row while meaning the 23 Nov run (#2515 by +15.43M, #1528 by +260K,
        # each undone by hand), because the later run already had a row, so the refusal below never fired. Any write to a
        # run after the next one now needs --later-night.
        ev = (nxt - timedelta(days=1)).date()
        has = f"already has a row ({int(later[0][0]):,})" if later and later[0][0] is not None else "has no row yet"
        sys.exit(f"refused: --night {a.night} is the run starting {start:%Y-%m-%d %H:%M} UTC, but the NEXT run starts "
                 f"{nxt:%Y-%m-%d %H:%M} UTC (--night {ev}); that later run {has}. --night takes the CT EVENING date, "
                 f"not the 03:00 UTC run date. For the next run use --night {ev} (add --raise if it has a row: --list). "
                 f"To file or raise the later run on purpose, add --later-night.")
    # A planned night's row closes 18 h after its start (the run and a morning repair). A --current-run row (a repair of
    # the run in progress, possibly late in the day) stays open until the next run starts, never into it.
    until = start + timedelta(hours=24 if a.current_run else WINDOW_AFTER_START_H)
    now = datetime.now(timezone.utc)
    if until <= now:
        sys.exit(f"that run's window ({until:%Y-%m-%d %H:%M} UTC) has already ended")
    caps = {"guardrails_override": a.max_changed, "deleted_works_guard_override": a.max_deleted}
    stamp = datetime.now(CT).strftime("%Y-%m-%d %H:%M CT")
    before = f" AND current_timestamp() < TIMESTAMP '{start:%Y-%m-%d %H:%M:%S}'" if a.before_start else ""
    if a.before_start and start <= datetime.now(timezone.utc):
        sys.exit(f"NOT WRITTEN: the run started {start:%Y-%m-%d %H:%M} UTC (--before-start)")

    def not_written(result, f):
        """--before-start: a write that changed no row was too late (or its row is gone): stop before the next flag."""
        rows = result[1] if result else []
        if a.before_start and not a.dry_run and rows and str(rows[0][0]) == "0":
            sys.exit(f"NOT WRITTEN: {f} changed no row (the run started at {start:%H:%M} UTC, or the row closed)")

    # Check every flag before writing any, so a refusal never leaves the night half written.
    plan = []
    for f in flags:
        _, existing = sql(f"SELECT cast(created_at AS STRING), max_changed, {loss_json}, reason FROM {TABLE} "
                          f"WHERE flag = {q(f)} AND valid_until > TIMESTAMP '{start:%Y-%m-%d %H:%M:%S}' "
                          f"AND valid_from < TIMESTAMP '{until:%Y-%m-%d %H:%M:%S}' "
                          f"AND valid_until > current_timestamp()", wh)
        raise_f = a.raise_ or f in implicit
        if existing and not raise_f:
            print(f"refused for {f}: this run already has a row (one row per flag per night):")
            for r in existing:
                print(f"   created {r[0]} UTC, max_changed {r[1]}, max_loss {r[2]}: {r[3][:160]}")
            sys.exit("raise it in place with the night's new totals: add --raise (same command)")
        if len(existing) > 1:
            sys.exit(f"--raise for {f}: this run has {len(existing)} rows; close the extras first (one row per flag per night)")
        if existing and f == "guardrails_override" and existing[0][1] is None and caps[f] is None:
            sys.exit("this run's guardrails_override row has no stamp cap (an uncapped legacy row): "
                     "give --max-changed with the night's total stamps")
        if existing and not a.lower:
            # 11 Nov 2026 (#1642): ten changes raised night 11-12's one row in a morning; one read a stale --list and its
            # --raise cut the cap 20.3M -> 18.8M without a word. A raise never lowers a number unless --lower says so.
            old_cap, old_loss = existing[0][1], (json.loads(existing[0][2]) if existing[0][2] else {})
            new_cap = caps.get(f)
            if new_cap is not None and old_cap is not None and int(new_cap) < int(old_cap):
                sys.exit(f"refused for {f}: {int(new_cap):,} is lower than the row's {int(old_cap):,}. Another change has raised "
                         "it since you read it: re-read with --list and add yours to the row's number (--lower only if a "
                         "change was pulled out)")
            if f == "guardrails_override":
                low = {k: v for k, v in loss.items() if k in old_loss and int(v) < int(old_loss[k])
                       and not (k == "works_total" and works_from_deletions)}
                if low:
                    sys.exit(f"refused for {f}: {show_map(low)} is lower than the row's "
                             f"{show_map({k: int(old_loss[k]) for k in low})}; add yours to the row's numbers (--lower only "
                             "if a change was pulled out)")
        plan.append((f, existing[0] if existing else None))
    if a.add_deleted is not None:
        plan.sort(key=lambda p: p[0] != "deleted_works_guard_override")   # its new cap names works_total below

    for f, row in plan:
        row_loss = loss if f == "guardrails_override" else {}
        if row:
            created, old_changed, old_loss_json, _ = row
            old_loss = json.loads(old_loss_json) if old_loss_json else {}
            new_loss = dict(old_loss)
            new_loss.update(row_loss)
            changes = dict(row_loss)
            if works_from_deletions and f == "guardrails_override" and deleted_total is not None:
                # derived from --max-deleted (the night's deletions): never lower a works_total someone named for more
                new_loss["works_total"] = max(int(old_loss.get("works_total", 0)), deleted_total)
                changes["works_total"] = max(int(changes.get("works_total", 0)), deleted_total)
            sets = [f"reason = concat(reason, {q(f' | RAISED {stamp} by {a.by}: {a.reason}')})"]
            # Only the keys this command names are set, from the row's value at write time (#2871): a map built from the
            # read above and written back whole would undo a loss another writer named in the seconds since.
            if changes:
                sets.insert(0, f"max_loss = {loss_update_sql(changes, a.lower)}")
            if caps.get(f) is not None:
                sets.insert(0, f"max_changed = {caps[f]}")
            elif f == "guardrails_override" and a.add is not None:
                sets.insert(0, f"max_changed = coalesce(max_changed, {STAMPS_LINE}) + {a.add}")
            elif f == "deleted_works_guard_override" and a.add_deleted is not None:
                sets.insert(0, f"max_changed = max_changed + {a.add_deleted}")   # a NULL (uncapped) row stays uncapped
            done = write(f"UPDATE {TABLE} SET {', '.join(sets)} WHERE flag = {q(f)} AND created_at = TIMESTAMP '{created}'"
                         + before)
            not_written(done, f)
            added = {"guardrails_override": a.add, "deleted_works_guard_override": a.add_deleted}.get(f)
            if added is not None and not a.dry_run:
                _, now_row = sql(f"SELECT max_changed FROM {TABLE} WHERE flag = {q(f)} AND created_at = TIMESTAMP '{created}'", wh)
                after = int(now_row[0][0]) if now_row and now_row[0][0] is not None else None
                if f == "deleted_works_guard_override":
                    deleted_total = after
                print(f"raised {f} in place (row of {created} UTC): max_changed +{added:,} -> "
                      f"{f'{after:,}' if after is not None else 'NULL (uncapped)'}"
                      + (f"; losses {show_map(new_loss)}" if f == "guardrails_override" else ""))
                log_write(a, f, "raised", start, created, stamp, after)
                continue
            after = caps.get(f) if caps.get(f) is not None else old_changed
            print(f"raised {f} in place (row of {created} UTC): max_changed {old_changed} -> {after}; losses {show_map(new_loss)}")
            log_write(a, f, "raised", start, created, stamp, int(after) if after is not None else None)
            continue
        cap = caps.get(f)
        if f == "guardrails_override" and cap is None:
            cap = STAMPS_LINE + (a.add or 0)     # a row names stamps explicitly; at the line it raises nothing (never NULL = uncapped)
        if f == "deleted_works_guard_override" and a.add_deleted is not None:
            cap = deleted_total = a.add_deleted
        if f == "guardrails_override" and works_from_deletions and deleted_total is not None:
            row_loss = dict(row_loss, works_total=max(int(row_loss.get("works_total", 0)), deleted_total))
        vals = (f"TIMESTAMP '{start:%Y-%m-%d %H:%M:%S}', TIMESTAMP '{until:%Y-%m-%d %H:%M:%S}', {q(f)}, {q(a.reason)}, "
                f"{q(a.by)}, current_timestamp(), {cap if cap is not None else 'NULL'}, {map_sql(row_loss)}")
        done = write(f"INSERT INTO {TABLE} (valid_from, valid_until, flag, reason, requested_by, created_at, max_changed, max_loss) "
                     + (f"SELECT {vals} WHERE true{before}" if before else f"VALUES ({vals})"))
        not_written(done, f)
        if not a.dry_run:
            # two writers that both saw no row both insert one (the smallest cap would win): say so at once
            _, n = sql(f"SELECT count(*) FROM {TABLE} WHERE flag = {q(f)} AND valid_from = TIMESTAMP "
                       f"'{start:%Y-%m-%d %H:%M:%S}' AND valid_until > current_timestamp()", wh)
            if n and int(n[0][0]) > 1:
                sys.exit(f"WARNING: the run now has {n[0][0]} open {f} rows (another writer filed one at the same moment); "
                         "the smallest cap wins: fold them into one by hand (--list)")
        named = f"stamps {cap:,}; {show_map(row_loss)}" if f == "guardrails_override" else (
            f"{cap:,} deletions" if cap is not None else "on")
        print(f"pre-cleared {f} ({named})")
        log_write(a, f, "opened", start, None, stamp, cap)

    print(f"for the End 2 End run starting {start:%Y-%m-%d %H:%M} UTC ({start.astimezone(CT):%Y-%m-%d %H:%M} CT); "
          f"window {start:%H:%M} UTC to {until:%Y-%m-%d %H:%M} UTC"
          + (" (guardrails_override filed or raised for works_total, from --max-deleted)" if implicit else ""))
    print("Checks a row doesn't name keep their own line. Morning check: openalex.works.guardrails_history "
          "(threshold, preclear columns; note = 'preclear').")


if __name__ == "__main__":
    main()
