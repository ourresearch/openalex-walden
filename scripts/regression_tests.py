#!/usr/bin/env python3
"""Regression tests on fixed records (oxjob #3128): add tests, check a test build before shipping, read the nightly.

A test is one narrow fact a fix made right, about one record: test only what the fix changed, as includes / excludes on
IDs, never "this profile has exactly these". Field paths and states: utils/regression_tests.py.

  regression_tests.py add --record W4396818879 --field 'authorships[author.id=A5086928770].institutions.id' \\
      --check excludes --expected I70931966 --oxjob 2608 --why "GROBID gave Kyle a co-author's Montreal line" \\
      --evidence "arXiv 2404.17663 PDF p.1" --by "claude (Casey's session, #3128)"
  regression_tests.py check --table openalex.transient.my_test_build   before a ship: what your build would break
                                                     (--entity authors for a build of the authors table)
  regression_tests.py ids [--field authorships]                        record ids every test build must include
  regression_tests.py guards --field authorships                       tests a change to that field could break
  regression_tests.py status [--oxjob N] [--state regression]          last night's results
  regression_tests.py list [--oxjob N] [--all]
  regression_tests.py retire 12 --why "the right answer changed on purpose: #NNNN ..."
  regression_tests.py alerts [--json]                                  new regressions in the latest nightly

Login: Databricks profile DEFAULT (or DATABRICKS_CONFIG_PROFILE). Warehouse: shared-m (small repeated lookups by id);
--warehouse for a big test build whose id column is not a bigint (no file pruning).
"""
import argparse
import datetime
import getpass
import json
import os
import sys
import time

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from utils import regression_tests as rt  # noqa: E402

WAREHOUSE = os.environ.get("REGRESSION_TESTS_WAREHOUSE", "69a583ace3bdc8d0")  # shared-m
_ARGS = {}


def sql(statement):
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import Disposition, Format, StatementState
    w = WorkspaceClient(profile=os.environ.get("DATABRICKS_CONFIG_PROFILE", "DEFAULT"))
    st = w.statement_execution.execute_statement(statement=statement, warehouse_id=_ARGS.get("warehouse") or WAREHOUSE,
                                                 wait_timeout="30s", disposition=Disposition.INLINE,
                                                 format=Format.JSON_ARRAY)
    while st.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        st = w.statement_execution.get_statement(st.statement_id)
    if st.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"{st.status.state}: {st.status.error.message if st.status.error else ''}\n{statement[:500]}")
    if not st.manifest or not st.manifest.schema or not st.manifest.schema.columns:
        return []
    cols = [c.name for c in st.manifest.schema.columns]
    rows, res, n = [], st.result, 0
    while res is not None:
        rows.extend(dict(zip(cols, r)) for r in res.data_array or [])
        n += 1
        res = w.statement_execution.get_statement_result_chunk_n(st.statement_id, n) if res.next_chunk_index else None
    return rows


def columns(table):
    """(column names, type of each) from DESCRIBE TABLE."""
    out = {}
    for r in sql(f"DESCRIBE TABLE {table}"):
        name = r.get("col_name") or ""
        if not name or name.startswith("#"):
            break
        out[name] = (r.get("data_type") or "").lower()
    return out


def load_tests(oxjob=None, include_retired=False, field=None, entity=None):
    where = [] if include_retired else ["retired_at IS NULL"]
    if entity:
        where.append(f"entity = {rt.lit(entity)}")
    if oxjob:
        where.append(f"oxjob = {int(oxjob)}")
    if field:
        where.append(f"field LIKE {rt.lit(field.replace('%', '') + '%')}")
    rows = sql(f"SELECT * FROM {rt.TESTS_TABLE}" + (f" WHERE {' AND '.join(where)}" if where else "") +
               " ORDER BY test_id")
    for r in rows:
        r["test_id"] = int(r["test_id"])
    return rows


def load_nightly(test_ids, days=60):
    if not test_ids:
        return []
    return sql(f"SELECT test_id, checked_at, outcome, actual, job_run_id FROM {rt.RUNS_TABLE} WHERE run_kind = 'nightly' "
               f"AND checked_at >= current_timestamp() - INTERVAL {int(days)} DAYS "
               f"AND test_id IN ({', '.join(str(t) for t in test_ids)})")


def label(t):
    exp = f" {t['expected']}" if t.get("expected") else ""
    return f"test {t['test_id']} {t['record_id']} {t['field']} {t['check_type']}{exp} (#{t['oxjob']})"


def utcnow():
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)


# ---------------------------------------------------------------- commands

def cmd_init(a):
    for ddl in rt.DDL:
        sql(ddl)
    print(f"ok: {rt.TESTS_TABLE}, {rt.RUNS_TABLE}")


def cmd_add(a):
    entity = rt.entity_of(a.record)
    prefix, prod_table = rt.ENTITIES[entity]
    rec = f"{prefix}{rt.work_int(a.record)}"
    try:
        col = rt.validate(a.field, a.check, a.expected)
    except ValueError as e:
        sys.exit(f"refused: {e}")
    prod_cols = columns(prod_table)
    if col not in prod_cols:
        sys.exit(f"refused: {col} is not a column of {prod_table}. Columns: {', '.join(sorted(prod_cols))}")
    for ddl in rt.DDL:
        sql(ddl)
    dup = sql(f"SELECT test_id FROM {rt.TESTS_TABLE} WHERE retired_at IS NULL AND record_id = {rt.lit(rec)} "
              f"AND field = {rt.lit(a.field)} AND check_type = {rt.lit(a.check)} AND expected <=> {rt.lit(a.expected or None)}")
    if dup:
        sys.exit(f"refused: the same test exists already (test {dup[0]['test_id']})")
    t = {"test_id": 0, "record_id": rec, "field": a.field, "check_type": a.check, "expected": a.expected or None}
    r = rt.run([t], sql, prod_table, prod_cols, merges=(entity == "works"))[0]
    print(f"today on {prod_table}: {r['outcome']}  {r['record_checked'] or rec}  {r['actual']}")
    if r["outcome"] in ("error", "target_gone"):
        sys.exit("refused: the test can't be checked today (fix the field path or the record id)")
    if a.dry_run:
        print("dry run: not added")
        return
    t.update(oxjob=a.oxjob, why=a.why, evidence=a.evidence, added_by=a.by)
    sql(rt.insert_test_sql(t))
    new = sql(f"SELECT test_id FROM {rt.TESTS_TABLE} WHERE record_id = {rt.lit(rec)} AND field = {rt.lit(a.field)} "
              f"AND check_type = {rt.lit(a.check)} AND retired_at IS NULL ORDER BY added_at DESC LIMIT 1")
    tid = new[0]["test_id"] if new else "?"
    print(f"added test {tid}: " + ("passes today; it guards from the next nightly" if r["outcome"] == "pass" else
                                  "fails today: not fixed yet; it starts guarding the first night it passes"))


def cmd_list(a):
    for t in load_tests(a.oxjob, a.all, a.field):
        ret = f"  RETIRED {str(t['retired_at'])[:10]}: {t['retired_why']}" if t.get("retired_at") else ""
        print(f"{label(t)}\n    why: {t['why']}" + (f"\n    evidence: {t['evidence']}" if t.get("evidence") else "") +
              f"\n    added {str(t['added_at'])[:10]} by {t['added_by']}{ret}")


def _states(a):
    tests = load_tests(a.oxjob, False, getattr(a, "field", None))
    st = rt.states(tests, load_nightly([t["test_id"] for t in tests]))
    return tests, st


def cmd_status(a):
    tests, st = _states(a)
    want = set(a.state.split(",")) if a.state else None
    order = ["regression", "error", "parked", "not_fixed_yet", "new", "guarding"]
    counts = {}
    for s in st.values():
        counts[s["state"]] = counts.get(s["state"], 0) + 1
    print(f"{len(tests)} active tests: " + ", ".join(f"{counts[k]} {k}" for k in order if counts.get(k)))
    for state in order:
        if want and state not in want:
            continue
        for t in tests:
            s = st[t["test_id"]]
            if s["state"] != state:
                continue
            since = f" since {s['since']:%Y-%m-%d}" if s["since"] else ""
            last = f"; last {s['last_outcome']} {s['last_checked']:%Y-%m-%d}: {s['last_actual']}" if s["last_checked"] else ""
            print(f"  {state.upper()}{since}  {label(t)}{last}")


def cmd_guards(a):
    tests, st = _states(a)
    if not tests:
        print(f"no active tests on fields starting with {a.field!r}")
        return
    for t in tests:
        print(f"  {st[t['test_id']]['state']:<14} {label(t)}\n      why: {t['why']}")
    print(f"\nRun them on your test build: {sys.argv[0]} check --table <your table> --field {a.field}")


def cmd_ids(a):
    tests = load_tests(a.oxjob, False, a.field, "works")
    final = rt.follow_merges({rt.work_int(t["record_id"]) for t in tests}, sql) if tests else {}
    ids = sorted(set(final.values()))
    print(", ".join(str(i) for i in ids))
    print(f"-- {len(ids)} work ids (bigint) of {len(tests)} active tests: add them to your test build's sample, "
          f"e.g. WHERE id IN (...) OR <your sample rule>", file=sys.stderr)


def cmd_check(a):
    tests = load_tests(a.oxjob, False, a.field, a.entity)
    prod_table = rt.ENTITIES[a.entity][1]
    merges = a.entity == "works"
    if not tests:
        sys.exit("no active tests match")
    yc = columns(a.table)
    if a.id_col not in yc:
        sys.exit(f"{a.table} has no column {a.id_col}; pass --id-col")
    id_is_string = not any(k in yc[a.id_col] for k in ("bigint", "int", "long"))
    yours = {r["test_id"]: r for r in rt.run(tests, sql, a.table, yc, missing="skipped", id_col=a.id_col,
                                             id_is_string=id_is_string, merges=merges)}
    judged = [t for t in tests if yours[t["test_id"]]["outcome"] != "skipped"]
    prod = {r["test_id"]: r for r in rt.run(judged, sql, prod_table, columns(prod_table), merges=merges)} if judged else {}
    groups = {"BREAKS (passes on prod, fails on yours)": [], "ERRORS": [], "FIXES (fails on prod, passes on yours)": [],
              "still failing": [], "still passing": []}
    for t in judged:
        y, p = yours[t["test_id"]], prod[t["test_id"]]
        if y["outcome"] == "error":
            k = "ERRORS"
        elif p["outcome"] == "pass" and y["outcome"] != "pass":
            k = "BREAKS (passes on prod, fails on yours)"
        elif p["outcome"] != "pass" and y["outcome"] == "pass":
            k = "FIXES (fails on prod, passes on yours)"
        else:
            k = "still passing" if y["outcome"] == "pass" else "still failing"
        groups[k].append((t, p, y))
    for k, items in groups.items():
        if not items:
            continue
        print(f"\n{k}: {len(items)}")
        for t, p, y in items:
            print(f"  {label(t)}\n      why: {t['why']}")
            if k != "still passing":
                print(f"      prod:  {p['outcome']} {p['actual']}\n      yours: {y['outcome']} {y['actual']}")
    skipped = [yours[t["test_id"]] for t in tests if yours[t["test_id"]]["outcome"] == "skipped"]
    not_in = sum(1 for s in skipped if s["actual"] == "record not in this table")
    print(f"\n{len(judged)} of {len(tests)} tests checked on {a.table}: "
          f"{len(groups['BREAKS (passes on prod, fails on yours)'])} breaks, "
          f"{len(groups['FIXES (fails on prod, passes on yours)'])} fixes, {len(groups['ERRORS'])} errors; "
          f"skipped {not_in} whose record isn't in your table, {len(skipped) - not_in} whose column isn't.")
    if not_in:
        print(f"To check those too, add the test records to your build's sample: {sys.argv[0]} ids")
    if not a.no_record and judged:
        for stmt in rt.insert_runs_sql(list(yours.values()), utcnow(), "build", None, a.table, a.by):
            sql(stmt)
    sys.exit(1 if groups["BREAKS (passes on prod, fails on yours)"] else 0)


def cmd_retire(a):
    rows = sql(f"SELECT test_id FROM {rt.TESTS_TABLE} WHERE test_id = {int(a.test_id)} AND retired_at IS NULL")
    if not rows:
        sys.exit(f"no active test {a.test_id}")
    sql(f"UPDATE {rt.TESTS_TABLE} SET retired_at = current_timestamp(), retired_by = {rt.lit(a.by)}, "
        f"retired_why = {rt.lit(a.why)} WHERE test_id = {int(a.test_id)}")
    print(f"retired test {a.test_id}")


def cmd_alerts(a):
    last = sql(f"SELECT job_run_id, MAX(checked_at) AS at, COUNT(*) AS n, SUM(IF(outcome = 'error', 1, 0)) AS errors "
               f"FROM {rt.RUNS_TABLE} WHERE run_kind = 'nightly' GROUP BY job_run_id ORDER BY at DESC LIMIT 1")
    if not last:
        out = {"job_run_id": None, "new_regressions": [], "errors": 0, "tests_checked": 0}
    else:
        run = last[0]
        tests = load_tests()
        st = rt.states(tests, load_nightly([t["test_id"] for t in tests]))
        at = rt._ts(run["at"])
        new = [dict(t, actual=st[t["test_id"]]["last_actual"]) for t in tests
               if st[t["test_id"]]["new_drop"] and st[t["test_id"]]["last_checked"] == at]
        out = {"job_run_id": run["job_run_id"], "checked_at": str(at), "tests_checked": int(run["n"]),
               "errors": int(run["errors"] or 0),
               "new_regressions": [{k: t.get(k) for k in ("test_id", "record_id", "field", "check_type", "expected",
                                                         "oxjob", "why", "actual")} for t in new]}
    if a.json:
        print(json.dumps(out, default=str))
        return
    print(f"latest nightly {out.get('job_run_id')} at {out.get('checked_at')}: {out['tests_checked']} tests, "
          f"{len(out['new_regressions'])} new regressions, {out['errors']} errors")
    for t in out["new_regressions"]:
        print(f"  {label(t)}\n      why: {t['why']}\n      now: {t['actual']}")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--warehouse", help="SQL warehouse id (default shared-m)")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("init")
    s.set_defaults(fn=cmd_init)
    s = sub.add_parser("add")
    s.add_argument("--record", required=True)
    s.add_argument("--field", required=True)
    s.add_argument("--check", required=True, choices=rt.CHECKS)
    s.add_argument("--expected")
    s.add_argument("--oxjob", required=True, type=int)
    s.add_argument("--why", required=True)
    s.add_argument("--evidence")
    s.add_argument("--by", default=getpass.getuser())
    s.add_argument("--dry-run", action="store_true")
    s.set_defaults(fn=cmd_add)
    s = sub.add_parser("list")
    s.add_argument("--oxjob", type=int)
    s.add_argument("--field")
    s.add_argument("--all", action="store_true", help="include retired tests")
    s.set_defaults(fn=cmd_list)
    s = sub.add_parser("status")
    s.add_argument("--oxjob", type=int)
    s.add_argument("--field")
    s.add_argument("--state", help="comma list: regression,error,parked,not_fixed_yet,new,guarding")
    s.set_defaults(fn=cmd_status)
    s = sub.add_parser("guards")
    s.add_argument("--field", required=True, help="field prefix, e.g. authorships")
    s.set_defaults(fn=cmd_guards, oxjob=None)
    s = sub.add_parser("ids")
    s.add_argument("--oxjob", type=int)
    s.add_argument("--field")
    s.set_defaults(fn=cmd_ids)
    s = sub.add_parser("check")
    s.add_argument("--table", required=True)
    s.add_argument("--id-col", default="id")
    s.add_argument("--entity", default="works", choices=sorted(rt.ENTITIES), help="kind of record your table holds")
    s.add_argument("--oxjob", type=int)
    s.add_argument("--field")
    s.add_argument("--by", default=getpass.getuser())
    s.add_argument("--no-record", action="store_true", help="don't write build rows to the runs table")
    s.set_defaults(fn=cmd_check)
    s = sub.add_parser("retire")
    s.add_argument("test_id", type=int)
    s.add_argument("--why", required=True)
    s.add_argument("--by", default=getpass.getuser())
    s.set_defaults(fn=cmd_retire)
    s = sub.add_parser("alerts")
    s.add_argument("--json", action="store_true")
    s.set_defaults(fn=cmd_alerts)
    a = p.parse_args()
    _ARGS["warehouse"] = a.warehouse
    a.fn(a)


if __name__ == "__main__":
    main()
