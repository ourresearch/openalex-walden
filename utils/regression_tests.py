"""Regression tests on fixed records (oxjob #3128).

A test is one narrow fact about one record that a fix made right, e.g. "on W4396818879, Kyle Demes's slot does not
include Universite de Montreal (I70931966)". Tests live in openalex.common.regression_tests. Every check writes one row
per test to openalex.common.regression_test_runs. The same code runs every night in End 2 End
(notebooks/end2end/RegressionTests, on the published works table) and on a developer's test build before a ship
(scripts/regression_tests.py check --table ...).

A record is a work (W...) or an author (A..., checked on openalex.authors.openalex_authors: e.g. raw_author_names, which the
API serves as display_name_alternatives, or affiliations.institution.id). Field paths point into one row of its table
(works: openalex.works.openalex_works columns):
  type                                                    a column
  primary_location.license                                a field of a struct column
  ids.pmid                                                a key of a map column
  authorships.author.id                                   lists are walked: every author's id
  authorships[author.id=A5086928770].institutions.id      [key=value] keeps the items whose key equals value
  authorships[0].author.id                                [n] keeps item n; [*] keeps all (same as no selector)
count_at_least / count_at_most count the distinct values a path reaches (an author's institutions). OpenAlex ids compare
in any form (https://openalex.org/I70931966, I70931966 and 70931966 are equal); DOIs compare without https://doi.org/
and case. A [key=value] or [n] selector that keeps nothing fails the test: it can no longer
check what it guards (Kyle's slot moved to another profile is itself a break).

States, from the nightly rows only: not_fixed_yet (never passed), guarding (passed before and passes now), regression
(passed before, fails now), parked (dropped from pass twice in 30 days: stops alerting until fixed or retired), retired.
"""
import datetime
import json
import re

TESTS_TABLE = "openalex.common.regression_tests"
RUNS_TABLE = "openalex.common.regression_test_runs"
PROD_TABLE = "openalex.works.openalex_works"
MERGE_MAP = "openalex.works.merged_work_ids_map"
# The table each kind of record is checked on (a record id's letter names its kind). Authors are read as the Authors job
# last published them; the API's display_name_alternatives is the table's raw_author_names.
ENTITIES = {"works": ("W", PROD_TABLE), "authors": ("A", "openalex.authors.openalex_authors")}

CHECKS = ("includes", "excludes", "equals", "at_least", "at_most", "present", "absent", "matches", "not_matches",
          "count_at_least", "count_at_most")
NO_EXPECTED = ("present", "absent")
PARK_DROPS = 2
PARK_DAYS = 30

DDL = [
    f"""CREATE TABLE IF NOT EXISTS {TESTS_TABLE} (
  test_id     BIGINT GENERATED ALWAYS AS IDENTITY,
  entity      STRING NOT NULL,     -- works (phase 1)
  record_id   STRING NOT NULL,     -- W4396818879
  field       STRING NOT NULL,     -- path into a works table row, see utils/regression_tests.py
  check_type  STRING NOT NULL,     -- includes | excludes | equals | at_least | at_most | present | absent | matches | not_matches
  expected    STRING,
  oxjob       INT NOT NULL,        -- the job whose fix this test guards
  why         STRING NOT NULL,
  evidence    STRING,              -- where the right answer comes from (PDF page, Crossref deposit, ticket)
  added_by    STRING NOT NULL,
  added_at    TIMESTAMP NOT NULL,
  retired_at  TIMESTAMP,
  retired_by  STRING,
  retired_why STRING
)
COMMENT 'oxjob #3128: narrow tests on real records that fixes made right. Written by scripts/regression_tests.py add/retire, never by hand; nobody deletes a test.'""",
    f"""CREATE TABLE IF NOT EXISTS {RUNS_TABLE} (
  checked_at     TIMESTAMP NOT NULL,
  run_kind       STRING NOT NULL,  -- nightly | build
  job_run_id     STRING,
  table_checked  STRING NOT NULL,
  test_id        BIGINT NOT NULL,
  record_checked STRING,           -- the record after following merges
  outcome        STRING NOT NULL,  -- pass | fail | target_gone | error
  actual         STRING,
  checked_by     STRING
)
CLUSTER BY (test_id)
COMMENT 'oxjob #3128: one row per regression test per check. nightly rows come from End 2 End task Regression_Tests; build rows from scripts/regression_tests.py check.'""",
]

_OA_URL = re.compile(r"^https?://openalex\.org/", re.I)
_OA_ID = re.compile(r"^[WAISPFTCKwaispftck]\d+$")
_DOI_URL = re.compile(r"^https?://(?:dx\.)?doi\.org/", re.I)


def canon(v):
    """The form two values are compared in."""
    if v is None:
        return None
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return str(int(v)) if float(v).is_integer() else repr(float(v))
    s = _OA_URL.sub("", str(v))
    if _OA_ID.match(s):
        return s[1:]
    d = _DOI_URL.sub("", s)
    if d.startswith("10."):
        return d.lower()
    return s


def work_int(record_id):
    """W4396818879, A5086928770, https://openalex.org/W4396818879 or 4396818879 -> the number."""
    m = re.fullmatch(r"(?:https?://openalex\.org/)?[WwAa]?(\d+)", str(record_id).strip())
    if not m:
        raise ValueError(f"not a work or author id: {record_id!r}")
    return int(m.group(1))


def entity_of(record_id):
    """'A5086928770' -> 'authors'; a work id or a bare number -> 'works'."""
    letter = _OA_URL.sub("", str(record_id).strip())[:1].upper()
    return next((e for e, (p, _) in ENTITIES.items() if p == letter), "works")


# ---------------------------------------------------------------- field paths

_SEG = re.compile(r"([A-Za-z_][A-Za-z0-9_\-]*)((?:\[[^\[\]]*\])*)")


def _split_dots(path):
    parts, depth, cur = [], 0, ""
    for ch in path:
        if ch == "[":
            depth += 1
        elif ch == "]":
            depth -= 1
            if depth < 0:
                raise ValueError(f"unbalanced ] in {path!r}")
        if ch == "." and depth == 0:
            parts.append(cur)
            cur = ""
        else:
            cur += ch
    if depth:
        raise ValueError(f"unbalanced [ in {path!r}")
    parts.append(cur)
    return parts


def parse_path(path):
    """'authorships[author.id=A1].institutions.id' -> [(name, [selector, ...]), ...]."""
    segs = []
    for part in _split_dots(path.strip()):
        m = _SEG.fullmatch(part.strip())
        if not m:
            raise ValueError(f"bad path segment {part!r} in {path!r}")
        sels = []
        for s in re.findall(r"\[([^\[\]]*)\]", m.group(2)):
            s = s.strip()
            if s == "*":
                sels.append(("all", None))
            elif re.fullmatch(r"-?\d+", s):
                sels.append(("index", int(s)))
            elif "=" in s:
                key, val = (x.strip() for x in s.split("=", 1))
                if not key:
                    raise ValueError(f"empty key in [{s}] of {path!r}")
                sels.append(("match", (parse_path(key), val, s)))
            else:
                raise ValueError(f"bad selector [{s}] in {path!r}: use [*], [n] or [key=value]")
        segs.append((m.group(1), sels))
    return segs


def top_column(path):
    return parse_path(path)[0][0]


def _items(node):
    if isinstance(node, list):
        out = []
        for x in node:
            out.extend(_items(x))
        return out
    return [node]


def resolve(record, segs):
    """Values the path reaches in a row (lists flattened, nulls dropped), and the first selector that kept nothing."""
    nodes, unmatched = [record], None
    for name, sels in segs:
        nodes = [it[name] for n in nodes for it in _items(n) if isinstance(it, dict) and it.get(name) is not None]
        for kind, arg in sels:
            kept = []
            for n in nodes:
                lst = n if isinstance(n, list) else [n]
                if kind == "all":
                    kept.extend(_items(lst))
                elif kind == "index":
                    if -len(lst) <= arg < len(lst):
                        kept.append(lst[arg])
                else:
                    keysegs, val, _ = arg
                    kept.extend(it for it in lst if canon(val) in {canon(v) for v in resolve(it, keysegs)[0]})
            if not kept and unmatched is None:
                unmatched = f"{name}[{arg[2] if kind == 'match' else ('*' if kind == 'all' else arg)}]"
            nodes = kept
    return [v for v in _items(nodes) if v is not None], unmatched


# ---------------------------------------------------------------- checks

def validate(field, check_type, expected):
    """Raise ValueError if a test can't be evaluated. Returns the top column."""
    if check_type not in CHECKS:
        raise ValueError(f"check must be one of {', '.join(CHECKS)}")
    if check_type in NO_EXPECTED:
        if expected not in (None, ""):
            raise ValueError(f"{check_type} takes no expected value")
    elif expected in (None, ""):
        raise ValueError(f"{check_type} needs an expected value")
    if check_type in ("at_least", "at_most", "count_at_least", "count_at_most"):
        float(expected)
    if check_type in ("matches", "not_matches"):
        re.compile(expected)
    return top_column(field)


def _show(vals):
    s = json.dumps(vals[:20], ensure_ascii=False, default=str)
    if len(vals) > 20:
        s += f" (+{len(vals) - 20} more)"
    return s[:1000]


def evaluate(test, row):
    """(outcome, actual) for one test on one row (a dict of the row's columns), or row None if the record is missing."""
    if row is None:
        return "target_gone", "record not in the table"
    try:
        vals, unmatched = resolve(row, parse_path(test["field"]))
        if unmatched:
            return "fail", f"no item matched {unmatched}"
        c, exp = test["check_type"], test.get("expected")
        cvals = [canon(v) for v in vals if not isinstance(v, (dict, list))]
        if c == "includes":
            ok = canon(exp) in cvals
        elif c == "excludes":
            ok = canon(exp) not in cvals
        elif c == "equals":
            ok = len(cvals) == 1 and cvals[0] == canon(exp)
        elif c in ("at_least", "at_most"):
            if len(vals) != 1:
                return "fail", f"{len(vals)} values, need exactly 1: {_show(vals)}"
            x, e = float(vals[0]), float(exp)
            ok = x >= e if c == "at_least" else x <= e
        elif c == "present":
            ok = any(v != "" and v != [] and v != {} for v in vals)
        elif c == "absent":
            ok = not any(v != "" and v != [] and v != {} for v in vals)
        elif c in ("matches", "not_matches"):
            hit = any(re.search(exp, str(v)) for v in vals)
            ok = hit if c == "matches" else not hit
        elif c in ("count_at_least", "count_at_most"):
            n = len(set(cvals))
            ok = n >= float(exp) if c == "count_at_least" else n <= float(exp)
            return ("pass" if ok else "fail"), f"{n} distinct: {_show(vals)}"
        else:
            return "error", f"unknown check {c!r}"
        return ("pass" if ok else "fail"), _show(vals)
    except Exception as e:  # a broken test is reported, never raised: one bad row must not stop the night's checks
        return "error", f"{e.__class__.__name__}: {e}"[:1000]


# ---------------------------------------------------------------- SQL

def lit(v):
    if v is None:
        return "NULL"
    return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


def active_tests_sql(oxjob=None):
    where = "retired_at IS NULL" + (f" AND oxjob = {int(oxjob)}" if oxjob else "")
    return (f"SELECT test_id, entity, record_id, field, check_type, expected, oxjob, why FROM {TESTS_TABLE} "
            f"WHERE {where} ORDER BY test_id")


def merge_sql(ids):
    return f"SELECT id, merge_into_id FROM {MERGE_MAP} WHERE id IN ({', '.join(str(i) for i in sorted(ids))})"


def fetch_sql(table, ids, columns, id_col="id", id_is_string=False):
    cols = sorted(columns)
    ns = ", ".join(f"'{c}', `{c}`" for c in cols)
    inlist = ", ".join(str(i) for i in sorted(ids))
    rid = (f"TRY_CAST(regexp_extract(CAST(`{id_col}` AS STRING), '([0-9]+)$', 1) AS BIGINT)" if id_is_string
           else f"CAST(`{id_col}` AS BIGINT)")
    return f"SELECT {rid} AS rid, to_json(named_struct({ns})) AS j FROM {table} WHERE {rid} IN ({inlist})"


def insert_test_sql(t):
    return (f"INSERT INTO {TESTS_TABLE} (entity, record_id, field, check_type, expected, oxjob, why, evidence, added_by, "
            f"added_at) VALUES ({lit(entity_of(t['record_id']))}, {lit(t['record_id'])}, {lit(t['field'])}, {lit(t['check_type'])}, "
            f"{lit(t.get('expected') or None)}, {int(t['oxjob'])}, {lit(t['why'])}, {lit(t.get('evidence'))}, "
            f"{lit(t['added_by'])}, current_timestamp())")


def insert_runs_sql(results, checked_at, run_kind, job_run_id, table_checked, checked_by, chunk=500):
    ts = checked_at.strftime("%Y-%m-%d %H:%M:%S")
    rows = [f"(TIMESTAMP'{ts}', {lit(run_kind)}, {lit(job_run_id)}, {lit(r.get('table_checked') or table_checked)}, {int(r['test_id'])}, "
            f"{lit(r.get('record_checked'))}, {lit(r['outcome'])}, {lit(r.get('actual'))}, {lit(checked_by)})"
            for r in results if r["outcome"] != "skipped"]
    return [f"INSERT INTO {RUNS_TABLE} (checked_at, run_kind, job_run_id, table_checked, test_id, record_checked, "
            f"outcome, actual, checked_by) VALUES " + ", ".join(rows[i:i + chunk]) for i in range(0, len(rows), chunk)]


# ---------------------------------------------------------------- running

def follow_merges(ids, query, hops=5):
    """{id: id it now lives at} through openalex.works.merged_work_ids_map."""
    final = {i: i for i in ids}
    todo = set(ids)
    for _ in range(hops):
        if not todo:
            break
        moved = {int(r["id"]): int(r["merge_into_id"]) for r in query(merge_sql(todo)) if r["merge_into_id"] is not None}
        for orig, cur in final.items():
            if cur in moved:
                final[orig] = moved[cur]
        todo = set(moved.values()) - set(moved)
    return final


def run(tests, query, table, table_columns, missing="target_gone", id_col="id", id_is_string=False, chunk=200,
        merges=True):
    """Evaluate tests of one kind of record on a table. query(sql) -> list of dicts. missing: what a record absent from the
    table is, 'target_gone' (the published table) or 'skipped' (a test build holds only some records). merges: follow
    merged work ids (works only). Returns one dict per test: test_id, record_checked, outcome (pass | fail | target_gone |
    error | skipped), actual."""
    out, todo = [], []
    for t in tests:
        try:
            col = top_column(t["field"])
            rec = work_int(t["record_id"])
        except ValueError as e:
            out.append({"test_id": t["test_id"], "record_checked": None, "outcome": "error", "actual": str(e)})
            continue
        if col not in table_columns:
            out.append({"test_id": t["test_id"], "record_checked": None,
                        "outcome": "skipped" if missing == "skipped" else "error",
                        "actual": f"column {col} not in {table}"})
            continue
        todo.append((t, col, rec))
    recs = {rec for _, _, rec in todo}
    final = follow_merges(recs, query) if todo and merges else {r: r for r in recs}
    rows = {}
    ids = sorted({final[rec] for _, _, rec in todo})
    cols = {col for _, col, _ in todo}
    for i in range(0, len(ids), chunk):
        for r in query(fetch_sql(table, ids[i:i + chunk], cols, id_col, id_is_string)):
            rows[int(r["rid"])] = json.loads(r["j"])
    for t, col, rec in todo:
        cur = final[rec]
        row = rows.get(cur)
        p = ENTITIES[entity_of(t["record_id"])][0]
        if row is None and missing == "skipped":
            out.append({"test_id": t["test_id"], "record_checked": f"{p}{cur}", "outcome": "skipped",
                        "actual": "record not in this table"})
            continue
        outcome, actual = evaluate(t, row)
        if cur != rec:
            actual = f"({p}{rec} merged into {p}{cur}) {actual}"
        out.append({"test_id": t["test_id"], "record_checked": f"{p}{cur}", "outcome": outcome, "actual": actual})
    return sorted(out, key=lambda r: r["test_id"])


def run_by_entity(tests, query, columns_of, works_table=PROD_TABLE):
    """run() for each kind of record on its own table (works on works_table). columns_of(table) -> its column names.
    Each result also names the table it was checked on."""
    out = []
    for e, (_, table) in ENTITIES.items():
        ts = [t for t in tests if entity_of(t["record_id"]) == e]
        if not ts:
            continue
        table = works_table if e == "works" else table
        out += [dict(r, table_checked=table) for r in run(ts, query, table, columns_of(table), merges=(e == "works"))]
    return sorted(out, key=lambda r: r["test_id"])


# ---------------------------------------------------------------- states

def _ts(v):
    if isinstance(v, datetime.datetime):
        return v.replace(tzinfo=None)
    return datetime.datetime.fromisoformat(str(v).replace("Z", "").replace("T", " ")[:19])


def states(tests, runs):
    """{test_id: {state, since, last_outcome, last_actual, last_checked, new_drop}} from nightly run rows
    (dicts with test_id, checked_at, outcome, actual). new_drop: the test's latest run is its drop from pass."""
    by = {}
    for r in runs:
        by.setdefault(int(r["test_id"]), []).append(r)
    out = {}
    for t in tests:
        tid = int(t["test_id"])
        rs = sorted(by.get(tid, []), key=lambda r: _ts(r["checked_at"]))
        st = {"state": "new", "since": None, "last_outcome": None, "last_actual": None, "last_checked": None,
              "new_drop": False}
        if t.get("retired_at"):
            st["state"] = "retired"
        elif rs:
            last = rs[-1]
            st.update(last_outcome=last["outcome"], last_actual=last.get("actual"), last_checked=_ts(last["checked_at"]))
            judged = [r for r in rs if r["outcome"] != "error"]
            drops, prev = [], None
            for r in judged:
                if prev == "pass" and r["outcome"] != "pass":
                    drops.append(r)
                prev = r["outcome"]
            ever = any(r["outcome"] == "pass" for r in judged)
            horizon = st["last_checked"] - datetime.timedelta(days=PARK_DAYS)
            recent = [d for d in drops if _ts(d["checked_at"]) >= horizon]
            if last["outcome"] == "error":
                st["state"] = "error"
            elif not ever:
                st["state"] = "not_fixed_yet"
            elif len(recent) >= PARK_DROPS:
                st["state"], st["since"] = "parked", _ts(recent[-1]["checked_at"])
            elif last["outcome"] == "pass":
                st["state"] = "guarding"
            else:
                st["state"], st["since"] = "regression", _ts(drops[-1]["checked_at"])
                st["new_drop"] = drops[-1] is last
        out[tid] = st
    return out
