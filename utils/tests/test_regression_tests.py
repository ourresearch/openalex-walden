"""Unit tests for utils/regression_tests.py (oxjob #3128). Run: .venv/bin/python -m pytest utils/tests/test_regression_tests.py -q"""
import datetime
import json
import os
import sys

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from utils import regression_tests as rt  # noqa: E402

KYLE = "https://openalex.org/A5086928770"
ROW = {
    "type": "article",
    "referenced_works_count": 44,
    "referenced_works": [2741809807, 1234],
    "ids": {"doi": "https://doi.org/10.1162/QSS_A_00340", "pmid": None},
    "title": "An analysis of the suitability of OpenAlex",
    "primary_location": {"license": "cc-by", "source": {"id": "https://openalex.org/S4210195326"}},
    "authorships": [
        {"author": {"id": "https://openalex.org/A1"}, "institutions": [{"id": "https://openalex.org/I18014758"}]},
        {"author": {"id": KYLE}, "institutions": [{"id": "https://openalex.org/I18014758"},
                                                  {"id": "https://openalex.org/I70931966"}]},
    ],
}


def ev(field, check, expected=None, row=ROW):
    return rt.evaluate({"field": field, "check_type": check, "expected": expected}, row)[0]


def test_canon_ids_and_dois():
    assert rt.canon("https://openalex.org/I70931966") == rt.canon("I70931966") == rt.canon(70931966) == "70931966"
    assert rt.canon("https://doi.org/10.1162/QSS_A_00340") == "10.1162/qss_a_00340"
    assert rt.canon(True) == "true" and rt.canon(44.0) == "44"
    assert rt.canon("Université de Montréal") == "Université de Montréal"


def test_work_int():
    assert rt.work_int("W4396818879") == rt.work_int("https://openalex.org/W4396818879") == 4396818879
    with pytest.raises(ValueError):
        rt.work_int("A123x")


def test_parse_path():
    segs = rt.parse_path("authorships[author.id=A5086928770].institutions[*].id")
    assert [s[0] for s in segs] == ["authorships", "institutions", "id"]
    assert segs[0][1][0][0] == "match" and segs[1][1] == [("all", None)]
    for bad in ("authorships[", "a..b", "authorships[foo]", "1abc", "a[=x]"):
        with pytest.raises(ValueError):
            rt.parse_path(bad)


def test_resolve_walks_lists_and_selects():
    vals, un = rt.resolve(ROW, rt.parse_path("authorships.author.id"))
    assert vals == ["https://openalex.org/A1", KYLE] and un is None
    vals, un = rt.resolve(ROW, rt.parse_path("authorships[author.id=A5086928770].institutions.id"))
    assert vals == ["https://openalex.org/I18014758", "https://openalex.org/I70931966"]
    vals, un = rt.resolve(ROW, rt.parse_path("authorships[1].author.id"))
    assert vals == [KYLE]
    vals, un = rt.resolve(ROW, rt.parse_path("authorships[author.id=A999].institutions.id"))
    assert vals == [] and un == "authorships[author.id=A999]"
    assert rt.resolve(ROW, rt.parse_path("ids.doi"))[0] == ["https://doi.org/10.1162/QSS_A_00340"]
    assert rt.resolve(ROW, rt.parse_path("ids.pmid"))[0] == []


def test_kyle_excludes_montreal():
    f = "authorships[author.id=A5086928770].institutions.id"
    assert ev(f, "excludes", "I70931966") == "fail"
    assert ev(f, "includes", "I18014758") == "pass"
    fixed = dict(ROW, authorships=[ROW["authorships"][0], {"author": {"id": KYLE}, "institutions": [
        {"id": "https://openalex.org/I18014758"}]}])
    assert ev(f, "excludes", "I70931966", fixed) == "pass"


def test_excludes_fails_when_the_slot_is_gone():
    moved = dict(ROW, authorships=[ROW["authorships"][0]])
    outcome, actual = rt.evaluate({"field": "authorships[author.id=A5086928770].institutions.id",
                                   "check_type": "excludes", "expected": "I70931966"}, moved)
    assert outcome == "fail" and "no item matched" in actual


def test_other_checks():
    assert ev("type", "equals", "article") == "pass"
    assert ev("type", "equals", "book") == "fail"
    assert ev("authorships.author.id", "equals", "A1") == "fail"          # two values
    assert ev("referenced_works_count", "at_least", "40") == "pass"
    assert ev("referenced_works_count", "at_most", "40") == "fail"
    assert ev("referenced_works", "includes", "W2741809807") == "pass"
    assert ev("primary_location.license", "present") == "pass"
    assert ev("ids.pmid", "absent") == "pass"
    assert ev("title", "matches", "^An analysis") == "pass"
    assert ev("title", "not_matches", "^Abstract") == "pass"
    assert ev("ids.doi", "equals", "10.1162/qss_a_00340") == "pass"


def test_missing_row_and_errors():
    assert rt.evaluate({"field": "type", "check_type": "equals", "expected": "x"}, None)[0] == "target_gone"
    assert rt.evaluate({"field": "type", "check_type": "at_least", "expected": "x"}, ROW)[0] in ("error", "fail")
    assert rt.evaluate({"field": "a[", "check_type": "present", "expected": None}, ROW)[0] == "error"


def test_validate():
    assert rt.validate("authorships.author.id", "includes", "A1") == "authorships"
    for args in (("type", "nope", "x"), ("type", "present", "x"), ("type", "includes", None),
                 ("type", "at_least", "many"), ("title", "matches", "(")):
        with pytest.raises(Exception):
            rt.validate(*args)


def test_run_follows_merges_and_marks_missing():
    tests = [{"test_id": 1, "record_id": "W10", "field": "type", "check_type": "equals", "expected": "article"},
             {"test_id": 2, "record_id": "W20", "field": "type", "check_type": "equals", "expected": "article"},
             {"test_id": 3, "record_id": "W30", "field": "nope", "check_type": "present", "expected": None}]

    def query(s):
        if rt.MERGE_MAP in s:
            return [{"id": 10, "merge_into_id": 11}] if "10" in s.split("IN")[1] else []
        assert "named_struct('type', `type`)" in s
        return [{"rid": 11, "j": '{"type": "article"}'}]

    out = {r["test_id"]: r for r in rt.run(tests, query, "t", {"type": "string"})}
    assert out[1]["outcome"] == "pass" and out[1]["record_checked"] == "W11" and "merged into W11" in out[1]["actual"]
    assert out[2]["outcome"] == "target_gone"
    assert out[3]["outcome"] == "error"
    out = {r["test_id"]: r for r in rt.run(tests, query, "t", {"type": "string"}, missing="skipped")}
    assert out[2]["outcome"] == "skipped" and out[3]["outcome"] == "skipped"


def test_insert_sql_escapes():
    stmts = rt.insert_runs_sql([{"test_id": 1, "record_checked": "W1", "outcome": "fail", "actual": "it's \\ bad"},
                                {"test_id": 2, "outcome": "skipped"}],
                               datetime.datetime(2026, 12, 9, 9, 0), "nightly", "123", "t", "job")
    assert len(stmts) == 1 and "'it\\'s \\\\ bad'" in stmts[0] and "(2" not in stmts[0].split("VALUES")[1][5:]


def _runs(tid, outcomes, start=datetime.datetime(2026, 12, 1)):
    return [{"test_id": tid, "checked_at": start + datetime.timedelta(days=i), "outcome": o, "actual": o}
            for i, o in enumerate(outcomes)]


def test_states():
    tests = [{"test_id": i} for i in range(1, 8)] + [{"test_id": 8, "retired_at": "2026-12-02"}]
    runs = (_runs(1, ["fail", "fail"]) + _runs(2, ["fail", "pass", "pass"]) + _runs(3, ["pass", "fail"]) +
            _runs(4, ["pass", "fail", "pass", "fail"]) + _runs(5, ["pass", "error"]) +
            _runs(6, ["pass", "fail", "fail"]) + _runs(8, ["pass", "fail"]))
    st = rt.states(tests, runs)
    assert st[1]["state"] == "not_fixed_yet"
    assert st[2]["state"] == "guarding"
    assert st[3]["state"] == "regression" and st[3]["new_drop"]
    assert st[4]["state"] == "parked" and not st[4]["new_drop"]
    assert st[5]["state"] == "error"
    assert st[6]["state"] == "regression" and not st[6]["new_drop"]   # alerted the night it dropped, not again
    assert st[7]["state"] == "new"
    assert st[8]["state"] == "retired"


KYLE_AUTHOR = {"raw_author_names": ["Demes, Kyle", "Glenn, Kyle William", "Kyle Demes"],
               "affiliations": [{"institution": {"id": f"https://openalex.org/I{i}"}, "years": [2020]} for i in range(1, 8)]}


def test_author_records():
    assert rt.entity_of("A5086928770") == "authors" and rt.entity_of("https://openalex.org/A5086928770") == "authors"
    assert rt.entity_of("W4396818879") == "works" and rt.entity_of("4396818879") == "works"
    assert rt.work_int("A5086928770") == 5086928770
    assert "'authors'" in rt.insert_test_sql({"record_id": "A5086928770", "field": "raw_author_names", "check_type": "includes",
                                             "expected": "x", "oxjob": 3128, "why": "y", "added_by": "z"})


def test_count_checks():
    f = "affiliations.institution.id"
    assert ev(f, "count_at_most", "7", KYLE_AUTHOR) == "pass"
    assert ev(f, "count_at_least", "7", KYLE_AUTHOR) == "pass"
    assert ev(f, "count_at_least", "8", KYLE_AUTHOR) == "fail"
    extra = dict(KYLE_AUTHOR, affiliations=KYLE_AUTHOR["affiliations"] + [{"institution": {"id": "https://openalex.org/I70931966"}}])
    assert ev(f, "count_at_most", "7", extra) == "fail"
    assert ev("raw_author_names", "includes", "Glenn, Kyle William", KYLE_AUTHOR) == "pass"
    with pytest.raises(ValueError):
        rt.validate(f, "count_at_most", "seven")


def test_run_by_entity_uses_each_table():
    tests = [{"test_id": 1, "record_id": "W10", "field": "type", "check_type": "equals", "expected": "article"},
             {"test_id": 2, "record_id": "A20", "field": "raw_author_names", "check_type": "includes", "expected": "Glenn, Kyle William"}]
    seen = []

    def query(s):
        seen.append(s)
        if rt.MERGE_MAP in s:
            return []
        if "openalex.authors.openalex_authors" in s:
            return [{"rid": 20, "j": json.dumps({"raw_author_names": ["Glenn, Kyle William"]})}]
        return [{"rid": 10, "j": '{"type": "article"}'}]

    out = {r["test_id"]: r for r in rt.run_by_entity(tests, query, lambda t: {"type", "raw_author_names"})}
    assert out[1]["outcome"] == "pass" and out[1]["table_checked"] == rt.PROD_TABLE and out[1]["record_checked"] == "W10"
    assert out[2]["outcome"] == "pass" and out[2]["table_checked"] == "openalex.authors.openalex_authors"
    assert out[2]["record_checked"] == "A20"
    assert sum(rt.MERGE_MAP in s for s in seen) == 1          # merges are followed for works only
    stmt = rt.insert_runs_sql(list(out.values()), datetime.datetime(2026, 12, 14), "nightly", "1", rt.PROD_TABLE, "x")[0]
    assert "openalex.authors.openalex_authors" in stmt
