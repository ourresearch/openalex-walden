"""A snapshot whose clinical trials export failed ships without them, whole, and with everything else (oxjob #3261).
Run: python3 -m pytest notebooks/snapshot/tests/test_optional_entities.py"""
import json
import os
import re
import sys
import types

import pytest
import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
SNAP = os.path.dirname(HERE)
ROOT = os.path.dirname(os.path.dirname(SNAP))
DATE, E = "2027-01-13", "clinical-trials"


class FS:
    """dbutils.fs over a dict {path: text}."""
    def __init__(self):
        self.files, self.undeletable = {}, ()

    def put(self, path, text, overwrite=False):
        self.files[path] = text

    def head(self, path, n):
        if path not in self.files:
            raise Exception(f"java.io.FileNotFoundException: {path}")
        return self.files[path]

    def ls(self, path):
        names = {p[len(path):].strip("/").split("/")[0] for p in self.files if p == path or p.startswith(path.rstrip("/") + "/")}
        if not names:
            raise Exception(f"java.io.FileNotFoundException: No such file or directory: {path}")
        return [types.SimpleNamespace(name=n, path=f"{path}/{n}") for n in sorted(names)]

    def rm(self, path, recurse=False):
        for p in [p for p in self.files if (p == path or p.startswith(path + "/")) and not p.startswith(tuple(self.undeletable) or ("\0",))]:
            del self.files[p]


@pytest.fixture
def u(monkeypatch):
    """_utils.py without pyspark: only its file handling is under test."""
    for name, attrs in {"pyspark": {"DataFrame": object}, "pyspark.sql": {"DataFrame": object, "functions": None},
                        "pyspark.sql.types": dict.fromkeys(("ArrayType", "IntegerType", "MapType", "StringType"))}.items():
        m = types.ModuleType(name)
        m.__dict__.update(attrs)
        monkeypatch.setitem(sys.modules, name, m)
    ns = {"__name__": "snapshot_utils"}
    exec(compile(open(os.path.join(SNAP, "_utils.py")).read(), "_utils.py", "exec"), ns)
    return ns


@pytest.fixture
def db():
    return types.SimpleNamespace(fs=FS())


def write(u, db, entity=E, fmts=("jsonl", "parquet"), meta=("jsonl", "parquet"), n=5):
    for f in fmts:
        db.fs.put(f"{u['S3_BASE']}/{DATE}/{f}/{entity}/updated_date=2027-01-12/part_0000.gz", "rows")
    for f in meta:
        db.fs.put(f"{u['S3_BASE']}/{DATE}/_meta/{f}/{entity}.json", json.dumps({"record_count": n}))


def trial_files(db):
    return [p for p in db.fs.files if E in p]


def test_a_whole_export_ships(u, db):
    write(u, db)
    assert u["drop_unfinished_optional_entities"](db, DATE) == []
    assert len(trial_files(db)) == 4


@pytest.mark.parametrize("fmts, meta, n", [
    ((), (), 5),                                       # the checks refused it: nothing written
    (("jsonl",), (), 5),                               # killed while writing
    (("jsonl", "parquet"), ("jsonl",), 5),             # killed before the second format was done
    (("jsonl", "parquet"), ("jsonl", "parquet"), 0),   # empty
])
def test_anything_less_is_left_out_with_its_files(u, db, fmts, meta, n):
    write(u, db, "awards")
    write(u, db, E, fmts, meta, n)
    assert u["drop_unfinished_optional_entities"](db, DATE) == [E]
    assert trial_files(db) == [] and len(db.fs.files) == 4                 # awards untouched


def test_files_that_cannot_be_removed_stop_the_snapshot(u, db):
    write(u, db, E, ("jsonl",), ())
    db.fs.undeletable = (f"{u['S3_BASE']}/{DATE}/jsonl/{E}",)
    with pytest.raises(RuntimeError, match="COULD_NOT_REMOVE"):
        u["drop_unfinished_optional_entities"](db, DATE)


def test_storage_not_answering_is_not_read_as_gone(u, db):
    def down(path):
        raise Exception("503 Slow Down")
    db.fs.ls = down
    with pytest.raises(Exception, match="503"):
        u["_path_exists"](db, "s3://x/y")


@pytest.mark.parametrize("error", [RuntimeError, KeyboardInterrupt])
def test_a_failed_export_takes_its_files_out(u, db, error):
    write(u, db)                                       # an earlier export of the same date
    seen = []

    def half(spark, dbutils, df, date_str, entity, **kw):
        seen.append(trial_files(db))
        write(u, db, E, ("jsonl", "parquet"), ("jsonl",))
        raise error("boom")
    u["export_partitioned_all_formats"] = half
    with pytest.raises(error):
        u["export_optional_entity"](None, db, None, DATE, E)
    assert seen == [[]] and trial_files(db) == []


def cells(name):
    nb = json.load(open(os.path.join(SNAP, name)))
    return ["".join(c["source"]) for c in nb["cells"] if c["cell_type"] == "code"]


def test_update_meta_drops_only_optional_entities(u, db):
    cell = next(c for c in cells("update_meta.ipynb") if "ENTITIES = [" in c)
    write(u, db, E, ("jsonl",), ())
    ns = {**u, "dbutils": db, "get_snapshot_date": lambda: DATE}
    exec(cell, ns)
    assert E not in ns["ENTITIES"] and len(ns["ENTITIES"]) == 22 and "awards" in ns["ENTITIES"]


def smoke_setup(u, db):
    cell = next(c for c in cells("smoke_tests.ipynb") if "LEFT_OUT" in c and "def record" in c)
    pyspark = types.SimpleNamespace(read=types.SimpleNamespace(table=lambda t: None))
    db.widgets = types.SimpleNamespace(get=lambda k: DATE)
    ns = {"dbutils": db, "spark": pyspark}
    sys.modules.setdefault("requests", types.ModuleType("requests"))
    exec(cell, ns)
    return ns


@pytest.mark.parametrize("listed, files, left_out, ok", [
    (True, True, set(), []), (False, False, {E}, [True, True]), (False, True, {E}, [False, False])])
def test_smoke_tests_skip_what_was_left_out_and_catch_a_stray_file(u, db, listed, files, left_out, ok):
    entities = [{"entity": "works"}] + ([{"entity": E}] if listed else [])
    db.fs.put(f"s3://openalex-snapshots/full/{DATE}/jsonl/manifest.json", json.dumps({"entities": entities}))
    if files:
        write(u, db)
    ns = smoke_setup(u, db)
    assert ns["LEFT_OUT"] == left_out and [r["passed"] for r in ns["results"]] == ok
    assert ns["shipped"]([("works", 1), (E, 2)]) == [("works", 1)] + ([(E, 2)] if listed else [])
    assert ns["shipped"](["works", E]) == ["works"] + ([E] if listed else [])


def test_every_smoke_test_that_names_trials_can_skip_them():
    for c in cells("smoke_tests.ipynb"):
        for name in re.findall(r"^(\w+) = \[\n(?:.*\n)*?.*\"clinical-trials\"", c, re.M):
            assert len(re.findall(rf"in {name}:", c)) == 0 and f"in shipped({name}):" in c, name


def test_the_job_waits_for_trials_but_needs_the_rest():
    tasks = {t["task_key"]: t for t in yaml.safe_load(open(os.path.join(ROOT, "jobs", "snapshot_full.yaml")))
             ["resources"]["jobs"]["Full_Snapshot"]["tasks"]}
    needs = {d["task_key"] for d in tasks["update_meta"]["depends_on"]}
    exports = {k for k in tasks if k.startswith("export_")} - {"export_merged_ids"}
    assert needs == exports - {"export_clinical_trials"} | {"clinical_trials_settled"} and "run_if" not in tasks["update_meta"]
    gate = tasks["clinical_trials_settled"]
    assert gate["run_if"] == "ALL_DONE" and gate["depends_on"] == [{"task_key": "export_clinical_trials"}]
