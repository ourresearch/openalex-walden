"""Run StageRegistryMentions end to end against a fake spark and dbutils (oxjob #3258).

Catches Python errors in the notebook's control flow (a first timing run died on a stale tuple unpacking) without a
Databricks round trip. The fake returns one plausible row per statement; the SQL itself is tested elsewhere.
"""
import datetime
import os
import sys

import pytest

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NOTEBOOK = os.path.join(HERE, "StageRegistryMentions.py")
sys.path.insert(0, HERE)


class Row(dict):
    def __getattr__(self, k):
        return self[k]


class FakeDF:
    def __init__(self, rows):
        self.rows = rows
        self.columns = list(rows[0]) if rows else []

    def collect(self):
        return self.rows


class FakeSpark:
    def __init__(self, marks):
        self.statements = []
        self.marks = marks

    def sql(self, sql):
        self.statements.append(sql)
        s = sql.strip()
        if s.startswith("SELECT current_timestamp()"):
            return FakeDF([Row(t=datetime.datetime(2026, 12, 11, 3, 0))])
        if "FROM" in s and "registry_mention_watermarks" in s and s.startswith("SELECT found_in, done_through"):
            return FakeDF([Row(found_in=k, done_through=v) for k, v in self.marks.items()])
        if "percentile_approx" in s:
            return FakeDF([Row(cuts=[100, 200, 300])])
        if s.startswith("SELECT count(*) n"):
            return FakeDF([Row(n=0)])
        if s.startswith("SELECT"):
            return FakeDF([Row(n=0, mentions=0, works=0, numbers=0)])
        return FakeDF([])


class FakeWidgets:
    def __init__(self, values):
        self.values = values

    def dropdown(self, name, default, choices):
        self.values.setdefault(name, default)
        assert self.values[name] in choices

    def text(self, name, default):
        self.values.setdefault(name, default)

    def get(self, name):
        return self.values[name]


class FakeDbutils:
    def __init__(self, values):
        self.widgets = FakeWidgets(values)


def run_notebook(mode, marks):
    spark = FakeSpark(marks)
    code = open(NOTEBOOK).read()
    cwd = os.getcwd()
    os.chdir(HERE)
    try:
        exec(compile(code, NOTEBOOK, "exec"),
             {"spark": spark, "dbutils": FakeDbutils({"mode": mode, "gate": "approved"}), "__name__": "nb"})
    finally:
        os.chdir(cwd)
    return spark.statements


MARKS = {"title_abstract": datetime.datetime(2026, 12, 10), "fulltext": datetime.datetime(2026, 12, 10)}


def test_incremental_runs_every_step_and_moves_watermarks_last():
    st = run_notebook("incremental", MARKS)
    assert any(s.startswith("DELETE FROM") for s in st)
    merges = [i for i, s in enumerate(st) if s.startswith("MERGE INTO") and "registry_mention_watermarks" in s]
    builds = [i for i, s in enumerate(st) if "work_registry_mentions" in s and "INSERT" in s]
    assert len(merges) == 2 and builds and min(merges) > max(builds)


def test_full_runs_one_scan_per_id_range():
    st = run_notebook("full", MARKS)
    scans = [s for s in st if "registry_number_candidates REPLACE WHERE" in s]
    assert len(scans) == 2 * 4  # two text scans, three cuts -> four ranges each


def test_incremental_refuses_without_watermark():
    with pytest.raises(AssertionError, match="no watermark"):
        run_notebook("incremental", {"fulltext": datetime.datetime(2026, 12, 10)})
