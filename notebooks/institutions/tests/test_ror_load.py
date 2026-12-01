"""Offline checks for the plain ROR load (LoadRor.py) and its shadow job (no warehouse access).

LoadRor replaces the declarative pipeline ROR.py; until the switch both run, so these pin that they parse ROR the same way,
that the shadow job never writes the live table, and how the newest daily dump is found.
Run: uv run --with pytest --with pyyaml python -m pytest -q notebooks/institutions/tests/test_ror_load.py
"""
import ast
import re
from pathlib import Path
from types import SimpleNamespace

import yaml

ROOT = Path(__file__).resolve().parents[3]
LOAD = (ROOT / "notebooks/institutions/LoadRor.py").read_text(encoding="utf-8")
DLT = (ROOT / "notebooks/institutions/ROR.py").read_text(encoding="utf-8")
JOB = yaml.safe_load((ROOT / "jobs/ror_load_shadow.yaml").read_text(encoding="utf-8"))["resources"]["jobs"]["ROR_Load_Shadow"]


def test_same_columns_as_the_pipeline():
    dlt_select = re.search(r'\.select\(\s*(.*?)\s*\)\s*\)', DLT.split("def ror_parsed")[1], re.S).group(1)
    dlt_cols = re.findall(r'"(\w+)"', dlt_select)
    load_cols = ast.literal_eval(re.search(r"COLUMNS = (\[.*?\])", LOAD, re.S).group(1))
    assert load_cols == dlt_cols


def test_same_date_parsing_as_the_pipeline():
    for col, src in (("created_date", "admin.created.date"), ("updated_date", "admin.last_modified.date")):
        expr = f'.withColumn("{col}", F.to_date(F.col("{src}"), "yyyy-MM-dd"))'
        assert expr in DLT and expr in LOAD, col


def test_the_shadow_job_never_writes_the_live_table():
    (task,) = JOB["tasks"]
    assert task["notebook_task"]["notebook_path"] == "notebooks/institutions/LoadRor"
    assert task["notebook_task"]["base_parameters"]["table"] == "openalex.institutions.ror_shadow"
    # and a hand run of the notebook can't either: until the switch its default is the shadow too
    assert 'dbutils.widgets.text("table", "openalex.institutions.ror_shadow")' in LOAD
    assert 'dbutils.widgets.text("table", "openalex.institutions.ror")' not in LOAD


def test_the_shadow_runs_after_the_pipeline_and_is_tagged():
    assert JOB["schedule"]["quartz_cron_expression"] == "0 30 20 * * ?"   # the pipeline's daily update starts ~20:09 UTC
    assert JOB["tags"] == {"area": "funding", "stage": "ingest", "source": "ror"}


def _newest_dump(tree):
    """Run LoadRor's own listing/newest_dump against a fake LIST over `tree` ({folder: [entries]})."""
    src = "\n".join(ast.get_source_segment(LOAD, n) for n in ast.parse(LOAD).body
                    if isinstance(n, ast.FunctionDef) and n.name in ("listing", "newest_dump"))

    class Spark:
        def sql(self, q):
            path = re.match(r"LIST '(.*)/'$", q).group(1)
            return SimpleNamespace(collect=lambda: [SimpleNamespace(path=f"{path}/{e}", name=e) for e in tree.get(path, [])])

    ns = {"spark": Spark()}
    exec(src, ns)
    return ns["newest_dump"]("s3://b/ror/json")


def test_newest_dump_is_the_last_file_of_the_last_day():
    tree = {"s3://b/ror/json": ["2025/", "2026/"], "s3://b/ror/json/2026": ["11/", "12/"],
            "s3://b/ror/json/2026/12": ["01/"], "s3://b/ror/json/2026/12/01": ["v2.16-a_20261201_013116.json"]}
    assert _newest_dump(tree) == "s3://b/ror/json/2026/12/01/v2.16-a_20261201_013116.json"


def test_an_empty_newest_day_falls_back_to_the_day_before():
    tree = {"s3://b/ror/json": ["2026/"], "s3://b/ror/json/2026": ["11/", "12/"],
            "s3://b/ror/json/2026/12": ["01/", "02/"], "s3://b/ror/json/2026/12/02": [],
            "s3://b/ror/json/2026/12/01": ["x.json"]}
    assert _newest_dump(tree) == "s3://b/ror/json/2026/12/01/x.json"
