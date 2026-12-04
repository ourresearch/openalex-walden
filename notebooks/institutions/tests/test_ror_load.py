"""Offline checks for the plain ROR load (LoadRor.py) and the job ROR (no warehouse access).

LoadRor replaced the declarative pipeline ROR (ROR.py, gone with it; its 11 columns and two date parsings are pinned below, the
shadow matched them for days before the switch). The job writes the live table and then starts Funders; how the newest daily
dump is found.
Run: uv run --with pytest --with pyyaml python -m pytest -q notebooks/institutions/tests/test_ror_load.py
"""
import ast
import re
from pathlib import Path
from types import SimpleNamespace

import yaml

ROOT = Path(__file__).resolve().parents[3]
LOAD = (ROOT / "notebooks/institutions/LoadRor.py").read_text(encoding="utf-8")
JOB = yaml.safe_load((ROOT / "jobs/ror_load.yaml").read_text(encoding="utf-8"))["resources"]["jobs"]["ROR_Load"]
FUNDERS = yaml.safe_load((ROOT / "jobs/create_or_update_funders.yaml").read_text(encoding="utf-8"))["resources"]["jobs"]["Create_Or_Update_Funders"]
INSTITUTIONS = yaml.safe_load((ROOT / "jobs/institutions.yaml").read_text(encoding="utf-8"))["resources"]["jobs"]["Institutions"]


def test_same_columns_as_the_pipeline():
    load_cols = ast.literal_eval(re.search(r"COLUMNS = (\[.*?\])", LOAD, re.S).group(1))
    assert load_cols == ["id", "names", "locations", "links", "external_ids", "relationships", "types", "status", "established",
                         "created_date", "updated_date"]


def test_same_date_parsing_as_the_pipeline():
    for col, src in (("created_date", "admin.created.date"), ("updated_date", "admin.last_modified.date")):
        assert f'.withColumn("{col}", F.to_date(F.col("{src}"), "yyyy-MM-dd"))' in LOAD, col


def test_the_job_loads_the_live_table_then_starts_funders_and_institutions():
    load, funders, institutions = JOB["tasks"]
    assert load["notebook_task"]["notebook_path"] == "notebooks/institutions/LoadRor"
    assert "base_parameters" not in load["notebook_task"] and 'dbutils.widgets.text("table", "openalex.institutions.ror")' in LOAD
    assert funders["run_job_task"]["job_id"] == "${resources.jobs.Create_Or_Update_Funders.id}"
    assert funders["depends_on"] == [{"task_key": "load"}] and funders["run_if"] == "ALL_DONE"   # a failed load: Funders still runs
    assert "schedule" not in FUNDERS and "trigger" not in FUNDERS   # Funders has no clock of its own: it reads today's ROR
    assert institutions["run_job_task"]["job_id"] == "${resources.jobs.Institutions.id}"
    assert institutions["depends_on"] == [{"task_key": "load"}] and institutions["run_if"] == "ALL_DONE"
    assert "schedule" not in INSTITUTIONS and "trigger" not in INSTITUTIONS   # Institutions too (Casey, 1 Dec)


def test_the_job_runs_as_the_bundle_and_is_tagged():
    assert JOB["name"] == "ROR" and "run_as" not in JOB   # the bundle's service principal, not a person
    assert JOB["schedule"]["quartz_cron_expression"] == "0 35 18 * * ?" and JOB["schedule"]["pause_status"] == "UNPAUSED"
    assert JOB["email_notifications"]["on_failure"] == ["rohan@openalex.org"]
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
