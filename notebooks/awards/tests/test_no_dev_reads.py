"""Guardrail (cos for Rohan, 1 Dec 2026, oxjob #2014): no scheduled funding job reads a dev table.

A production job that reads `openalex_dev` depends on a personal schema that a dev sweep can drop. On 1 Dec, funder-trace found
Produce NIH PubMed Relinks reading `openalex_dev.rohan_lab.pfold_relink_standing_classes`; that declaration now lives in the
notebook itself.

A job counts when it is scheduled (or triggered) and not paused, and one of its tasks runs code under notebooks/awards/ or
notebooks/funders/. For each such job:
- no parameter default (job, task base_parameters, script parameters) may name an `openalex_dev` table;
- no notebook or script a task runs may read one: FROM, JOIN, TABLE, INTO, USING, MERGE INTO or spark.table/read.table, on a
  code line (comments and markdown are not reads). Checking a parameter against a dev pattern (a dry-run copy) is not a read.
"""
import json
import pathlib
import re

import pytest

yaml = pytest.importorskip("yaml")

ROOT = pathlib.Path(__file__).resolve().parents[3]
FUNDING = ("notebooks/awards/", "notebooks/funders/")
DEV_TABLE = re.compile(r"\bopenalex_dev\.[a-z0-9_]+\.[a-z0-9_]+", re.I)
DEV_READ = re.compile(r"\b(?:FROM|JOIN|TABLE|INTO|USING)\s+`?openalex_dev\.|(?:spark\.table|read\.table)\(\s*[fr]?[\"']openalex_dev\.", re.I)


def _jobs():
    for f in sorted((ROOT / "jobs").glob("*.y*ml")):
        doc = yaml.safe_load(f.read_text()) or {}
        for key, job in ((doc.get("resources") or {}).get("jobs") or {}).items():
            yield f.name, key, job


def _scheduled(job):
    for k in ("schedule", "trigger", "continuous"):
        if job.get(k) and (job[k].get("pause_status") or "UNPAUSED") != "PAUSED":
            return True
    return False


def _code_paths(task):
    nb = (task.get("notebook_task") or {}).get("notebook_path")
    py = (task.get("spark_python_task") or {}).get("python_file")
    sql = ((task.get("sql_task") or {}).get("file") or {}).get("path")
    return [p for p in (nb, py, sql) if p]


def _resolve(path):
    p = ROOT / path
    for cand in (p, p.with_suffix(".sql"), p.with_suffix(".py"), p.with_suffix(".ipynb"), pathlib.Path(str(p) + ".sql"),
                 pathlib.Path(str(p) + ".py"), pathlib.Path(str(p) + ".ipynb")):
        if cand.is_file():
            return cand
    return None


def _code_lines(f):
    text = f.read_text()
    if f.suffix == ".ipynb":
        cells = json.loads(text).get("cells", [])
        text = "\n".join("".join(c.get("source", [])) for c in cells if c.get("cell_type") == "code")
    out = []
    for line in text.splitlines():
        s = line.strip()
        if s.startswith(("--", "#", "%md", "-- MAGIC")):
            continue
        out.append(line)
    return out


def _defaults(job, task):
    for p in job.get("parameters") or []:
        yield f"job parameter {p.get('name')}", str(p.get("default", ""))
    for k, v in ((task.get("notebook_task") or {}).get("base_parameters") or {}).items():
        yield f"{task['task_key']} parameter {k}", str(v)
    for v in (task.get("spark_python_task") or {}).get("parameters") or []:
        yield f"{task['task_key']} script parameter", str(v)


def dev_reads(line):
    return bool(DEV_READ.search(line))


def production_funding_jobs():
    for fname, key, job in _jobs():
        tasks = job.get("tasks") or []
        if _scheduled(job) and any(p.startswith(FUNDING) for t in tasks for p in _code_paths(t)):
            yield fname, key, job


def test_the_rule_tells_a_read_from_a_check():
    assert dev_reads("  LEFT JOIN (SELECT count(*) n_ok FROM openalex_dev.rohan_lab.pfold_relink_standing_classes")
    assert dev_reads("df = spark.table('openalex_dev.rohan_lab.x')")
    assert dev_reads("MERGE INTO openalex_dev.rohan_lab.x t")
    assert not dev_reads("SELECT assert_true(:relink_map RLIKE '^openalex_dev[.]rohan_lab[.]ce1016_nihp_[a-z0-9_]+$', 'a dev copy')")
    assert not dev_reads("FROM openalex.awards.award_relink_map")


def test_some_scheduled_funding_job_is_checked():
    names = [key for _, key, _ in production_funding_jobs()]
    assert "Produce_Nih_Pubmed_Relinks" in names, names


def test_no_scheduled_funding_job_reads_a_dev_table():
    found = []
    for fname, key, job in production_funding_jobs():
        for task in job.get("tasks") or []:
            for where, value in _defaults(job, task):
                if DEV_TABLE.search(value):
                    found.append(f"{fname} {key}: {where} = {value}")
            for path in _code_paths(task):
                f = _resolve(path)
                if f is None:
                    continue
                for n, line in enumerate(_code_lines(f), 1):
                    if dev_reads(line):
                        found.append(f"{fname} {key}: {f.relative_to(ROOT)} reads {DEV_TABLE.search(line).group(0) if DEV_TABLE.search(line) else line.strip()[:80]}")
    assert not found, "scheduled funding jobs read openalex_dev (move the table into the job or a prod schema it owns):\n" + "\n".join(found)
