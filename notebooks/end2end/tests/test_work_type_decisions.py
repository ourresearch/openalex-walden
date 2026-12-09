#!/usr/bin/env python3
"""Offline checks for oxjob #2198: the work-type decision (#1976) runs as End 2 End's Decide_Work_Types step, and
Works_Enriched only joins its table. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_work_type_decisions.py   (also collected by pytest)
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'notebooks' / 'work_types' / 'lib'))
import work_type_cell as C  # noqa: E402

JOB = (ROOT / 'jobs' / 'walden_end2end.yaml').read_text()
WRITE = re.compile(r'\b(?:MERGE\s+INTO|INSERT\s+(?:INTO|OVERWRITE)|UPDATE|DELETE\s+FROM|ALTER\s+TABLE|'
                   r'CREATE\s+(?:OR\s+REPLACE\s+)?TABLE)\s+(openalex\.\w+\.\w+)', re.I)


def task(key):
    m = re.search(r'^        - task_key: ' + key + r'\n(.*?)(?=^        - task_key: |\Z)', JOB, re.M | re.S)
    assert m, key
    return m.group(1)


def deps(key):
    return re.findall(r'^            - task_key: (\S+)', task(key), re.M)


def test_notebooks_hold_the_generated_sql():
    assert C.regenerate() == []


def test_the_step_writes_only_its_table():
    sql = re.sub(r'--[^\n]*', '', C.decide_step_sql())
    assert set(WRITE.findall(sql)) == {'openalex.works.work_type_decisions'}
    assert 'openalex.works.openalex_works_build' not in sql
    assert 'FROM openalex.works.openalex_works_base' in sql


def test_job_order():
    assert deps('Decide_Work_Types') == ['Works_Base']
    gate = task('Decide_Work_Types_Gate')
    assert deps('Decide_Work_Types_Gate') == ['Decide_Work_Types'] and 'run_if: ALL_DONE' in gate
    assert '{{tasks.Decide_Work_Types.result_state}}' in gate and 'gate_guarded_task_ran.sql' in gate
    assert 'notebook_path: notebooks/work_types/DecideWorkTypes' in task('Decide_Work_Types')
    assert 'Decide_Work_Types_Gate' in deps('Works_Enriched')


def test_enriched_joins_the_table_in_its_one_merge():
    nb = json.loads((ROOT / 'notebooks' / 'end2end' / 'CreateWorksEnriched.ipynb').read_text())
    code = ["".join(c['source']) if isinstance(c['source'], list) else c['source']
            for c in nb['cells'] if c['cell_type'] == 'code']
    readers = [c for c in code if 'openalex.works.work_type_decisions' in c]
    assert len(readers) == 1 and readers[0].startswith('-- oxjob #2198: the ready joins, in one MERGE')
    assert len(re.findall(r'^WHEN MATCHED', readers[0], re.M)) == 2
    for assignment in C.ENRICHED_JOIN:
        assert readers[0].count(assignment) == 2, assignment
    assert not any('openalex.works.work_type_scores' in c for c in code)


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
    print('OK')
