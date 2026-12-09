#!/usr/bin/env python3
"""Offline check for oxjob #2198: #1912's byline-name table is built in two tasks (works-base names in Authorships_Prep,
profile names in Authorships). The two halves add up to one pass over both only if every copy of the name gate is the same
string and the cleaner is defined once, before the works-base names. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_byline_name_gate.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
PREP, AUTHORSHIPS = HERE / 'CreateWorkAuthorshipsPrep.ipynb', HERE / 'CreateWorkAuthorships.ipynb'
GATE = re.compile(r"RLIKE '((?:[^']|'')*)'")


def cells(nb):
    return [''.join(c['source']) if isinstance(c['source'], list) else c['source'] for c in json.loads(nb.read_text())['cells']]


def gates(nb, table):
    return [g for c in cells(nb) if f'CREATE OR REPLACE TABLE {table} AS' in c for g in GATE.findall(c)]


def test_one_gate():
    found = gates(PREP, 'openalex.works.work_byline_base_names') + gates(AUTHORSHIPS, 'openalex.works.work_byline_name_fixes')
    assert len(found) == 3, len(found)   # works-base names, profile names, fallback names
    assert len(set(found)) == 1


def test_cleaner_defined_once_before_base_names():
    prep, auth = cells(PREP), cells(AUTHORSHIPS)
    fn = 'CREATE OR REPLACE FUNCTION openalex.authors.clean_byline_name'
    assert not any(fn in c for c in auth)
    at = [i for i, c in enumerate(prep) if fn in c]
    base = [i for i, c in enumerate(prep) if 'TABLE openalex.works.work_byline_base_names' in c]
    assert len(at) == 1 and len(base) == 1 and at[0] < base[0]


if __name__ == '__main__':
    test_one_gate()
    test_cleaner_defined_once_before_base_names()
    print('ok')
