#!/usr/bin/env python3
"""Offline checks for oxjob #3841's Step 1a2 in UpdateWorkAuthors: when a work prints the same names in another order,
each work_authors row (and its author id) moves to the seat its own name now has. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_work_authors_reorder_step.py   (also collected by pytest)
"""
import json
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'UpdateWorkAuthors.ipynb'
CELLS = [''.join(c['source']) for c in json.loads(NB.read_text())['cells'] if c['cell_type'] == 'code']


def at(text):
    hits = [i for i, c in enumerate(CELLS) if text in c]
    assert len(hits) == 1, (text, hits)
    return hits[0]


def plan(stored, printed):
    """The cell's rule in Python: {old seat: new seat} of the rows that move; {} = left to the later steps."""
    w, b = [n.strip().lower() for n in stored], [n.strip().lower() for n in printed]
    if sorted(w) != sorted(b) or len(set(b)) != len(b) or '' in b:
        return {}
    return {i: b.index(k) for i, k in enumerate(w) if b.index(k) != i}


def test_rule():
    assert plan(['Eskin, Ümit', 'Argun, Selim'], ['Argun, Selim', 'Eskin, Ümit']) == {0: 1, 1: 0}  # W7241840907
    assert plan(['A', 'B', 'C'], ['C', 'B', 'A']) == {0: 2, 2: 0}      # the middle author stays
    assert plan(['A', 'B'], ['A', 'B']) == {}                            # nothing moved
    assert plan(['A', 'B'], ['B', 'A', 'C']) == {}                       # a longer list: #649
    assert plan(['A', 'A', 'B'], ['B', 'A', 'A']) == {}                 # a name printed twice
    assert plan(['Cansiz, E', 'Turan, F'], ['Turan, F', 'Cansız, E']) == {}  # a respelled name: #1893


def test_wiring():
    batch, step = at('CREATE OR REPLACE TABLE openalex.authors.affiliation_update_batch AS'), at('work_authors_reorder_plan')
    guard = at('CREATE OR REPLACE TABLE openalex.authors.work_authors_guard_batch AS')
    merge = at('MERGE INTO openalex.works.work_authors AS target')
    assert batch < step < guard < merge
    cell = CELLS[step]
    assert 'SET t.author_sequence = s.new_seq' in cell and 'author_id =' not in cell
    assert 'bl.l = wl.l' in cell and 'ARRAY_DISTINCT(bl.l)' in cell


if __name__ == '__main__':
    for name, f in list(globals().items()):
        if name.startswith('test_'):
            f(); print('ok', name)
