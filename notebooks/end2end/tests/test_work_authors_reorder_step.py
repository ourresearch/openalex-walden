#!/usr/bin/env python3
"""Offline checks for oxjob #3841's Step 1a2 in UpdateWorkAuthors: when a work prints the same names in another order,
each work_authors row (and its author id, pins and ORCID sync placements) moves to the seat its own name now has. No warehouse, no network.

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


def plan(stored, printed, stored_seats=None, printed_seats=None):
    """The cell's rule in Python: {old seat: new seat} of the rows that move; {} = left to the later steps."""
    w, b = [n.strip().lower() for n in stored], [n.strip().lower() for n in printed]
    ws, bs = stored_seats or list(range(len(w))), printed_seats or list(range(len(b)))
    if sorted(w) != sorted(b) or len(set(b)) != len(b) or '' in b:
        return {}
    if sorted(ws) != sorted(bs) or len(set(bs)) != len(bs):
        return {}
    return {s: bs[b.index(k)] for s, k in zip(ws, w) if bs[b.index(k)] != s}


def move(rows, moves):
    """A MERGE of the cell in Python: rows and moves are keyed by (seat, what must match there)."""
    return sorted((moves.get((seat, key), seat), key) for seat, key in rows)


def test_rule():
    assert plan(['Eskin, Ümit', 'Argun, Selim'], ['Argun, Selim', 'Eskin, Ümit']) == {0: 1, 1: 0}  # W7241840907
    assert plan(['A', 'B', 'C'], ['C', 'B', 'A']) == {0: 2, 2: 0}      # the middle author stays
    assert plan(['A', 'B'], ['A', 'B']) == {}                            # nothing moved
    assert plan(['A', 'B'], ['B', 'A', 'C']) == {}                       # a longer list: #649
    assert plan(['A', 'A', 'B'], ['B', 'A', 'A']) == {}                 # a name printed twice
    assert plan(['Cansiz, E', 'Turan, F'], ['Turan, F', 'Cansız, E']) == {}  # a respelled name: #1893


def test_same_seats():
    assert plan(['A', 'B'], ['B', 'A'], [1, 2], [1, 2]) == {1: 2, 2: 1}
    assert plan(['A', 'B'], ['B', 'A'], [0, 2], [0, 1]) == {}            # a gap on one side only
    assert plan(['A', 'B'], ['B', 'A'], [0, 0], [0, 1]) == {}            # a seat twice in work_authors
    assert plan(['A', 'B'], ['B', 'A'], [0, 0], [0, 0]) == {}            # and on both sides


def test_moves_and_second_run():
    printed, authors = ['b', 'c', 'a'], {'a': 11, 'b': 22, 'c': None}
    rows = [(0, 'a'), (1, 'b'), (2, 'c')]
    seats = plan([n for _, n in rows], printed)
    by_name = {(old, rows[old][1]): new for old, new in seats.items()}
    by_id = {(old, authors[rows[old][1]]): new for old, new in seats.items() if authors[rows[old][1]]}
    moved = move(rows, by_name)
    assert moved == [(0, 'b'), (1, 'c'), (2, 'a')]
    assert move(moved, by_name) == moved                                  # a stale plan moves no wrong row
    assert plan([n for _, n in moved], printed) == {}                     # a second run: an empty plan, so no table moves
    # pins: a's and b's follow; one on another profile, or on a seat whose row has no profile, stays
    assert move([(0, 11), (1, 22), (1, 99), (2, 33)], by_id) == [(0, 22), (1, 99), (2, 11), (2, 33)]


def merge(table):
    cell = CELLS[at('work_authors_reorder_plan')]
    assert cell.count(f'MERGE INTO {table} AS t') == 1, table
    return cell.index(f'MERGE INTO {table} AS t'), cell.split(f'MERGE INTO {table} AS t')[1].split(';')[0]


def test_wiring():
    batch, step = at('CREATE OR REPLACE TABLE openalex.authors.affiliation_update_batch AS'), at('work_authors_reorder_plan')
    guard = at('CREATE OR REPLACE TABLE openalex.authors.work_authors_guard_batch AS')
    merge = at('MERGE INTO openalex.works.work_authors AS target')
    assert batch < step < guard < merge
    cell = CELLS[step]
    assert 'SET t.author_id' not in cell
    assert 'bl.l = wl.l' in cell and 'ARRAY_DISTINCT(bl.l)' in cell
    assert 'bl.seats = wl.seats' in cell and 'ARRAY_DISTINCT(bl.seats)' in cell and 'SELECT DISTINCT work_id, author_sequence' not in cell


def test_merges():
    rows, rows_sql = merge('openalex.works.work_authors')
    pins, pins_sql = merge('openalex.authors.author_rematch_pins')
    owned, owned_sql = merge('openalex.authors.orcid_sync_owned')
    assert rows < pins < owned
    for sql in (rows_sql, pins_sql, owned_sql):
        source = 'openalex.authors.work_authors_reorder_plan' if sql is rows_sql else 'work_authors_reorder_done'
        assert f'USING {source} AS s' in sql
        assert 't.work_id = s.work_id AND t.author_sequence = s.old_seq AND ' in sql
        assert sql.strip().endswith('WHEN MATCHED THEN UPDATE SET t.author_sequence = s.new_seq')
    assert 'LOWER(TRIM(t.raw_author_name)) = s.name_key' in rows_sql
    assert 't.author_id = s.author_id' in pins_sql and 't.to_author_id = s.author_id' in owned_sql
    # a retry after a run that died between the MERGEs: the pins' moves come from the night's log, checked against work_authors, one per seat and profile
    cell = CELLS[at('work_authors_reorder_plan')]
    view = cell.split('TEMPORARY VIEW work_authors_reorder_done AS')[1].split(';')[0]
    assert rows < cell.index('TEMPORARY VIEW work_authors_reorder_done') < pins
    assert 'work_authors_reorder_log' in view and 'wa.author_sequence = l.new_seq' in view and 'GROUP BY l.work_id, l.old_seq, l.author_id' in view


def test_log():
    cell, log = CELLS[at('work_authors_reorder_plan')], 'openalex.authors.work_authors_reorder_log'
    assert f'CREATE TABLE IF NOT EXISTS {log}' in cell and f'REPLACE TABLE {log}' not in cell
    assert cell.index(f'INSERT INTO {log}') < merge('openalex.works.work_authors')[0]   # kept before anything moves
    undo = [''.join(c['source']) for c in json.loads(NB.read_text())['cells']
            if c['cell_type'] == 'markdown' and 'Step 1a2:' in ''.join(c['source'])]
    assert len(undo) == 1
    text = undo[0].split('Undo one run')[1]
    assert all(t in text for t in ('work_authors_reorder_log', 'INTO work_authors t', 'author_rematch_pins', 'orcid_sync_owned'))


if __name__ == '__main__':
    for name, f in list(globals().items()):
        if name.startswith('test_'):
            f(); print('ok', name)
