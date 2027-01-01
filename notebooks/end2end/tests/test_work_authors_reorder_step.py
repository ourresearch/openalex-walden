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


def night(rows, pins, printed, dies=False):
    """The cell in Python. rows: seat -> (name, profile); pins: [(seat, profile)]. Pins move first, by profile; then the rows."""
    ids = [a for _, a in rows.values() if a]
    seats = plan([rows[s][0] for s in sorted(rows)], printed)
    old = {a: s for s, (_, a) in rows.items() if a}
    clear = len(ids) == len(set(ids)) and (all(old.get(a) == s for s, a in pins)
                                           or all(a in old and seats.get(old[a], old[a]) == s for s, a in pins))
    seats = seats if clear else {}
    goes = {rows[old][1]: new for old, new in seats.items() if rows[old][1]}
    pins = sorted((goes.get(a, s), a) for s, a in pins)
    return (rows if dies else {seats.get(s, s): r for s, r in rows.items()}), pins


def test_pins_follow_and_retry():
    rows, printed = {0: ('a', 11), 1: ('b', 22), 2: ('c', None)}, ['b', 'c', 'a']
    pins, done = [(0, 11), (1, 22)], ({0: ('b', 22), 1: ('c', None), 2: ('a', 11)}, [(0, 22), (2, 11)])
    assert night(rows, pins, printed) == done
    assert night(*done, printed) == done                                  # a second run moves nothing
    died = night(rows, pins, printed, dies=True)
    assert died == (rows, done[1])                                        # pins moved, rows not
    assert night(*died, printed) == done and night(*night(*died, printed), printed) == done   # the retry finishes, then rests


def test_unclear_works_stay():
    twice = {0: ('alice', 42), 1: ('bob', 42)}, [(0, 42)]                 # one profile on two rows
    assert night(*twice, ['bob', 'alice']) == twice
    stray = {0: ('alice', 1), 1: ('bob', None)}, [(1, 9)]                 # a pin whose profile is on no row
    assert night(*stray, ['bob', 'alice']) == stray
    both = {0: ('alice', 1), 1: ('bob', 2)}, [(0, 1), (1, 1)]             # one profile pinned on two seats
    assert night(*both, ['bob', 'alice']) == both
    # carol stays, but her pin was already on bob's seat: alice's pin must not join it there
    old = {0: ('alice', 1), 1: ('bob', 2), 2: ('carol', 3)}, [(0, 1), (1, 3)]
    assert night(*old, ['bob', 'alice', 'carol']) == old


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
    assert pins < owned < rows                                            # pins first: a retry can still see where they go
    for sql in (rows_sql, pins_sql, owned_sql):
        assert 'openalex.authors.work_authors_reorder_plan' in sql and sql.strip().endswith('THEN UPDATE SET t.author_sequence = s.new_seq')
    assert 't.author_sequence = s.old_seq AND LOWER(TRIM(t.raw_author_name)) = s.name_key' in rows_sql
    for sql, key in ((pins_sql, 't.author_id'), (owned_sql, 't.to_author_id')):   # by profile, never by seat
        assert f'ON t.work_id = s.work_id AND {key} = s.author_id' in sql and 'old_seq' not in sql and 'author_id IS NOT NULL' in sql
    cell = CELLS[at('work_authors_reorder_plan')]
    unclear = cell.split('unclear AS (')[1].split('SELECT m.*')[0]
    assert 'HAVING COUNT(*) > 1' in unclear and 'author_rematch_pins p' in unclear and 'orcid_sync_owned p' in unclear
    assert unclear.count('p.author_sequence = m.old_seq, FALSE)) OR BOOL_AND(COALESCE(p.author_sequence = m.new_seq, FALSE))') == 2   # each table on its own
    assert 'LEFT ANTI JOIN unclear' in cell and 'SIZE(bl.seats) = SIZE(bl.l) AND SIZE(wl.seats) = SIZE(wl.l)' in cell


def test_log():
    cell, log = CELLS[at('work_authors_reorder_plan')], 'openalex.authors.work_authors_reorder_log'
    assert f'CREATE TABLE IF NOT EXISTS {log}' in cell and f'REPLACE TABLE {log}' not in cell
    assert cell.index(f'INSERT INTO {log}') < merge('openalex.authors.author_rematch_pins')[0]   # kept before anything moves
    undo = [''.join(c['source']) for c in json.loads(NB.read_text())['cells']
            if c['cell_type'] == 'markdown' and 'Step 1a2:' in ''.join(c['source'])]
    assert len(undo) == 1
    text = undo[0].split('Undo one run')[1]
    assert all(t in text for t in ('work_authors_reorder_log', 'INTO work_authors t', 'INTO author_rematch_pins t', 'orcid_sync_owned'))


if __name__ == '__main__':
    for name, f in list(globals().items()):
        if name.startswith('test_'):
            f(); print('ok', name)
