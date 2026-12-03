#!/usr/bin/env python3
"""Offline checks for oxjob #2652: SyncWorkFieldCurations' decline guardrail allows for the grant and funder link
curations a claim revoke deleted in users-api (an account with a revoked claim, rows made since that claim), and for
nothing else. Runs the cell's own allowed_decline statements in DuckDB over small tables. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_work_field_revoke_guard.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

import duckdb

NB = Path(__file__).resolve().parents[1] / 'SyncWorkFieldCurations.ipynb'
TABLES = {  # the cell's tables -> the test's
    'openalex.works.work_field_curations': 'target_wfc',
    'openalex_users.public.work_field_curations': 'source_wfc',
    'openalex_users.public.author_claims': 'author_claims',
    'openalex_users.public.deleted_users': 'deleted_users',
}
CLAIMED = '2026-12-01 00:00:00'   # the claims' submitted_at; rows are made after it unless a test says otherwise


def guard_cell():
    nb = json.loads(NB.read_text(encoding='utf-8'))
    cells = [''.join(c['source']) for c in nb['cells'] if c['cell_type'] == 'code'
             and 'SET VARIABLE allowed_decline' in ''.join(c['source'])]
    assert len(cells) == 1
    return cells[0]


def statements(cell):
    code = '\n'.join(re.sub(r'^\s*--.*$', '', line) for line in cell.split('\n'))
    return [s.strip() for s in re.split(r';[ \t]*\n', code + '\n') if s.strip()]


def widenings(cell):
    """The right-hand sides of the SET VARIABLE allowed_decline statements, in order, as DuckDB SQL."""
    out = []
    for s in statements(cell):
        if s.startswith('SET VARIABLE allowed_decline'):
            rhs = s.split('=', 1)[1]
            for spark, duck in TABLES.items():
                rhs = rhs.replace(spark, duck)
            out.append(rhs)
    return out


def allowed(con, upto=None):
    value = None
    for rhs in widenings(guard_cell())[:upto]:
        value = con.execute('SELECT ' + (rhs if value is None else rhs.replace('allowed_decline', str(value)))).fetchone()[0]
    return value


def night(target, source_ids, claims=(), deleted=()):
    """target: (curation_id, property, user_id[, created]) rows; source_ids: the ids still in users-api;
    claims: (user_id, decision) rows, submitted at CLAIMED; deleted: deleted accounts."""
    con = duckdb.connect()

    def fill(sql, rows):
        if rows:
            con.executemany(sql, rows)
    con.execute('CREATE TABLE target_wfc (curation_id VARCHAR, property VARCHAR, user_id VARCHAR, created TIMESTAMP)')
    fill('INSERT INTO target_wfc VALUES (?, ?, ?, ?)', [list(r) + ['2026-12-02 10:00:00'] * (4 - len(r)) for r in target])
    con.execute('CREATE TABLE source_wfc AS SELECT * FROM target_wfc WHERE false')
    fill('INSERT INTO source_wfc SELECT * FROM target_wfc WHERE curation_id = ?', [[i] for i in source_ids])
    con.execute('CREATE TABLE author_claims (user_id VARCHAR, decision VARCHAR, submitted_at TIMESTAMP)')
    fill('INSERT INTO author_claims VALUES (?, ?, ?)', [[u, d, CLAIMED] for u, d in claims])
    con.execute('CREATE TABLE deleted_users (user_id VARCHAR)')
    fill('INSERT INTO deleted_users VALUES (?)', [[u] for u in deleted])
    return con


BASE = [(f'b{n}', 'is_xpac', 'u-staff') for n in range(100)]
LINKS = [(f'r{n}', 'awards', 'u-res') for n in range(12)] + [(f'f{n}', 'funders', 'u-res') for n in range(3)]


def test_the_revoke_widening_follows_the_deleted_accounts_one_and_comes_before_the_check():
    cell = guard_cell()
    deleted = cell.index('WHERE t.user_id IN (SELECT user_id FROM openalex_users.public.deleted_users)')
    revoked = cell.index("c.decision = 'revoked' AND t.created >= c.submitted_at")
    assert deleted < revoked < cell.index('SET VARIABLE new_count') < cell.index('new_count < current_count - allowed_decline')
    assert len(widenings(cell)) == 2 and widenings(cell)[1].lstrip().startswith('allowed_decline +')
    assert "t.property IN ('awards', 'funders')" in cell


def test_a_revoke_of_15_links_no_longer_trips_the_guard():
    con = night(BASE + LINKS, [r[0] for r in BASE], claims=[('u-res', 'revoked')])
    assert allowed(con, upto=1) == 10        # before: a decline of 15 > 10 stopped End 2 End
    assert allowed(con) == 25


def test_rows_that_left_without_a_revoke_still_count_against_the_guard():
    others = [(f'o{n}', 'awards', 'u-other') for n in range(15)]
    con = night(BASE + others, [r[0] for r in BASE], claims=[('u-other', 'approved'), ('u-res', 'revoked')])
    assert allowed(con) == 10


def test_a_revoked_accounts_rows_still_in_the_source_are_not_counted():
    con = night(BASE + LINKS, [r[0] for r in BASE + LINKS], claims=[('u-res', 'revoked')])
    assert allowed(con) == 10


def test_only_grant_and_funder_rows_made_since_the_claim_are_counted():
    gone = [('x1', 'byline', 'u-res'), ('x2', 'referenced_works', 'u-res'), ('r0', 'awards', 'u-res'),
            ('r1', 'awards', 'u-res', '2026-11-30 10:00:00')]   # before the claim: not the revoke's
    con = night(BASE + gone, [r[0] for r in BASE], claims=[('u-res', 'revoked')])
    assert allowed(con) == 11


def test_a_deleted_accounts_revoked_rows_count_once():
    con = night(BASE + LINKS, [r[0] for r in BASE], claims=[('u-res', 'revoked')], deleted=['u-res'])
    assert allowed(con) == 25


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
