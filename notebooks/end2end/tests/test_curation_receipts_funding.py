#!/usr/bin/env python3
"""Offline checks for oxjob #3033: CurationReceipts' grant-curation part gives each funder, grant and author-grant curation,
each reported grant and each grant upload the outcome the Funder Curations job and Nightly Grants recorded. Runs the notebook's
own SQL (switched on) on DuckDB stand-ins of their tables. No warehouse, no network."""
import json
import sys
from pathlib import Path

import duckdb
import sqlglot

NB = Path(__file__).resolve().parents[1] / 'CurationReceipts.ipynb'
START = '-- ---------- grant curations (oxjob #3033) ----------'
END = '-- ---------- RAS ----------'


def switches():
    import importlib.util
    spec = importlib.util.spec_from_file_location('switches', NB.parents[2] / 'scripts' / 'build_funder_curation_switches.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def cells():
    """CurationReceipts with the switch on (scripts/build_funder_curation_switches.py): the text these tests check."""
    return [''.join(c['source']) for c in json.loads(switches().receipts(NB.read_text(), True))['cells']]


def staging_sql():
    return next(s for s in cells() if 'CREATE OR REPLACE TABLE openalex.curations.curation_receipts_tonight' in s)


def funding_sql():
    s = staging_sql()
    body = s[s.index(START):s.index(END)].rstrip().rstrip(',')
    return sqlglot.transpile('WITH ' + body + '\nSELECT * FROM funding ORDER BY curation_id', read='spark', write='duckdb')[0]


def run(audit=(), checks=(), reviews=(), outcomes=(), loads=()):
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS openalex")
    for schema in ('awards', 'funders'):
        con.execute(f'CREATE SCHEMA openalex.{schema}')
    ddl = next(s for s in cells() if 'CREATE TABLE IF NOT EXISTS openalex.awards.award_curation_audit' in s)
    for stmt in ddl.replace('%sql', '').split(';'):
        body = '\n'.join(l for l in stmt.splitlines() if not l.strip().startswith('--')).strip()
        if body:
            con.execute(sqlglot.transpile(body, read='spark', write='duckdb')[0])
    for table, rows in (('awards.award_curation_audit', audit), ('awards.researcher_award_checks', checks),
                        ('funders.funder_curation_outcomes', outcomes), ('awards.funder_upload_loads', loads)):
        for r in rows:
            con.execute(f"INSERT INTO openalex.{table} VALUES ({','.join('?' * len(r))})", list(r))
    for cid in reviews:
        con.execute("INSERT INTO openalex.awards.author_award_curations VALUES (?, 1, 'award_reviews', 'add', 'G1', 1, NULL, NULL, NULL, 'u', "
                    "'researcher', NULL, NULL, NULL)", [cid])
    rows = con.execute(funding_sql()).fetchall()
    assert len(rows) == len({r[0] for r in rows})                   # one receipt per curation (the notebook's guard)
    return {r[0]: r[1:6] for r in rows}


def A(cid, kind, status, reason=None, detail=None, stable=5):
    return (cid, kind, 'x', 1, stable, status, reason, detail, 'run')


def test_grant_field_merge_and_person_rows_read_their_outcome():
    got = run(audit=[
        A('f-ok', 'award_field', 'APPLIED'), A('f-old', 'award_field', 'SUPERSEDED', detail='f-ok'),
        A('f-bad', 'award_field', 'INVALID', 'invalid_amount'), A('f-gone', 'award_field', 'UNRESOLVED'),
        A('m-ok', 'award_merge', 'MERGED'), A('m-held', 'award_merge', 'HELD', 'different_funder'),
        A('m-off', 'award_merge', 'HELD', 'merges_off'), A('m-same', 'award_merge', 'SAME_AWARD'),
        A('p-add', 'author_award', 'APPENDED'), A('p-rm', 'author_award', 'REMOVED'), A('p-np', 'author_award', 'NO_PROFILE'),
    ])
    assert got['f-ok'] == ('award_field', 'applied', None, None, True)
    assert got['f-old'] == ('award_field', 'outranked', 'by_curation', 'f-ok', False)
    assert got['f-bad'] == ('award_field', 'rejected', 'invalid_amount', None, False)
    assert got['f-gone'][1:3] == ('target_gone', 'grant_not_found')
    assert got['m-ok'][1] == 'applied' and got['m-held'][1:3] == ('held_unchecked', 'different_funder')
    assert got['m-off'][1:3] == ('held_unchecked', 'merges_off') and got['m-same'][1:3] == ('rejected', 'same_grant')
    assert got['p-add'][1:3] == ('applied', 'appended') and got['p-rm'][1:3] == ('applied', 'removed')
    assert got['p-np'][1:3] == ('target_gone', 'profile_not_found')


def test_a_reported_grant_is_served_only_when_checked_and_served():
    C = lambda cid, status, by=None, reason=None, detail=None: (cid, 1, 2, 'N1', 9, status, by, reason, detail, None)
    got = run(checks=[C('r-served', 'checked', 'number_in_works'), C('r-wait', 'checked', 'confirmed'), C('r-held', 'held', reason='no_check_passed'),
                      C('r-bad', 'rejected', reason='funder_not_found'), C('r-old', 'outranked', reason='by_curation', detail='r-served'),
                      C('r-rm', 'removed', reason='removed')],
              audit=[A('r-served', 'reported_award', 'SERVED', stable=77), A('r-wait', 'reported_award', 'NOT_SERVED')])
    assert got['r-served'] == ('reported_award', 'served', 'number_in_works', 'https://openalex.org/G77', True)
    assert got['r-wait'][1:3] == ('held_unchecked', 'checked_not_yet_served') and got['r-wait'][4] is False
    assert got['r-held'][1:3] == ('held_unchecked', 'no_check_passed')
    assert got['r-bad'][1:3] == ('rejected', 'funder_not_found')
    assert got['r-old'][1:4] == ('outranked', 'by_curation', 'r-served')
    assert got['r-rm'][1] == 'applied' and got['r-rm'][4] is True


def test_an_upload_is_loaded_only_once_nightly_grants_read_its_rows():
    loads = [('fup-1', 7, 'loaded', None, 10, 9, 1, 0, 0, None)]
    got = run(loads=loads)
    assert got['fup-1'][1:3] == ('held_unchecked', 'loaded_not_yet_served') and got['fup-1'][4] is False   # users-api: no change
    got = run(loads=loads, audit=[('curated_raw:funder_upload', 'curated_rows', 'funder_upload', None, 9, 'JOINED', None, None, 'run')])
    assert got['fup-1'][1:3] == ('applied', 'loaded') and 'curated_raw:funder_upload' not in got


def test_funder_rows_reviews_and_uploads():
    got = run(outcomes=[('n1', 'funder_field', 'alternate_names', 1, 'applied', None, None, True),
                        ('mg', 'funder_field', 'merge_into', 1, 'held_unchecked', 'staff_review', 'https://openalex.org/F2', False)],
              reviews=['rev'], loads=[('fup-1', 7, 'loaded', None, 10, 9, 1, 0, 0, None), ('fup-2', 7, 'failed', 'no_readable_rows', 3, 0, 3, 0, 0, None)],
              audit=[('curated_raw:funder_upload', 'curated_rows', 'funder_upload', None, 9, 'JOINED', None, None, 'run')])
    assert got['n1'] == ('funder_field', 'applied', None, None, True)
    assert got['mg'] == ('funder_field', 'held_unchecked', 'staff_review', 'https://openalex.org/F2', False)
    assert got['rev'] == ('award_review', 'applied', 'recorded', None, True)
    assert got['fup-1'][:3] == ('funder_upload', 'applied', 'loaded') and got['fup-1'][4] is True    # users-api: loaded
    assert got['fup-2'][1:3] == ('rejected', 'no_readable_rows') and got['fup-2'][4] is False      # users-api: failed


def test_the_staged_union_takes_the_grant_curation_receipts_and_the_inputs_exist_first():
    s = staging_sql()
    assert 'UNION ALL SELECT * FROM funding\nUNION ALL SELECT * FROM grants;' in s
    all_cells = cells()
    ddl = next(i for i, c in enumerate(all_cells) if 'CREATE TABLE IF NOT EXISTS openalex.awards.award_curation_audit' in c)
    assert ddl < all_cells.index(s)


if __name__ == '__main__':
    for name, fn in sorted(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)


def _columns(ddl_body):
    """Column names of a flat CREATE TABLE column list (no nested types here)."""
    return [part.split()[0] for part in ddl_body.replace('\n', ' ').split(',') if part.strip()]


def test_the_tables_created_empty_here_match_their_producers():
    import re
    import sys
    root = NB.parents[2]
    ddl = next(s for s in cells() if 'CREATE TABLE IF NOT EXISTS openalex.awards.award_curation_audit' in s)
    here = {m.group(1): _columns(m.group(2)) for m in re.finditer(r'CREATE TABLE IF NOT EXISTS (\S+) \((.*?)\);', ddl, re.S)}
    sync = ''.join(''.join(c['source']) for c in json.load(open(root / 'notebooks/funders/SyncFunderCurations.ipynb'))['cells'])
    m = re.search(r'CREATE TABLE IF NOT EXISTS openalex.awards.author_award_curations \((.*?)\)\s*USING', sync, re.S)
    assert here['openalex.awards.author_award_curations'] == _columns(m.group(1))
    sys.path.insert(0, str(root / 'notebooks/funders/curations'))
    import funder_curations as fc
    for key, table in (('checks', 'openalex.awards.researcher_award_checks'), ('outcomes', 'openalex.funders.funder_curation_outcomes'),
                       ('loads', 'openalex.awards.funder_upload_loads')):
        assert here[table] == _columns(fc.DDL[key].strip()[1:-1]), table
    nightly = (root / 'notebooks/awards/nightly_grants/sql/NIGHTLY-DDL.sql').read_text()
    m = re.search(r'award_curation_audit \((.*?)\);', nightly, re.S)
    assert here['openalex.awards.award_curation_audit'] == _columns(m.group(1))


def test_switched_off_curation_receipts_is_mains_and_the_check_only_stages():
    import subprocess
    sw = switches()
    subprocess.run([sys.executable, str(NB.parents[2] / 'scripts' / 'build_funder_curation_switches.py'), '--check'], check=True)
    assert json.loads(sw.ROLLOUT.read_text())['curation_receipts'] is False
    text = NB.read_text()
    assert 'oxjob #3033' not in text and 'FROM funding' not in text                    # the committed notebook: main's
    assert sw.receipts(sw.receipts(text, True), False) == text                        # on, then off, is main's again
    check = ''.join(''.join(c['source']) for c in json.loads(sw.receipts_check(text))['cells'])
    assert 'openalex.curations.curation_receipts_check' in check and 'MERGE INTO' not in check
    assert 'curation_receipts_tonight' not in check and 'curation_receipt_runs' not in check


def test_switched_off_funders_api_is_mains_and_the_check_builds_aside():
    sw = switches()
    assert json.loads(sw.ROLLOUT.read_text())['funders_api_description'] is False
    text = sw.API.read_text()
    assert 'funder_curated_descriptions' not in text
    on = sw.funders_api(text, True)
    assert 'funder_curated_descriptions' in on and sw.funders_api(on, False) == text
    check = ''.join(''.join(c['source']) for c in json.loads(sw.funders_api_check(text))['cells'])
    assert 'CREATE OR REPLACE TABLE openalex.funders.funders_api_description_check AS' in check
    assert 'CREATE OR REPLACE TABLE openalex.funders.funders_api AS' not in check and 'funders_api_hash' not in check
