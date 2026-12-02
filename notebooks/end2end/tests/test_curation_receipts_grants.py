#!/usr/bin/env python3
"""Offline checks for oxjob #2652: CurationReceipts' grant-link part (kind work_award) gives each person's grant curation the
outcome its Nightly Grants audit status and this night's served awards say. Runs the notebook's own SQL on DuckDB stand-ins
of openalex.awards.work_award_list_audit and openalex.works.openalex_works. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_curation_receipts_grants.py   (also collected by pytest)
"""
import json
from pathlib import Path

import duckdb

NB = Path(__file__).resolve().parents[1] / 'CurationReceipts.ipynb'
START = '-- ---------- grant links on works (oxjob #2652) ----------'


def staging_sql():
    cells = [''.join(c['source']) for c in json.load(open(NB))['cells']]
    return next(s for s in cells if 'CREATE OR REPLACE TABLE openalex.curations.curation_receipts_tonight' in s)


def grants_sql():
    """The grant CTEs as written in the notebook, as one query over DuckDB (EXPLODE is UNNEST there)."""
    s = staging_sql()
    body = s[s.index(START):s.index('\nSELECT * FROM ras')]
    return 'WITH ' + body.replace('EXPLODE(', 'UNNEST(') + '\nSELECT * FROM grants ORDER BY curation_id'


def G(n):
    return 'https://openalex.org/G%d' % n


def run(audit, served):
    """audit: (action, list_name, source, work_id, served_work_id, list_award, award_stable_id, status, detail[, reason]);
    served: {work_id: [award ids]}. Returns {curation_id: (kind, outcome, reason, detail, effect_live)}."""
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS openalex")
    con.execute('CREATE SCHEMA openalex.awards')
    con.execute('CREATE SCHEMA openalex.works')
    con.execute("""CREATE TABLE openalex.awards.work_award_list_audit (action VARCHAR, list_name VARCHAR, list_version BIGINT,
        source VARCHAR, work_id BIGINT, served_work_id BIGINT, list_award VARCHAR, award_stable_id BIGINT, status VARCHAR,
        detail VARCHAR, reason VARCHAR, release_id VARCHAR)""")
    con.execute('CREATE TABLE openalex.works.openalex_works (id BIGINT, awards STRUCT(id VARCHAR, display_name VARCHAR)[])')
    for r in audit:
        con.execute('INSERT INTO openalex.awards.work_award_list_audit VALUES (?,?,NULL,?,?,?,?,?,?,?,?,NULL)', (list(r) + [None])[:10])
    for w, awards in served.items():
        con.execute('INSERT INTO openalex.works.openalex_works VALUES (?, ?)', [w, [{'id': G(a), 'display_name': 'x'} for a in awards]])
    rows = con.execute(grants_sql()).fetchall()
    return {r[0]: r[1:6] for r in rows}


# Works 10..19 are served; 99 is not. Grant 500 is on work 10, grant 501 on 11, grant 502 on 12.
SERVED = {10: [500], 11: [501], 12: [502], 13: [], 14: [503], 15: [], 16: [504]}


def test_each_status_reads_its_outcome():
    got = run([
        ('ADD', 'curations', 'c-added', 10, 10, '500', 500, 'ADDED', 'OK'),
        ('ADD', 'curations', 'c-already', 11, 11, '501', 501, 'ALREADY_LINKED', 'OK'),
        ('SUPPRESS', 'curations', 'c-removed', 13, 13, '600', 600, 'REMOVED', None),
        ('SUPPRESS', 'curations', 'c-notserved', 13, 13, '601', 601, 'NOT_SERVED', None),
        ('ADD', 'curations', 'c-nowork', 99, 99, '502', 502, 'NO_WORK', 'OK'),
        ('ADD', 'curations', 'c-badid', None, None, '502', 502, 'NO_WORK', 'OK'),
        ('ADD', 'curations', 'c-unresolved', 10, 10, '777', None, 'UNRESOLVED', 'UNRESOLVED'),
        ('SUPPRESS', 'curations', 'c-unresolved-rm', 10, 10, '778', None, 'UNRESOLVED', 'UNRESOLVED'),
        ('ADD', 'curations', 'c-nodoc', 10, 10, '779', 779, 'NO_DOCUMENT', 'NO_DOCUMENT'),
    ], SERVED)
    assert got['c-added'] == ('work_award', 'applied', None, None, True)
    assert got['c-already'] == ('work_award', 'applied', 'already_linked', None, True)
    assert got['c-removed'] == ('work_award', 'applied', None, None, True)
    assert got['c-notserved'] == ('work_award', 'applied', 'not_on_work', None, True)
    assert got['c-nowork'] == ('work_award', 'target_gone', 'work_not_served', None, False)
    assert got['c-badid'] == ('work_award', 'target_gone', 'work_not_found', None, False)
    assert got['c-unresolved'] == ('work_award', 'target_gone', 'grant_not_found', None, False)
    # a remove of a grant id that resolves to nothing: the work doesn't carry it, so the person's ask is live
    assert got['c-unresolved-rm'] == ('work_award', 'target_gone', 'grant_not_found', None, True)
    assert got['c-nodoc'] == ('work_award', 'target_gone', 'grant_not_served', None, False)


def test_a_superseded_curation_names_the_one_that_decides():
    got = run([
        ('SUPPRESS', 'curations', 'c-old-remove', 14, 14, '503', 503, 'SUPERSEDED', 'OK'),
        ('SUPPRESS', 'curations', 'c-older-remove', 14, 14, '503', 503, 'SUPERSEDED', 'OK'),
        ('ADD', 'curations', 'c-new-add', 14, 14, '503', 503, 'ALREADY_LINKED', 'OK'),
        # the winner may itself not apply: a newer add on a work that isn't served
        ('SUPPRESS', 'curations', 'c-lost-to-nowork', 99, 99, '505', 505, 'SUPERSEDED', 'OK'),
        ('ADD', 'curations', 'c-nowork-winner', 99, 99, '505', 505, 'NO_WORK', 'OK'),
    ], SERVED)
    assert got['c-old-remove'] == ('work_award', 'outranked', 'by_curation', 'c-new-add', False)
    assert got['c-older-remove'] == ('work_award', 'outranked', 'by_curation', 'c-new-add', False)
    assert got['c-new-add'][1] == 'applied'
    assert got['c-lost-to-nowork'] == ('work_award', 'outranked', 'by_curation', 'c-nowork-winner', True)


def test_a_pinned_list_beats_a_persons_add():
    got = run([
        ('ADD', 'curations', 'c-outranked', 15, 15, '506', 506, 'OUTRANKED', 'OK'),
        ('SUPPRESS', 'kaken_suppress', 'row-1', 15, 15, '506', 506, 'NOT_SERVED', None),
    ], SERVED)
    assert got == {'c-outranked': ('work_award', 'ignored_by_policy', 'pinned_list', 'kaken_suppress', False)}


def test_a_persons_newer_funder_remove_outranks_a_grant_add_and_funder_rows_get_no_grant_receipt():
    """Nightly Grants' audit of a funder remove (oxjob #2652): its own row and one row per grant it took off, all detail 'funder'.
    A grant add older than the remove reads OUTRANKED: outranked by that curation, not a pinned list's policy."""
    got = run([
        ('SUPPRESS', 'curations', 'f1', 10, 10, 'F7', None, 'REMOVED', 'funder'),
        ('SUPPRESS', 'curations', 'f1', 10, 10, '500', 500, 'REMOVED', 'funder', 'funder_removed'),
        ('ADD', 'curations', 'g1', 13, 13, '600', 600, 'OUTRANKED', 'OK'),
        ('SUPPRESS', 'curations', 'f2', 13, 13, 'F8', None, 'REMOVED', 'funder'),
        ('SUPPRESS', 'curations', 'f2', 13, 13, '600', 600, 'REMOVED', 'funder', 'funder_removed'),
        ('ADD', 'curations', 'g2', 17, 17, '601', 601, 'OUTRANKED', 'OK'),       # nothing in the audit beats it
    ], SERVED)
    assert got == {'g1': ('work_award', 'outranked', 'by_funder_removal', 'f2', False),
                   'g2': ('work_award', 'unexplained', 'outranked', None, False)}


def test_a_curation_on_a_merged_work_says_where_it_went():
    got = run([('ADD', 'curations', 'c-merged', 7, 16, '504', 504, 'ALREADY_LINKED', 'OK')], SERVED)
    assert got['c-merged'] == ('work_award', 'applied', 'already_linked', 'via merge into W16', True)


def test_a_status_the_served_data_contradicts_is_unexplained():
    # e.g. Nightly finished after the works build read its links: the audit says added, the work doesn't show it
    got = run([
        ('ADD', 'curations', 'c-not-shown', 12, 12, '590', 590, 'ADDED', 'OK'),
        ('SUPPRESS', 'curations', 'c-still-shown', 12, 12, '502', 502, 'REMOVED', None),
    ], SERVED)
    assert got['c-not-shown'] == ('work_award', 'unexplained', 'added', None, False)
    assert got['c-still-shown'] == ('work_award', 'unexplained', 'removed', None, False)


def test_only_grant_curations_and_one_receipt_each():
    got = run([
        ('ADD', 'curations', 'c-twice', 10, 10, '500', 500, 'ADDED', 'OK'),
        ('ADD', 'curations', 'c-twice', 10, 10, '500', 500, 'ADDED', 'OK'),
        ('SUPPRESS', 'curations', 'c-funder', 10, 10, None, None, 'REMOVED', 'funder'),   # funder curations: not yet
        ('SUPPRESS', 'kaken_suppress', 'row-2', 10, 10, '500', 500, 'NOT_SERVED', None),  # a list row, not a curation
        ('ADD', 'nwo_add', 'row-3', 10, 10, '500', 500, 'ALREADY_LINKED', None),
    ], SERVED)
    assert list(got) == ['c-twice']


def test_the_staged_union_takes_the_grant_receipts():
    s = staging_sql()
    assert s.rstrip().endswith('UNION ALL SELECT * FROM grants;')
    ddl = ''.join(json.load(open(NB))['cells'][1]['source'])
    assert '| work_award' in ddl


if __name__ == '__main__':
    for name, fn in sorted(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
