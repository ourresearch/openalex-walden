#!/usr/bin/env python3
"""Offline checks for oxjob #1165 (ZD 31597): a HAL copy whose every file HAL holds under embargo reads closed until the
embargo's date. Runs the notebook's own SQL (CreateWorksBaseInputs, hal_embargoed_copies) on a DuckDB stand-in of
openalex.repo.hal_tei_records, and checks the main statement's wiring (CreateWorksBase). No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_hal_embargoed_copies_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

import duckdb
import sqlglot

NB_DIR = Path(__file__).resolve().parents[1]
RULE_TABLE = 'openalex.works.hal_embargoed_copies'
FUTURE, PAST = '2099-09-03', '2000-01-01'


def cells(name):
    return [''.join(c['source']) for c in json.loads((NB_DIR / name).read_text())['cells']]


def spark_to_duckdb(sql):
    body = '\n'.join(l for l in sql.splitlines() if not l.lstrip().startswith('--'))
    body = re.sub(r"\s+COMMENT\s+'(?:[^'\\]|\\.)*'", '', body)  # table comment: DuckDB has no inline form
    return sqlglot.transpile(body, read='spark', write='duckdb')[0]


def ref(date=None, ns='ns0:', n=None, self_closing=False, ws=''):
    """One TEI file ref as HAL writes it; ns='' for un-prefixed TEI (the search API's), ws for pretty-printed TEI."""
    attrs = f'type="file"' + (f' subtype="author" n="{n}"' if n else '') + ' target="https://hal.science/hal-1v1/document"'
    if self_closing:
        return f'<{ns}ref {attrs} />'
    inner = f'{ws}<{ns}date notBefore="{date}" />{ws}' if date else ''
    return f'<{ns}ref {attrs}>{inner}</{ns}ref>'


def tei(*refs, ns='ns0:'):
    return (f'<{ns}TEI><{ns}editionStmt><{ns}edition n="v1" type="current">'
            f'<{ns}date type="whenEndEmbargoed">{FUTURE}</{ns}date>' + ''.join(refs) +
            f'</{ns}edition></{ns}editionStmt></{ns}TEI>')


def run(rows):
    """rows: (oai_id, is_deleted, tei)."""
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS openalex")
    for schema in ('works', 'repo'):
        con.execute(f'CREATE SCHEMA openalex.{schema}')
    con.execute('CREATE TABLE openalex.repo.hal_tei_records (oai_id VARCHAR, is_deleted BOOLEAN, tei VARCHAR)')
    for r in rows:
        con.execute('INSERT INTO openalex.repo.hal_tei_records VALUES (?, ?, ?)', list(r))
    rule = next(s for s in cells('CreateWorksBaseInputs.ipynb') if f'CREATE OR REPLACE TABLE {RULE_TABLE}' in s)
    con.execute(spark_to_duckdb(rule))
    keys = [r[0] for r in con.execute(f'SELECT copy_key FROM {RULE_TABLE} ORDER BY copy_key').fetchall()]
    assert len(keys) == len(set(keys))  # one row per copy key: the main statement's join can't fan out
    return keys


def test_every_file_embargoed_closes_the_copy():
    # ZD 31597: hal-04813499v1, '/document' and the author's PDF, both notBefore 2027-09-03 (as stored, ns0: prefixed)
    assert run([('oai:HAL:hal-04813499v1', False, tei(ref(FUTURE), ref(FUTURE, n=1)))]) == ['oai:HAL:hal-04813499v1']


def test_unprefixed_and_pretty_printed_tei():
    assert run([('oai:HAL:hal-2v1', False, tei(ref(FUTURE, ns='', ws='\n  '), ref(FUTURE, ns='', n=1, ws='\n  '), ns=''))]) \
        == ['oai:HAL:hal-2v1']


def test_open_or_past_files_keep_the_copy():
    got = run([('oai:HAL:hal-3v1', False, tei(ref(PAST), ref(PAST, n=1))),            # embargo over
               ('oai:HAL:hal-4v1', False, tei(ref(FUTURE), ref(None, n=1))),          # one file has no embargo
               ('oai:HAL:hal-5v1', False, tei(ref(FUTURE), ref(PAST, n=1))),          # one file already free
               ('oai:HAL:hal-6v1', False, tei(ref(FUTURE), ref(n=1, self_closing=True))),  # a dateless self-closing ref
               ('oai:HAL:hal-7v1', False, tei())])                                   # metadata only: no file at all
    assert got == []


def test_deleted_and_other_ids_are_left_out():
    got = run([('oai:HAL:hal-8v2', True, tei(ref(FUTURE))),
               ('oai:other:hal-9v1', False, tei(ref(FUTURE))),
               ('oai:HAL:hal-10v1', False, tei(ref(FUTURE)).replace('notBefore', 'when'))])
    assert got == []


def test_main_statement_wiring():
    sql = next(s for s in cells('CreateWorksBase.ipynb') if 'LEFT JOIN openalex.works.hal_embargoed_copies hec' in s)
    assert sql.count('openalex.works.hal_embargoed_copies') == 1
    # the join: repository copies with a HAL OAI id only, keyed on the id itself
    join = sql[sql.index('LEFT JOIN openalex.works.hal_embargoed_copies hec'):]
    join = join[:join.index('END') + 3]
    assert "WHEN lm.provenance IN ('repo', 'repo_backfill') AND lm.native_id LIKE 'oai:HAL:%'" in join
    assert 'THEN lm.native_id' in join
    assert 'hec.copy_key IS NOT NULL AS is_embargoed_hal_copy' in sql
    assert 'BROADCAST(hec)' in sql
    assert 'is_embargoed_hal_copy, is_embargoed_pmc_copy, is_open_infoscience_copy, language' in sql, 'outer EXCEPT list'
    # the WHEN: a curated is_oa wins, and it closes before any WHEN that opens a copy
    when = "WHEN is_embargoed_hal_copy AND NOT COALESCE(array_contains(curated_fields, 'is_oa'), FALSE) THEN FALSE"
    assert sql.count(when) == 1
    case = sql[sql.index("WHEN is_researchgate_copy AND NOT COALESCE(array_contains(curated_fields, 'is_oa'), FALSE)"):]
    case = case[:case.index('END AS is_oa,')]
    assert when in case and case.index(when) < case.index('THEN TRUE')
    # sorted last with the other copies that don't count
    no_copy = sql[:sql.index('AS is_not_oa_copy')]
    assert 'OR is_embargoed_hal_copy' in no_copy[no_copy.rindex('dead_link_kind IS NOT NULL OR'):]


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
