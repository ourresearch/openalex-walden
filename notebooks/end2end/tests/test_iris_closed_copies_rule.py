#!/usr/bin/env python3
"""Offline checks for oxjob #1165 (ZD 31614): an IRIS copy (CINECA's IRIS, the Italian university repositories) whose own
latest record says closed, restricted or embargoed access reads closed when it has no PDF link, though the record also
names the licence its file carries. Runs the notebook's own SQL (CreateWorksBaseInputs, iris_closed_copies) on a DuckDB
stand-in of openalex.repo.repo_items, and checks the main statement's wiring (CreateWorksBase). No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_iris_closed_copies_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

import duckdb
import sqlglot

NB_DIR = Path(__file__).resolve().parents[1]
RULE_TABLE = 'openalex.works.iris_closed_copies'
CLOSED, OPEN = 'info:eu-repo/semantics/closedAccess', 'info:eu-repo/semantics/openAccess'
RESTRICTED, EMBARGOED = 'info:eu-repo/semantics/restrictedAccess', 'info:eu-repo/semantics/embargoedAccess'
CC = ['license:Creative commons', 'license uri:http://creativecommons.org/licenses/by-nc-nd/3.0/it/']
PUBLISHER = ["license:Copyright dell'editore", 'license uri:publisher']


def cells(name):
    return [''.join(c['source']) for c in json.loads((NB_DIR / name).read_text())['cells']]


def exists_to_filter(sql):
    """Spark's EXISTS(array, x -> ...) as SIZE(FILTER(array, x -> ...)) > 0, the same test (NULL on a NULL array): sqlglot
    reads EXISTS( as the subquery form and drops the lambda."""
    out, i = [], 0
    for m in re.finditer(r'\bEXISTS\(', sql):
        if m.start() < i:
            continue
        depth, j = 1, m.end()
        while depth:
            depth += {'(': 1, ')': -1}.get(sql[j], 0)
            j += 1
        out.append(sql[i:m.start()] + 'SIZE(FILTER(' + exists_to_filter(sql[m.end():j - 1]) + ')) > 0')
        i = j
    return ''.join(out) + sql[i:]


def spark_to_duckdb(sql):
    body = '\n'.join(l for l in sql.splitlines() if not l.lstrip().startswith('--'))
    body = re.sub(r"\s+COMMENT\s+'(?:[^'\\]|\\.)*'", '', body)  # table comment: DuckDB has no inline form
    return sqlglot.transpile(exists_to_filter(body), read='spark', write='duckdb')[0]


def run(rows):
    """rows: (oai_id, ingested_at, dc:rights list or None)."""
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS openalex")
    for schema in ('works', 'repo'):
        con.execute(f'CREATE SCHEMA openalex.{schema}')
    con.execute('CREATE TABLE openalex.repo.repo_items ("ns0:header" STRUCT("ns0:identifier" VARCHAR), '
                '"ns0:metadata" STRUCT("ns1:dc" STRUCT("dc:rights" VARCHAR[])), ingested_at TIMESTAMP, repository_id VARCHAR)')
    for oai_id, at, rights in rows:
        con.execute('INSERT INTO openalex.repo.repo_items VALUES ({"ns0:identifier": ?}, {"ns1:dc": {"dc:rights": ?}}, ?, ?)',
                    [oai_id, rights, at, 'e1'])
    rule = next(s for s in cells('CreateWorksBaseInputs.ipynb') if f'CREATE OR REPLACE TABLE {RULE_TABLE}' in s)
    con.execute(spark_to_duckdb(rule))
    keys = [r[0] for r in con.execute(f'SELECT copy_key FROM {RULE_TABLE} ORDER BY copy_key').fetchall()]
    assert len(keys) == len(set(keys))  # one row per copy key: the main statement's join can't fan out
    return keys


def test_closed_restricted_embargoed_with_licence_close_the_copy():
    # ZD 31614: oai:iris.uniupo.it:11579/82170, closedAccess beside the CC BY-NC-ND 3.0 IT licence line
    got = run([('oai:iris.uniupo.it:11579/82170', '2026-12-31', [CLOSED] + CC),
               ('oai:air.unipr.it:11381/1', '2026-12-31', [RESTRICTED] + CC),
               ('oai:iris.unina.it:11588/2', '2026-12-31', [EMBARGOED] + CC),
               ('oai:iris.cnr.it:20.500.14243/3', '2026-12-31', [CLOSED] + PUBLISHER)])
    assert got == sorted(['oai:iris.uniupo.it:11579/82170', 'oai:air.unipr.it:11381/1', 'oai:iris.unina.it:11588/2',
                          'oai:iris.cnr.it:20.500.14243/3'])


def test_open_records_and_other_platforms_are_left_out():
    got = run([('oai:iris.uniupo.it:11579/238782', '2026-12-31', [OPEN] + PUBLISHER),     # IRIS says open
               ('oai:iris.uniupo.it:11579/4', '2026-12-31', [OPEN, CLOSED] + CC),          # a record stating both
               ('oai:dspace.example.org:123/5', '2026-12-31',                             # not IRIS: no 'license uri:' line
                [CLOSED, 'http://creativecommons.org/licenses/by/4.0/']),
               ('oai:iris.uniupo.it:11579/6', '2026-12-31', CC),                           # no access statement
               ('oai:iris.uniupo.it:11579/7', '2026-12-31', None)])                        # no dc:rights
    assert got == []


def test_the_latest_record_decides():
    got = run([
        # IRIS opened the file (oai:iris.uniupo.it:11579/224884 on 1 Jan 2027): the newer record says openAccess
        ('oai:iris.uniupo.it:11579/224884', '2026-12-31', [CLOSED] + CC),
        ('oai:iris.uniupo.it:11579/224884', '2027-01-01 13:10:00', [OPEN] + CC),
        # ... and the other way: a record IRIS closed since
        ('oai:iris.uniupo.it:11579/8', '2026-06-01', [OPEN] + CC),
        ('oai:iris.uniupo.it:11579/8', '2026-12-31', [RESTRICTED] + CC),
        # a newer harvest without the 'license uri:' line no longer counts as an IRIS record of this shape
        ('oai:iris.uniupo.it:11579/9', '2026-06-01', [CLOSED] + CC),
        ('oai:iris.uniupo.it:11579/9', '2026-12-31', [CLOSED])])
    assert got == ['oai:iris.uniupo.it:11579/8']


def test_main_statement_wiring():
    sql = next(s for s in cells('CreateWorksBase.ipynb') if 'LEFT JOIN openalex.works.iris_closed_copies irc' in s)
    assert sql.count('openalex.works.iris_closed_copies') == 1
    # the join: repository copies only, keyed on the OAI id itself
    join = sql[sql.index('LEFT JOIN openalex.works.iris_closed_copies irc'):]
    join = join[:join.index('END') + 3]
    assert "WHEN lm.provenance IN ('repo', 'repo_backfill') AND lm.native_id LIKE 'oai:%'" in join
    assert 'THEN lm.native_id' in join
    # a copy with a PDF link keeps its flag
    assert "COALESCE(irc.copy_key IS NOT NULL AND NULLIF(lm.pdf_url, '') IS NULL, FALSE) AS is_closed_iris_copy" in sql
    assert 'BROADCAST(irc)' in sql
    assert 'is_closed_figshare_portal_copy, is_closed_iris_copy, is_embargoed_hal_copy,' in sql, 'outer EXCEPT list'
    # the WHEN: a curated is_oa wins, and it closes before any WHEN that opens a copy
    when = "WHEN is_closed_iris_copy AND NOT COALESCE(array_contains(curated_fields, 'is_oa'), FALSE) THEN FALSE"
    assert sql.count(when) == 1
    case = sql[sql.index("WHEN is_researchgate_copy AND NOT COALESCE(array_contains(curated_fields, 'is_oa'), FALSE)"):]
    case = case[:case.index('END AS is_oa,')]
    assert when in case and case.index(when) < case.index('THEN TRUE')
    # sorted last with the other copies that don't count
    no_copy = sql[:sql.index('AS is_not_oa_copy')]
    assert 'OR is_closed_iris_copy' in no_copy[no_copy.rindex('dead_link_kind IS NOT NULL OR'):]


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
