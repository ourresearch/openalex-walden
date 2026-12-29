#!/usr/bin/env python3
"""Offline checks for oxjob #1773 (ZD 29260): CreateWorksBase reads a DataCite copy closed when the DOI's newest DataCite
record itself says closed, restricted or metadata-only access, or an embargo whose Available date is still to come, for
the listed DataCite clients only (datacite_closed_dois, a CTE in the main statement, so no table is written). Runs the
notebook's own CTE on a DuckDB stand-in of openalex.datacite.datacite_items, and checks the main statement's wiring.
No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_datacite_closed_rights_rule.py   (also collected by pytest)
"""
import datetime
import json
from pathlib import Path

import duckdb
import sqlglot

NB = Path(__file__).resolve().parents[1] / 'CreateWorksBase.ipynb'
CTE = '  datacite_closed_dois AS (\n'


def main_sql():
    return ''.join(json.loads(NB.read_text())['cells'][2]['source'])


def cte_query():
    s = main_sql()
    i = s.index(CTE)
    j = s.index('\n  ),\n', i)
    body = s[i + len(CTE):j]
    body = '\n'.join(l for l in body.splitlines() if not l.lstrip().startswith('--'))
    q = sqlglot.transpile(f'WITH datacite_closed_dois AS ({body}\n) SELECT doi FROM datacite_closed_dois',
                          read='spark', write='duckdb')[0]
    # Spark's GET(array, 0) is the first element (0-based); DuckDB lists are 1-based
    assert 'GET(attributes.titles, 0)' in q
    return q.replace('GET(attributes.titles, 0)', 'attributes.titles[1]')


def run(rows):
    """rows: (id, client, [(rights, rightsUri)], [(date, dateType)], title, updated, ingested_at or None)"""
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS openalex")
    con.execute('CREATE SCHEMA openalex.datacite')
    con.execute('CREATE TABLE openalex.datacite.datacite_items (id VARCHAR, '
                'relationships STRUCT(client STRUCT(data STRUCT(id VARCHAR))), '
                'attributes STRUCT(rightsList STRUCT(rights VARCHAR, rightsUri VARCHAR)[], '
                'dates STRUCT(date VARCHAR, dateType VARCHAR)[], titles STRUCT(title VARCHAR)[], updated VARCHAR), '
                'ingested_at TIMESTAMP)')
    for doi, client, rights, dates, title, updated, ingested in rows:
        con.execute('INSERT INTO openalex.datacite.datacite_items VALUES (?, {client: {data: {id: ?}}}, '
                    '{rightsList: ?, dates: ?, titles: ?, updated: ?}, ?)',
                    [doi, client, [{'rights': a, 'rightsUri': b} for a, b in rights],
                     [{'date': a, 'dateType': b} for a, b in dates], [{'title': title}], updated, ingested])
    got = [r[0] for r in con.execute(cte_query()).fetchall()]
    assert len(got) == len(set(got))  # one row per DOI: the main statement's join can't fan out
    return set(got)


FUTURE = (datetime.date.today() + datetime.timedelta(days=400)).isoformat()
PAST = (datetime.date.today() - datetime.timedelta(days=30)).isoformat()
EU = 'info:eu-repo/semantics/'


def R(doi, client, rights=(), dates=(), title='t', updated='2026-01-01T00:00:00Z', ingested=None):
    return (doi, client, list(rights), list(dates), title, updated, ingested)


def test_closed_and_restricted_records_close():
    got = run([
        R('10.20350/digitalcsic/20102', 'csic.digital', [('closedAccess', None)]),            # W7167210922
        R('10.5064/F6ABCDEF/XYZ123', 'gdcc.syr-qdr', [(None, EU + 'restrictedAccess')]),       # case folded
        R('10.57760/sciencedb.30840', 'cnic.sciencedb',
          [('Restricted Access', 'https://vocabularies.coar-repositories.org/access_rights/c_16ec/')]),
        R('10.60510/igsn.x', 'gfz.igsn', [(EU + 'metadataOnlyAccess', None)]),
        R('10.5878/abc', 'snd.snd', [('Metadata only access', None)]),
    ])
    assert got == {'10.20350/digitalcsic/20102', '10.5064/f6abcdef/xyz123', '10.57760/sciencedb.30840',
                   '10.60510/igsn.x', '10.5878/abc'}


def test_a_licence_beside_the_access_statement_does_not_open_it():
    got = run([R('10.17026/ar/nml0lc', 'dans.archive',
                 [(None, EU + 'restrictedAccess'), ('CC BY-NC-ND 4.0', 'https://creativecommons.org/licenses/by-nc-nd/4.0/')])])
    assert got == {'10.17026/ar/nml0lc'}


def test_embargo_closes_only_while_it_runs():
    got = run([
        R('10.17632/a', 'bl.mendeley', [(EU + 'embargoedAccess', None)], [(FUTURE, 'Available')]),
        R('10.17632/b', 'bl.mendeley', [(EU + 'embargoedAccess', None)], [(PAST, 'Available')]),
        R('10.17632/c', 'bl.mendeley', [(EU + 'embargoedAccess', None)], [('2020-01-01', 'Issued')]),  # no Available date
        R('10.17632/d', 'bl.mendeley', [(EU + 'embargoedAccess', None)], [(f'2020-01-01/{FUTURE}', 'Available')]),
        R('10.17632/e', 'bl.mendeley', [(EU + 'embargoedAccess', None)], [(PAST, 'Available'), (FUTURE, 'Available')]),
        R('10.17632/f', 'bl.mendeley', [(EU + 'embargoedAccess', None)], [('not a date', 'Available')]),
    ])
    assert got == {'10.17632/a', '10.17632/d', '10.17632/e'}


def test_a_record_that_also_says_open_stays_open():
    got = run([R('10.5064/mixed', 'gdcc.syr-qdr', [(EU + 'openAccess', None), (EU + 'restrictedAccess', None)]),
               R('10.5064/open', 'gdcc.syr-qdr', [(EU + 'openAccess', None)]),
               R('10.5064/none', 'gdcc.syr-qdr', [])])
    assert got == set()


def test_the_newest_record_decides():
    got = run([
        # DataCite opened it later: open
        R('10.5064/reopened', 'gdcc.syr-qdr', [(EU + 'restrictedAccess', None)], updated='2025-01-01T00:00:00Z'),
        R('10.5064/reopened', 'gdcc.syr-qdr', [(EU + 'openAccess', None)], updated='2026-06-01T00:00:00Z'),
        # closed later: closed, though the older record has an ingest time and the newer one none
        R('10.5064/closed_later', 'gdcc.syr-qdr', [(EU + 'openAccess', None)], updated='2025-01-01T00:00:00Z',
          ingested='2025-01-02 00:00:00'),
        R('10.5064/closed_later', 'gdcc.syr-qdr', [(EU + 'closedAccess', None)], updated='2026-06-01T00:00:00Z'),
        # same 'updated': the later harvest decides
        R('10.5064/tie', 'gdcc.syr-qdr', [(EU + 'closedAccess', None)], ingested='2026-01-02 00:00:00'),
        R('10.5064/tie', 'gdcc.syr-qdr', [(EU + 'openAccess', None)], ingested='2026-01-03 00:00:00'),
    ])
    assert got == {'10.5064/closed_later'}


def test_wave_2_clients_close():
    """29 Dec 2026: clients added after their own probe (oxjobs #1773 work/wave2_2026-12-29/)."""
    got = run([
        R('10.3929/ethz-a-000943685', 'ethz.e-coll',                                     # thesis PDF needs a login
          [('http://rightsstatements.org/page/InC-NC/1.0/', None), ('info:eu-repo/semantics/closedAccess', None)]),
        R('10.25592/uhhfdm.11676', 'tib.fdmuh', [('Restricted Access', EU + 'restrictedAccess')]),
        R('10.14278/rodare.1279', 'tib.hzdr', [('Closed Access', EU + 'closedAccess')]),
        R('10.83384/dspace/2233', 'uax.avgebc', [('restrictedAccess', None)]),
        R('10.13130/rd_unimi/0cci3n/iudysf', 'crui.unimi', [(None, EU + 'restrictedAccess')]),
        R('10.21989/d9/qmympm/zzskki', 'dartlib.tdi', [(None, EU + 'restrictedAccess')]),
    ])
    assert got == {'10.3929/ethz-a-000943685', '10.25592/uhhfdm.11676', '10.14278/rodare.1279', '10.83384/dspace/2233',
                   '10.13130/rd_unimi/0cci3n/iudysf', '10.21989/d9/qmympm/zzskki'}


def test_only_listed_clients_and_the_newest_records_client():
    got = run([
        R('10.7910/dvn/jupame', 'gdcc.harvard-dv', [(EU + 'closedAccess', None)]),     # waits on its own probe
        R('10.25625/mlimsp/x', 'subgoe.gro', [(EU + 'restrictedAccess', None)]),        # waits on its own probe
        R('10.5445/ir/1000096356', 'tib.kit', [('Closed Access', EU + 'closedAccess')]),  # probed 29 Dec: its PDF downloads
        # a DOI a listed client registered, now held by an unlisted one: its newest record is that client's
        R('10.17026/moved', 'dans.archive', [(EU + 'closedAccess', None)], updated='2025-01-01T00:00:00Z'),
        R('10.17026/moved', 'other.client', [(EU + 'closedAccess', None)], updated='2026-01-01T00:00:00Z'),
    ])
    assert got == set()


def test_named_exceptions_stay_open():
    got = run([
        R('10.17026/AR/QZTZ4J', 'dans.archive', [(None, EU + 'closedAccess')],
          title='PAN-00012325 - Roman-period metal oil lamp'),                         # W7159648930: photos open
        R('10.17026/dans-zs4-bjjc', 'dans.archive', [(None, EU + 'restrictedAccess')], title='Rapport 12'),
        R('10.17026/ss/ckqwgy', 'dans.archive', [(None, EU + 'restrictedAccess')]),    # open report PDFs
        R('10.5064/f6kw5cxs', 'gdcc.syr-qdr', [(None, EU + 'restrictedAccess')]),       # an open data file
        R('10.21989/d9/qmympm', 'dartlib.tdi', [(None, EU + 'restrictedAccess')]),      # dataset with open files
    ])
    assert got == {'10.17026/dans-zs4-bjjc'}


def test_wiring_in_the_main_statement():
    s = main_sql()
    assert s.count(CTE) == 1 and s.index(CTE) < s.index('\n  base AS (\n')
    for line in [
        "WHEN is_closed_datacite_record AND NOT COALESCE(array_contains(curated_fields, 'is_oa'), FALSE) THEN FALSE",
        "OR is_closed_datacite_record -- oxjob #1773 (ZD 29260)",
        "dcr.doi IS NOT NULL AS is_closed_datacite_record,",
        "LEFT JOIN datacite_closed_dois dcr",
        "ON dcr.doi = CASE WHEN lm.provenance = 'datacite' THEN lower(lm.native_id) END",
        "BROADCAST(zr), BROADCAST(dcr), BROADCAST(pe)",
        "is_closed_zora_copy, is_closed_datacite_record, is_closed_figshare_portal_copy,",  # dropped by the EXCEPT
    ]:
        assert s.count(line) == 1, line
    # the closing WHEN comes before any WHEN that opens a copy
    assert s.index('WHEN is_closed_datacite_record AND') < s.index("WHEN cyberleninka_state = 'open' AND")


if __name__ == '__main__':
    for name, f in list(globals().items()):
        if name.startswith('test_'):
            f()
            print('ok', name)
