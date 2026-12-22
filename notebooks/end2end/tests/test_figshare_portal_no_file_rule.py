#!/usr/bin/env python3
"""Offline checks for oxjob #3063: a DataCite DOI of six Figshare institutional portals reads closed when its latest
DataCite record lists '0 Bytes' and Figshare's own METS record of the article lists no file. Runs the notebook's own SQL
(CreateWorksBaseInputs) on DuckDB stand-ins of its two input tables, and checks the main statement's wiring
(CreateWorksBase). No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_figshare_portal_no_file_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

import duckdb
import sqlglot

NB_DIR = Path(__file__).resolve().parents[1]
RULE_TABLE = 'openalex.works.figshare_portal_no_file_dois'
STATUS_TABLE = 'openalex.works.figshare_portal_file_status'


def cells(name):
    return [''.join(c['source']) for c in json.loads((NB_DIR / name).read_text())['cells']]


def spark_to_duckdb(sql):
    body = '\n'.join(l for l in sql.splitlines() if not l.lstrip().startswith('--'))
    body = re.sub(r"\s+COMMENT\s+'(?:[^'\\]|\\.)*'", '', body)  # table and column comments: DuckDB has no inline form
    return sqlglot.transpile(body, read='spark', write='duckdb')[0]


def run(dc_rows, status_rows):
    """dc_rows: (doi, client, sizes, url, updated, ingested_at); status_rows: the file-status table's columns in order."""
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS openalex")
    for schema in ('works', 'datacite'):
        con.execute(f'CREATE SCHEMA openalex.{schema}')
    con.execute('CREATE TABLE openalex.datacite.datacite_items (id VARCHAR, '
                'relationships STRUCT(client STRUCT(data STRUCT(id VARCHAR))), '
                'attributes STRUCT(sizes VARCHAR[], url VARCHAR, updated VARCHAR), ingested_at TIMESTAMP)')
    for doi, client, sizes, url, updated, ingested in dc_rows:
        con.execute('INSERT INTO openalex.datacite.datacite_items VALUES (?, {client: {data: {id: ?}}}, '
                    '{sizes: ?, url: ?, updated: ?}, ?)', [doi, client, sizes, url, updated, ingested])
    ddl = next(s for s in cells('CreateWorksBaseInputs.ipynb') if f'CREATE TABLE IF NOT EXISTS {STATUS_TABLE}' in s)
    con.execute(spark_to_duckdb(ddl))
    for r in status_rows:
        con.execute(f"INSERT INTO {STATUS_TABLE} VALUES ({','.join('?' * len(r))})", list(r))
    rule = next(s for s in cells('CreateWorksBaseInputs.ipynb') if f'CREATE OR REPLACE TABLE {RULE_TABLE}' in s)
    con.execute(spark_to_duckdb(rule))
    rows = con.execute(f'SELECT doi, portal, article FROM {RULE_TABLE} ORDER BY doi').fetchall()
    assert len(rows) == len({r[0] for r in rows})  # one row per DOI: the main statement's join can't fan out
    return {r[0]: (r[1], r[2]) for r in rows}


T0, T1 = '2026-12-01 00:00:00', '2026-12-02 00:00:00'
NCL = 'https://figshare.com/articles/book/Urban_Nightscapes/34575120'
LTU = 'https://figshare.com/articles/report/Australian_guideline/16799833'


def S(portal, article, access, n_files=0, n_size0=0, n_sized=0, href=None, gone=False, deleted=False):
    return (portal, article, access, n_files, n_size0, n_sized, href, gone, deleted, '2026-10-16T09:32:54Z', '2026-12-14')


def test_metadata_only_record_closes_both_dois():
    # ZD 29645: W4242751927's two copies, the DOI and its .v1, Figshare 34575120 metadata only
    got = run([('10.25405/NCL.34575120', 'figshare.ncl', ['0 Bytes'], NCL, '2026-10-16T09:32:56Z', T0),
               ('10.25405/ncl.34575120.v1', 'figshare.ncl', ['0 Bytes'], NCL + '/1', '2026-10-16T09:32:57Z', T0)],
              [S('portal_561', '34575120', 'metadata only access')])
    assert got == {'10.25405/ncl.34575120': ('portal_561', '34575120'),
                   '10.25405/ncl.34575120.v1': ('portal_561', '34575120')}


def test_link_only_file_keeps_the_copy_open():
    # La Trobe 16799833: METS lists one SIZE 0 file, an outside free PDF; DataCite says 0 Bytes too
    got = run([('10.26181/16799833', 'latrobe.repo', ['0 Bytes'], LTU, '2026-08-25T01:26:51Z', T0)],
              [S('portal_234', '16799833', 'open access', 1, 1, 0, 'https://doi.org/10.3897/zookeys.1238.124535')])
    assert got == {}


def test_a_file_added_later_reopens_the_doi():
    # 10.26181/33304593: '.v1' lists 0 Bytes, the DOI's newest record 61514 Bytes (the METS read predates the file)
    url = 'https://figshare.com/articles/journal_contribution/x/33304593'
    got = run([('10.26181/33304593', 'latrobe.repo', ['0 Bytes'], url, '2026-11-01T00:00:00Z', T0),
               ('10.26181/33304593', 'latrobe.repo', ['61514 Bytes'], url, '2026-11-30T02:37:23Z', T1),
               ('10.26181/33304593.v1', 'latrobe.repo', ['0 Bytes'], url + '/1', '2026-11-30T02:37:26Z', T1)],
              [S('portal_234', '33304593', 'metadata only access')])
    assert got == {'10.26181/33304593.v1': ('portal_234', '33304593')}


def test_unread_embargoed_other_portal_and_unlisted_client_stay_open():
    got = run([('10.25405/ncl.1', 'figshare.ncl', ['0 Bytes'], 'https://figshare.com/articles/book/a/1', '2026-10-16', T0),
               ('10.25405/ncl.2', 'figshare.ncl', ['0 Bytes'], 'https://figshare.com/articles/book/b/2', '2026-10-16', T0),
               ('10.25405/ncl.3', 'figshare.ncl', ['0 Bytes'], 'https://figshare.com/articles/book/c/3', '2026-10-16', T0),
               ('10.6084/m9.figshare.4', 'figshare.ars', ['0 Bytes'], 'https://figshare.com/articles/dataset/d/4', '2026-10-16', T0),
               ('10.25405/ncl.5', 'figshare.ncl', ['1 KB'], 'https://figshare.com/articles/book/e/5', '2026-10-16', T0)],
              [S('portal_561', '2', 'embargoed access'),           # embargoes are handled apart
               S('portal_234', '3', 'metadata only access'),       # another portal's article of the same number
               S('portal_ars', '4', 'metadata only access'),       # figshare.com itself is not a listed portal
               S('portal_561', '5', 'metadata only access')])      # DataCite lists a size
    assert got == {}                                               # 10.25405/ncl.1: never read, stays open


def test_gone_article_closes():
    got = run([('10.25446/oxford.34735785', 'figshare.oxford', ['0 Bytes'],
                'https://ora.ox.ac.uk/articles/journal_contribution/x/34735785', '2026-12-01', T0)],
              [S('portal_921', '34735785', None, gone=True)])
    assert got == {'10.25446/oxford.34735785': ('portal_921', '34735785')}


def test_duplicate_status_rows_never_fan_out():
    # a re-read appended beside the first one: the newest read wins, one row per DOI (run() asserts it)
    newer = S('portal_561', '34575120', 'open access', 1, 0, 1)[:-1] + ('2026-12-20',)
    got = run([('10.25405/ncl.34575120', 'figshare.ncl', ['0 Bytes'], NCL, '2026-10-16T09:32:56Z', T0)],
              [S('portal_561', '34575120', 'metadata only access'), S('portal_561', '34575120', 'metadata only access')])
    assert got == {'10.25405/ncl.34575120': ('portal_561', '34575120')}
    # the newer read lists a file: the copy reopens
    got = run([('10.25405/ncl.34575120', 'figshare.ncl', ['0 Bytes'], NCL, '2026-10-16T09:32:56Z', T0)],
              [S('portal_561', '34575120', 'metadata only access'), newer])
    assert got == {}


def test_a_same_day_tie_keeps_the_copy_open():
    # two reads of one day, both zero files: one says embargoed, so the embargo row wins and nothing closes
    got = run([('10.25405/ncl.34575120', 'figshare.ncl', ['0 Bytes'], NCL, '2026-10-16T09:32:56Z', T0)],
              [S('portal_561', '34575120', 'metadata only access'), S('portal_561', '34575120', 'embargoed access')])
    assert got == {}
    got = run([('10.25405/ncl.34575120', 'figshare.ncl', ['0 Bytes'], NCL, '2026-10-16T09:32:56Z', T0)],
              [S('portal_561', '34575120', 'metadata only access'), S('portal_561', '34575120', '')])
    assert got == {}  # an empty access name is a read that did not answer

def test_a_datacite_change_after_the_read_reopens_until_the_next_read():
    # a link-only file added on 18 Dec leaves DataCite at 0 Bytes but re-registers the DOI (updated after the read)
    got = run([('10.25405/ncl.34575120', 'figshare.ncl', ['0 Bytes'], NCL, '2026-12-18T10:00:00Z', T1),
               ('10.25405/ncl.34575120.v1', 'figshare.ncl', ['0 Bytes'], NCL + '/1', '2026-12-14T08:00:00Z', T0)],
              [S('portal_561', '34575120', 'metadata only access')])
    assert got == {}  # on the read day itself it stays open too


def test_a_read_that_did_not_answer_never_closes():
    got = run([('10.25405/ncl.7', 'figshare.ncl', ['0 Bytes'], 'https://figshare.com/articles/book/g/7', '2026-10-16', T0)],
              [S('portal_561', '7', None)])  # no access name, not gone: a failed read
    assert got == {}


def test_an_all_digit_title_slug_is_not_the_article_id():
    url = 'https://figshare.com/articles/book/2019/34575120'
    got = run([('10.25405/ncl.34575120', 'figshare.ncl', ['0 Bytes'], url, '2026-10-16', T0),
               ('10.25405/ncl.34575120.v12', 'figshare.ncl', ['0 Bytes'], url + '/12', '2026-10-16', T0)],
              [S('portal_561', '34575120', 'metadata only access'), S('portal_561', '2019', 'metadata only access')])
    assert got == {'10.25405/ncl.34575120': ('portal_561', '34575120'),
                   '10.25405/ncl.34575120.v12': ('portal_561', '34575120')}


def test_main_statement_wiring():
    src = next(s for s in cells('CreateWorksBase.ipynb') if 'is_closed_figshare_portal_copy' in s)
    assert f'LEFT JOIN {RULE_TABLE} fpn' in src
    assert "ON fpn.doi = CASE WHEN lm.provenance = 'datacite' THEN lower(lm.native_id) END" in src
    # a copy with its own licence keeps its flag (RULINGS § 3, #1168/#1191); a curated is_oa wins (#1170)
    assert "COALESCE(fpn.doi IS NOT NULL AND NULLIF(lm.license, '') IS NULL, FALSE) AS is_closed_figshare_portal_copy" in src
    assert ("WHEN is_closed_figshare_portal_copy AND NOT COALESCE(array_contains(curated_fields, 'is_oa'), FALSE) "
            "THEN FALSE -- oxjob #3063") in src
    # is_not_oa_copy agrees with is_oa: a curated is_oa keeps the copy an OA copy
    assert ("OR COALESCE(is_closed_figshare_portal_copy AND NOT COALESCE(array_contains(curated_fields, 'is_oa'), FALSE), "
            "FALSE) -- oxjob #3063") in src and 'BROADCAST(fpn)' in src
    # dropped by the outer EXCEPT list, whichever rules' columns sit beside it
    outer = src[src.index('* EXCEPT (is_oa, license,'):]
    assert 'is_closed_figshare_portal_copy' in outer[:outer.index(')')].replace(',', ' ').split()


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
