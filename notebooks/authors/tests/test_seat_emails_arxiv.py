"""SeatEmails.sql source 7, arXiv LaTeX author emails (oxjob #3620), and the page queue's Frontiers and MDPI prefixes.

Offline checks read the notebook (always run). test_rules_on_made_up_papers runs the source 7 cell's own SQL, unchanged
but for its four input tables, on made-up papers and bylines (reserved .test addresses) on a SQL warehouse; it runs only
when WALDEN_SQL_TEST_WAREHOUSE names one (Databricks profile from DATABRICKS_CONFIG_PROFILE, default DEFAULT) and reads
no table.
Run: python3 -m pytest notebooks/authors/tests/test_seat_emails_arxiv.py -q
"""
import os
import re
from pathlib import Path

import pytest

NB = Path(__file__).resolve().parents[1] / 'SeatEmails.sql'
S7 = 'openalex_restricted.author_emails.seat_emails_s7'
ROLE = re.compile(r"RLIKE\s+'(\^\(info\|editor[^']*)'")


def cells():
    return [c.strip() for c in NB.read_text().split('-- COMMAND ----------')]


def cell(marker):
    hits = [c for c in cells() if marker in c]
    assert len(hits) == 1, marker
    return hits[0]


def test_source_7_is_built_once_and_joins_the_union_as_second_tier():
    s7 = cell(f'CREATE OR REPLACE TABLE {S7}')
    assert 'FROM openalex_restricted.author_emails.oxjob3581_arxiv_latex' in s7
    assert "'arxiv_latex' AS source" in s7
    union = cell('CREATE OR REPLACE TABLE openalex_restricted.author_emails.seat_emails_next')
    assert re.search(r'2 AS tier\s+FROM ' + re.escape(S7), union)
    assert cells().index(s7) < cells().index(union)


def test_source_7_obeys_the_delete_list_and_drops_role_mailboxes_as_s1b():
    s7 = cell(f'CREATE OR REPLACE TABLE {S7}')
    assert 'seat_emails_suppress z WHERE z.email_sha256 = sha2(lower(trim(t.e)), 256)' in s7
    s1b = cell('CREATE OR REPLACE TABLE openalex_restricted.author_emails.seat_emails_s1\n')
    assert ROLE.findall(s7) and ROLE.findall(s7) == ROLE.findall(s1b)
    assert "RLIKE '(journal|editor|redac|revista|secretar|permissions|subscriptions)'" in s7


def test_page_reader_knows_frontiers_and_mdpi():
    queue = cell('CREATE OR REPLACE TABLE openalex_restricted.author_emails.oxjob3157_page_queue')
    assert "'10.3389'" in queue and "'10.3390'" in queue
    union = cell('CREATE OR REPLACE TABLE openalex_restricted.author_emails.seat_emails_next')
    assert "'page_frontiers', 'page_mdpi'" in union


# ---------- the cell's SQL on made-up papers ----------

def lit(s):
    return 'CAST(NULL AS STRING)' if s is None else "'" + s.replace('\\', '\\\\').replace("'", "\\'") + "'"


def paper(arxiv_id, read_at, commands, emails):
    cmds = ', '.join(f"named_struct('file', 'main.tex', 'pos', {i * 10}, 'cmd', {lit(c)}, 'opt', CAST(NULL AS STRING), 'arg', {lit(a)})"
                     for i, (c, a) in enumerate(commands))
    ems = ', '.join(lit(e) for e in emails)
    return (f"SELECT {lit(arxiv_id)} AS arxiv_id, 'x.gz' AS item_name, TIMESTAMP'{read_at}' AS read_at, array({cmds}) AS commands, "
            f"CAST(array({ems}) AS ARRAY<STRING>) AS emails")


PAPERS = [
    # REVTeX: one author command per person, each followed by its \email
    paper('2601.00001', '2026-12-01', [('author', 'Ann Lee'), ('email', r'ann\_lee@uni-a.test'), ('affiliation', 'Dept. A'),
                                       ('author', r'Bo Chen\orcidlink{0000-0002-1825-0097}'), ('email', 'bo@lab-b.test')],
          ['ann_lee@uni-a.test', 'bo@lab-b.test']),
    # one author command split at \and
    paper('2601.00002', '2026-12-01', [('author', r'Dana Evans \\ Uni C \\ \texttt{dana@uni-c.test} \and Eli Fox \\ Lab D \\ \texttt{efox@lab-d.test}')],
          ['dana@uni-c.test', 'efox@lab-d.test']),
    # \thanks after each name; the text holding Gil's address also names Jones, so only Ivy's ties
    paper('2601.00003', '2026-12-01', [('author', r'Gil Hart\thanks{gil@uni-e.test}, Ivy Jones\thanks{ijones@uni-e.test}')],
          ['gil@uni-e.test', 'ijones@uni-e.test']),
    # its arXiv DOI and its arXiv OAI record sit on two works: left out
    paper('2601.00004', '2026-12-01', [('author', 'Kai Lu'), ('email', 'kai.lu@uni-f.test')], ['kai.lu@uni-f.test']),
    # a role mailbox, and an address on the delete list
    paper('2601.00005', '2026-12-01', [('author', 'Mo Ng'), ('email', 'office@uni-g.test'), ('author', 'Pat Quinn'),
                                       ('email', 'pquinn@uni-g.test')], ['office@uni-g.test', 'pquinn@uni-g.test']),
    # the newest read prints no address any more
    paper('2601.00006', '2026-11-01', [('author', 'Rui Sato'), ('email', 'rsato@uni-h.test')], ['rsato@uni-h.test']),
    paper('2601.00006', '2026-12-01', [('author', 'Rui Sato')], []),
    # a one-word printed name never takes an address, even when the local part holds it
    paper('2601.00007', '2026-12-01', [('author', 'Arvind'), ('email', 'arvind@uni-i.test')], ['arvind@uni-i.test']),
    # an old-style id
    paper('hep-th/9912001', '2026-12-01', [('author', 'Uma Vance'), ('email', 'uvance@uni-j.test')], ['uvance@uni-j.test']),
]
LOCATIONS = [('10.48550/arXiv.2601.00001', 'doi', 1), ('oai:arXiv.org:2601.00001', 'pmh', 1), ('10.48550/arxiv.2601.00002', 'doi', 2),
             ('oai:arXiv.org:2601.00003', 'pmh', 3), ('10.48550/arxiv.2601.00004', 'doi', 4), ('oai:arXiv.org:2601.00004', 'pmh', 5),
             ('10.48550/arxiv.2601.00005', 'doi', 6), ('10.48550/arxiv.2601.00006', 'doi', 7), ('10.48550/arxiv.2601.00007', 'doi', 8),
             ('10.48550/arxiv.hep-th/9912001', 'doi', 9)]
BYLINES = {1: ['Ann Lee', 'Chen, Bo', 'Cy'], 2: ['Dana Evans', 'Eli Fox'], 3: ['Gil Hart', 'Ivy Jones'], 4: ['Kai Lu'],
           5: ['Kai Lu'], 6: ['Mo Ng', 'Pat Quinn'], 7: ['Rui Sato'], 8: ['Arvind'], 9: ['Uma Vance']}
EXPECTED = {(1, 1, 'ann_lee@uni-a.test', 'A_segment+L_local_part'), (1, 2, 'bo@lab-b.test', 'A_last_interleaved'),
            (2, 1, 'dana@uni-c.test', 'B_block'), (2, 2, 'efox@lab-d.test', 'B_block+L_local_part'),
            (3, 2, 'ijones@uni-e.test', 'C_thanks+L_local_part'), (9, 1, 'uvance@uni-j.test', 'A_single_author+L_local_part')}


def fixture_sql():
    s7 = cell(f'CREATE OR REPLACE TABLE {S7}')
    body = s7[s7.index('\nWITH ') + len('\nWITH '):]
    for table, name in (('openalex_restricted.author_emails.oxjob3581_arxiv_latex', 'fx_latex'),
                        ('openalex_restricted.author_emails.seat_emails_suppress', 'fx_suppress'),
                        ('openalex.works.location_work_ids', 'fx_locations'), ('openalex.works.work_authors', 'fx_authors')):
        assert table in body, table
        body = body.replace(table, name)
    locations = ' UNION ALL '.join(f"SELECT {lit(n)} AS native_id, {lit(ns)} AS native_id_namespace, CAST({w} AS BIGINT) AS work_id"
                                   for n, ns, w in LOCATIONS)
    authors = ' UNION ALL '.join(f"SELECT CAST({w} AS BIGINT) AS work_id, {i + 1} AS author_sequence, CAST({w * 100 + i} AS BIGINT) AS author_id, "
                                 f"{lit(n)} AS raw_author_name" for w, names in BYLINES.items() for i, n in enumerate(names))
    return (f"WITH fx_latex AS ({' UNION ALL '.join(PAPERS)}), fx_locations AS ({locations}), fx_authors AS ({authors}), "
            f"fx_suppress AS (SELECT sha2('pquinn@uni-g.test', 256) AS email_sha256), {body}")


def test_fixture_sql_reads_no_table():
    sql = fixture_sql()
    assert not re.search(r'\bopenalex(_restricted)?\.', sql)


@pytest.mark.skipif(not os.environ.get('WALDEN_SQL_TEST_WAREHOUSE'), reason='needs a SQL warehouse (WALDEN_SQL_TEST_WAREHOUSE)')
def test_rules_on_made_up_papers():
    import time
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient(profile=os.environ.get('DATABRICKS_CONFIG_PROFILE', 'DEFAULT'))
    r = w.statement_execution.execute_statement(warehouse_id=os.environ['WALDEN_SQL_TEST_WAREHOUSE'],
                                                statement='-- oxjob 3620 test\n' + fixture_sql(), wait_timeout='50s')
    while r.status.state.value in ('PENDING', 'RUNNING'):
        time.sleep(3)
        r = w.statement_execution.get_statement(r.statement_id)
    assert r.status.state.value == 'SUCCEEDED', r.status.error
    cols = [c.name for c in r.manifest.schema.columns]
    rows = [dict(zip(cols, x)) for x in (r.result.data_array or [])]
    got = {(int(x['work_id']), int(x['author_sequence']), x['email'], x['how']) for x in rows}
    assert got == EXPECTED
    assert all(x['source'] == 'arxiv_latex' for x in rows)
