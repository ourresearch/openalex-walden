#!/usr/bin/env python3
"""Offline checks for oxjob #3459: SyncWorkFieldCurations carries a merged-away work's curations of the publication to
its live winner (work_field_curations_on_live), the winner's own curation wins, and curations of one record (is_pulled,
is_xpac true, an abstract or biblio remove) stay on their record; oxjob #3548's seat corresponding flags; and oxjob #3412's
seat removes by place. Runs the
notebook's own view SQL in DuckDB over small tables. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_work_field_carry.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

import duckdb

NB = Path(__file__).resolve().parents[1] / 'SyncWorkFieldCurations.ipynb'
TABLES = {  # the cells' tables -> the test's (longest name first)
    'openalex.works.work_field_curations_on_live': 'on_live',
    'openalex.works.work_field_curations': 'wfc',
    'openalex.works.merged_work_ids_map': 'merge_map',
}


def view_sql(name):
    """The SELECT of the notebook's CREATE OR REPLACE VIEW <name>, as DuckDB SQL."""
    nb = json.loads(NB.read_text(encoding='utf-8'))
    for c in nb['cells']:
        s = ''.join(c['source'])
        m = re.search(r'CREATE OR REPLACE VIEW ' + re.escape(name) + r'\nCOMMENT .*?\nAS\n(.*?)(?:\Z|\n-- oxjob #1156)', s, re.S)
        if c['cell_type'] == 'code' and m:
            body = m.group(1)
            for spark, duck in TABLES.items():
                body = body.replace(spark, duck)
            body = body.replace('collect_set(property)', 'list_sort(list_distinct(list(property)))')
            body = body.replace('\\\\', '\\')  # Spark string-literal escapes -> DuckDB regex
            return body
    raise AssertionError(f'view {name} not in the notebook')


def night(rows, merges=()):
    """rows: (curation_id, work_id, property, action, value, created day); merges: (loser, winner)."""
    con = duckdb.connect()
    con.execute('CREATE TABLE wfc (curation_id VARCHAR, work_id BIGINT, property VARCHAR, action VARCHAR, value VARCHAR,'
                ' user_id VARCHAR, created TIMESTAMP, updated_datetime TIMESTAMP)')
    con.execute('CREATE TABLE merge_map (id BIGINT, merge_into_id BIGINT, merge_date DATE, ledger VARCHAR)')
    for cid, wid, prop, action, value, day in rows:
        con.execute("INSERT INTO wfc VALUES (?, ?, ?, ?, ?, 'u', TIMESTAMP '2026-12-01' + INTERVAL (?) DAY, NULL)",
                    [cid, wid, prop, action, value, day])
    for loser, winner in merges:
        con.execute("INSERT INTO merge_map VALUES (?, ?, DATE '2026-12-10', 'test')", [loser, winner])
    con.execute('CREATE VIEW on_live AS ' + view_sql('openalex.works.work_field_curations_on_live'))
    con.execute('CREATE VIEW wcf AS ' + view_sql('openalex.works.work_curated_fields'))
    con.execute('CREATE VIEW names AS ' + view_sql('openalex.works.work_curated_author_names'))
    con.execute('CREATE VIEW corr AS ' + view_sql('openalex.works.work_curated_corresponding'))  # oxjob #3548
    con.execute('CREATE VIEW drops AS ' + view_sql('openalex.works.work_curated_seat_drops'))  # oxjob #3412
    return con


def fields(con, work_id):
    r = con.execute('SELECT type, title, language, is_xpac, is_pulled, curated_fields FROM wcf WHERE work_id = ?',
                    [work_id]).fetchone()
    return None if r is None else dict(zip(['type', 'title', 'language', 'is_xpac', 'is_pulled', 'fields'], r))


def test_loser_curations_carry_to_winner():
    # ZD 29231: W4298254620 and W4390960715 (book-review) merged into W116584990; W4285024804's title into W1589334255
    con = night([('a', 4298254620, 'type', 'replace', 'book-review', 5),
                 ('b', 4390960715, 'type', 'replace', 'book-review', 5),
                 ('c', 4285024804, 'title', 'replace', 'Desde la desarticulación', 6),
                 ('d', 7037742783, 'language', 'replace', 'es', 6)],
                merges=[(4298254620, 116584990), (4390960715, 116584990), (4285024804, 1589334255),
                        (7037742783, 1487684500)])
    assert fields(con, 116584990)['type'] == 'book-review'
    assert fields(con, 1589334255)['title'] == 'Desde la desarticulación'
    assert fields(con, 1487684500)['language'] == 'es'
    for loser in (4298254620, 4390960715, 4285024804, 7037742783):
        assert fields(con, loser) is None  # nothing left keyed by a merged-away id
    assert con.execute('SELECT COUNT(*) FROM wcf').fetchone()[0] == 3  # one row per live work


def test_winner_own_curation_wins_whatever_the_dates():
    con = night([('own', 10, 'type', 'replace', 'article', 1),
                 ('carried', 20, 'type', 'replace', 'book-review', 9)],   # newer, but on the loser
                merges=[(20, 10)])
    assert fields(con, 10)['type'] == 'article'


def test_latest_carried_wins_between_losers():
    con = night([('old', 20, 'title', 'replace', 'Old', 1), ('new', 30, 'title', 'replace', 'New', 2)],
                merges=[(20, 10), (30, 10)])
    assert fields(con, 10)['title'] == 'New'


def test_record_level_curations_stay_put():
    con = night([('p', 20, 'is_pulled', 'replace', 'true', 1),
                 ('x', 21, 'is_xpac', 'replace', 'true', 1),
                 ('ab', 22, 'abstract', 'remove', None, 1),
                 ('bv', 23, 'biblio.volume', 'remove', None, 1)],
                merges=[(20, 10), (21, 11), (22, 12), (23, 13)])
    for winner in (10, 11, 12, 13):
        assert fields(con, winner) is None
    carried = con.execute('SELECT COUNT_IF(carried) FROM on_live').fetchone()[0]
    assert carried == 0


def test_xpac_false_and_seat_removes_carry():
    con = night([('x', 20, 'is_xpac', 'replace', 'false', 1),
                 ('n', 21, 'raw_author_name["Cebe, P."]', 'remove', 'Cebe, P.', 1),
                 ('ab', 22, 'abstract', 'replace', 'The real abstract.', 1)],
                merges=[(20, 10), (21, 11), (22, 12)])
    assert fields(con, 10)['is_xpac'] is False
    assert con.execute('SELECT work_id, from_name, action FROM names').fetchall() == [(11, 'Cebe, P.', 'remove')]
    assert fields(con, 12)['fields'] == ['abstract']  # an abstract replace (the publication's text) carries


def test_unmerged_works_unchanged():
    rows = [('a', 1, 'type', 'replace', 'dataset', 1), ('b', 1, 'type', 'replace', 'article', 2),
            ('c', 2, 'is_pulled', 'replace', 'true', 1), ('d', 3, 'abstract', 'remove', None, 1)]
    con = night(rows)
    assert fields(con, 1)['type'] == 'article'
    assert fields(con, 2)['is_pulled'] is True
    assert fields(con, 3)['fields'] == ['abstract']
    assert con.execute('SELECT COUNT_IF(carried), COUNT(*) FROM on_live').fetchone() == (0, 4)


def test_corresponding_seat_curations():
    # oxjob #3548 (ZD 1345): is_corresponding["<served name>"] true/false, latest per (work, name); other values ignored
    con = night([('x', 4205428004, 'is_corresponding["Shuang Xu"]', 'replace', 'true', 1),
                 ('c', 4205428004, 'is_corresponding["Bo Cao"]', 'replace', '"true"', 1),
                 ('o', 4205428004, 'is_corresponding["Liuchen Chang"]', 'replace', 'true', 1),
                 ('n', 4205428004, 'is_corresponding["Liuchen Chang"]', 'replace', 'FALSE', 2),   # newer wins
                 ('m', 4205428004, 'is_corresponding["Riming Shao"]', 'replace', 'maybe', 1),     # ignored
                 ('e', 5, 'is_corresponding[""]', 'replace', 'true', 1),                          # no name: ignored
                 ('r', 6, 'is_corresponding["A"]', 'remove', None, 1),                            # replace only
                 ('w', 20, 'is_corresponding["B"]', 'replace', 'true', 1),                        # carries to 10
                 ('own', 10, 'is_corresponding["B"]', 'replace', 'false', 0)],                    # the winner's own wins
                merges=[(20, 10)])
    rows = con.execute('SELECT work_id, raw_author_name, is_corresponding FROM corr ORDER BY 1, 2').fetchall()
    assert rows == [(10, 'B', False), (4205428004, 'Bo Cao', True), (4205428004, 'Liuchen Chang', False),
                    (4205428004, 'Shuang Xu', True)]


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)


def test_seat_place_removes():
    # oxjob #3412 (ZD 29880, 29882): raw_author_name["<name>"][<n>] remove drops the n-th seat serving that name; the
    # latest per (work, property) wins and a replace undoes; never carried; the name-keyed view never sees the form
    con = night([('n2', 7096109038, 'raw_author_name["David Navalho"][2]', 'remove', 'David Navalho [2]', 1),
                 ('n3', 7096109038, 'raw_author_name["David Navalho"][3]', 'remove', 'David Navalho [3]', 1),
                 ('l2', 7095995999, 'raw_author_name["Lamia Benmouffok"][2]', 'remove', 'Lamia Benmouffok [2]', 1),
                 ('u1', 7, 'raw_author_name["A"][1]', 'remove', 'A [1]', 1),
                 ('u2', 7, 'raw_author_name["A"][1]', 'replace', 'A', 2),                    # newer replace undoes
                 ('z', 8, 'raw_author_name["B"][0]', 'remove', 'B [0]', 1),                  # n = 0: not a place
                 ('q', 8, 'raw_author_name["B"][x]', 'remove', 'B [x]', 1),                  # not a number
                 ('m', 20, 'raw_author_name["C"][2]', 'remove', 'C [2]', 1),                 # merged away: stays put
                 ('k', 9, 'raw_author_name["Cebe, P."]', 'remove', 'Cebe, P.', 1)],          # name-keyed: names view
                merges=[(20, 10)])
    assert con.execute('SELECT work_id, from_name, occurrence FROM drops ORDER BY 1, 3').fetchall() == [
        (20, 'C', 2), (7095995999, 'Lamia Benmouffok', 2), (7096109038, 'David Navalho', 2),
        (7096109038, 'David Navalho', 3)]
    assert con.execute("SELECT COUNT_IF(carried) FROM on_live WHERE curation_id = 'm'").fetchone()[0] == 0
    # a malformed place ([0], [x]) is in neither view: read as a name remove it would drop seats named ''
    assert con.execute('SELECT work_id, from_name, action FROM names ORDER BY 1').fetchall() == [
        (9, 'Cebe, P.', 'remove')]
