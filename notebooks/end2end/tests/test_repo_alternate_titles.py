#!/usr/bin/env python3
"""Offline checks for oxjob #1965: CreateWorkAlternateTitles' repository leg. No warehouse, no network.

The cell that writes openalex.works.repo_alternate_titles was run by oxjobs #1965 on Databricks over the fixture tables
fixture_sql() builds from CASES below, and as a dry run on night 2026-12-22's tables (163,101 works gain a title, none loses one).
Here: the cell is there before the per-work cell, the per-work cell takes the repository titles last (so the cap of 5 never
drops an alternate a work served before), and the cases are well formed.

Run from any directory: python3 notebooks/end2end/tests/test_repo_alternate_titles.py   (also collected by pytest)
Run the cell on the fixture: python3 notebooks/end2end/tests/test_repo_alternate_titles.py --sql openalex.<scratch> > f.sql
then dbsql f.sql : its last statement lists the cases that differ (0 rows = all as expected).
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
NB = HERE.parents[0] / 'CreateWorkAlternateTitles.ipynb'
TABLE = 'openalex.works.repo_alternate_titles'
READS = {'openalex.repo.repo_items': 'fx1965_items', 'openalex.repo.repo_reparse_items': 'fx1965_reparse',
         'openalex.works.openalex_works_base': 'fx1965_works'}

# (work id, record id, title the work serves, provenance, copies, expected). A copy = (table, endpoint, datestamp, read at,
# dc_titles or None when the record has one title). expected = the alternate_titles the cell writes (None: no row).
I, R = 'fx1965_items', 'fx1965_reparse'
D, N = '2024-01-01', '2026-12-20'
CASES = [
    # the work serves the first title: the translation is taken (both sit in the row, the UDF drops the served one)
    (1, 'oai:a:1', 'Sample size calculation', 'repo', [(I, 'e1', D, N, ['Sample size calculation', 'การคำนวณขนาดตัวอย่าง'])],
     ['Sample size calculation', 'การคำนวณขนาดตัวอย่าง']),
    # the work still serves the last title (read before the 21 Dec rule): the first one is in the row
    (2, 'oai:a:2', 'Upholstered seating', 'repo', [(I, 'e1', D, N, ['Čalouněné sezení', 'Upholstered seating'])],
     ['Čalouněné sezení', 'Upholstered seating']),
    # an id with a placeholder host is never read: unrelated journals share it
    (3, 'oai:ojs.pkp.sfu.ca:article/1', 'Introduction', 'repo',
     [(I, 'e2', D, N, ['Introduction', 'The geology of southern Brazil'])], None),
    (17, 'oai::article/10', 'Loss of identity', 'repo', [(I, 'e2', D, N, ['Loss of identity', 'Perdida de identidad'])], None),
    # the served title is none of the record's own: nothing is taken
    (18, 'oai:b:18', 'Editorial policy of a journal', 'repo',
     [(I, 'e2', D, N, ['El efecto regional de las pensiones', 'The regional effect of pensions'])], None),
    # one record harvested through two endpoints: one row
    (4, 'oai:raco.cat:article/2', 'Perdua de identitat', 'repo',
     [(I, 'e2', '2025-01-01', N, ['Loss of identity', 'Perdua de identitat']),
      (I, 'e3', D, N, ['Loss of identity', 'Perdua de identitat'])], ['Loss of identity', 'Perdua de identitat']),
    # a series name that records of 3 different titles declare is not taken, whatever its number
    (5, 'oai:a:5', 'The locoweed disease', 'repo', [(I, 'e1', D, N, ['The locoweed disease', "Farmers' bulletin no. 1054"])],
     ['The locoweed disease']),
    (6, 'oai:a:6', 'Cranberry harvesting', 'repo', [(I, 'e1', D, N, ['Cranberry harvesting', "Farmers' bulletin no. 1402"])],
     ['Cranberry harvesting']),
    (7, 'oai:a:7', 'Drug plants', 'repo', [(I, 'e1', D, N, ['Drug plants', "Farmers' bulletin no. 663", 'Medicinal plants'])],
     ['Drug plants', 'Medicinal plants']),
    # ... also when a journal name comes before it in every record
    (19, 'oai:c:19', 'Rivers of Laos', 'repo', [(I, 'e4', D, N, ['Acta Orientalia', 'Bulletin Y', 'Rivers of Laos'])], ['Rivers of Laos']),
    (20, 'oai:c:20', 'Birds of Mali', 'repo', [(I, 'e4', D, N, ['Acta Orientalia', 'Bulletin Y', 'Birds of Mali'])], ['Birds of Mali']),
    (21, 'oai:c:21', 'Acta Orientalia', 'repo', [(I, 'e4', D, N, ['Acta Orientalia', 'Bulletin Y', 'Trees of Peru'])], ['Trees of Peru']),
    # Cyrillic garbled by cp1251 and a title with no word are not taken, a short Chinese or Hindi one is
    (8, 'oai:a:8', 'Current trends in flow', 'repo',
     [(I, 'e1', D, N, ['РЎРѕРІСЂРµРјРµРЅРЅС‹Рµ', 'Current trends in flow', '渤海小考', '1923-1924', 'Tendances actuelles'])],
     ['Current trends in flow', '渤海小考', 'Tendances actuelles']),
    (22, 'oai:a:22', '量子力学', 'repo', [(I, 'e1', D, N, ['量子力学', 'Quantum mechanics'])], ['量子力学', 'Quantum mechanics']),
    (23, 'oai:a:23', 'Science', 'repo', [(I, 'e1', D, N, ['विज्ञान', 'Science'])], ['विज्ञान', 'Science']),
    # real Cyrillic is
    (9, 'oai:a:9', 'Structure of the epic', 'repo', [(I, 'e1', D, N, ['Структура С.С.С.Р. и эпоса', 'Structure of the epic'])],
     ['Структура С.С.С.Р. и эпоса', 'Structure of the epic']),
    # the newest copy wins: a title the repository took out goes away
    (10, 'oai:a:10', 'Only one title now', 'repo',
     [(I, 'e1', D, N, ['Only one title now', 'Un seul titre maintenant']), (I, 'e1', '2025-06-01', N, None)], None),
    # ... also when the repository did not change the datestamp
    (24, 'oai:a:24', 'One title since noon', 'repo',
     [(I, 'e1', D, '2026-12-19', ['One title since noon', 'Un titre depuis midi']), (I, 'e1', D, N, None)], None),
    # one version read twice, the RepoReparse copy without the list: the list is kept
    (11, 'oai:a:11', 'Water quality', 'repo',
     [(I, 'e1', D, N, ['Qualidade da água', 'Water quality']), (R, 'e1', D, '2026-12-21', None)],
     ['Qualidade da água', 'Water quality']),
    # an old record re-read by RepoReparse with its list (its own read date is before the floor)
    (12, 'oai:a:12', 'Square roots', 'repo', [(R, 'e1', D, '2026-10-03', ['Square roots misconception', 'รากที่สอง ความเข้าใจ'])],
     ['Square roots misconception', 'รากที่สอง ความเข้าใจ']),
    # ... unless the harvest read it again since, with one title
    (26, 'oai:a:26', 'Reparsed then cut', 'repo',
     [(R, 'e1', D, '2026-12-15', ['Reparsed then cut', 'Relu puis coupé']), (I, 'e1', '2025-01-01', N, None)], None),
    # one record through two endpoints: the newest copy counts, whichever endpoint it came by
    (27, 'oai:raco.cat:article/27', 'Same record twice', 'repo',
     [(I, 'e2', D, N, ['Same record twice', 'Old translation']), (I, 'e3', '2025-01-01', N, ['Same record twice', 'New translation'])],
     ['Same record twice', 'New translation']),
    (28, 'oai:raco.cat:article/28', 'Cut at the other one', 'repo',
     [(I, 'e2', D, N, ['Cut at the other one', 'Traduction']), (I, 'e3', '2025-01-01', N, None)], None),
    # HTML codes in the record, decoded in the served title; a trailing slash comes off
    (13, 'oai:a:13', 'Patients\' families in care', 'repo',
     [(I, 'e1', D, N, ['Rodiny pacientů v péči //', 'Patients&apos; families in care'])],
     ['Rodiny pacientů v péči', 'Patients&apos; families in care']),
    (25, 'oai:a:25', 'Growth of E. coli in milk', 'repo',
     [(I, 'e1', D, N, ['Growth of <i>E. coli</i> in milk', 'Wachstum von E. coli in Milch'])],
     ['Growth of <i>E. coli</i> in milk', 'Wachstum von E. coli in Milch']),
    # more than 5 different titles: a list of contents
    (14, 'oai:a:14', 'Record of a crab', 'repo',
     [(I, 'e1', D, N, ['Record of a crab', 'Manure effects', 'Water melons', 'Stranded fronds', 'Azores notes', 'Beach survey'])],
     None),
    # the work is served from another kind of record: its repository copy is not read
    (15, 'oai:a:15', 'Served by Crossref', 'crossref', [(I, 'e1', D, N, ['Served by Crossref', 'Servi par Crossref'])], None),
    # a curated title that is none of the record's: the replaced one does not come back
    (16, 'oai:a:16', 'Title fixed by a curator', 'repo', [(I, 'e1', D, N, ['Titel mit Fehler', 'Title with error'])], None),
]


def cells():
    nb = json.loads(NB.read_text(encoding='utf-8'))
    return [''.join(c['source']) for c in nb['cells'] if c['cell_type'] == 'code']


def cell_index(table):
    hits = [i for i, s in enumerate(cells()) if f'CREATE OR REPLACE TABLE {table}\n' in s]
    assert len(hits) == 1, (table, hits)
    return hits[0]


def test_repo_cell_runs_before_the_per_work_cell():
    assert cell_index(TABLE) < cell_index('openalex.works.work_alternate_titles')


def test_repository_titles_come_last():
    s = cells()[cell_index('openalex.works.work_alternate_titles')]
    order = [s.index(x) for x in ('array(pt.parallel)', 'coalesce(a.alternate_titles', 'array(p.vernacular_title)',
                                  'coalesce(d.alternate_titles', 'coalesce(r.alternate_titles')]
    assert order == sorted(order)
    assert 'r.work_id IS NOT NULL' in s


def test_a_failure_keeps_last_nights_table():
    s = cells()[cell_index(TABLE)]
    handler = s[s.index('DECLARE EXIT HANDLER'):s.index('CREATE OR REPLACE TABLE')]
    assert f'CREATE TABLE IF NOT EXISTS {TABLE}' in handler


def test_a_row_is_pinned_to_the_record_and_title_it_was_made_for():
    s = cells()[cell_index('openalex.works.work_alternate_titles')]
    assert (f'LEFT JOIN {TABLE} r\n    ON r.work_id = w.id AND r.native_id = w.primary_location.native_id '
            'AND r.served_title = w.title') in s


def test_placeholder_hosts_are_the_parsers():
    import re
    lib = (HERE.parents[2] / 'libraries/dlt_utils/openalex/dlt/oai_ids.py').read_text(encoding='utf-8')
    hosts = re.findall(r'"([a-z.]+)"', re.search(r'DEFAULT_OAI_HOSTS = \((.*?)\n\)', lib, re.S).group(1))
    mine = re.search(r"NOT native_id RLIKE '([^']+)'", cells()[cell_index(TABLE)]).group(1)
    assert len(hosts) == 4 and all(re.search(mine, f'oai:{h}:article/1') for h in hosts + [''])
    assert not re.search(mine, 'oai:raco.cat:article/1')


def test_garbled_cyrillic_pattern_agrees_with_the_parser():
    import re
    mine = re.search(r"NOT x RLIKE '([^']+)'", cells()[cell_index(TABLE)]).group(1).replace('\\\\', '\\')
    garble = lambda t: t.encode('utf-8').decode('cp1251', 'replace')
    for t in ('Современные тенденции', 'Структура эпоса', 'Гарантии прав'):
        assert re.search(mine, garble(t)) and not re.search(mine, t)


def test_cases_are_well_formed():
    assert len({c[0] for c in CASES}) == len(CASES) == len({c[1] for c in CASES})
    assert all(c[5] is None or c[5] for c in CASES)


def _lit(s):
    return 'NULL' if s is None else "'" + s.replace('\\', '\\\\').replace("'", "\\'") + "'"


def _arr(xs):
    return 'CAST(NULL AS ARRAY<STRING>)' if xs is None else 'array(' + ', '.join(_lit(x) for x in xs) + ')'


def fixture_sql(schema):
    """The fixture tables, the notebook's cell over them, and a last statement listing every case that differs."""
    out = []
    for table in (I, R):
        rows = [f"({_lit(c[1])}, {_lit(e)}, TIMESTAMP'{ds}', TIMESTAMP'{at}', {_arr(t)})"
                for c in CASES for tb, e, ds, at, t in c[4] if tb == table]
        out.append(f"CREATE OR REPLACE TABLE {schema}.{table} AS SELECT named_struct('ns0:identifier', id, 'ns0:datestamp', ds) "
                   f"AS `ns0:header`, named_struct('x', 1) AS `ns0:metadata`, e AS repository_id, at AS ingested_at, t AS dc_titles "
                   f"FROM VALUES {', '.join(rows)} AS v(id, e, ds, at, t)")
    rows = [f'({c[0]}L, {_lit(c[1])}, {_lit(c[2])}, {_lit(c[3])}, {_arr(c[5])})' for c in CASES]
    out.append(f"CREATE OR REPLACE TABLE {schema}.fx1965_works AS SELECT id, title, named_struct('native_id', nid, 'provenance', p) "
               f"AS primary_location, expected FROM VALUES {', '.join(rows)} AS v(id, nid, title, p, expected)")
    cell = cells()[cell_index(TABLE)].replace(TABLE, f'{schema}.fx1965_out')
    for real, fx in READS.items():
        assert real in cell, real
        cell = cell.replace(real, f'{schema}.{fx}')
    # the plain statement, so an error shows instead of being handled
    body = cell[cell.index('CREATE OR REPLACE TABLE'):cell.rindex(';\nEND')]
    out.append(body)
    out.append(f"SELECT w.id, w.title, w.expected, o.alternate_titles AS got FROM {schema}.fx1965_works w "
               f"LEFT JOIN {schema}.fx1965_out o ON o.work_id = w.id WHERE NOT (w.expected <=> o.alternate_titles)")
    return ';\n'.join(out)


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] == '--sql':
        print(fixture_sql(sys.argv[2]))
        sys.exit()
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
