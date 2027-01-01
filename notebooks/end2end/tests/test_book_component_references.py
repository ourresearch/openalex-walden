#!/usr/bin/env python3
"""Fixtures for oxjob #4531 (a book lists the references of its bibliography records), run on the notebooks' own SQL with
the tables swapped for VALUES: which titles are a bibliography heading (CreateWorkCitationMetrics), and how the component's
lines are merged into the book's (CreateReferencesOnWorks).

Needs a SQL warehouse (`dbsql`); writes only openalex.transient.oxjob4531_fx_*, and drops them.
Run: python3 notebooks/end2end/tests/test_book_component_references.py   (under pytest only the offline part runs)
"""
import json
import re
import subprocess
from pathlib import Path

NB = Path(__file__).resolve().parents[1]
S = 'openalex.transient.oxjob4531_fx_'
PASS = ['References and further reading', 'Bibliography and index', 'Works Cited', 'Notes to chapter 3', '参考文献', 'References',
        'BIBLIOGRAPHY', 'Notes', 'Literaturverzeichnis', 'Quellen- und Literaturverzeichnis', 'IX. Quellen- und Literaturverzeichnis',
        '9 Literaturverzeichnis', 'Appendix C: Further Reading', 'Part III References', 'References – Part III',
        'References to Part I', 'Back Matter ("Bibliography", "Index")', 'Bibliography & Indexes', 'Select Bibliography',
        'Abbreviations and Bibliography', 'References for 3.1.1 - 3.1.3', 'Endnotes', 'Bibliography of Works Cited',
        'Works cited in the text', 'Références bibliographiques', 'Fuentes y bibliografía', 'Список литературы', 'Kaynakça',
        'Suggestions for Further Reading', 'Anmerkungen', 'References / Bibliographie', 'Sources', '<i>Notes</i>', 'Bibliography &amp; Index', 'Works  Cited', 'Further\n reading']
FAIL = ['References to Shakespeare', 'References to Shakespeare in Modern Fiction', 'Anmerkungen zu Goethe', 'Anmerkungen zu ...',
        'Fuentes y métodos', '文献综述', 'Chapter 2: Literature', '2. Literature', 'Part I: Primary Sources', 'Civil Sources',
        'Civil Notes', 'Bibliography counselor', 'Bibliography counselor: a citation recommendation tool',
        'Bibliographic Methods in Historical Research', 'A Bibliographic Essay', 'Chapter 3: References to Ancient Sources',
        'Литература XIX века', 'Fonti e documenti', 'Law and Literature', 'Notes on Contributors', 'Note to the Reader',
        'Index', 'Index of Sources', 'Contents', 'Front Matter', 'Abbreviations', 'Preface', 'Part II', 'Introduction', '',
        'Notes and Queries', 'Sources of Chemicals and Equipment', 'Literature and Culture', None]
LONG = 'Smith, J. (2020). A history of printed references. Example Press.'   # identifies a work by itself
# (case, book's own lines, {component: lines}, expected), a line = (text, doi, work)
CASES = [
    ('own empty line takes the printed text', [('A', None, 1), (None, None, 2), ('C', None, None)],
     [[('Smith 2020', '10.1/s', 2)]], [('A', None, 1), ('Smith 2020', '10.1/s', 2), ('C', None, None)]),
    ('own unlinked line takes the link', [('Smith 2020', '10.1/s', None), ('B', None, None)],
     [[('Smith 2020', '10.1/s', 2), ('D', None, 3)]], [('Smith 2020', '10.1/s', 2), ('B', None, None), ('D', None, 3)]),
    ('own unlinked line takes the link and stands for its empty line', [(LONG, None, None), (None, None, 2)],
     [[(LONG, None, 2)]], [(LONG, None, 2)]),
    ('the same DOI in other words is the same reference', [('Smith 2020', '10.1/S', None)], [[('J. Smith, 2020', '10.1/s', 2)]],
     [('Smith 2020', '10.1/S', 2)]),
    ('Ibid. takes no link from another list, and hides no citation there', [('Smith 2020', None, 1), ('Ibid.', None, None)],
     [[('Jones 2019', None, 2), ('Ibid.', None, 2)]],
     [('Smith 2020', None, 1), ('Ibid.', None, None), ('Jones 2019', None, 2), ('Ibid.', None, 2)]),
    ('an unlinked Ibid. in both lists stays in both', [('Smith 2020', None, 1), ('Ibid.', None, None)],
     [[('Jones 2019', None, 2), ('Ibid.', None, None)]],
     [('Smith 2020', None, 1), ('Ibid.', None, None), ('Jones 2019', None, 2), ('Ibid.', None, None)]),
    ('a long line that leans on its list is not matched', [('See note 12 above, and the discussion in Smith (2020), pp. 4-9.', None, None)],
     [[('See note 12 above, and the discussion in Smith (2020), pp. 4-9.', None, 2)]],
     [('See note 12 above, and the discussion in Smith (2020), pp. 4-9.', None, None),
      ('See note 12 above, and the discussion in Smith (2020), pp. 4-9.', None, 2)]),
    ('a line that leans on its list, with two spaces', [('See  note 12 above, and the discussion in Smith (2020), pp. 4-9.', None, None)], [[('See  note 12 above, and the discussion in Smith (2020), pp. 4-9.', None, 2)]],
     [('See  note 12 above, and the discussion in Smith (2020), pp. 4-9.', None, None), ('See  note 12 above, and the discussion in Smith (2020), pp. 4-9.', None, 2)]),
    ('a line that leans on its list, with a no-break space', [('See\u00a0note 12 above, and the discussion in Smith (2020), pp. 4-9.', None, None)], [[('See\u00a0note 12 above, and the discussion in Smith (2020), pp. 4-9.', None, 2)]],
     [('See\u00a0note 12 above, and the discussion in Smith (2020), pp. 4-9.', None, None), ('See\u00a0note 12 above, and the discussion in Smith (2020), pp. 4-9.', None, 2)]),
    ('initials are not a note number', [('S. N. Eisenstadt (1963). The political systems of empires. Free Press.', None, None)],
     [[('S. N. Eisenstadt (1963). The political systems of empires. Free Press.', None, 2)]],
     [('S. N. Eisenstadt (1963). The political systems of empires. Free Press.', None, 2)]),
    ('an empty line is not filled with Ibid.', [(None, None, 2)], [[('Ibid.', None, 2), ('Jones 2019', None, 2)]], [('Jones 2019', None, 2)]),
    ('repeats inside one component stay', [],
     [[('Smith 2020, p. 5', None, 2), ('Ibid.', None, None), ('Ibid.', None, None), ('Smith 2020, p. 9', None, 2)]],
     [('Smith 2020, p. 5', None, 2), ('Ibid.', None, None), ('Ibid.', None, None), ('Smith 2020, p. 9', None, 2)]),
    ('two components cite one work; the first has no text for it', [],
     [[('A', None, 1), (None, None, 2), (LONG, None, None)], [('Smith 2020', '10.1/s', 2), (LONG, None, None)]],
     [('A', None, 1), ('Smith 2020', '10.1/s', 2), (LONG, None, None)]),
    ('two components cite one work in different words', [],
     [[('A', None, 1), ('Smith 2020', None, 2)], [('J. Smith, 2020', '10.1/s', 2)]], [('A', None, 1), ('Smith 2020', None, 2)]),
    ('the same words, two works: both stay', [('Smith 2020', None, 2)], [[('Smith 2020', None, 3)]],
     [('Smith 2020', None, 2), ('Smith 2020', None, 3)]),
    ('a line on a work the book does not cite is left out', [('A', None, 1)], [[('own chapter', None, -9), ('B', None, 3)]],
     [('A', None, 1), ('B', None, 3)]),
]


def cell(nb, text):
    c = [''.join(c['source']) for c in json.loads((NB / nb).read_text())['cells'] if c['cell_type'] == 'code']
    c = [s for s in c if text in s]
    assert len(c) == 1, (nb, text, len(c))
    return c[0].strip().rstrip(';')


def lit(v):
    return 'NULL' if v is None else str(v) if isinstance(v, int) else "'" + v.replace("'", r"\'").replace('\n', r'\n') + "'"


def titles_sql():
    """The cell's title steps (bare, split_up, headed) over the fixture titles; the ids are the fixtures' positions."""
    s = cell('CreateWorkCitationMetrics.ipynb', 'TABLE openalex.works._book_component_citations_build')
    steps = s[s.index('bare AS ('):s.index('removed AS (')].rstrip().rstrip(',')
    rows = ', '.join(f'({i}, 0, {lit(t)})' for i, t in enumerate(PASS + FAIL))
    return (f"WITH candidates AS (SELECT * FROM VALUES {rows} AS v(component_work_id, work_id, title)),\n{steps}\n"
            'SELECT component_work_id FROM headed')


def merge_sql():
    lists, pairs = [], []
    for i, (_, own, components, _) in enumerate(CASES):
        book = 1000 * (i + 1)
        lists += [(book, own)] if own else []
        for j, lines in enumerate(components):
            lists.append((book + 1 + j, lines))
            pairs += [(book, book + 1 + j, w) for w in sorted({w for *_, w in lines if w is not None and w > 0})]
    line = "named_struct('raw_reference_string', CAST({} AS STRING), 'raw_doi', CAST({} AS STRING), 'work_id', CAST({} AS BIGINT))"
    rows = ' UNION ALL '.join(f"SELECT CAST({w} AS BIGINT) AS work_id, array({', '.join(line.format(*map(lit, x)) for x in ls)}) AS `references`, "
                              f'CAST({len(ls)} AS BIGINT) AS lines' for w, ls in lists)
    zero = ', '.join(f'CAST(0 AS BIGINT) AS {c}' for c in ('linked_lines', 'printed_lines', 'other_list_lines', 'unprinted_citations'))
    merge = cell('CreateReferencesOnWorks.ipynb', 'MERGE INTO openalex.works.references_on_works')
    merge = re.sub(r'openalex\.works\.(_?references_on_works\w*)', lambda m: S + m[1].strip('_'), merge)
    return [f'CREATE OR REPLACE TABLE {S}references_on_works AS SELECT *, {zero}, current_timestamp() AS built_at FROM ({rows})',
            f'CREATE OR REPLACE TABLE {S}references_on_works_book_pairs AS SELECT CAST(a AS BIGINT) AS work_id, CAST(b AS BIGINT) AS component_work_id, '
            f"CAST(c AS BIGINT) AS cited_work_id FROM VALUES {', '.join(map(str, pairs))} AS v(a, b, c)",
            merge, f'SELECT work_id, lines, linked_lines, to_json(`references`) AS refs FROM {S}references_on_works WHERE work_id % 1000 = 0']


def run(*sql):
    """Statements, in order; the last one's rows."""
    text = ';\n'.join('-- oxjob 4531 fixtures\n' + s for s in sql)
    p = subprocess.run(['dbsql', '--json', '-'], input=text, capture_output=True, text=True)
    assert p.returncode == 0, p.stderr[-3000:]
    return [json.loads(x) for x in p.stdout.splitlines() if x.startswith('{')]


def test_sql_is_found():
    assert 'openalex.works.' not in titles_sql()
    assert not any('openalex.works.' in s for s in merge_sql())


def main():
    got = {int(r['component_work_id']) for r in run(titles_sql())}
    want = set(range(len(PASS)))
    bad = [('should pass' if i in want else 'should fail', (PASS + FAIL)[i]) for i in sorted(got ^ want)]
    rows = {int(r['work_id']): r for r in run(*merge_sql())}
    run(f'DROP TABLE IF EXISTS {S}references_on_works', f'DROP TABLE IF EXISTS {S}references_on_works_book_pairs')
    for i, (name, _, _, expected) in enumerate(CASES):
        r = rows[1000 * (i + 1)]
        lines = [(x.get('raw_reference_string'), x.get('raw_doi'), int(x['work_id']) if x.get('work_id') else None) for x in json.loads(r['refs'])]
        counts = (int(r['lines']), int(r['linked_lines'])) == (len(expected), sum(w is not None for *_, w in expected))
        if lines != expected or not counts:
            bad.append((name, lines))
    print(f'{len(PASS) + len(FAIL)} titles, {len(CASES)} merge cases: {len(bad)} wrong')
    for b in bad:
        print('  ', *b)
    return 1 if bad else 0


if __name__ == '__main__':
    raise SystemExit(main())
