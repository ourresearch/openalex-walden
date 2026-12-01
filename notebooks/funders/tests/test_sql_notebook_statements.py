"""Every SQL notebook of the Crossref Work Funders job survives the SQL warehouse's statement splitter (oxjob #2373).

The notebook task on a SQL warehouse splits each cell into statements at ';'. It skips quoted text and comments, but not a
`$$ ... $$` function body, and quotes inside a Python body pair up as SQL quotes: on 30 Nov 2026 the first run of FunderResolverFunctions failed with PARSE_SYNTAX_ERROR because a ';' in
the funder_name_key Python docstring cut its CREATE FUNCTION in two. These tests split the job's notebooks the same way and fail
if any statement holds half a `$$` body, or if any `$$` body (or the Python source the generator puts in one) holds a ';'.
"""
import json
import pathlib
import re

import pytest
import yaml

ROOT = pathlib.Path(__file__).resolve().parents[3]
JOBS = [ROOT / 'jobs' / 'funder_names.yaml', ROOT / 'jobs' / 'crossref_work_funders.yaml',   # the matcher, then the readers,
        ROOT / 'jobs' / 'datacite_work_funders.yaml', ROOT / 'jobs' / 'pubmed_work_funders.yaml']   # one job per source
UDF_SOURCES = [ROOT / 'notebooks' / 'funders' / 'resolver' / 'funder_name_key.py']


def warehouse_notebooks():
    """The notebook files of the jobs' SQL warehouse tasks."""
    out = []
    for t in (t for job_file in JOBS for job in yaml.safe_load(job_file.read_text())['resources']['jobs'].values()
              for t in job['tasks']):
        nt = t.get('notebook_task') or {}
        if not nt.get('warehouse_id'):
            continue
        base = ROOT / nt['notebook_path']
        found = [p for p in (base.with_suffix('.sql'), base.with_suffix('.ipynb')) if p.exists()]
        assert len(found) == 1, (nt['notebook_path'], found)
        out.append(found[0])
    return out


def cells(path):
    if path.suffix == '.ipynb':
        return [''.join(c['source']) for c in json.loads(path.read_text())['cells'] if c['cell_type'] == 'code']
    text = path.read_text()
    return [c for c in re.split(r'(?m)^-- COMMAND -{5,}\s*$', text) if c.strip()]


def split_like_warehouse(cell):
    """Split at ';' outside '...', "...", `...`, -- comments and /* */ comments. `$$` is deliberately not special."""
    out, cur, i, n = [], [], 0, len(cell)
    while i < n:
        ch = cell[i]
        if ch in "'\"`":
            j = i + 1
            while j < n and cell[j] != ch:
                j += 2 if cell[j] == '\\' else 1
            cur.append(cell[i:j + 1]); i = j + 1; continue
        if cell.startswith('--', i):
            j = cell.find('\n', i); j = n if j < 0 else j
            cur.append(cell[i:j]); i = j; continue
        if cell.startswith('/*', i):
            j = cell.find('*/', i + 2); j = n if j < 0 else j + 2
            cur.append(cell[i:j]); i = j; continue
        if ch == ';':
            out.append(''.join(cur)); cur = []; i += 1; continue
        cur.append(ch); i += 1
    out.append(''.join(cur))
    return [s for s in out if s.strip()]


NOTEBOOKS = warehouse_notebooks()


def test_the_job_has_its_sql_notebooks():
    names = {p.stem for p in NOTEBOOKS}
    assert {'FunderResolverFunctions', 'FunderResolver', 'FunderResolverNumbers', 'StageCrossrefFunderMentions',
            'StageDataCiteFunderMentions', 'StageFulltextFunderMentions', 'CreateCrossrefWorkFunders', 'CreateDataCiteWorkFunders'} <= names, names


@pytest.mark.parametrize('path', NOTEBOOKS, ids=lambda p: p.name)
def test_no_statement_cuts_a_dollar_body(path):
    cut = []
    for ci, cell in enumerate(cells(path)):
        for s in split_like_warehouse(cell):
            if s.count('$$') % 2:
                cut.append((ci, s.strip()[:120]))
    assert not cut, f'{path.name}: a ";" inside a $$ body cuts these statements: {cut}'


@pytest.mark.parametrize('path', NOTEBOOKS, ids=lambda p: p.name)
def test_no_semicolon_inside_a_dollar_body(path):
    bodies = [b for cell in cells(path) for b in cell.split('$$')[1::2]]
    bad = [b.strip()[:80] for b in bodies if ';' in b]
    assert not bad, f'{path.name}: $$ bodies holding ";": {bad}'


@pytest.mark.parametrize('path', UDF_SOURCES, ids=lambda p: p.name)
def test_udf_source_has_no_semicolon(path):
    lines = [f'{i}: {l.strip()[:80]}' for i, l in enumerate(path.read_text().splitlines(), 1) if ';' in l]
    assert not lines, f'{path.name} becomes a $$ function body: no ";" anywhere, even in docstrings and comments: {lines}'


def test_the_splitter_cuts_a_body_with_a_semicolon():
    # quotes inside a Python body pair up as SQL quotes, so whether a ';' cuts depends on where it falls: here it does
    bad = "CREATE FUNCTION f(x STRING) RETURNS STRING LANGUAGE PYTHON AS $$\ny = x; return y\n$$"
    assert any(s.count('$$') % 2 for s in split_like_warehouse(bad))
    good = "SELECT 'a;b' AS x; -- c; d\nSELECT 2"
    assert [s.strip() for s in split_like_warehouse(good)] == ["SELECT 'a;b' AS x", '-- c; d\nSELECT 2']
