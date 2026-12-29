#!/usr/bin/env python3
"""Offline check for oxjob #4247: a profile's other names carry no birth or death years, and matching still reads the names as
printed. Runs the function body as it stands in CreateAuthors. No warehouse, no network.

Run from any directory: python3 notebooks/authors/tests/test_undated_names.py   (also collected by pytest)
"""
import json
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateAuthors.ipynb'
CELLS = [''.join(c['source']) for c in json.loads(NB.read_text())['cells']]


def load():
    cell = next(c for c in CELLS if 'CREATE OR REPLACE FUNCTION openalex.authors.undated_names' in c)
    body = cell.split('AS $$\n')[1].split('\n$$')[0]
    ns = {}
    exec('def undated_names(names, cleaned):\n' + '\n'.join('    ' + line for line in body.split('\n')), ns)
    return ns['undated_names']


def test_names():
    f = load()
    for names, cleaned, want in [
        (['Doe, Jane 1989-'], ['Jane Doe'], ['Jane Doe']),                                    # the catalogue form (ZD 31520)
        (['Doe, J. A.\n    (Jane Anne),\n    1909-'], ['J. A. Doe'], ['J. A. Doe (Jane Anne)']),   # forenames in full stay
        (['Jane 05/01/2000- Doe'], ['Jane 05/01/2000- Doe'], ['Jane Doe']),
        (['Jane Doe, 197811022005012003'], ['Jane Doe, 197811022005012003'], ['Jane Doe']),   # a NIP opens with the birth date
        (['Doe, Jane,    1983-    15176    thesis advisor'], ['Doe, Jane, 1983- 15176 thesis advisor'], ['Doe, Jane']),   # + a record number
        (['Doe, Jane <1978>'], ['Doe, Jane <1978>'], ['Doe, Jane']),
        (['Doe, Jane, 1958 Jan. 10-'], ['Doe, Jane, 1958 Jan. 10-'], ['Doe, Jane']),
        (['Doe, Gary B. 1944–2002'], ['Doe, Gary B. 1944–2002'], ['Doe, Gary B.']),
        (['Jane Doe 1993', 'Jane Doe'], ['Jane Doe 1993', 'Jane Doe'], ['Jane Doe', 'Jane Doe']),
        (['EMERALD 2023'], ['EMERALD 2023'], ['EMERALD 2023']),                               # no other name says it is a person
        (['Summer School on Zeolites 1989'], ['Summer School on Zeolites 1989'], ['Summer School on Zeolites 1989']),
        (['Great Britain. Sovereign (1685-1688 : James II)'] * 2, ['Great Britain. Sovereign (1685-1688 : James II)'] * 2,
         ['Great Britain. Sovereign (1685-1688 : James II)'] * 2),
    ]:
        assert f(names, cleaned) == want, (names, f(names, cleaned))


def test_order_and_matching():
    at = {k: next(i for i, c in enumerate(CELLS) if k in c) for k in (
        'FUNCTION openalex.authors.undated_names', 'TABLE openalex.authors.author_undated_names AS',
        'CREATE OR REPLACE TABLE openalex.authors.openalex_authors\nCLUSTER', 'TABLE openalex.authors.authors_for_matching\n')}
    assert list(at.values()) == sorted(at.values())
    main, match = CELLS[list(at.values())[2]], CELLS[list(at.values())[3]]
    assert main.index('undated_agg AS (') < main.index('served_agg AS (') and 'FROM undated_agg m' in main   # undated, then hidden (#1107)
    assert 'ARRAY_UNION(un.names_before' in match and match.count('un.full_name_before, oa.full_name') == 2


if __name__ == '__main__':
    test_names()
    test_order_and_matching()
    print('ok')
