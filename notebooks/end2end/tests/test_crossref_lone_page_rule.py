#!/usr/bin/env python3
"""Offline checks for oxjob #2859: a work whose Crossref record gives only a start page ("page": "1856", read as
1856-1856) serves the later last page PubMed or the publisher's page states for a range from that same page.
No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_crossref_lone_page_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateWorksBase.ipynb'
TABLE = 'openalex.works.crossref_lone_page_ends'


def cells():
    return [''.join(c['source']) if isinstance(c['source'], list) else c['source']
            for c in json.loads(NB.read_text())['cells']]


def is_lone(page):
    """Python mirror of the cell's lone-page test on the Crossref page string."""
    return re.fullmatch('[1-9][0-9]{0,3}', page.strip()) is not None


def agreed_last(first, statements):
    """Python mirror of the per-work rule: statements are last pages stated for a range from `first` (a single page
    states `first` itself). One later last page all agree on, at most 100 pages on; else None."""
    if not statements or len(set(statements)) != 1 or statements[0] == first:
        return None
    return statements[0] if int(statements[0]) - int(first) <= 100 else None


# Live examples, 3 Dec 2026 (#2859 README; #1857 wave 38): served first = last; Crossref gives only the start page
FILLED = [
    ('10.1001/jama.2018.14284', '1988', ['1997', '1997']),        # W2898267652: NCBI 1988-1997, page citation_lastpage 1997
    ('10.2147/ott.s87159', '2545', ['2553', '2553']),             # W1445593365: NCBI 2545-53, page 2553
    ('10.3346/jkms.2015.30.12.1856', '1856', ['1864', '1864']),   # W2208907383: PubMed and page 1864
    ('10.1364/josa.53.000466', '466', ['479']),                   # W2068612500: Optica page 466-479
]
LEFT = [
    ('1484', ['1484', '1485']),   # a statement says one page (PubMed's lone page) and another a range: left as is
    ('1233', ['1240', '1348']),   # PubMed and the page disagree
    ('107', ['1120']),            # over 100 pages: a typo for 107-120
    ('5086', ['8088']),
    ('558', ['558']),             # stated single page
]


def test_lone_page_test():
    assert all(is_lone(p) for p in ['1856', '1', '9999', ' 466 '])
    assert not any(is_lone(p) for p in ['1856-1864', '0466', '12345', 'e1856', 'S12', '1856-1856', ''])


def test_agreed_last():
    assert [agreed_last(f, s) for _, f, s in FILLED] == ['1997', '2553', '1864', '479']
    assert [agreed_last(f, s) for f, s in LEFT] == [None] * len(LEFT)


def test_cell_builds_the_table_with_the_rule():
    cell = next(c for c in cells() if f'CREATE OR REPLACE TABLE {TABLE}' in c)
    lines = cell.split('\n')
    for line in [
        "  JOIN openalex.crossref.crossref_deduplicated c ON c.native_id = l.native_id",
        "  SELECT work_id, page AS fp, doi FROM cr WHERE page RLIKE '^[1-9][0-9]{0,3}$' AND fp = page",
        "  WHERE l.provenance = 'pubmed'",
        "  WHERE m.native_id_namespace = 'doi' AND m.status = 'ok' AND EXISTS(m.meta_tags, x -> LOWER(x) LIKE '%citation_firstpage%')",
        "  HAVING SIZE(COLLECT_SET(last_page)) = 1 AND GET(COLLECT_SET(last_page), 0) <> fp",
        "    AND CAST(GET(COLLECT_SET(last_page), 0) AS INT) - CAST(fp AS INT) <= 100",
        "LEFT ANTI JOIN stated_range sr ON sr.work_id = p.work_id",
    ]:
        assert line in lines, line
    assert "ARRAY_CONTAINS(curated_fields, 'biblio.last_page')" in cell  # a page curation always wins


def test_main_statement_fills_only_a_lone_page_range():
    all_cells = cells()
    build = next(i for i, c in enumerate(all_cells) if f'CREATE OR REPLACE TABLE {TABLE}' in c)
    main = next(i for i, c in enumerate(all_cells) if 'openalex.works.openalex_works_base CLUSTER BY' in c)
    assert build < main  # the table is rebuilt before the main statement reads it
    src = all_cells[main]
    assert ('      IF(lpe.last_page IS NOT NULL AND s.last_page = s.first_page AND TRIM(s.first_page) = lpe.first_page,'
            ' lpe.last_page,') in src
    assert f'    LEFT JOIN {TABLE} lpe ON lpe.work_id = s.id' in src
    code = '\n'.join(l for l in src.split('\n') if not l.lstrip().startswith('--'))
    assert code.count('lpe.') == 4  # read only by biblio.last_page (and the join)


if __name__ == '__main__':
    test_lone_page_test()
    test_agreed_last()
    test_cell_builds_the_table_with_the_rule()
    test_main_statement_fills_only_a_lone_page_range()
    print(f'ok: {len(FILLED)} filled, {len(LEFT)} left, notebook rule and fill in place')
