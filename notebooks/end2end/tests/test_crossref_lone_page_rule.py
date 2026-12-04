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
    states `first` itself). One later last page all agree on, a range of at most 100 pages; else None."""
    if not statements or len(set(statements)) != 1 or statements[0] == first:
        return None
    return statements[0] if int(statements[0]) - int(first) < 100 else None


def page_statement(first, firstpages, lastpages):
    """Python mirror of the cell's publisher-page reader: every numeric citation_firstpage / citation_lastpage value on
    the page counts (leading zeros dropped); numbers that disagree state nothing; non-numeric values are not read.
    Returns the stated last page, `first` for a stated single page, or None."""
    fps = {re.sub('^0+(?=[0-9])', '', v) for v in firstpages if re.fullmatch('[0-9]+', v)}
    lps = {re.sub('^0+(?=[0-9])', '', v) for v in lastpages if re.fullmatch('[0-9]+', v)}
    if len(fps) != 1 or len(lps) != 1:
        return None
    fp, lp = fps.pop(), lps.pop()
    if not (re.fullmatch('[0-9]{1,6}', fp) and re.fullmatch('[0-9]{1,6}', lp)) or int(fp) != int(first):
        return None
    return lp if int(lp) > int(first) else (first if int(lp) == int(first) else None)


def pubmed_statement(first, pm_first, pm_last):
    """Python mirror of the cell's PubMed reader: pages compared as numbers; a missing last page states one page, an
    empty one (a malformed range such as MedlinePgn "573-") states nothing."""
    if re.sub('^0+', '', (pm_first or '').strip()) != first:
        return None
    if pm_last is None:
        return first
    last = pm_last.strip()
    if re.fullmatch('[0-9]+', last) and int(last) < 2**31 and int(last) > int(first):
        return str(int(last))
    return first if re.sub('^0+', '', last) == first else None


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
    ('1', ['101']),               # 101 pages
]


def test_lone_page_test():
    assert all(is_lone(p) for p in ['1856', '1', '9999', ' 466 '])
    assert not any(is_lone(p) for p in ['1856-1864', '0466', '12345', 'e1856', 'S12', '1856-1856', ''])


def test_agreed_last():
    assert [agreed_last(f, s) for _, f, s in FILLED] == ['1997', '2553', '1864', '479']
    assert [agreed_last(f, s) for f, s in LEFT] == [None] * len(LEFT)
    assert agreed_last('1', ['100']) == '100'  # 100 pages


def test_page_tags_all_count():
    assert page_statement('466', ['466'], ['479']) == '479'
    assert page_statement('466', ['0466', '466'], ['479', '0479']) == '479'  # the same number written twice
    assert page_statement('466', ['466'], ['479', '480']) is None             # the page's own tags disagree
    assert page_statement('466', ['466', '467'], ['479']) is None
    assert page_statement('466', ['466'], []) is None                         # no last page: states nothing
    assert page_statement('466', ['466'], ['466']) == '466'                   # a stated single page
    assert page_statement('466', ['e466'], ['479']) is None
    assert page_statement('87', ['87', 'Page 87'], ['96', '96']) == '96'      # 10.22236/jer_vol3issue1pp87-96
    assert page_statement('466', ['466'], ['479', '0000480']) is None         # padding never hides a disagreement
    assert page_statement('466', ['0000466'], ['00000479']) == '479'
    assert page_statement('466', ['466'], ['1234567']) is None                # 7+ digits is no page


def test_pubmed_pages_are_numbers():
    assert pubmed_statement('466', '0466', '0479') == '479'
    assert pubmed_statement('573', '573', '') is None       # MedlinePgn '573-': a range whose end NLM didn't write
    assert pubmed_statement('466', '466', None) == '466'
    assert pubmed_statement('466', '466', '0466') == '466'
    assert pubmed_statement('466', '4660', '4670') is None  # another start page
    assert pubmed_statement('466', '466', 'e12') is None
    assert pubmed_statement('466', '466', '0000479') == '479'


def test_meta_regex_reads_name_and_content_not_data_attributes():
    cell = next(c for c in cells() if f'CREATE OR REPLACE TABLE {TABLE}' in c)
    pats = re.findall(r"REGEXP_EXTRACT\(x, '\(\?i\)(.*?)', 1\)", cell)
    assert len(pats) == 2
    name_re, content_re = (re.compile(p.replace('\\\\', '\\'), re.I) for p in pats)  # the cell's SQL literal doubles each backslash
    for tag, n, c in [
        ('<meta name="citation_lastpage" content="479">', 'citation_lastpage', '479'),
        ('<meta content="479" name="citation_lastpage" />', 'citation_lastpage', '479'),
        ('<meta data-name="x" name="citation_lastpage" data-content="1" content="479">', 'citation_lastpage', '479'),
        ("<meta property='citation_lastpage' content='479'>", 'citation_lastpage', '479'),
        ('<meta xml:name="x" name="citation_lastpage" xml:content="1" content="479">', 'citation_lastpage', '479'),
    ]:
        assert name_re.search(tag).group(1) == n, tag
        assert content_re.search(tag).group(1) == c, tag
    for tag in ['<meta data-name="citation_lastpage" data-content="479">']:  # no real name / content attribute
        assert name_re.search(tag) is None and content_re.search(tag) is None, tag


def test_cell_builds_the_table_with_the_rule():
    cell = next(c for c in cells() if f'CREATE OR REPLACE TABLE {TABLE}' in c)
    lines = cell.split('\n')
    for line in [
        "  JOIN openalex.crossref.crossref_deduplicated c ON c.native_id = l.native_id",
        "  SELECT work_id, page AS fp, doi FROM cr WHERE page RLIKE '^[1-9][0-9]{0,3}$' AND fp = page",
        "  WHERE l.provenance = 'pubmed'",
        "  WHERE m.native_id_namespace = 'doi' AND m.status = 'ok' AND EXISTS(m.meta_tags, x -> LOWER(x) LIKE '%citation_firstpage%')",
        "  HAVING SIZE(COLLECT_SET(last_page)) = 1 AND GET(COLLECT_SET(last_page), 0) <> fp",
        "    AND CAST(GET(COLLECT_SET(last_page), 0) AS INT) - CAST(fp AS INT) < 100",
        "  JOIN lone_works lw ON lw.work_id = l.work_id AND REGEXP_REPLACE(TRIM(l.first_page), '^0+', '') = lw.fp",
        "      IF(SIZE(fpgs) = 1, GET(fpgs, 0), NULL) AS fpg,",
        "      IF(SIZE(lpgs) = 1, GET(lpgs, 0), NULL) AS lpg",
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
    test_page_tags_all_count()
    test_pubmed_pages_are_numbers()
    test_meta_regex_reads_name_and_content_not_data_attributes()
    test_cell_builds_the_table_with_the_rule()
    test_main_statement_fills_only_a_lone_page_range()
    print(f'ok: {len(FILLED)} filled, {len(LEFT)} left, notebook rule and fill in place')
