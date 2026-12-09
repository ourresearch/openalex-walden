#!/usr/bin/env python3
"""Offline checks for oxjob #2859: a work whose Crossref record gives only a start page ("page": "1856", read as
1856-1856) serves the later last page PubMed or the publisher's page states for a range from that same page; phase 2
(Jason, 4 Dec 2026): when nothing besides that lone page states the work's pages, it serves no last page ("1856-").
No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_crossref_lone_page_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NBS = [Path(__file__).resolve().parents[1] / f for f in
       ('CreateWorksBaseInputs.ipynb', 'CreateWorksBaseBylines.ipynb', 'CreateWorksBase.ipynb')]   # #2198: Works_Base split in three
TABLE = 'openalex.works.crossref_lone_page_ends'


def cells():
    return [''.join(c['source']) if isinstance(c['source'], list) else c['source']
            for nb in NBS for c in json.loads(nb.read_text())['cells']]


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


def phase2_last(first, other_records=(), other_crossref_pages=(), fetch_lastpages=(), article_numbers=()):
    """Python mirror of phase 2 (the said / ends CTEs) for a work with no later last page: the last page it serves.
    other_records: (provenance, first_page, last_page) of the work's non-Crossref records; fetch_lastpages: the
    citation_lastpage values of every stored fetch of the DOI's page. NULL (None) only when nothing besides the lone
    Crossref page states its pages; else the repeated page, as before."""
    def said_by(prov, fp, lp):
        fp, lp = (fp or '').strip(), (lp or '').strip()
        if not (fp or lp):
            return False
        same_start_only = not lp and re.sub('^0+(?=[0-9])', '', fp) == first
        return prov == 'pubmed' or not same_start_only   # PubMed's lone page states one page; others' states no end
    said = (any(said_by(*r) for r in other_records)
            or any(p.strip() and not is_lone(p) for p in other_crossref_pages)
            or any((v or '').strip() for v in fetch_lastpages)
            or any((a or '').strip() for a in article_numbers))
    return first if said else None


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


def test_phase2_no_last_page_only_when_nothing_else_states_pages():
    assert phase2_last('201') is None                                             # only Crossref's "page": "201": 201-
    assert phase2_last('201', [('pubmed', '201', None)]) == '201'                 # PubMed's lone page states one page
    assert phase2_last('201', [('pubmed', '202', '210')]) == '201'                # PubMed disagrees: left as it is
    assert phase2_last('201', [('mag', '201', None)]) is None                     # MAG gives only the same start
    assert phase2_last('201', [('repo', '0201', '')]) is None
    assert phase2_last('201', [('mag', '201', '201')]) == '201'                   # MAG states one page
    assert phase2_last('201', [('repo', '201', '215')]) == '201'                  # a repository states a range
    assert phase2_last('201', [('repo', '17', None)]) == '201'                    # another start page
    assert phase2_last('201', [(None, '', '215')]) == '201'                       # unknown provenance still counts
    assert phase2_last('201', [('mag', '', ' ')]) is None                         # empty page fields state nothing
    assert phase2_last('201', other_crossref_pages=['201-201']) == '201'          # another Crossref record: a range
    assert phase2_last('201', other_crossref_pages=['201', '']) is None           # the same lone page again
    assert phase2_last('201', fetch_lastpages=['201']) == '201'                   # any fetch of the page states an end
    assert phase2_last('201', fetch_lastpages=['', ' ']) is None                  # an empty citation_lastpage
    assert phase2_last('201', article_numbers=['e201']) == '201'                  # an article number on any record
    assert phase2_last('201', article_numbers=[' ']) is None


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
        "  WHERE m.native_id_namespace = 'doi' AND m.status = 'ok' AND EXISTS(m.meta_tags, x -> LOWER(x) RLIKE 'citation_(first|last)page')",
        "    RANK() OVER (PARTITION BY lo.work_id, lo.doi, EXISTS(m.meta_tags, x -> LOWER(x) LIKE '%citation_firstpage%')",
        "  HAVING SIZE(COLLECT_SET(last_page)) = 1 AND GET(COLLECT_SET(last_page), 0) <> fp",
        "    AND CAST(GET(COLLECT_SET(last_page), 0) AS INT) - CAST(fp AS INT) < 100",
        "  JOIN lone_works lw ON lw.work_id = l.work_id AND REGEXP_REPLACE(TRIM(l.first_page), '^0+', '') = lw.fp",
        "      IF(SIZE(fpgs) = 1, GET(fpgs, 0), NULL) AS fpg,",
        "      IF(SIZE(lpgs) = 1, GET(lpgs, 0), NULL) AS lpg",
        "LEFT ANTI JOIN stated_range sr ON sr.work_id = p.work_id",
        # phase 2: rows with no last page, only for works nothing else states pages for
        "    NULLIF(TRIM(c.`article-number`), '') AS article_number",
        "    AND (NULLIF(TRIM(c.page), '') IS NOT NULL OR NULLIF(TRIM(c.`article-number`), '') IS NOT NULL)",
        "  WHERE NOT (l.provenance <=> 'crossref') AND (NULLIF(TRIM(l.first_page), '') IS NOT NULL OR NULLIF(TRIM(l.last_page), '') IS NOT NULL)",
        "    AND NOT (NOT (l.provenance <=> 'pubmed') AND NULLIF(TRIM(l.last_page), '') IS NULL",
        "  SELECT work_id FROM cr WHERE NOT page RLIKE '^[1-9][0-9]{0,3}$' OR article_number IS NOT NULL",
        "  SELECT work_id FROM pages WHERE EXISTS(tags, t -> t.n = 'citation_lastpage' AND TRIM(t.c) <> '')",
        "      FROM pages WHERE rn = 1 AND has_fp",  # phase 1 still reads the newest fetch carrying citation_firstpage
        "  SELECT lw.work_id, lw.fp AS first_page, CAST(NULL AS STRING) AS last_page, CAST(ARRAY() AS ARRAY<STRING>) AS sources",
        "  LEFT ANTI JOIN said sd ON sd.work_id = lw.work_id",
        "  LEFT ANTI JOIN per_fp pf ON pf.work_id = lw.work_id",
        "FROM ends p",
    ]:
        assert line in lines, line
    assert "ARRAY_CONTAINS(curated_fields, 'biblio.last_page')" in cell  # a page curation always wins


def test_main_statement_fills_only_a_lone_page_range():
    all_cells = cells()
    build = next(i for i, c in enumerate(all_cells) if f'CREATE OR REPLACE TABLE {TABLE}' in c)
    main = next(i for i, c in enumerate(all_cells) if 'openalex.works.openalex_works_base CLUSTER BY' in c)
    assert build < main  # the table is rebuilt before the main statement reads it
    src = all_cells[main]
    # any row counts (phase 2 rows carry last_page NULL), still only where the served range is the start page alone
    assert ('      IF(lpe.work_id IS NOT NULL AND s.last_page = s.first_page AND TRIM(s.first_page) = lpe.first_page,'
            ' lpe.last_page,') in src
    assert f'    LEFT JOIN {TABLE} lpe ON lpe.work_id = s.id' in src
    code = '\n'.join(l for l in src.split('\n') if not l.lstrip().startswith('--'))
    assert code.count('lpe.') == 4  # read only by biblio.last_page (and the join)


if __name__ == '__main__':
    test_lone_page_test()
    test_agreed_last()
    test_page_tags_all_count()
    test_pubmed_pages_are_numbers()
    test_phase2_no_last_page_only_when_nothing_else_states_pages()
    test_meta_regex_reads_name_and_content_not_data_attributes()
    test_cell_builds_the_table_with_the_rule()
    test_main_statement_fills_only_a_lone_page_range()
    print(f'ok: {len(FILLED)} filled, {len(LEFT)} left, notebook rule and fill in place')
