"""oxjob #3361 wave 3: the pages a publisher's own DOI page states (doi_page_ranges), and the fill that uses them.
Run: python3 notebooks/end2end/tests/test_doi_page_range_rule.py (offline; no Databricks)."""
import json, re
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent


def cells(name):
    return [''.join(c['source']) for c in json.loads((HERE / name).read_text(encoding='utf-8'))['cells']]


INPUTS = cells('CreateWorksBaseInputs.ipynb')
TABLE = 'CREATE OR REPLACE TABLE openalex.works.'
TAGS = next(s for s in INPUTS if TABLE + 'doi_page_tags' in s)
CELL = next(s for s in INPUTS if TABLE + 'doi_page_ranges' in s)
MAIN = next(s for s in cells('CreateWorksBase.ipynb') if 'doi_page_ranges dpg ON' in s)
SHAPES = re.findall(r"WHEN (?:f <> '' AND )?REGEXP_EXTRACT\((?:LOWER\()?f\)?, '([^']+)', 0\) = (?:LOWER\()?f\)? THEN '([^']+)'", CELL)
WHOLE = re.search(r"REGEXP_EXTRACT\(GET\(first_pages, 0\), '([^']+)', 0\)", CELL).group(1)


def sql_rx(rx):
    return rx.replace('\\\\', '\\').replace('\\x{2013}', '–')


def full(rx, s):
    m = re.match(sql_rx(rx), s) if s is not None else None
    return bool(m and m.group(0) == s)


def shape(s):
    return next((name for rx, name in SHAPES if full(rx, s.lower() if name == 'roman' else s)), None) if s is not None else None


def roman(s):
    n = sum(s.count(c) * v for c, v in zip('ivxlc', (1, 5, 10, 50, 100)))
    return n - (2 if re.search('i[vx]', s) else 0) - (20 if re.search('x[lc]', s) else 0)


def form(f, l):
    """(form, first_page, last_page) of a page's one first and one last value (split, shaped and formed CTEs)."""
    whole = (l is None or l == f) and full(WHOLE, f)
    if whole:
        f, l = re.match(r'^([0-9]+)', f).group(1), re.search('[-\u2013] ?([0-9]+)', f).group(1)
    fs, ls = shape(f), shape(l)
    num = lambda s: None if s is None else int(re.search('[0-9]+', s).group(0)) if re.search('[0-9]', s) else roman(s.lower())
    letters = lambda s: re.sub('[0-9]+', '', s).upper()
    if fs is None or num(f) == 0 or (l is None and fs == 'number' and len(f) < 4):
        return None
    if l is None:
        k = fs + ', no last page'
    elif l.lower() == f.lower():
        k, l = fs + ', first page twice', None
    elif fs == ls and (fs == 'roman' or letters(f) == letters(l)) and num(f) < num(l) <= num(f) + 500:
        k = fs + ' range' + (' from 1' if fs == 'number' and num(f) == 1 else '') + (' in one tag' if whole else '')
    else:
        return None
    return k, f, l


def test_shapes():
    assert len(SHAPES) == 5
    for s, name in [('229', 'number'), ('04015040', 'long number'), ('e1234', 'letters and number'), ('S12', 'letters and number'),
                    ('e-11884', 'letters and number'), ('7S', 'number and letters'), ('xxi', 'roman'), ('XV', 'roman')]:
        assert shape(s) == name, (s, shape(s))
    assert shape('civil') is None and shape('ill') is None and shape('iiiii') is None
    assert CELL.count("<> '' AND REGEXP_EXTRACT(LOWER(") == 2             # an empty string is no roman numeral
    assert [roman(r) for r in ('iv', 'ix', 'xiv', 'xl', 'xcix', 'cxcii', 'xxi')] == [4, 9, 14, 40, 99, 192, 21]
    assert shape('3: pp. 1') is None and shape('2.21') is None and shape('Article 12') is None


def test_forms():
    assert form('229', '234') == ('number range', '229', '234')
    assert form('1', '12') == ('number range from 1', '1', '12')                 # trusted prefix by prefix, apart from other ranges
    assert form('59–68', '59–68') == ('number range in one tag', '59', '68')
    assert form('9', None) is None and form('1', None) is None                   # AOSIS page counts, ASABE's 1
    assert form('114101', None) == ('number, no last page', '114101', None)
    assert form('303', '303') == ('number, first page twice', '303', None)        # a lone start page or one page: can't tell
    assert form('105432', '105432') == ('number, first page twice', '105432', None)
    assert form('e541', 'e541') == ('letters and number, first page twice', 'e541', None)
    assert form('S12', 'S18') == ('letters and number range', 'S12', 'S18')
    assert form('v', 'xii') == ('roman range', 'v', 'xii')
    assert form('xii', 'iii') is None and form('S12', 'e13') is None and form('7S', '8A') is None
    assert form('234', '229') is None and form('10', '900') is None and form('0', '5') is None and form('12', 'xv') is None


def test_rule_in_cell():
    assert "WHERE native_id_namespace = 'doi' AND status = 'ok' AND native_id IS NOT NULL" in TAGS
    assert 'landing_page.meta_tags' not in CELL.split('\nAS\n')[1]                 # the stored pages are scanned once, for doi_page_tags
    for part in ['SIZE(page_dois) = 0 OR page_dois = ARRAY(doi)',
                 'HAVING COUNT(*) >= 20 AND AVG(first_right) >= 0.95',
                 "form NOT LIKE '% range%' OR (COUNT(range_right) >= 20 AND AVG(range_right) >= 0.95)",
                 'HAVING COUNT(*) >= 5 AND (AVG(first_right) < 0.9 OR (COUNT(range_right) >= 5 AND AVG(range_right) < 0.9))',
                 'GROUP BY source_id, prefix, form, doi_ends_in_page',            # MRS Proceedings: proc-186-229 apart from opl.2013.147
                 'j.form = s.form AND j.doi_ends_in_page = s.doi_ends_in_page',
                 "WHEN last_page IS NOT NULL AND rl NOT IN ('', rf) THEN",         # a record's last page of 0 proves nothing
                 "first_shape = 'number' AND first_number = 1 AS from_1",          # 001 is page 1 too
                 'WHERE NOT s.from_1 OR (s.volume IS NOT NULL AND o.volume IS NULL)',
                 "REGEXP_REPLACE(TRIM(first_page), '^0+', '') = '1' AND TRIM(volume) <> ''",  # a record's own page 1 counts too
                 'HAVING COUNT(record_first) = 0 AND COUNT(record_last) = 0',
                 'HAVING COUNT(DISTINCT s.first_page) = 1 AND COUNT(DISTINCT s.last_page) <= 1',
                 "ARRAY_CONTAINS(curated_fields, 'biblio.first_page') OR ARRAY_CONTAINS(curated_fields, 'biblio.last_page')"]:
        assert part in CELL, part
    for raw_type in ['posted-content', 'peer-review', 'component', 'journal-issue', "'book'", 'monograph']:
        assert raw_type not in CELL.split('l.raw_type IN (')[1].split(')')[0], raw_type
    at = lambda t: next(i for i, s in enumerate(INPUTS) if TABLE + t in s)
    assert at('crossref_article_numbers') < at('doi_page_ranges') and at('doi_page_tags') < at('doi_page_ranges')


def test_main_statement_fills_only():
    assert ('COALESCE(s.first_page, IF(s.last_page IS NULL, COALESCE(crn.article_number, s.repo_cited_pages.first_page, '
            'IF(s.repo_cited_pages IS NULL, COALESCE(rpg.first_page, dpg.first_page), NULL)), NULL)) AS first_page') in MAIN
    assert ('IF(s.repo_cited_pages IS NULL, IF(rpg.first_page IS NULL, dpg.last_page, rpg.last_page), '
            's.repo_cited_pages.last_page), NULL))) AS last_page') in MAIN       # both pages from one source
    assert MAIN.count('LEFT JOIN openalex.works.doi_page_ranges dpg ON dpg.work_id = s.id') == 1


def test_no_dollar_in_sql():
    assert '$' not in CELL + TAGS


if __name__ == '__main__':
    for k, f in list(globals().items()):
        if k.startswith('test_'):
            f(); print('ok', k)
