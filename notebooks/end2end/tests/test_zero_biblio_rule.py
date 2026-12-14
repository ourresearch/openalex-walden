#!/usr/bin/env python3
"""Offline checks for oxjob #3428: a volume or issue of zeros only ('0', '00') counts as missing in CreateWorksBase's
biblio_records (kept for the journals that really print a 0), and the DOI's own page fills it where its record gave
zeros (CreateWorksBaseInputs cell openalex.works.doi_page_zero_biblio), fill-only. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_zero_biblio_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

D = Path(__file__).resolve().parents[1]


def cells(name):
    return [''.join(c['source']) if isinstance(c['source'], list) else c['source']
            for c in json.loads((D / name).read_text())['cells']]


INPUTS = cells('CreateWorksBaseInputs.ipynb')
MAIN = next(c for c in cells('CreateWorksBase.ipynb') if 'LEFT JOIN openalex.works.crossref_article_numbers crn' in c)
CELL = next(c for c in INPUTS if 'CREATE OR REPLACE TABLE openalex.works.doi_page_zero_biblio' in c)
TAGS = next(c for c in INPUTS if 'CREATE OR REPLACE TABLE openalex.works.doi_page_tags' in c)


def zeros_only(v):
    """The SQL test: TRIM(v) <> '' AND REPLACE(TRIM(v), '0', '') = ''."""
    return v is not None and v.strip() != '' and v.strip().replace('0', '') == ''


def page_number(v, digits):
    """The cell's page value: one number of 1..digits digits, not zeros only, leading zeros dropped."""
    m = re.match(r'0*[1-9][0-9]{0,%d}' % (digits - 1), v)
    return v.lstrip('0') if m and m.group(0) == v else None


def test_zeros_only():
    assert all(zeros_only(v) for v in ['0', '00', '000', ' 0 '])
    assert not any(zeros_only(v) for v in ['', ' ', None, '10', '01', '0a', 'O', '0-0', '0(0)', '2020'])


def test_page_number():
    assert page_number('7', 3) == '7' and page_number('007', 3) == '7' and page_number('104', 3) == '104'
    assert page_number('0', 3) is None and page_number('00', 3) is None and page_number('1234', 3) is None
    assert page_number('esp.', 3) is None and page_number('1(44)', 3) is None and page_number('none', 3) is None
    assert page_number('2024', 4) == '2024' and page_number('12345', 4) is None


def test_record_rule_in_main():
    i = MAIN.index('AS biblio_records')
    block = MAIN[MAIN.rindex('collect_list(struct(cr_vor_priority AS p', 0, i):i]
    for f in ('volume', 'issue'):
        assert f"IF(TRIM({f}) <> '' AND REPLACE(TRIM({f}), '0', '') = '' AND NOT COALESCE(source_id IN (" in block, f
        ids = block.split(f"IF(TRIM({f}) <> ''")[1].split('), FALSE)')[0].split('IN (')[1]
        ids = [int(x) for x in re.findall(r'[0-9]+', ids)]
        assert len(ids) > 50 and ids == sorted(set(ids)), f            # the journals that print a real 0, one list per field
        assert f", NULL, {f}) AS {f}," in block
    assert 'first_page, last_page,' in block                         # pages are untouched (out of scope)


def test_page_fill_in_main():
    assert MAIN.count('LEFT JOIN openalex.works.doi_page_zero_biblio dzb ON dzb.work_id = s.id') == 1
    assert ('IF(s.issue IS NULL OR dzb.page_issue IS NULL OR s.issue = dzb.page_issue, dzb.volume, NULL)) AS volume' in MAIN)
    assert ('IF(s.volume IS NULL OR dzb.page_volume IS NULL OR s.volume = dzb.page_volume, dzb.issue, NULL)) AS issue' in MAIN)
    # fill-only, last: after the record value and the repository page
    assert MAIN.index('COALESCE(s.volume, IF(s.issue IS NULL OR rpv.issue IS NULL') < MAIN.index('dzb.volume, NULL)) AS volume')


def test_cell():
    assert "citation_(doi|firstpage|lastpage|volume|issue)" in TAGS
    assert ' AS volumes, -- oxjob #3428' in TAGS and ' AS issues -- oxjob #3428' in TAGS
    for part in ["WHERE provenance IN ('crossref', 'medra') AND native_id IS NOT NULL",
                 'WHERE SIZE(t.page_dois) = 0 OR t.page_dois = ARRAY(z.doi)',
                 "REGEXP_EXTRACT(GET(t.volumes, 0), '^0*[1-9][0-9]{0,3}', 0) = GET(t.volumes, 0)",
                 "REGEXP_EXTRACT(GET(t.issues, 0), '^0*[1-9][0-9]{0,2}', 0) = GET(t.issues, 0)",
                 "AND (issue_zero OR COALESCE(issue, '') = '' OR page_issue IS NULL OR page_issue = issue), page_volume, NULL) AS volume",
                 "AND (volume_zero OR COALESCE(volume, '') = '' OR page_volume IS NULL OR page_volume = volume), page_issue, NULL) AS issue",
                 'IF(COUNT(DISTINCT f.volume) = 1, MIN(f.volume), NULL) AS volume',
                 "ARRAY_CONTAINS(curated_fields, 'biblio.volume') OR ARRAY_CONTAINS(curated_fields, 'biblio.issue')"]:
        assert part in CELL, part
    for f in ('volume', 'issue'):
        pfx = CELL.split(f'IF({f}_zero AND prefix IN (')[1].split(')')[0]
        pfx = re.findall(r"'(10\.[0-9]+)'", pfx)
        assert len(pfx) > 30 and pfx == sorted(set(pfx)), f
    assert INPUTS.index(TAGS) < INPUTS.index(CELL)                   # doi_page_tags is built first


def test_no_dollar_in_sql():
    # oxjob #1932: a job run blanks $1 / $name in notebook SQL
    assert '$' not in CELL
    i = MAIN.index('AS biblio_records')
    assert '$' not in MAIN[MAIN.rindex('-- oxjob #3428', 0, i):i]


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
