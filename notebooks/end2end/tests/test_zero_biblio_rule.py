#!/usr/bin/env python3
"""Offline checks for oxjob #3428: a volume or issue of zeros only ('0', '00') in a Crossref or mEDRA record counts as
missing in CreateWorksBase's biblio_records (kept for the journals that really print a 0), and where a stored page of the
DOI states a real value, for four publishers, or for a zero deposited in the last two years, the zero is served as before,
last (CreateWorksBaseInputs cell openalex.works.zero_biblio_page_hold).
No warehouse, no network. The rule is modelled in Python and run on example works; the notebook text is checked to carry
exactly the modelled expressions.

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
CELL = next(c for c in INPUTS if 'CREATE OR REPLACE TABLE openalex.works.zero_biblio_page_hold' in c)
REC = MAIN[MAIN.rindex('collect_list(struct(cr_vor_priority AS p', 0, MAIN.index('AS biblio_records')):MAIN.index('AS biblio_records')]


def keep_ids(field):
    block = REC.split(f"IF(provenance IN ('crossref', 'medra') AND TRIM({field}) <> ''")[1].split('), FALSE)')[0]
    return {int(x) for x in re.findall(r'[0-9]{5,}', block)}


KEEP = {'volume': keep_ids('volume'), 'issue': keep_ids('issue')}


def zeros_only(v):
    """The SQL test: TRIM(v) <> '' AND REPLACE(TRIM(v), '0', '') = ''."""
    return v is not None and v.strip() != '' and v.strip().replace('0', '') == ''


def record_value(rec, field):
    """biblio_records: a Crossref/mEDRA zero is NULL unless the record's source is on the field's keep list."""
    v = rec.get(field)
    if rec['provenance'] in ('crossref', 'medra') and zeros_only(v) and rec.get('source_id') not in KEEP[field]:
        return None
    return v


def pick(records, field):
    """set_fields' pick, reduced: the best priority (lowest p) among records whose field is not null."""
    vals = sorted((r['p'], record_value(r, field)) for r in records if record_value(r, field) is not None)
    return vals[0][1] if vals else None


def served(records, rpv=None, zh=None, curated=None):
    """Final biblio: set_fields (a curation wins), then the repository page (#1098), then the held zero (#3428)."""
    rpv, zh, curated = rpv or {}, zh or {}, curated or {}
    sv = curated['volume'] if 'volume' in curated else pick(records, 'volume')
    si = curated['issue'] if 'issue' in curated else pick(records, 'issue')
    rv, ri = rpv.get('volume'), rpv.get('issue')
    volume = sv if sv is not None else (rv if (si is None or ri is None or si == ri) else None)
    if volume is None:
        volume = zh.get('volume')
    issue = si if si is not None else (ri if sv is None else None)
    if issue is None:
        issue = zh.get('issue')
    return volume, issue


CR = dict(provenance='crossref', p=1, source_id=1)


def test_zeros_only():
    assert all(zeros_only(v) for v in ['0', '00', '000', ' 0 '])
    assert not any(zeros_only(v) for v in ['', ' ', None, '10', '01', '0a', 'O', '0-0', '0(0)', '2020'])


def test_examples():
    # JSME on J-STAGE: issue 0 in the deposit, the page prints the volume alone -> no issue
    assert served([dict(CR, volume='2025', issue='0')]) == ('2025', None)
    # EKB in press: 0(0) and no page value -> nothing
    assert served([dict(CR, volume='0', issue='00')]) == (None, None)
    # another record's real value wins over the placeholder
    assert served([dict(CR, volume='0', issue='0'), dict(provenance='pubmed', p=2, volume='12', issue='3')]) == ('12', '3')
    # a PubMed or MAG zero is not touched (unstudied)
    assert served([dict(provenance='pubmed', p=2, volume='0', issue='5')]) == ('0', '5')
    # a journal that really prints a 0 keeps it (Al-Ghary Journal, issue keep list)
    src = min(KEEP['issue'])
    assert served([dict(CR, source_id=src, volume='18', issue='00')]) == ('18', '00')
    # the DOI's stored page states a real value: the zero is served as before (held), the other field still goes
    assert served([dict(CR, volume='95', issue='0')], zh={'issue': '0'}) == ('95', '0')
    assert served([dict(CR, volume='0', issue='0')], zh={'volume': '0'}) == ('0', None)
    # the reviewers' case: repository page 95 (no issue) beside a DOI page 96(1). No page value is taken from the DOI page,
    # so the work serves the repository page's volume and its own deposit's issue zero (held), never 95(1).
    assert served([dict(CR, volume='0', issue='0')], rpv={'volume': '95'}, zh={'volume': '0', 'issue': '0'}) == ('95', '0')
    # a repository page's pair fills a field the deposit zeroed
    assert served([dict(CR, volume='0', issue='0')], rpv={'volume': '7', 'issue': '2'}) == ('7', '2')
    # a curation wins, a removal too (zh never holds a curated work: the cell's anti-join)
    assert served([dict(CR, volume='0', issue='0')], curated={'volume': None, 'issue': None}) == (None, None)
    # a work that served a real value is untouched
    assert served([dict(CR, volume='4', issue='04')]) == ('4', '04')


def test_record_rule_in_main():
    for f in ('volume', 'issue'):
        assert (f"IF(provenance IN ('crossref', 'medra') AND TRIM({f}) <> '' AND REPLACE(TRIM({f}), '0', '') = '' "
                f"AND NOT COALESCE(source_id IN (") in REC, f
        ids = re.findall(r'[0-9]{5,}', REC.split(f"AND TRIM({f}) <> ''")[1].split('), FALSE)')[0])
        assert len(ids) > 50 and [int(x) for x in ids] == sorted(KEEP[f]), f   # one sorted list per field
        assert f", NULL, {f}) AS {f}," in REC
    assert len(KEEP['volume']) == 97 and len(KEEP['issue']) == 195
    assert 'first_page, last_page,' in REC                           # pages are untouched (out of scope)


def test_final_biblio_in_main():
    assert MAIN.count('LEFT JOIN openalex.works.zero_biblio_page_hold zh ON zh.work_id = s.id') == 1
    assert ('COALESCE(s.volume, IF(s.issue IS NULL OR rpv.issue IS NULL OR s.issue = rpv.issue, rpv.volume, NULL), '
            'zh.volume) AS volume') in MAIN
    assert 'COALESCE(s.issue, IF(s.volume IS NULL, rpv.issue, NULL), zh.issue) AS issue' in MAIN
    assert 'dzb' not in MAIN and 'doi_page_zero_biblio' not in MAIN  # no value is taken from the DOI page


def test_cell():
    for part in ["WHERE provenance IN ('crossref', 'medra') AND native_id IS NOT NULL AND work_id IS NOT NULL",
                 "MIN(IF(TRIM(volume) <> '' AND REPLACE(TRIM(volume), '0', '') = '', TRIM(volume), NULL)) AS zero_volume",
                 "MIN(IF(TRIM(issue) <> '' AND REPLACE(TRIM(issue), '0', '') = '', TRIM(issue), NULL)) AS zero_issue",
                 "WHERE native_id_namespace = 'doi' AND status = 'ok' AND native_id IS NOT NULL",
                 "t.n IN ('citation_volume', 'prism.volume', 'dc.citation.volume')",
                 "t.n IN ('citation_issue', 'prism.number', 'prism.issueidentifier', 'dc.citation.issue')",
                 "ARRAY_CONTAINS(curated_fields, 'biblio.volume') OR ARRAY_CONTAINS(curated_fields, 'biblio.issue')",
                 'MIN(IF(COALESCE(s.states_volume, FALSE) OR z.held_prefix, z.zero_volume, NULL)) AS volume',
                 'MIN(IF(COALESCE(s.states_issue, FALSE) OR z.held_prefix, z.zero_issue, NULL)) AS issue',
                 'LEFT JOIN stated s ON s.doi = z.doi',
                 "IN ('10.16943', '10.21608', '10.28937', '10.5455')",
                 'OR COALESCE(published_date >= DATE_SUB(CURRENT_DATE(), 730), FALSE)) AS held_prefix']:
        assert part in CELL, part
    # what counts as a page stating a value: a digit 1-9, or a word that is no placeholder
    def states(c):
        c = c.strip().lower()
        return bool(re.search(r'[1-9]', c) or (re.search(r'[a-z]', c) and c not in ('none', 'null', 'n/a', 'na', 'undefined')))
    assert states('35') and states('104') and states('esp.') and states('Suppl 1') and states('01')
    assert not any(states(c) for c in ['', '0', '00', 'none', 'NULL', 'n/a', '-'])
    assert CELL.count("t.c NOT IN ('none', 'null', 'n/a', 'na', 'undefined')") == 2


def test_no_dollar_in_sql():
    # oxjob #1932: a job run blanks $1 / $name in notebook SQL
    assert '$' not in CELL
    assert '$' not in REC


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
