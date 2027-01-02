#!/usr/bin/env python3
"""Offline checks for oxjob #4157: a Proceedings of SPIE paper whose Crossref deposit carries no ISSN takes the series
(S183492911) and the volume its registered spiedigitallibrary.org address names, in CreateLocationsWithSources, after
every tier and right before locations_w_sources is written. Cell 1 carries `volume` in every column list, and the last
cell takes it from location_sources. No warehouse, no network.

The SQL is read from the notebook itself, so the cells and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_spie_address_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
CELLS = [''.join(c['source']) for c in json.loads((HERE / 'CreateLocationsWithSources.ipynb').read_text())['cells']]


def code(sql):
    return '\n'.join(re.sub(r'(^|\s)--.*$', '', l) for l in sql.split('\n'))


def spie_cell():
    hits = [i for i, s in enumerate(CELLS) if s.startswith('-- SPIE address tier (oxjob #4157)')]
    assert len(hits) == 1, hits
    return hits[0]


def write_cell():
    hits = [i for i, s in enumerate(CELLS) if 'CREATE OR REPLACE TABLE openalex.works.locations_w_sources' in s]
    assert len(hits) == 1, hits
    return hits[0]


def cte(name):
    """The body of one CTE of cell 1, comments dropped."""
    return re.search(r'^(?:with )?' + name + r' as \(\n(.*?)^\)', code(CELLS[1]), re.S | re.M).group(1)


def volume_of(url):
    """What the cell's upper(regexp_extract(url, pattern, 2)) gives: '' when nothing matches, None for a null URL."""
    m = re.search(r"upper\(regexp_extract\(resource\.primary\.URL,\s*'([^']+)', (\d)\)\)", CELLS[spie_cell()])
    if url is None:
        return None
    hit = re.search(m.group(1), url)
    return hit.group(int(m.group(2))).upper() if hit else ''


def test_cell_after_every_rule_right_before_the_write():
    i, write = spie_cell(), write_cell()
    rules = [j for j, s in enumerate(CELLS) if re.search(r'(MERGE INTO|UPDATE) openalex\.works\.location_sources\b', code(s))]
    assert len(rules) > 20 and rules[-1] == i
    assert CELLS[i - 1].startswith('### Proceedings of SPIE')
    assert write == i + 2 and CELLS[i + 1].startswith('### Write `openalex.works.locations_w_sources`')
    assert write == len(CELLS) - 1
    # the write only reads location_sources
    assert re.findall(r'(\w+) openalex\.works\.location_sources\b', code(CELLS[write])) == ['JOIN']


def test_cell_guards_on_provenance_and_issn():
    body = code(CELLS[spie_cell()])
    on = body.split(') AS source\nON ')[1].split('WHEN MATCHED')[0]
    assert "target.provenance = 'crossref'" in on
    assert 'AND target.native_id = source.doi' in on
    assert "AND NOT exists(target.ids, x -> x.namespace LIKE '%issn%')" in on
    assert ' OR ' not in on
    assert "native_id LIKE '10.1117/12.%' AND type = 'proceedings-article'" in body
    assert 's.id = 183492911' in body
    # the address must be the paper's own, and a DOI with two volumes is left alone
    assert "WHERE volume <> '' AND doi RLIKE '^10[.]1117/12[.][0-9]+$' AND contains(url, doi)" in body
    assert 'HAVING count(DISTINCT volume) = 1' in body
    for col in ('source_id', 'is_oa_source', 'volume'):
        assert f'target.{col} = source.{col}' in body


def test_volume_in_every_column_list():
    assert re.search(r'landing_page_url,\s+volume\s+from\s+openalex\.works\.superlocations', cte('all_locations'))
    assert re.search(r'\bw\.landing_page_url,\s+w\.volume,\s+ws\.is_oa_source', cte('other_works_final'))
    assert re.search(r'\blanding_page_url,\s+volume,\s+is_oa_source', cte('datacite_final'))
    assert re.search(r'end as landing_page_url,\s+r\.volume,\s+case', cte('repo_final'))
    # pubmed_final takes all_locations' columns in their order, so it lines up with the three lists above
    assert re.match(r'\s*select\s+\*,\s+False as is_oa_source,\s+4306525036 as source_id\s+from\s+all_locations', cte('pubmed_final'))
    final = code(CELLS[1]).rsplit('\nselect\n', 1)[1]
    assert re.search(r'\n  landing_page_url,\s+volume,\s+case', final)
    assert final.rstrip().endswith('from ceur_hosted_mag_copies\n);')


def test_write_takes_volume_from_location_sources():
    body = code(CELLS[write_cell()])
    assert len(re.findall(r'\bls\.volume\b', body)) == 1
    assert not re.search(r'\bs\.volume\b', body)


def test_address_pattern():
    base = 'https://www.spiedigitallibrary.org/conference-proceedings-of-spie/'
    paper = '/1046712/some-slug/10.1117/12.2289027.full'
    for given, volume in (('10467', '10467'), ('PC11931', 'PC11931'), ('pc11931', 'PC11931'), ('2134B', '2134B'), ('0675', '0675')):
        assert volume_of(base + given + paper) == volume
    assert volume_of('https://spiedigitallibrary.org/conference-proceedings-of-spie/10467' + paper) == '10467'
    assert volume_of('http://www.spiedigitallibrary.org/conference-proceedings-of-spie/10467' + paper) == '10467'
    for url in (base + 'PV20EX' + paper, base + 'SD20EX' + paper,
                'https://www.spiedigitallibrary.org/journals/optical-engineering/volume-57/issue-1/011002/x/10.1117/1.OE.57.1.011002.full',
                'https://link.aip.org/link/?PSI/675/1/1'):
        assert volume_of(url) == '', url
    assert volume_of(None) is None  # SQL: regexp_extract(NULL) is NULL, and NULL <> '' drops the row


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
