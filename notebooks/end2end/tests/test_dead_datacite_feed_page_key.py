#!/usr/bin/env python3
"""Offline checks for oxjob #3856: records of DataCite's own OAI feed (endpoint b174b390e74e8df2b0a, deleted 1 Sep 2026)
take their source from the page they link to: repo_keyed in CreateLocationsWithSources gives them key_namespace 'page' and
key_prefix = the page's site, which aggregator_source_overrides maps to a source. No warehouse, no network.

The patterns are read from the notebook itself, so the SQL and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_dead_datacite_feed_page_key.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
CELLS = [''.join(c['source']) for c in json.loads((HERE / 'CreateLocationsWithSources.ipynb').read_text())['cells']]
CELL = next(s for s in CELLS if 'repo_keyed as (' in s)
KEYED = CELL[CELL.index('repo_keyed as ('):CELL.index('doaj_issn_exploded as (')]
FEED = "r.endpoint_id = 'b174b390e74e8df2b0a'"
BLOCK = KEYED[KEYED.index(f'when {FEED} then case'):]
BLOCK = BLOCK[:BLOCK.index('\n      end\n')]


def key(url):
    """The key_prefix the notebook's CASE gives a landing page, run with its own patterns."""
    if url is None:
        return None
    for line in BLOCK.split('\n')[1:]:
        when = re.search(r"when r\.landing_page_url rlike '([^']+)' then", line)
        if when and not re.search(when.group(1), url):
            continue
        part = re.search(r"regexp_extract\(r\.landing_page_url, '([^']+)', 1\)", line).group(1)
        hit = re.search(part, url)
        out = (hit.group(1) if hit else '').lower()
        if when:
            return ('hdl:' if "concat('hdl:'" in line else '') + out
        return re.sub(re.search(r"1\)\), '([^']+)', ''\)", line).group(1), '', out)  # lower(...) first, then www. and the port


def test_first_branch_of_both_keys_and_only_this_feed():
    ns, prefix = KEYED.split('end as key_namespace')
    for part, then in ((ns, "'page'"), (prefix, 'case')):
        first = next(l.strip() for l in part.split('case\n', 1)[1].split('\n') if l.strip().startswith('when'))
        assert first.startswith(f'when {FEED} then {then}'), first
    assert KEYED.count('b174b390e74e8df2b0a') == 3  # the note and the two branches


def test_the_override_join_is_unchanged():
    assert 'on o.endpoint_id = r.endpoint_id and o.key_namespace = r.key_namespace and o.key_prefix = r.key_prefix' in CELL
    assert "from openalex.sources.aggregator_source_overrides\n  where status = 'active'" in CELL


def test_real_pages():
    for url, want in {
        'http://hdl.handle.net/1866/15795': 'hdl:1866',
        'https://hdl.handle.net/20.500.14905/86014': 'hdl:20.500.14905',
        'HTTP://HDL.Handle.net:8080/10044/1/122699': 'hdl:10044',
        'https://osf.io/f75vm': 'osf.io',
        'https://www.hepdata.net/record/104836': 'hepdata.net',
        'https://works.hcommons.org:03tpt-qhs91': 'works.hcommons.org',
        'https://nbn-resolving.de/urn/resolver.pl?urn:nbn:de:bsz:291-psydok-5864': 'nbn:de:bsz:291-psydok',
        'https://nbn-resolving.org/urn:nbn:de:0111-pedocs-361580': 'nbn:de:0111-pedocs',
        'https://resolver.obvsg.at/urn:nbn:at:at-ubg:4-72841': 'nbn:at:at-ubg',
        'http://purl.org/poi/crdo.vjf.cnrs.fr/cocoon-46ae2130-95ad-342d-9606-ef3d47594bee': 'purl.org/poi',
        'http://treatment.plazi.org/id/03EE4F18FFF679559EE1FF024B0E462B': 'treatment.plazi.org',
        'https://data.europa.eu:443/89h/x': 'data.europa.eu',
        'https://WWW.Example.org/x': 'example.org',
        'https://example.org/?next=https://hdl.handle.net/1866/123': 'example.org',  # a resolver named inside another page's link
        'https://example.org/urn:nbn:de:0111-pedocs-1': 'example.org',
    }.items():
        assert key(url) == want, (url, key(url), want)
    assert key('not a url') == ''  # no row has an empty key, so no source
    assert key(None) is None


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
