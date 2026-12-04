#!/usr/bin/env python3
"""Offline checks for oxjob #2669 (ZD 22639): a doaj.org article page's licence (DOAJ's own site licence, CC BY-SA, in
the page footer) never becomes a repository copy's licence (CreateSuperLocations, other_fields_for_repo). No warehouse,
no network.

The branch's host regex is read from the notebook itself and run here with Python's re (same syntax for this pattern),
so the cell and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_doaj_page_licence_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateSuperLocations.ipynb'


def sql():
    return '\n'.join(''.join(c['source']) for c in json.loads(NB.read_text())['cells'])


def branch():
    """The #2669 WHEN branch of other_fields_for_repo's licence CASE: its comment block, then the WHEN line."""
    text = sql()
    i = text.index('-- oxjob #2669 (ZD 22639)')
    when = re.search(r"when provenance = 'landing_page' and lower\(native_id\) rlike '([^']*)'\s*\n\s*then null", text[i:])
    assert when, 'the #2669 WHEN branch is missing or changed shape'
    return text[i:i + when.end()], when.group(1)


BLOCK, HOST_RX = branch()


def dropped(native_id):
    """True when the branch nulls a landing_page row's licence for this native_id (the page URL)."""
    return re.search(HOST_RX, native_id.lower()) is not None


def test_branch_sits_in_the_repo_licence_case():
    text = sql()
    start = text.index('other_fields_for_repo as (')
    end = text.index('staging_other_fields_for_repo as (')
    assert start < text.index('-- oxjob #2669 (ZD 22639)') < end
    # inside the licence CASE (before `end as license,`), not the priority CASE that follows it
    case_end = text.index('end as license,', start)
    assert text.index('-- oxjob #2669 (ZD 22639)') < case_end


def test_doaj_article_pages_are_dropped():
    for url in ['https://doaj.org/article/5855f1eb52bf45a39b053cee9bbc1b21',
                'http://doaj.org/article/09cc17239e894795ae5e8290575911de',
                'https://www.doaj.org/article/abc',
                'HTTPS://DOAJ.ORG/article/ABC',
                'https://doaj.org/toc/1234-5678']:
        assert dropped(url), url


def test_other_hosts_keep_their_licence():
    for url in ['https://doaj.org.example.com/article/abc',
                'https://notdoaj.org/article/abc',
                'https://doi.org/10.1515/chem-2017-0001?ref=doaj.org/',
                'https://arxiv.org/abs/2101.00001',
                'oai:doaj.org/article:5855f1eb52bf45a39b053cee9bbc1b21']:
        assert not dropped(url), url


def test_branch_touches_licence_only():
    # is_oa stays as it is (#1165 owns repository OA evidence); the branch only returns null for the licence
    assert 'is_oa' not in BLOCK.split('when provenance')[-1]
    assert BLOCK.rstrip().endswith('then null')


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
