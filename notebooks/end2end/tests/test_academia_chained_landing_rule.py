#!/usr/bin/env python3
"""Offline checks for oxjob #3980 (ZD 31010): a repository copy's landing page is never another paper's Academia.edu
page reached through a related-paper link (CreateSuperLocations, academia_chained_landing_pages and the anti join in
landing_page_urls_for_repo). No warehouse, no network.

The regexes are read from the notebook itself and run here with Python's re (same syntax for these patterns), so the
cell and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_academia_chained_landing_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateSuperLocations.ipynb'


def sql():
    return '\n'.join(''.join(c['source']) for c in json.loads(NB.read_text())['cells'])


def sql_regex(literal):
    """A Spark SQL string literal's text as the regex it becomes ('\\\\.' in the cell is the regex '\\.')."""
    return literal.replace('\\\\', '\\')


def cte():
    text = sql()
    start = text.index('  academia_chained_landing_pages as (')
    end = text.index('  landing_page_urls_for_repo as (')
    assert start < end, 'the #3980 CTE must come before landing_page_urls_for_repo'
    return text[start:end]


def regexes():
    body = cte()
    page_id = re.search(r"regexp_extract\(native_id, '([^']*)', 2\) as academia_id", body)
    page = re.search(r"and native_id rlike '([^']*)'", body)
    record_id = re.search(r"regexp_extract\(u\.url, '([^']*)', 1\) = a\.academia_id", body)
    assert page_id and page and record_id, 'the #3980 CTE is missing a regex or changed shape'
    return sql_regex(page_id.group(1)), sql_regex(page.group(1)), sql_regex(record_id.group(1))


PAGE_ID_RX, PAGE_RX, RECORD_ID_RX = regexes()


def page_id(url):
    m = re.search(PAGE_ID_RX, url)
    return m.group(2) if m else ''


def record_id(url):
    m = re.search(RECORD_ID_RX, url)
    return m.group(1) if m else ''


def chained(landing_page, record_urls):
    """True when the rule drops this landing-page row of a record: an Academia.edu paper or file page whose id none of
    the record's own URLs names."""
    if re.search(PAGE_RX, landing_page) is None:
        return False
    return not any(record_id(u) == page_id(landing_page) for u in record_urls)


ZENODO_21225822 = [  # the record's own URLs (repo_works.urls, 24 Dec 2026)
    'https://doi.org/10.5281/zenodo.21225822',
    'https://www.academia.edu/169796061/Arbaeen_as_the_Embodied_Ritual_Presence_of_Ashura_s_Memory_Mawkib_Service_and_Dignity_Based_Governance',
    "https://www.researchgate.net/publication/408497289_Arbaeen_as_the_Embodied_Ritual_Presence_of_Ashura's_Memory_Mawkib_Service_and_Dignity-Based_Governance",
]


def test_anti_join_sits_in_landing_page_urls_for_repo():
    text = sql()
    start = text.index('  landing_page_urls_for_repo as (')
    end = text.index('  pdf_urls_for_repo as (', start)
    block = text[start:end]
    assert 'left anti join academia_chained_landing_pages ch' in block
    assert "on ch.pmh = get(filter(lp.ids, x -> x.namespace = 'pmh').id, 0)" in block
    assert 'and ch.native_id = lp.native_id' in block
    # the CTE keys rows the same way the anti join does, and only on records with a repo row
    body = cte()
    assert "get(filter(ids, x -> x.namespace = 'pmh').id, 0) as pmh," in body
    assert "r.provenance in ('repo', 'repo_backfill')" in body


def test_ticket_chain_is_dropped():
    for page in [
        'https://www.academia.edu/60822000/Health_Response_to_Hajj_Mass_Gathering_from_emergency_perspective_narrative_review',
        'https://www.academia.edu/123241623/A_Sociological_Explanation_of_Arbaeen_Pilgrimage_and_Its_Social_Functions',
        'https://www.academia.edu/7934956/Arba_een_Pilgrimage_in_Iraq_Between_Identity_and_Tradition',
        'https://www.academia.edu/106685331/Islamic_Pilgrimage',
    ]:
        assert chained(page, ZENODO_21225822), page


def test_the_records_own_page_is_kept():
    own = 'https://www.academia.edu/169796061/Arbaeen_as_the_Embodied_Ritual_Presence_of_Ashura_s_Memory_Mawkib_Service_and_Dignity_Based_Governance'
    assert not chained(own, ZENODO_21225822)
    # same paper id under another slug, scheme, subdomain or a trailing fragment
    assert not chained('http://www.academia.edu/169796061/Other_slug#', ZENODO_21225822)
    assert not chained('https://academia.edu/169796061', ZENODO_21225822)


def test_download_files_need_the_record_to_name_them():
    assert page_id('https://www.academia.edu/download/45000530/3522-12552-1-PB.pdf') == 'download/45000530'
    assert chained('https://www.academia.edu/download/45000530/3522-12552-1-PB.pdf', ZENODO_21225822)
    named = ['https://www.academia.edu/download/52970381/Using_Data_INterpolating_Empirical_Ortho20170504-4516-n9nb7x.pdf']
    assert not chained('https://www.academia.edu/download/52970381/x.pdf', named)
    # a paper page and a file never stand for each other, even with the same number
    assert chained('https://www.academia.edu/52970381/Some_paper', named)


def test_other_pages_are_untouched():
    for page in [
        'https://zenodo.org/records/21225822',
        "https://www.researchgate.net/publication/408497289_Arbaeen_as_the_Embodied_Ritual_Presence_of_Ashura's_Memory_Mawkib_Service_and_Dignity-Based_Governance",
        'https://www.academia.edu/SomeAuthor',  # a profile-like page, no paper id
        'https://www.academia.edu/Documents/in/Pilgrimage',
        'https://zenodo.org/records/academia.edu/123/x',  # academia.edu only in the path
    ]:
        assert not chained(page, ZENODO_21225822), page


def test_a_record_naming_no_academia_page_drops_every_academia_paper():
    record = ['http://hdl.handle.net/10174/40385']
    assert chained('https://www.academia.edu/127002132/A_identidade_no_mundo_das_religi%C3%B5es_a_regi%C3%A3o_fronteiri%C3%A7a', record)


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
