#!/usr/bin/env python3
"""Offline checks for oxjob #4217 (ZD 31316): a repository record whose id is an EPrints default id
(oai:generic.eprints.org:N, the same id for eprint N at every install that never set its identifier) takes a crawled
landing page or PDF only on the registered domain of one of its own URLs (CreateSuperLocations,
eprints_default_id_hosts and the filters in landing_page_urls_for_repo, pdf_urls_for_repo and other_fields_for_repo).
No warehouse, no network.

The domain regex is read from the notebook itself and run here with Python's re (same syntax for this pattern), so the
cell and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_eprints_default_id_domain_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateSuperLocations.ipynb'


def sql():
    return '\n'.join(''.join(c['source']) for c in json.loads(NB.read_text())['cells'])


def cte(text, name, next_name):
    start = text.index(f'  {name} as (')
    end = text.index(f'  {next_name} as (', start)
    return text[start:end]


TEXT = sql()
HOSTS_CTE = cte(TEXT, 'eprints_default_id_hosts', 'academia_chained_landing_pages')
SITE_RX = re.search(r"try_parse_url\(u\.url, 'HOST'\)\),\s*'([^']*)', 1\)", HOSTS_CTE).group(1)


def site(host):
    """The registered domain the rule compares for a URL's host, as regexp_extract(lower(host), SITE_RX, 1) gives it."""
    m = re.search(SITE_RX, host.lower())
    return m.group(1) if m else ''


def kept(crawled_host, record_hosts):
    """True when the rule keeps a crawled page or PDF row (its URL's host) of an EPrints default-id record."""
    sites = {site(h) for h in record_hosts}
    return not sites or site(crawled_host) in sites


UNDIP, USM, UTM = 'eprints.undip.ac.id', 'eprints.usm.my', 'eprints.utm.my'
PADOVA_OLD, PADOVA_NEW = 'tesi.cab.unipd.it', 'thesis.unipd.it'


def test_registered_domains():
    assert site(UNDIP) == 'undip.ac.id'
    assert site(USM) == 'usm.my'
    assert site('irep.iium.edu.my') == 'iium.edu.my'
    assert site(PADOVA_OLD) == 'unipd.it' == site(PADOVA_NEW)
    assert site('www.example.ie') == 'example.ie'
    assert site('eprints.example.edu.ng') == 'example.edu.ng'


def test_ticket_examples():
    # ZD 31316: UNDIP's thesis 84197 (W7093903076) was served UTM's eprint 84197 page; USM's 58062 (W6992130447) an
    # UNDIP thesis PDF; UNDIP's 64370 (W2890896584) a Padova thesis
    assert not kept(UTM, [UNDIP])
    assert not kept(UNDIP, [USM])
    assert not kept(PADOVA_OLD, [UNDIP])
    # the record's own crawl, and a repository's own move (Padova's records redirect to its new site), stay
    assert kept(UNDIP, [UNDIP])
    assert kept(PADOVA_NEW, [PADOVA_OLD])


def test_filters_in_place():
    assert "native_id like 'oai:generic.eprints.org:%'" in HOSTS_CTE
    for name, next_name in (('landing_page_urls_for_repo', 'pdf_urls_for_repo'),
                            ('pdf_urls_for_repo', 'repo_declared_version'),
                            ('other_fields_for_repo', 'staging_other_fields_for_repo')):
        body = cte(TEXT, name, next_name)
        assert 'left join eprints_default_id_hosts eh' in body, name
        assert body.count(SITE_RX) == 1, f'{name}: the filter must use the same domain regex as the CTE'


if __name__ == '__main__':
    for f in (test_registered_domains, test_ticket_examples, test_filters_in_place):
        f()
    print('ok')
