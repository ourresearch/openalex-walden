#!/usr/bin/env python3
"""Offline checks for oxjob #4217 (ZD 31316): a repository record whose id is an EPrints default id
(oai:generic.eprints.org:N, the same id for eprint N at every install that never set its identifier) takes a crawled
landing page or PDF only on the registered domain of one of its own URLs (CreateSuperLocations,
eprints_default_id_hosts and the filters in landing_page_urls_for_repo, pdf_urls_for_repo and other_fields_for_repo).
30 Dec: the confirmed-file join of repo_superlocations (#2336 / #2429 tables, keyed on the id alone) follows the same
rule, and hosts are read with a regex (try_parse_url is NULL on a URL with [ or ]). No warehouse, no network.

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
HOST_RX = re.search(r"regexp_extract\(lower\(u\.url\), '([^']*)', 1\)", HOSTS_CTE).group(1)
SITE_RX = re.search(r"regexp_extract\(lower\(u\.url\), '[^']*', 1\),\s*'([^']*)', 1\)", HOSTS_CTE).group(1)


def host(url):
    """A URL's host as regexp_extract(lower(url), HOST_RX, 1) gives it ('' when it has none)."""
    m = re.search(HOST_RX, url.lower())
    return m.group(1) if m else ''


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


def test_hosts_by_regex():
    # try_parse_url gave NULL for these, so the record's own PDF was dropped (KFUPM, USM theses, 30 Dec)
    assert host('http://eprints.kfupm.edu.sa/138424/1/Ashraf_Thesis_[multi%2Dobjective_targeting].pdf') == 'eprints.kfupm.edu.sa'
    assert host('http://eprints.usm.my/36685/1/Depth_Analysis_19(Z)_2014[1].pdf') == USM
    assert host('https://EPRINTS.UNDIP.AC.ID:8080/1/x.pdf') == UNDIP
    assert host('eprints.undip.ac.id/1/') == ''
    assert site(host('http://repository.usp.ac.fj/12572/1/[978]_x.pdf')) == 'usp.ac.fj'
    assert 'try_parse_url(u.url' not in HOSTS_CTE
    assert "s -> s is not null and s <> ''" in HOSTS_CTE  # a record with no readable URL keeps its crawls (size 0)


def test_confirmed_file_join():
    # UKM's journalarticle.ukm.my records took drugsandalcohol.ie's / repository.petra.ac.id's eprint N as their open PDF
    assert not kept(host('https://www.drugsandalcohol.ie/25663/1/SFS_snapshot_report_2016.pdf'), ['journalarticle.ukm.my'])
    assert not kept('repository.petra.ac.id', ['journalarticle.ukm.my'])
    assert kept('thesis.unipd.it', [PADOVA_OLD])
    start = TEXT.index('openalex.repo.repo_free_file_opened\n          union all')
    body = TEXT[start:TEXT.index(') ff on c.native_id = ff.ff_native_id', start)]
    assert 'left join eprints_default_id_hosts fh on fh.eh_pmh = f.native_id' in body
    assert body.count(SITE_RX) == 1 and body.count(HOST_RX) == 1
    assert 'group by f.native_id' in body


def test_filters_in_place():
    assert "native_id like 'oai:generic.eprints.org:%'" in HOSTS_CTE
    for name, next_name in (('landing_page_urls_for_repo', 'pdf_urls_for_repo'),
                            ('pdf_urls_for_repo', 'repo_declared_version'),
                            ('other_fields_for_repo', 'staging_other_fields_for_repo')):
        body = cte(TEXT, name, next_name)
        assert 'left join eprints_default_id_hosts eh' in body, name
        assert body.count(SITE_RX) == 1, f'{name}: the filter must use the same domain regex as the CTE'
        assert body.count(HOST_RX) == 1, f'{name}: the filter reads its row\'s host with the same regex as the CTE'
        assert 'eh_own_sites, coalesce(regexp_extract(lower(try_parse_url' not in body, name


if __name__ == '__main__':
    for f in (test_registered_domains, test_ticket_examples, test_hosts_by_regex, test_confirmed_file_join,
              test_filters_in_place):
        f()
    print('ok')
