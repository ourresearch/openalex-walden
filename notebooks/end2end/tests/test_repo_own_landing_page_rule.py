#!/usr/bin/env python3
"""Offline checks for oxjob #3913 (ZD 30879): a repository copy serves its own stored page, not the publisher's, Scopus's
or Web of Science's (CreateSuperLocations, own_landing_page_url in
landing_page_urls_for_repo and its uses in the repo select). No
warehouse, no network. The regexes are read from the notebook, so the cell and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_repo_own_landing_page_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path
from urllib.parse import urlparse

NB = Path(__file__).resolve().parents[1] / 'CreateSuperLocations.ipynb'
SQL = '\n'.join(''.join(c['source']) for c in json.loads(NB.read_text())['cells'])
CTE = SQL[SQL.index('  landing_page_urls_for_repo as ('):SQL.index('  -- oxjob #933: a PDF fetched from an OSTI purl')]


def rx(pattern, text=CTE):
    m = re.search(pattern, text)
    assert m, f'the #3913 rule changed shape: {pattern}'
    return m.group(1).replace('\\\\', '\\')


OAI_HOST = rx(r"regexp_extract\(pmh, '([^']*)', 1\)")
assert CTE.count("'" + OAI_HOST.replace('\\', '\\\\') + "'") == 4, 'the four host tests must read the OAI id the same way'
FILE = rx(r"and lower\(native_id\) not rlike '(\\\\\.\([^']*)'")
HANDLE = rx(r"lower\(native_id\) rlike '(\^https\?://hdl[^']*)'")
DOI_HANDLE = rx(r"lower\(native_id\) not rlike '(\^https\?://hdl[^']*)'")
IS_HANDLE_ID = rx(r"rlike '(:\[0-9\][^']*)'")
HANDLE_ID = rx(r"id, 0\), '(:\([^']*)', 1\)")
WHOLE = rx(r"then regexp_replace\(lower\(native_id\), '([^']*)', ''\) = ")
TAIL = rx(r"or endswith\(regexp_replace\(lower\(native_id\), '([^']*)', ''\), concat\(':'")
LAST_PART = rx(r"endswith\(lower\(get\(filter\(ids, x -> x\.namespace = 'pmh'\)\.id, 0\)\), regexp_extract\(lower\(native_id\), '([^']*)', 1\)\)")
OFF_HOST = rx(r"rlike '(\(\^\|[^']*)'")


def group1(pattern, text):
    m = re.search(pattern, text)
    return m.group(1).lower() if m else ''


def own(pmh, url):
    """is_own_page, for a page Parseland read an author or an abstract from."""
    host, page, low = group1(OAI_HOST, pmh), (urlparse(url).hostname or '').lower(), url.lower()
    if re.search(FILE, low):
        return False
    if host and (page == host or page.endswith('.' + host)):
        return True
    if not re.search(HANDLE, low) or re.search(DOI_HANDLE, low):
        return False
    if re.search(IS_HANDLE_ID, pmh):
        return re.sub(WHOLE, '', low) == group1(HANDLE_ID, pmh) or re.sub(TAIL, '', low).endswith(':' + group1(HANDLE_ID, pmh))
    last = group1(LAST_PART, low)
    return bool(last) and pmh.lower().endswith(last)


def test_own_pages():
    for pmh, url in [
        ('oai:iris.univpm.it:11566/309962', 'https://hdl.handle.net/11566/309962'),
        ('oai:iris.univpm.it:11566/309962', 'https://iris.univpm.it/handle/11566/309962'),
        ('oai:https://open.metu.edu.tr:11511/105791', 'https://hdl.handle.net/11511/105791'),
        ('oai:iris.univpm.it:11566/309962', 'http://hdl.handle.net/11566/309962/?locale=en'),
        ('oai:scholarlypublications.universiteitleiden.nl:item_4307139', 'https://hdl.handle.net/1887/4307139'),
        ('oai:dipot.ulb.ac.be:2013/290384', 'http://hdl.handle.net/2013/ULB-DIPOT:oai:dipot.ulb.ac.be:2013/290384'),
        ('oai:ibn.idsi.md:188659', 'https://ibn.idsi.md/vizualizare_articol/188659'),
        ('oai:https://open.metu.edu.tr:11511/105791', 'https://open.metu.edu.tr/handle/11511/105791'),
        ('oai:research.vu.nl:openaire/1246edf3-7c27', 'https://hdl.handle.net/1871.1/1246edf3-7c27'),
        ('oai:run.unl.pt:10362/163057', 'http://hdl.handle.net/10362/163057'),  # 10362 is a handle prefix, not a DOI's
    ]:
        assert own(pmh, url), (pmh, url)


def test_not_own():
    for pmh, url in [
        ('oai:RePEc:taf:reroxx:v:36:y:2023:i:2:p:2139741', 'http://hdl.handle.net/10.1080/1331677X.2022.2139741'),
        ('oai:lirias2repo.kuleuven.be:123456789/557770', 'http://hdl.handle.net/2318/1531284'),
        ('oai:art.torvergata.it:2108/342', 'http://hdl.handle.net/http://hdl.handle.net/2108/342'),
        ('oai:iris.univpm.it:11566/309962', 'https://hdl.handle.net/911566/309962'),
        ('oai:iris.univpm.it:11566/309962', 'https://hdl.handle.net/11566/1309962'),
        ('oai:iris.univpm.it:11566/309962', 'https://hdl.handle.net/99999/11566/309962'),
        ('oai:run.unl.pt:10362/203573', 'https://run.unl.pt/items/0f27f0e3/request-a-copy?bitstream=ef453ece'),
        ('oai:zenodo.org:21669520', 'https://hdl.handle.net/11000/40325'),
        ('oai:com:123', 'https://www.sciencedirect.com/science/article/pii/123'),
        ('oai:edpsciences.org:dkey/10.1209/0295-5075/84/51002', 'http://epljournal.edpsciences.org/10.1209/0295-5075/84/51002/pdf'),
        ('oai:iris.univpm.it:11566/309962', 'https://iris.univpm.it/retrieve/05a447f5/Post-print.pdf'),
        ('oai:iris.univpm.it:11566/309962', 'https://iris.univpm.it/bitstream/11566/309962/6/x'),
        ('oai:iris.univpm.it:11566/309962', 'https://www.sciencedirect.com/science/article/abs/pii/S0040162522008289'),
    ]:
        assert not own(pmh, url), (pmh, url)


def test_off_host_list():
    for host in ('www.scopus.com', 'www.sciencedirect.com', 'gateway.webofknowledge.com', 'link.springer.com', 'dl.acm.org'):
        assert re.search(OFF_HOST, host), host
    for host in ('europepmc.org', 'doi.org', 'hdl.handle.net', 'iris.univpm.it', 'notscopus.com', 'pmc.ncbi.nlm.nih.gov'):
        assert not re.search(OFF_HOST, host), host


def test_pdf_link_is_judged_against_the_page_it_had():
    repo = SQL[SQL.index('  repo_superlocations as ('):]
    pdf = repo[:repo.index('      end as pdf_url,')]
    assert pdf.count('when l.own_landing_page_url is not null') == 2
    # the file-shaped address pattern is superlocations_cleaned's own, copied exactly
    shape = re.search(r"'(pdf\|download\|bitstream\|[^']*)'", pdf).group(1)
    cleaned = SQL[SQL.index('  superlocations_cleaned as ('):]
    assert pdf.count(shape) == 2 and shape in cleaned
    assert 'else coalesce(l.own_landing_page_url, l.landing_page_url)' in repo


if __name__ == '__main__':
    for name, check in list(globals().items()):
        if name.startswith('test_'):
            check()
            print('ok', name)
