#!/usr/bin/env python3
"""Offline checks for oxjob #3386: CreateWorkAuthorshipsPrep's affiliation_string_countries cell gives US to a string
that names no country when its last address block ends in a US state ('Murray Hill, New Jersey 07974', 'Pearl River,
New York', 'Nashville, TN 37203'). This mirrors the cell's regexes in Python (Java and Python agree on these) and checks
its ZIP table. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_us_state_country_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

PREP = Path(__file__).resolve().parents[1] / 'CreateWorkAuthorshipsPrep.ipynb'


def cell():
    cs = [''.join(c['source']) for c in json.loads(PREP.read_text())['cells']]
    hits = [c for c in cs if 'CREATE OR REPLACE TABLE openalex.institutions.affiliation_string_countries' in c]
    assert len(hits) == 1
    return hits[0]


def lit(s):
    """A Spark SQL string literal's text as the regex engine sees it ('\\\\d' in the notebook -> \\d)."""
    return s.replace('\\\\', '\\')


def states():
    block = re.search(r'us_states AS \(\s*SELECT \* FROM VALUES(.*?)AS u\(code, name, lo, hi\)', cell(), re.S).group(1)
    return [(c, n, int(lo), int(hi)) for c, n, lo, hi in re.findall(r"\('([A-Z]{2})', '([a-z ]+)', (\d+), (\d+)\)", block)]


def test_every_state_and_dc_once_by_name():
    st = states()
    codes = {c for c, *_ in st}
    assert len(codes) == 51, sorted(codes)
    assert len({(c, n) for c, n, *_ in st}) == 51  # one name per code


def test_zip_ranges_disjoint_but_known_overlap():
    st = states()
    owner = {}
    for c, _, lo, hi in st:
        assert lo <= hi
        for z in range(lo, hi + 1):
            owner.setdefault(z, set()).add(c)
    shared = {z: s for z, s in owner.items() if len(s) > 1}
    assert shared == {834: {'ID', 'WY'}}, shared  # Jackson, WY 83414 and Idaho 834xx share the prefix


def zip_parts(t):
    pat = lit(re.search(r"REGEXP_EXTRACT\(t, '(\^\(\.\*\?\[\^.*?\$)', 1\) AS pre", cell()).group(1))
    m = re.match(pat, t)
    return (m.group(1), m.group(2)) if m else ('', '')


def zip_state(t):
    pre, z = zip_parts(t)
    if not z:
        return None
    grant = lit(re.search(r"AND NOT u\.pre RLIKE '([^']+)'", cell()).group(1))
    if re.search(grant, pre):
        return None
    code = re.search(r'(?:^|[\s,])([A-Z.]+)$', pre)
    name = re.search(r'(?:^|[\s,])((?:[A-Za-z]+ ){0,2}[A-Za-z]+)\.?$', pre)
    for c, n, lo, hi in states():
        if ((code and code.group(1).replace('.', '') == c) or (name and re.search('(^| )' + n + '$', name.group(1).lower()))) \
                and lo <= int(z[:3]) <= hi:
            return c
    return None


def test_zip_rule_examples():
    assert zip_state('Bell Laboratories, Murray Hill, New Jersey 07974') == 'NJ'
    assert zip_state('Vanderbilt, Nashville, TN 37203') == 'TN'
    assert zip_state('New York, N.Y. 10004') == 'NY'
    assert zip_state('Seattle, WA 98296-4815') == 'WA'
    assert zip_state('Morton, IL61550') == 'IL'
    assert zip_state('Charleston, West Virginia 25301') == 'WV'
    assert zip_state('Richmond, VA 23220') == 'VA'


def test_zip_rule_refuses():
    assert zip_state('Universitaet Hamburg, Hamburg, DE 20095') is None   # German postcode, not DE's 197-199
    assert zip_state('Rabat, MA 10000') is None                          # Moroccan, not MA's 010-027
    assert zip_state('Politecnico, Milano, MI 20133') is None            # Italian province, not MI's 480-499
    assert zip_state('Bangalore, IN 560012') is None                     # six digits
    assert zip_state('NCI SPORE in Prostate Cancer (P50 CA92629') is None  # NIH grant number
    assert zip_state('grant R01 CA 95142') is None
    assert zip_state('Boston, MA 102115') is None


def test_rules_in_cell():
    c = cell()
    assert "WHERE u.zip = '' AND u.city <> '' AND (n.code NOT IN ('GA', 'WA') OR g.code IS NOT NULL)" in c
    assert 'JOIN us_gaz g ON g.city = u.city' in c  # every no-ZIP code needs a city seen with that state's ZIP
    assert 'THEN u.zcity END) AS city' in c  # a city only from 'City, ST 12345', never 'Dept, City ST 12345'
    assert 'TRY_CAST(SUBSTR(u.zip, 1, 3) AS INT)' in c
    assert "AND NOT (a.code IS NULL AND g.code = 'CA' AND u.city IN ('ontario', 'canada'))" in c  # CA = Canada too
    assert c.rstrip().endswith("FROM us LEFT ANTI JOIN best b ON b.r = us.r")  # a country name always wins


if __name__ == '__main__':
    for k, f in list(globals().items()):
        if k.startswith('test_'):
            f()
            print('ok', k)
