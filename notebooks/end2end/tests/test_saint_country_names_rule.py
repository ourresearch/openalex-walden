#!/usr/bin/env python3
"""Offline checks for oxjob #3612: CreateWorkAuthorshipsPrep's affiliation_string_countries cell reads the 'St.' and
'St' forms of Saint Kitts and Nevis, Saint Lucia and Saint Vincent and the Grenadines like the 'Saint' forms, and gives
no LC to a 'St Lucia' that is the University of Queensland's suburb of Brisbane. This mirrors the cell's last-segment
read (split, clean, candidates, guards) in Python with the cell's own names list and LC guard. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_saint_country_names_rule.py   (also collected by pytest)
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
    """A Spark SQL string literal's text as the regex engine sees it ('\\\\b' in the notebook -> \\b)."""
    return s.replace('\\\\', '\\')


def names():
    block = re.search(r'WITH names AS \(\s*SELECT \* FROM VALUES(.*?)AS n\(cc, name\)', cell(), re.S)
    assert block, 'names block not found'
    pairs = re.findall(r"\('([A-Z]{2})', '((?:[^'\\]|\\.)*)'\)", block.group(1))
    return {n.replace("\\'", "'"): cc for cc, n in pairs}


def lc_guard():
    return lit(re.search(r"AND NOT \(n\.cc = 'LC' AND c\.r RLIKE '([^']+)'\)", cell()).group(1))


FOLD = str.maketrans('àáâãäåāăąçćčďèéêëēėęěìíîïīįñńňòóôõöōőùúûüūůűųýÿžźżšśşťţłđ',
                     'aaaaaaaaacccdeeeeeeeeiiiiiinnnooooooouuuuuuuuyyzzzsssttld')


def clean(x):
    x = x.lower().translate(FOLD)
    x = re.sub(r'\b[a-z]{0,2}-?\d([\d\- ]*\d)?[a-z]{0,2}\b', ' ', x)
    x = re.sub(r"[^a-z'. -]", ' ', x)
    return re.sub(r'\s+', ' ', x).strip(' .-')


PREV_STOP = {'new', 'nuevo', 'nouveau', 'nouvelle', 'nova', 'nueva', 'south', 'north', 'east', 'west', 'baja', 'upper',
             'lower', 'central', 'inner', 'in', 'en', 'no', 'em', 'na', 'di', 'im', 'au', 'aux', 'dans', 'und', 'et',
             'and', 'from', 'von', 'with'}
TAIL_STOP = {'jordan', 'chad', 'guinea', 'mali', 'israel', 'reunion', 'saint martin'}


def country(r, nm=None, guard=None):
    """The cell's country name match for one string (before the China / France territory steps), or None."""
    nm = nm if nm is not None else names()
    guard = guard if guard is not None else lc_guard()
    parts = [p for p in re.split(r'[,;|\n\r()\[\]]', r) if p.strip()]
    if not parts:
        return None
    sg = clean(parts[-1])
    w = [x for x in sg.replace('.', ' ').split(' ') if x]
    cands = [(100, sg, None), (99, sg.replace('.', '').strip(), None)]
    cands += [(k, ' '.join(w[-k:]), w[-k - 1] if k + 1 <= len(w) else None) for k in range(1, 6) if k < len(w)]
    hits = []
    for k, tail, prev in cands:
        cc = nm.get(tail)
        if not cc:
            continue
        if cc == 'LC' and re.search(guard, r, re.I):
            continue
        if k >= 99 or ((len(tail) >= 4 or tail in ('usa', 'uae', 'prc')) and tail not in TAIL_STOP
                       and (prev or '') not in PREV_STOP):
            hits.append((k, cc))
    return max(hits)[1] if hits else None


def test_ticket_examples():
    # ZD 29722's two examples (W2043726491 seat 1, W2005599794 seats 1, 4, 5) and the 'Saint' form that already read
    assert country('Creative Solutions Inc., Castries, St. Lucia') == 'LC'
    assert country('All Saints University, College of Medicine, Kingstown, St. Vincent and the Grenadines') == 'VC'
    assert country('Medicine, Milton Cato Memorial Hospital, Kingstown, Saint Vincent and The Grenadines') == 'VC'
    assert country('National Council on Drug Abuse Prevention, Basseterre, St Kitts and Nevis') == 'KN'


def test_st_forms():
    assert country('Ministry of Health, St. Kitts and Nevis') == 'KN'
    assert country('Ortho-Research Centre, St. Kitts & Nevis') == 'KN'
    assert country('St. Kitts-Nevis National Council on Drug Abuse Prevention Secretariat, Basseterre, St. Kitts-Nevis') == 'KN'
    assert country('International University of Health Sciences, Basseterre, St. Kitts') == 'KN'
    assert country('Veterinary services, Basseterre, Saint Kitts') == 'KN'
    assert country('Federation of Saint Christopher and Nevis') == 'KN'
    assert country('Victoria Hospital  Castries St. Lucia') == 'LC'
    assert country('Sandals Grande St Lucian Resort & Spa, Castries, St Lucia') == 'LC'
    assert country('St. Lucia') == 'LC'
    assert country('Forestry Department, Kingstown, St Vincent & the Grenadines') == 'VC'
    assert country('Saint James School of Medicine, Arnos Vale, St. Vincent & Grenadines') == 'VC'
    assert country('St. James School of Medicine, St. Vincent and Grenadines') == 'VC'
    assert country('ESaint James School of Medicine, Saint Vincent and Grenadines') == 'VC'
    assert country('Meteorological Office Kingstown, St. Vincent and the Grenadines') == 'VC'


def test_brisbane_and_natal_st_lucia_get_no_lc():
    assert country('Department of Mathematics, University of Queensland, St. Lucia') is None
    assert country('Department of Physiology and Pharmacology, University of Queensiand, St. Lucia') is None
    assert country('Brisbane St Lucia') is None
    assert country('Saint Lucia 4072') is None
    assert country('Australian Centre for Ecogenomics, School of Chemistry and Molecular Biosciences, 4072 St. Lucia,') is None
    assert country('Mathematics and Statistics, Cunningham Laboratory, St. Lucia,') is None
    assert country('Carmody road, St Lucia,') is None
    assert country('lake St Lucia ;') is None
    # the address goes on to Queensland or Australia: that name decides, as before
    assert country('The University of Queensland, St Lucia, QLD 4072, Australia') == 'AU'


def test_left_out():
    # 'St Vincent' alone is also hospitals and towns elsewhere: no country
    assert country('Sandy Bay Village, St. Vincent') is None
    assert country('Mercy St. Vincent') is None
    # Santa Lucia and S. Lucia (Italian hospitals) are not St Lucia
    assert country('IRCCS, Clinica Santa Lucia') is None
    assert country('Institute for Care and Scientific Research (IRCCS), S. Lucia') is None


def test_names_unique_and_one_country_each():
    block = re.search(r'WITH names AS \(\s*SELECT \* FROM VALUES(.*?)AS n\(cc, name\)', cell(), re.S).group(1)
    pairs = re.findall(r"\('([A-Z]{2})', '((?:[^'\\]|\\.)*)'\)", block)
    seen = {}
    for cc, n in pairs:
        assert n not in seen or seen[n] == cc, (n, cc, seen.get(n))
        assert n not in seen, f'duplicate name {n!r}'
        seen[n] = cc


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
