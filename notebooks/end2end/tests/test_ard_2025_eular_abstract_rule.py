#!/usr/bin/env python3
"""Offline checks for oxjob #4431 (ZD 31803): the EULAR 2025 congress abstracts in Annals of the Rheumatic Diseases.

1. CreateWorksBase types the 2025 abstract DOI block (10.1016/j.ard.2025.05.024-05.1022 and 06.005-06.2090)
   conference-abstract, from article, review, conference-paper or editorial, never over a type curation, and is_paratext
   leaves the same DOIs out of its rdt term so type and is_paratext agree.
2. CreateLocationsWithTypes' title-code rule accepts EULAR's '-HPR' / '-PARE' suffix on a session code
   ('OP0114-HPR ...'), in its type CASE and its label CASE alike.

The SQL is read from the notebooks themselves, so the cells and these checks can't drift apart. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_ard_2025_eular_abstract_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]


def _cells(name):
    return '\n'.join(''.join(c['source']) for c in json.loads((HERE / name).read_text())['cells'])


CWB = _cells('CreateWorksBase.ipynb')
CLWT = _cells('CreateLocationsWithTypes.ipynb')

BLOCK = (r"^10\.1016/j\.ard\.2025\.(05\.(02[4-9]|0[3-9][0-9]|[1-9][0-9]{2}|10[01][0-9]|102[0-2])"
         r"|06\.(00[5-9]|0[1-9][0-9]|[1-9][0-9]{2}|1[0-9]{3}|20[0-8][0-9]|2090))$")  # what the literal hands RLIKE
SQL_RX = "'" + BLOCK.replace('\\', '\\\\') + "'"  # as written in the cell (a Spark SQL literal)
WHEN = ("WHEN s.type IN ('article', 'review', 'conference-paper', 'editorial') AND ctc.ctc_work_id IS NULL\n"
        "           AND lower(s.raw_best_doi) RLIKE " + SQL_RX + "\n      THEN 'conference-abstract'")


def test_when_is_in_the_type_case_once():
    assert CWB.count(WHEN) == 1


def test_when_sits_after_the_eular_line_and_before_the_frontiers_and_osf_lines():
    i = CWB.index(WHEN)
    eular = CWB.index("RLIKE '^10\\\\.1136/annrheumdis-[0-9]{4}-eular")
    frontiers = CWB.index("RLIKE '^10\\\\.3389/conf\\\\.")
    osf = CWB.index("WHEN rdt.platform = 'osf-record-types'")
    assert eular < i < frontiers < osf < CWB.index('END AS type,', i)


def test_paratext_letter_erratum_are_left_alone():
    from_list = re.search(r"WHEN s\.type IN \(([^)]*)\)", WHEN).group(1)
    types = [t.strip().strip("'") for t in from_list.split(',')]
    for t in ('paratext', 'letter', 'erratum', 'conference-abstract'):
        assert t not in types, t


def test_is_paratext_rdt_term_leaves_the_block_out():
    start = CWB.index('AS is_paratext,')
    term = CWB[CWB.rindex("(s.type = 'paratext' OR", 0, start):start]
    assert "AND NOT LOWER(COALESCE(s.raw_best_doi, '')) RLIKE " + SQL_RX in term


def test_block_on_real_and_edge_dois():
    inside = ['10.1016/j.ard.2025.05.024', '10.1016/j.ard.2025.05.136', '10.1016/j.ard.2025.05.488', '10.1016/j.ard.2025.05.999',
              '10.1016/j.ard.2025.05.1000', '10.1016/j.ard.2025.05.1022', '10.1016/j.ard.2025.06.005', '10.1016/j.ard.2025.06.087',
              '10.1016/j.ard.2025.06.165', '10.1016/j.ard.2025.06.839', '10.1016/j.ard.2025.06.1632', '10.1016/j.ard.2025.06.2090']
    for d in inside:
        assert re.search(BLOCK, d), d
    outside = ['10.1016/j.ard.2025.05.003', '10.1016/j.ard.2025.05.010', '10.1016/j.ard.2025.05.023',  # research articles
               '10.1016/j.ard.2025.05.1023', '10.1016/j.ard.2025.06.004', '10.1016/j.ard.2025.06.2091',
               '10.1016/j.ard.2025.06.2125', '10.1016/j.ard.2025.06.2127',                            # editorial, letter
               '10.1016/j.ard.2025.04.136', '10.1016/j.ard.2025.07.008', '10.1016/j.ard.2026.05.136',
               '10.1016/j.ard.2025.05.136a', 'https://doi.org/10.1016/j.ard.2025.05.136']
    for d in outside:
        assert not re.search(BLOCK, d), d


def _title_code_rules():
    rules = [l for l in CLWT.split('\n') if "AND f_nrefs = 0 AND NOT f_notabstract" in l and l.lstrip().startswith('WHEN f_title RLIKE')]
    assert len(rules) == 2, len(rules)  # type CASE and label CASE
    return rules


def test_title_code_rule_takes_the_suffix_in_both_cases():
    for r in _title_code_rules():
        assert r.count('(-(hpr|pare))?') == 1, r
        assert r.count('(-(HPR|PARE))?') == 2, r
    a, b = _title_code_rules()
    assert a.split(' THEN ')[0] == b.split(' THEN ')[0]  # the two copies test the same thing


def test_title_code_rule_on_real_titles():
    r = _title_code_rules()[0]
    lower = re.search(r"f_title RLIKE '([^']*)'", r).group(1).replace('\\\\', '\\').replace(r'\p{Z}', r'\u2000-\u200b\u00a0\u3000\u202f\u205f ')
    raw1 = re.search(r"\(\(f_title_raw RLIKE '([^']*)'", r).group(1).replace('\\\\', '\\').replace(r'\p{Z}', r'\u2000-\u200b\u00a0\u3000\u202f\u205f ')
    for t in ['OP0114-HPR\u2005HEALTHCARE PROFESSIONALS\' PERCEPTIONS', 'POS0808-PARE A GENERATIVE AI-POWERED CHATBOT',
              'POS1495-HPR TRENDS IN WORK PARTICIPATION', 'ABS1232-PARE PATIENT EMPOWERMENT SESIONS', 'OP0005 PLAIN CODE']:
        assert re.search(lower, t.lower()), t
        assert re.search(raw1, t), t
    for t in ['OP0114-HPRX SOMETHING', 'AZD1163, a First-in-Class antibody', 'OP0114-ABC SOMETHING']:  # CD-19 etc.: the rule's own NOT guard
        assert not (re.search(lower, t.lower()) and re.search(raw1, t)), t


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
