#!/usr/bin/env python3
"""Offline checks for oxjob #3912 (ZD 30867): CreateWorksBase types a Frontiers event abstract (DOI
10.3389/conf.<journal>.<year>.<vol>.<n>, 2009's conf.neuro.NN.2009.NN.NNN) conference-abstract, from article, review,
editorial, letter, erratum, book-review or software-paper, never over a type curation, and is_paratext leaves the same
DOIs out of its rdt term so type and is_paratext agree. No warehouse, no network.

The SQL is read from the notebook itself, so the cell and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_frontiers_event_abstract_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
CWB = '\n'.join(''.join(c['source']) for c in json.loads((HERE / 'CreateWorksBase.ipynb').read_text())['cells'])

SQL_RX = "'^10\\\\.3389/conf\\\\.[a-z]+(\\\\.[0-9]+){3,4}$'"  # as written in the cell (a Spark SQL literal)
PY_RX = r'^10\.3389/conf\.[a-z]+(\.[0-9]+){3,4}$'  # what that literal hands RLIKE
WHEN = ("WHEN s.type IN ('article', 'review', 'editorial', 'letter', 'erratum', 'book-review', 'software-paper') "
        "AND ctc.ctc_work_id IS NULL\n           AND lower(s.raw_best_doi) RLIKE " + SQL_RX + "\n      THEN 'conference-abstract'")


def test_when_is_in_the_type_case_once():
    assert CWB.count(WHEN) == 1


def test_when_sits_after_the_eular_line_and_before_the_osf_and_preprint_lines():
    i = CWB.index(WHEN)
    eular = CWB.index("RLIKE '^10\\\\.1136/annrheumdis-[0-9]{4}-eular")
    osf = CWB.index("WHEN rdt.platform = 'osf-record-types'")
    assert eular < i < osf
    end_type = CWB.index('END AS type,', i)
    assert osf < end_type


def test_paratext_and_conference_paper_are_left_alone():
    from_list = re.search(r"WHEN s\.type IN \(([^)]*)\)", WHEN).group(1)
    types = [t.strip().strip("'") for t in from_list.split(',')]
    assert 'paratext' not in types  # is_paratext reads s.type = 'paratext': retyping it would split the two
    assert 'conference-paper' not in types  # the one such work is a repository record whose DOI resolves nowhere
    assert 'conference-abstract' not in types


def test_is_paratext_rdt_term_leaves_the_family_out():
    start = CWB.index('AS is_paratext,')
    term = CWB[CWB.rindex("(s.type = 'paratext' OR", 0, start):start]
    assert "AND NOT LOWER(COALESCE(s.raw_best_doi, '')) RLIKE " + SQL_RX in term


def test_regex_on_real_and_made_up_dois():
    family = ['10.3389/conf.fpsyg.2016.68.00118', '10.3389/conf.fpsyg.2016.68.00110', '10.3389/conf.fbioe.2016.01.00001',
              '10.3389/conf.neuro.01.2009.04.001', '10.3389/conf.fnhum.2011.207.00001', '10.3389/conf.fmars.2019.08.00077',
              '10.3389/conf.fnins.2015.91.00039', '10.3389/conf.fpsyt.2017.48.00004']
    for d in family:
        assert re.search(PY_RX, d), d
    for d in ['10.3389/fpsyg.2016.00118',            # a Frontiers article
              '10.3389/fnins.2010.00001',
              '10.3389/conf.fpsyg.2016.68',          # too few number groups
              '10.3389/conf.fpsyg.2016.68.00118.x',  # a suffix
              '10.33890/conf.fpsyg.2016.68.00118',   # another prefix
              '10.3389/confpsyg.2016.68.00118',
              'https://doi.org/10.3389/conf.fpsyg.2016.68.00118']:  # raw_best_doi carries no resolver
        assert not re.search(PY_RX, d), d


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
