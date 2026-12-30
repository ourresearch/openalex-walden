#!/usr/bin/env python3
"""Offline checks for oxjob #3428: a work whose DOI has a J-STAGE prefix serves no issue where the issue set_fields
chose is zeros only ('0', '00'). J-STAGE files an article with no issue under issue 0 and prints none; the societies
deposit that 0 at Crossref. No warehouse, no network.

The rule's condition and prefix list are read from CreateWorksBase itself and modelled here, so the notebook and these
checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_jstage_issue_zero_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateWorksBase.ipynb'


def cell():
    return next(src for src in (''.join(c['source']) for c in json.loads(NB.read_text())['cells'])
                if 'oxjob #3428: J-STAGE prints no issue' in src)


def issue_expr(src):
    """The whole `... AS issue,` expression of set_fields, from the curation IF to its alias."""
    start = src.index("      IF(array_contains(wcf.wcf_curated_fields, 'biblio.issue'), wcf.wcf_biblio_issue,\n        IF(TRIM(bib_issue)")
    end = src.index(' AS issue,', start)
    return src[start:end]


SRC = cell()
EXPR = issue_expr(SRC)
PREFIXES = re.findall(r"'(10\.[0-9]+)'", EXPR[EXPR.index('SUBSTRING_INDEX'):])


def serve_issue(bib_issue, raw_best_doi, curated=None, bib_volume='1', repo_volumes=(), repo_issues=()):
    """The set_fields issue expression, modelled: a curation wins (curated = (value,) for a replace or a remove's
    (None,)); then a J-STAGE DOI's zero issue is NULL; else the record's issue, else the repository citations' one
    issue beside their one volume when no record gives a volume."""
    if curated is not None:
        return curated[0]
    if (bib_issue is not None and bib_issue.strip() != '' and bib_issue.strip().replace('0', '') == ''
            and raw_best_doi is not None and raw_best_doi.lower().split('/', 1)[0] in PREFIXES):
        return None
    if bib_issue is not None:
        return bib_issue
    if bib_volume is None and len(repo_volumes) == 1 and len(repo_issues) == 1:
        return repo_issues[0]
    return None


def test_shape():
    # the zero test and the prefix test sit inside the curation IF, before the COALESCE, and return NULL
    assert "IF(TRIM(bib_issue) <> '' AND REPLACE(TRIM(bib_issue), '0', '') = ''" in EXPR
    assert "AND SUBSTRING_INDEX(LOWER(raw_best_doi), '/', 1) IN (" in EXPR
    assert re.search(r"\),\n\s*NULL,\n\s*COALESCE\(bib_issue,", EXPR)
    assert EXPR.index('wcf.wcf_biblio_issue') < EXPR.index('TRIM(bib_issue)') < EXPR.index('COALESCE(bib_issue')
    # parentheses balance: the new IF's ')' is added at the end of the expression
    assert EXPR.count('(') == EXPR.count(')')
    assert EXPR.rstrip().endswith('GET(repo_source_issues, 0), NULL))))')


def test_prefix_list():
    assert len(PREFIXES) == 62 and len(set(PREFIXES)) == 62
    for p in ('10.1299', '10.4992', '10.3130', '10.1254', '10.2151', '10.56646'):
        assert p in PREFIXES, p
    # publishers that print or may print a real number stay out: RSC, EKB, ScopeMed, Springer, eScholarship, and
    # J-STAGE-hosted prefixes with under 95% of their zero-issue works on J-STAGE (City Planning Institute 10.11361)
    for p in ('10.1039', '10.21608', '10.5455', '10.1007', '10.5070', '10.11361', '10.28937', '10.16943'):
        assert p not in PREFIXES, p


def test_jstage_zero_issue_goes_null():
    assert serve_issue('0', '10.1299/jsmetld.2017.26.2009') is None          # JSME: page prints "2017.26 巻 (2017)"
    assert serve_issue('00', '10.4992/jjpsy.85.13219') is None
    assert serve_issue(' 0 ', '10.1254/jpssuppl.96.0_1-b-p-007') is None
    assert serve_issue('0', '10.1299/JSMEMECJ.2016.J0510104') is None        # upper-case DOI


def test_no_other_value_takes_its_place():
    # no repository issue fills a nulled J-STAGE zero, even when the repository citations give one
    assert serve_issue('0', '10.1299/x', bib_volume=None, repo_volumes=('2014',), repo_issues=('22',)) is None


def test_everything_else_unchanged():
    assert serve_issue('3', '10.1299/x') == '3'                               # a real J-STAGE issue
    assert serve_issue('10', '10.4992/x') == '10'
    assert serve_issue('0', '10.21608/x') == '0'                              # EKB: served as before
    assert serve_issue('0', '10.1039/c39910001242') == '0'                    # RSC: served as before
    assert serve_issue('0', '10.5070/c770020956') == '0'                      # eScholarship prints "Issue 0"
    assert serve_issue('0', None) == '0'                                      # no DOI
    assert serve_issue('0', '10.12990/x') == '0'                              # a prefix that only starts like one
    assert serve_issue(None, '10.1299/x') is None
    assert serve_issue('', '10.1299/x') == ''
    assert serve_issue(None, '10.1299/x', bib_volume=None, repo_volumes=('5',), repo_issues=('2',)) == '2'


def test_curation_wins():
    assert serve_issue('0', '10.1299/x', curated=('0',)) == '0'
    assert serve_issue('0', '10.1299/x', curated=('4',)) == '4'
    assert serve_issue('2', '10.1299/x', curated=(None,)) is None


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
