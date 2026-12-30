#!/usr/bin/env python3
"""Offline checks for oxjob #3509: every record of the Duquesne Scholarship Collection's OAI-PMH set publication:etd
(OAI ids oai:dsc.duq.edu:etd-<n>, dc:type 'text' only) is typed dissertation by CreateLocationsWithTypes, records
harvested later too (the scored CASE and its rule-name twin). No warehouse, no network.

The SQL is read from the notebook itself, so the cell and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_duquesne_etd_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateLocationsWithTypes.ipynb'
CELL = next(s for s in (''.join(c['source']) for c in json.loads(NB.read_text())['cells'])
            if 'CREATE OR REPLACE TABLE openalex.works.locations_w_types' in s)
LINES = CELL.split('\n')

COND = ("WHEN f_prov IN ('repo', 'repo_backfill') AND f_raw IN ('', 'text') "
        "AND work_id RLIKE '~oai:dsc[.]duq[.]edu:etd-[0-9]+$'")
TYPE_WHEN = COND + " THEN 'dissertation'"
RULE_WHEN = COND + " THEN '#3509: Duquesne Scholarship Collection ETD record -> dissertation'"
PADUA = "work_id RLIKE '~oai:thesis[.]unipd[.]it:20[.]500[.]12608/[0-9]+$'"


def idx(sub, start=0):
    for i in range(start, len(LINES)):
        if sub in LINES[i]:
            return i
    raise AssertionError(f'not found after line {start}: {sub}')


def test_one_when_per_case():
    assert sum(TYPE_WHEN in l for l in LINES) == 1
    assert sum(RULE_WHEN in l for l in LINES) == 1


def test_type_case_order():
    """The type WHEN sits right after Padua's thesis line and ahead of the title rules (a meta-analysis thesis read review)
    and the raw-type map's article default."""
    padua = idx(PADUA + " THEN 'dissertation'")
    duq = idx(TYPE_WHEN, padua)
    review_title = idx("f_title LIKE '%meta-analysis of%') THEN 'review'", padua)
    assert padua < duq < review_title
    assert all(l.strip().startswith('--') for l in LINES[padua + 1:duq])


def test_rule_case_twin_order():
    padua = idx(PADUA + " THEN '#2939: Padua thesis repository record -> dissertation'")
    duq = idx(RULE_WHEN, padua)
    assert duq == padua + 1


PATTERN = re.search(r"work_id RLIKE '([^']+)'", TYPE_WHEN).group(1)


class _Rx:
    @staticmethod
    def search(s):
        return re.search(PATTERN, s)


def test_id_pattern():
    rx = _Rx()
    work_id = lambda nid: '~'.join(('repo', 'pmh', nid))  # concat_ws('~', provenance, native_id_namespace, native_id)
    assert rx.search(work_id('oai:dsc.duq.edu:etd-1000'))
    assert rx.search(work_id('oai:dsc.duq.edu:etd-3550'))
    assert not rx.search(work_id('oai:dsc.duq.edu:faculty-2574'))  # faculty scholarship keeps its own type
    assert not rx.search(work_id('oai:dsc.duq.edu:dlr-12'))
    assert not rx.search(work_id('oai:dsc.duq.edu:etd-1000x'))
    assert not rx.search(work_id('oai:dscXduqXedu:etd-1000'))
    assert not rx.search(work_id('oai:other.edu:oai:dsc.duq.edu:etd-1'))  # anchored on the work_id separator


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
