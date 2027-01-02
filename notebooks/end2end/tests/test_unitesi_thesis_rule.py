#!/usr/bin/env python3
"""Offline checks for oxjob #4570 (ZD 31992): every record of Ca' Foscari Venezia's thesis repository UNItesi
(OAI ids oai:unitesi.unive.it:20.500.14247/<n>, oai_dc with no dc:type) is typed dissertation by CreateLocationsWithTypes
(the scored CASE and its rule-name twin), and Repo.py dates it by its degree session (the dc:relation that is a date), as
Padua's thesis repository (#2939, same CINECA platform). No warehouse, no network.

The SQL is read from the notebooks themselves, so the cells and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_unitesi_thesis_rule.py   (also collected by pytest)
"""
import json
import re
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
NB = ROOT / 'notebooks' / 'end2end' / 'CreateLocationsWithTypes.ipynb'
REPO = ROOT / 'notebooks' / 'ingest' / 'Repo.py'
CELL = next(s for s in (''.join(c['source']) for c in json.loads(NB.read_text())['cells'])
            if 'CREATE OR REPLACE TABLE openalex.works.locations_w_types' in s)
LINES = CELL.split('\n')

COND = ("WHEN f_prov IN ('repo', 'repo_backfill') AND f_raw = '' "
        "AND work_id RLIKE '~oai:unitesi[.]unive[.]it:20[.]500[.]14247/[0-9]+$'")
TYPE_WHEN = COND + " THEN 'dissertation'"
RULE_WHEN = COND + " THEN '#4570: Ca Foscari UNItesi thesis record -> dissertation'"
DUQ = ("WHEN f_prov IN ('repo', 'repo_backfill') AND f_raw IN ('', 'text') "
       "AND work_id RLIKE '~oai:dsc[.]duq[.]edu:etd-[0-9]+$'")


def idx(sub, start=0):
    for i in range(start, len(LINES)):
        if sub in LINES[i]:
            return i
    raise AssertionError(f'not found after line {start}: {sub}')


def test_one_when_per_case():
    assert sum(TYPE_WHEN in l for l in LINES) == 1
    assert sum(RULE_WHEN in l for l in LINES) == 1


def test_type_case_order():
    """The type WHEN sits right after Duquesne's thesis line (Padua's is just above it) and ahead of the title rules and
    the raw-type map's article default."""
    duq = idx(DUQ + " THEN 'dissertation'")
    uni = idx(TYPE_WHEN, duq)
    review_title = idx("f_title LIKE '%meta-analysis of%') THEN 'review'", duq)
    assert duq < uni < review_title
    assert all(l.strip().startswith('--') for l in LINES[duq + 1:uni])


def test_rule_case_twin_order():
    duq = idx(DUQ + " THEN '#3509: Duquesne Scholarship Collection ETD record -> dissertation'")
    uni = idx(RULE_WHEN, duq)
    assert uni == duq + 1


PATTERN = re.search(r"work_id RLIKE '([^']+)'", TYPE_WHEN).group(1)


def test_id_pattern():
    work_id = lambda nid: '~'.join(('repo', 'pmh', nid))  # concat_ws('~', provenance, native_id_namespace, native_id)
    hit = lambda nid: re.search(PATTERN, work_id(nid))
    assert hit('oai:unitesi.unive.it:20.500.14247/15781')  # ZD 31992's thesis
    assert hit('oai:unitesi.unive.it:20.500.14247/1')
    assert not hit('oai:unitesi.unive.it:20.500.14247/15781x')
    assert not hit('oai:unitesi.unive.it:10579/6835')  # the old DSpace handle prefix
    assert not hit('oai:iris.unive.it:10278/5000000')  # ARCA, Ca' Foscari's research repository, keeps its own types
    assert not hit('oai:unitesiXuniveXit:20.500.14247/1')
    assert not hit('oai:other.it:oai:unitesi.unive.it:20.500.14247/1')  # anchored on the work_id separator


# Repo.py: the degree session joins dc:date for UNItesi records, so the earliest (the session) wins.
DATE_CASE = "CASE WHEN native_id LIKE 'oai:thesis.unipd.it:%' OR native_id LIKE 'oai:unitesi.unive.it:%'"
SESSION = r'^(19|20)[0-9]{2}(-[0-9]{2}-[0-9]{2})?$'  # the RLIKE in Repo.py


def test_repo_date_case():
    src = REPO.read_text()
    assert src.count(DATE_CASE) == 1
    assert "x -> trim(x) RLIKE '^(19|20)[0-9]{2}(-[0-9]{2}-[0-9]{2})?$'" in src


def _published(native_id, dc_date, dc_relation):
    """The Repo.py published_date expression, in Python (array_min over dc:date + the session for these feeds)."""
    vals = list(dc_date)
    if native_id.startswith('oai:thesis.unipd.it:') or native_id.startswith('oai:unitesi.unive.it:'):
        vals += [x.strip() for x in dc_relation if re.match(SESSION, x.strip())]
    ds = [date.fromisoformat(v[:10]) if len(v) >= 10 else date(int(v[:4]), 1, 1) for v in vals]
    return min(d for d in ds if d.year >= 1900)


def test_zd31992_example_date():
    # oai:unitesi.unive.it:20.500.14247/15781 as the feed served it on 1 Jan 2027
    rel = ['2022-10-27', 'Economia e finanza', 'Dipartimento di Economia']
    dates = ['2023-02-22T11:17:25Z', '2024-09-20T13:23:46Z']
    assert _published('oai:unitesi.unive.it:20.500.14247/15781', dates, rel) == date(2022, 10, 27)
    assert _published('oai:iris.unive.it:10278/1', dates, rel) == date(2023, 2, 22)  # other feeds: unchanged


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
