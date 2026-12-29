#!/usr/bin/env python3
"""Offline checks for oxjob #1722 (29 Dec 2026): CreateLocationsWithTypes follows the type a record states for itself.
Reads the SQL from the notebook. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_stated_type_rules.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateLocationsWithTypes.ipynb'
CELL = next(s for s in (''.join(c['source']) for c in json.loads(NB.read_text())['cells'])
            if 'CREATE OR REPLACE TABLE openalex.works.locations_w_types' in s)
TYPE_CASE, RULE_CASE = CELL[CELL.index('scored AS ('):].split('AS cascade_type,', 1)


def conditions(case):
    """Each one-line WHEN's condition, in order."""
    return [m.group(1) for m in re.finditer(r"^      WHEN (.*) THEN '(?:[^'\\]|\\.|'')*'(?:  --.*)?$", case, re.M)]


def pattern(marker):
    [rx] = set(re.findall(marker + r" RLIKE '([^']+)'", CELL))
    return re.compile(rx)


def test_new_rules_are_twins():
    new = re.findall(r"^      WHEN (.*) THEN '#1722: ", RULE_CASE, re.M)
    assert len(new) == 6
    types = conditions(TYPE_CASE)
    for cond in new:
        assert types.count(cond) == 1, cond


def test_book_part_types():
    rx = pattern(r"f_rawnorm IN \('chapter','bookpart'\) OR f_raw")
    for raw in ('inbook', 'part of book', 'part of book or chapter of book', 'chapter, part of book', 'chapter in book',
                'part/ chapter of book', 'info:eu-repo/semantics/inbook'):
        assert rx.search(raw), raw
    for raw in ('info:eu-repo/semantics/book', 'ebook', 'textbook', 'edited book', 'handbook', 'text::book', 'artist book'):
        assert not rx.search(raw), raw


def test_stated_types_that_rule_out_an_abstract():
    rx = re.compile(re.search(r"\(f_raw RLIKE '([^']+)'\s+OR \(f_prov", CELL).group(1))
    for raw in ('preprint', 'report', 'software', 'dataset', 'book-chapter', 'other', 'info:eu-repo/semantics/other', 'exam paper'):
        assert rx.search(raw), raw
    for raw in ('', 'text', 'journal-article', 'article', 'proceedings-article', 'info:eu-repo/semantics/conferenceobject', 'poster'):
        assert not rx.search(raw), raw


def test_author_response_titles():
    rx = re.compile(re.search(r"f_title RLIKE '(\^author response[^']+)'", CELL).group(1))
    for t in ('author response', 'author response: sporadic late-onset nemaline myopathy', 'author response to: comment on'):
        assert rx.search(t), t
    for t in ('author response of: increasing the worry', 'author responses in open review'):  # PCI review files; a paper
        assert not rx.search(t), t


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
