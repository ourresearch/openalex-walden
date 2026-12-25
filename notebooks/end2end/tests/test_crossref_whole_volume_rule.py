#!/usr/bin/env python3
"""Offline checks for oxjob #4018 (ZD 30991): a Crossref record typed book, edited-book, monograph or book-set (a whole
volume) is typed book by CreateLocationsWithTypes where a conference series-name rule would have typed it
conference-paper (LNCS, CCIS, ACS Symposium Series, IFMBE Proceedings ...). Three guards in the scored CASE, each with its
rule-name twin, each placed right before the conference rules it shadows. No warehouse, no network.

The SQL is read from the notebook itself, so the cell and these checks can't drift apart: a series name added to one of
the conference lists below and not to its guard fails test_guards_cover_their_lists.

Run from any directory: python3 notebooks/end2end/tests/test_crossref_whole_volume_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateLocationsWithTypes.ipynb'
CELL = next(s for s in (''.join(c['source']) for c in json.loads(NB.read_text())['cells'])
            if 'CREATE OR REPLACE TABLE openalex.works.locations_w_types' in s)
LINES = CELL.split('\n')

FEATURE = "(f_prov = 'crossref' AND f_raw IN ('book', 'edited-book', 'monograph', 'book-set')) AS f_crvol,"
RULE = "THEN '#4018: Crossref whole volume in a conference series -> book'"
FIRST = "      WHEN f_src IN ('acta horticulturae', 'ecs transactions', 'iceri proceedings', 'ifac proceedings volumes', 'materials today proceedings', 'procedia engineering') THEN"
SECOND = "      WHEN f_src IN ('communications in computer and information science', 'energy procedia', 'lecture notes in civil engineering', 'lecture notes in computer science', 'procedia computer science') AND (f_nrefs = 0 AND f_single AND f_hasabs) THEN"
THIRD = "      WHEN f_sc LIKE '%conference%' AND (f_nrefs = 0 AND f_single AND f_hasabs) THEN"


def hits(sub):
    return [i for i, l in enumerate(LINES) if sub in l]


def guards():
    return [i for i, l in enumerate(LINES) if l.lstrip().startswith('WHEN f_crvol AND')]


def test_feature_once_in_feat2():
    [i] = hits(FEATURE)
    feat2 = hits('feat2 AS (')[0]
    assert feat2 < i < feat2 + 5


def test_three_guards_per_case():
    g = guards()
    assert len(g) == 6
    assert sum(LINES[i].rstrip().endswith("THEN 'book'") for i in g) == 3
    assert sum(RULE in LINES[i] for i in g) == 3


def test_guard_sits_right_before_its_rules():
    """Each guard is the last non-comment line before the first rule of its group, in both CASEs, so it moves only rows
    one of those conference rules would have typed."""
    for anchor in (FIRST, SECOND, THIRD):
        found = hits(anchor)
        assert len(found) == 2, anchor
        for a in found:
            j = a - 1
            while LINES[j].strip().startswith('--'):
                j -= 1
            assert LINES[j].lstrip().startswith('WHEN f_crvol AND'), (anchor, LINES[j])


def test_twins_match():
    g = guards()
    type_conds = [LINES[i].split(' THEN ')[0].strip() for i in g if LINES[i].rstrip().endswith("THEN 'book'")]
    rule_conds = [LINES[i].split(' THEN ')[0].strip() for i in g if RULE in LINES[i]]
    assert type_conds == rule_conds


def _type_case():
    start = hits('scored AS (')[0]
    end = hits('AS cascade_type,')[0]
    return start, end


def _names(line):
    m = re.search(r"f_src IN \(([^)]*)\)", line)
    return set(re.findall(r"'((?:[^'\\]|\\.)*)'", m.group(1))) if m else set()


def _substrings(line):
    return set(re.findall(r"f_src LIKE '%([^%']+)%'", line))


def test_guards_cover_their_lists():
    """Every series name a conference-paper rule in a guard's group names is in that guard's condition."""
    start, end = _type_case()
    g = [i for i in guards() if start < i < end]
    assert len(g) == 3
    groups = [(g[0], hits(SECOND)[0]), (g[1], hits(THIRD)[0]), (g[2], None)]
    for gi, stop in groups:
        guard = LINES[gi]
        j = gi + 1
        while j < end and (stop is None or j < stop):
            line = LINES[j]
            if line.rstrip().endswith("THEN 'conference-paper'") and ('f_src' in line or 'f_sc' in line or 'f_cont' in line):
                for name in _names(line):
                    assert f"'{name}'" in guard, (name, line)
                for sub in _substrings(line):
                    assert sub in guard, (sub, line)
                for sub in re.findall(r"f_sc LIKE '%([^%']+)%'", line):
                    assert sub in guard, (sub, line)
            if stop is None and "f_sc LIKE '%workshop%' THEN 'conference-paper'" in line:
                break
            j += 1


def test_chapters_and_papers_untouched():
    for i in guards():
        assert 'book-chapter' not in LINES[i] and 'proceedings-article' not in LINES[i]


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
