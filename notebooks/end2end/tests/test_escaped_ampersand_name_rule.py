#!/usr/bin/env python3
"""Offline checks for oxjob #2965 (ZD 26648): a location whose container name is HTML-escaped ('Exploration of Asthma
&amp; Allergy') takes the journal the final display-name fallback would give the unescaped name
(CreateLocationsWithSources, cell 'Escaped-ampersand names'). No warehouse, no network.

The cell's SQL is read from the notebook itself, so the cell and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_escaped_ampersand_name_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateLocationsWithSources.ipynb'
CELLS = [''.join(c['source']) for c in json.loads(NB.read_text())['cells']]
FALLBACK = next(c for c in CELLS if c.startswith('WITH final_display_name_fallback_sources AS'))
CELL = next(c for c in CELLS if c.startswith('-- Escaped-ampersand names'))
MERGED = next(c for c in CELLS if c.startswith('-- Merged-name tier'))


def book_guard(sql):
    return re.search(r"LOWER\(target\.raw_type\) IN \((.*?)\)\s*OR", sql, re.S).group(1).split()


def excluded_ids(sql):
    block = re.search(r"WHERE id NOT IN \((.*?)\)\s*QUALIFY", sql, re.S).group(1)
    return set(int(x) for x in re.findall(r'\b\d{6,}\b', block))


def fold(name):
    """The cell's decode: '&amp;' at any depth read as '&' (REGEXP_REPLACE(source_name, '&(amp;)+', '&'))."""
    rx = re.search(r"REGEXP_REPLACE\(target\.source_name, '([^']*)', '&'\)", CELL).group(1)
    return re.sub(rx, '&', name)


def normalize(name):
    """LOWER(REGEXP_REPLACE(x, '[^\\p{L}\\p{N}]', '')): letters and digits only, lower case."""
    return ''.join(ch for ch in name if ch.isalpha() or ch.isnumeric()).lower()


def test_runs_right_after_the_fallback_and_before_the_merged_name_tier():
    assert CELLS.index(FALLBACK) < CELLS.index(CELL) < CELLS.index(MERGED)


def test_fills_null_sources_only_and_sets_only_the_source():
    assert 'ON target.source_id IS NULL' in CELL
    assert "AND target.source_name LIKE '%&amp;%'" in CELL
    assert re.search(r'WHEN MATCHED THEN\s+UPDATE SET target\.source_id = source\.source_id;\s*$', CELL)
    sql = '\n'.join(line.split('--')[0] for line in CELL.split('\n'))  # the SQL without its comments
    assert 'WHEN NOT MATCHED' not in sql and 'DELETE' not in sql.upper()


def test_same_rule_as_the_fallback():
    # the same unique normalized display name, the same excluded sources, the same book guard
    norm = "LOWER(REGEXP_REPLACE(display_name, '[^\\\\p{L}\\\\p{N}]', ''))"
    assert norm in FALLBACK and norm in CELL
    assert 'QUALIFY name_count = 1' in CELL
    assert excluded_ids(CELL) == excluded_ids(FALLBACK) and len(excluded_ids(CELL)) == 10
    assert book_guard(CELL) == book_guard(FALLBACK)
    # uniqueness is decided over every source, the journal filter comes after it
    assert "USING (SELECT * FROM escaped_name_fallback_sources WHERE type = 'journal') AS source" in CELL


def test_issn_guards():
    assert ("NOT exists(target.ids, i -> lower(i.namespace) LIKE '%issn%' AND NOT COALESCE(array_contains(source.issns, "
            "i.id), FALSE))") in CELL
    assert "AND (COALESCE(size(source.issns), 0) > 0 OR LOWER(target.raw_type) = 'journal-article')" in CELL


def test_decoded_name_matches_the_journal():
    pairs = [
        ('Exploration of Asthma &amp; Allergy', 'Exploration of Asthma & Allergy'),
        ('college &amp; research libraries news', 'College & Research Libraries News'),
        ('Journal of Clinical &amp;amp; Experimental Cardiology', 'Journal of Clinical & Experimental Cardiology'),
        ('Izvestia: Herzen University Journal of Humanities &amp; Sciences',
         'Izvestia Herzen University Journal of Humanities & Sciences'),
    ]
    for raw, display in pairs:
        assert normalize(raw) != normalize(display), raw  # what the fallback compares: no match
        assert normalize(fold(raw)) == normalize(display), raw  # what this cell compares


def test_decode_keeps_other_text():
    assert fold('R&amp;D Statistics') == 'R&D Statistics'
    assert fold('Tips &amp;amp;amp; Tricks') == 'Tips & Tricks'
    assert fold('Ampère &amp; Amplifiers') == 'Ampère & Amplifiers'
    assert fold('A &amp B') == 'A &amp B'  # no semicolon, not an escape: left as it is


if __name__ == '__main__':
    for name, f in list(globals().items()):
        if name.startswith('test_') and callable(f):
            f()
            print('ok', name)
