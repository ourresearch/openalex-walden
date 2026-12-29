#!/usr/bin/env python3
"""Offline checks for oxjob #3363 wave 2: an AVESIS journal article or review with no source name takes the journal its
own page names in <meta name="citation_journal_title"> as its source_name (raw_source_name), names only: source_id stays
the repository (CreateLocationsMappedInputs cell openalex.works.avesis_journal_names; the CreateLocationsMapped rebuild
fills source_name from journal_out). No warehouse, no network.

The cell's regexes are read from the notebook itself and run here with Python's re (Java's \\p{L} and \\x{00A0} written
the Python way), so the cell and these checks can't drift apart. The tag cases are real AVESIS pages (12 Dec 2026).

Run from any directory: python3 notebooks/end2end/tests/test_avesis_journal_name_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
INPUTS = HERE / 'CreateLocationsMappedInputs.ipynb'
MAPPED = HERE / 'CreateLocationsMapped.ipynb'
TABLE = 'openalex.works.avesis_journal_names'


def cells(nb):
    return [''.join(c['source']) for c in json.loads(nb.read_text())['cells']]


CELL = next(c for c in cells(INPUTS) if 'CREATE OR REPLACE TABLE ' + TABLE in c)
REBUILD = next(c for c in cells(MAPPED) if 'CREATE OR REPLACE TABLE openalex.works.locations_mapped\n' in c)


def py(rx):
    """A SQL regex literal as Python's re reads it."""
    rx = rx.replace('\\\\', '\\')
    return rx.replace('\\p{L}', '[^\\W\\d_]').replace('\\p{N}', '\\d').replace('\\x{00A0}', '\\u00a0')


def literal(start):
    """The cell's one SQL string literal that starts with `start` (comments left out)."""
    sql = '\n'.join(line.split('--')[0] if not line.lstrip().startswith('--') else '' for line in CELL.split('\n'))
    found = [l for l in re.findall(r"'((?:[^'\\]|\\.|'')*)'", sql) if l.startswith(start)]
    assert len(found) == 1, (start, found)
    return py(found[0])


TAG_RX = literal('(?is)^<meta')
ENTITIES = [('&nbsp;', ' '), ('&quot;', '"'), ('&#39;', "'"), ('&#039;', "'"), ('&apos;', "'"), ('&lt;', '<'),
            ('&gt;', '>'), ('&amp;', '&')]


def journal(tag):
    """The cell's decoding of one citation_journal_title tag (one crawl, one tag)."""
    m = re.search(TAG_RX, tag)
    raw = m.group(1) if m else ''
    for a, b in ENTITIES:
        raw = raw.replace(a, b)
    return re.sub('[\\s ]+', ' ', raw).strip()


def test_tag_reading():
    assert journal('<meta name="citation_journal_title" content="Multiple Sclerosis Journal" />') == 'Multiple Sclerosis Journal'
    assert journal('<meta name="citation_journal_title" content="Iğdır Üniversitesi Sosyal Bilimler Dergisi">') \
        == 'Iğdır Üniversitesi Sosyal Bilimler Dergisi'
    assert journal('<meta name="citation_journal_title" content="JOURNAL OF SCIENTIFIC &amp; INDUSTRIAL RESEARCH" />') \
        == 'JOURNAL OF SCIENTIFIC & INDUSTRIAL RESEARCH'
    # AVESIS prints a name's own double quotes unescaped: the content runs to the tag's last quote
    assert journal('<meta name="citation_journal_title" content="Journal of "Applied" Sciences" />') == 'Journal of "Applied" Sciences'
    assert journal('<meta name="citation_title" content="Not a journal" />') == ''


def test_skip_reasons_and_scope():
    for reason in ("'no_page'", "'malformed_tag'", "'no_journal'", "'pages_disagree'", "'too_short'", "'too_long'",
                   "'new_tonight'", "'work_has_journal_copy'"):
        assert reason in CELL, reason
    # AVESIS journal articles and reviews with no source name only
    assert "lower(raw_type) IN ('info:eu-repo/semantics/article', 'info:eu-repo/semantics/review')" in CELL
    assert "AND nullif(trim(source_name), '') IS NULL" in CELL
    assert "landing_page_url RLIKE '^https?://avesis\\\\.[a-z0-9.-]+/publication/details/'" in CELL
    # a work that holds a journal copy is left to #2209 / #2250
    assert "JOIN openalex.sources.sources s ON s.id = l.source_id AND s.type = 'journal'" in CELL
    assert "CASE WHEN skip_reason IS NULL THEN page_journal END AS journal_out" in CELL
    # one row per record
    assert 'QUALIFY ROW_NUMBER() OVER (PARTITION BY provenance, native_id ORDER BY work_id) = 1' in CELL


def test_rebuild_fills_name_only():
    # AVESIS's WHEN comes first in the one source_name CASE (CROSBI's, wave 2b, follows: test_crosbi_journal_name_rule.py)
    fill = "CASE WHEN ajn.journal_out IS NOT NULL AND nullif(trim(t.source_name), '') IS NULL THEN ajn.journal_out\n"
    assert REBUILD.count(fill) == 1
    assert REBUILD.count("ELSE t.source_name END AS source_name,") == 1
    assert '    t.source_name,\n' not in REBUILD
    j = REBUILD.index('LEFT JOIN openalex.works.avesis_journal_names ajn')
    on = REBUILD[j:REBUILD.index('LEFT JOIN', j + 10)]
    for cond in ("t.provenance IN ('repo', 'repo_backfill')", "t.native_id_namespace = 'pmh'",
                 'AND t.provenance = ajn.provenance', 'AND t.native_id = ajn.native_id'):
        assert cond in on, cond
    # names only: nothing in the rebuild reads the table for a source id
    assert 'ajn.' in REBUILD and all(x in ('ajn.journal_out', 'ajn.provenance', 'ajn.native_id')
                                     for x in re.findall(r'ajn\.[a-z_]+', REBUILD))


def test_avesis_url_rx():
    rx = py(re.search(r"landing_page_url RLIKE '([^']*)'", CELL).group(1))
    assert re.search(rx, 'https://avesis.gazi.edu.tr/publication/details/77c2d149-cf9a-4ecf-aee1-ac6d75651d13/oai')
    assert not re.search(rx, 'https://open.metu.edu.tr/handle/11511/1')
    assert not re.search(rx, 'https://www.croris.hr/crosbi/publikacija/resolve/croris/278765')


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
