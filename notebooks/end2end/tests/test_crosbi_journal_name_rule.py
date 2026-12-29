#!/usr/bin/env python3
"""Offline checks for oxjob #3363 wave 2b: a CROSBI journal article or review with no source name takes the journal its own
CROSBI record names (openalex.works.crosbi_journal_names, from a pass over CROSBI's public API) as its source_name
(raw_source_name), names only: source_id stays the repository (CreateLocationsMappedInputs cells crosbi_journal_names
(guard) and crosbi_journal_fill; the CreateLocationsMapped rebuild fills source_name from journal_out). No warehouse, no
network.

The cells' regexes are read from the notebooks themselves and run here with Python's re (Java's \\p{L} and \\x{00A0}
written the Python way), so the cells and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_crosbi_journal_name_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
INPUTS = HERE / 'CreateLocationsMappedInputs.ipynb'
MAPPED = HERE / 'CreateLocationsMapped.ipynb'
NAMES = 'openalex.works.crosbi_journal_names'
FILL = 'openalex.works.crosbi_journal_fill'


def cells(nb):
    return [''.join(c['source']) for c in json.loads(nb.read_text())['cells']]


INPUT_CELLS = cells(INPUTS)
GUARD = next(c for c in INPUT_CELLS if 'CREATE TABLE IF NOT EXISTS ' + NAMES in c)
CELL = next(c for c in INPUT_CELLS if 'CREATE OR REPLACE TABLE ' + FILL in c)
REBUILD = next(c for c in cells(MAPPED) if 'CREATE OR REPLACE TABLE openalex.works.locations_mapped\n' in c)


def py(rx):
    """A SQL regex literal as Python's re reads it."""
    rx = rx.replace('\\\\', '\\')
    return rx.replace('\\p{L}', '[^\\W\\d_]').replace('\\p{N}', '\\d').replace('\\x{00A0}', '\\u00a0')


def test_guard_runs_before_the_fill_and_never_replaces():
    # the names table is built by hand from the API pass: the run only creates it empty when it is missing
    assert INPUT_CELLS.index(GUARD) < INPUT_CELLS.index(CELL)
    assert 'CREATE OR REPLACE' not in GUARD and 'DROP ' not in GUARD.upper()
    for col in ('cid INT', 'journal_name STRING'):
        assert col in GUARD, col
    # the AVESIS cell stays where it was, before CROSBI's
    avesis = next(c for c in INPUT_CELLS if 'CREATE OR REPLACE TABLE openalex.works.avesis_journal_names' in c)
    assert INPUT_CELLS.index(avesis) < INPUT_CELLS.index(GUARD)


def test_crosbi_url_rx_and_id():
    rx = py(re.search(r"landing_page_url RLIKE '([^']*)'", CELL).group(1))
    assert re.search(rx, 'https://www.croris.hr/crosbi/publikacija/resolve/croris/278765')
    assert not re.search(rx, 'https://www.croris.hr/crosbi/publikacija/prilog-skup/278765')
    assert not re.search(rx, 'https://avesis.gazi.edu.tr/publication/details/77c2d149-cf9a-4ecf-aee1-ac6d75651d13/oai')
    idrx = py(re.search(r"regexp_extract\(landing_page_url, '([^']*)', 1\)", CELL).group(1))
    assert re.search(idrx, 'https://www.croris.hr/crosbi/publikacija/resolve/croris/278765').group(1) == '278765'
    # the rebuild joins on the same URL shape
    j = REBUILD.index('LEFT JOIN openalex.works.crosbi_journal_fill cjf')
    on = REBUILD[j:REBUILD.index('LEFT JOIN', j + 10)]
    assert re.search(r"landing_page_url RLIKE '([^']*)'", on).group(1) == re.search(r"landing_page_url RLIKE '([^']*)'", CELL).group(1)


def test_name_cleaning():
    ws = py(re.search(r"regexp_replace\(journal_name, '([^']*)', ' '\)", CELL).group(1))
    assert re.sub(ws, ' ', '  Croatian medical   journal ').strip() == 'Croatian medical journal'
    short = py(re.search(r"regexp_replace\(lower\(n\.journal_name\), '([^']*)', ''\)", CELL).group(1))
    assert len(re.sub(short, '', 'Reč'.lower())) >= 2
    assert len(re.sub(short, '', '-'.lower())) < 2


def test_skip_reasons_and_scope():
    for reason in ("'no_record'", "'no_journal'", "'too_short'", "'too_long'", "'new_tonight'", "'work_has_journal_copy'"):
        assert reason in CELL, reason
    # CROSBI journal articles and reviews with no source name only
    assert "lower(raw_type) IN ('info:eu-repo/semantics/article', 'info:eu-repo/semantics/review')" in CELL
    assert "AND nullif(trim(source_name), '') IS NULL" in CELL
    assert 'FROM openalex.works.crosbi_journal_names' in CELL
    # a work that holds a journal copy is left to #2209 / #2250
    assert "JOIN openalex.sources.sources s ON s.id = l.source_id AND s.type = 'journal'" in CELL
    assert "CASE WHEN skip_reason IS NULL THEN journal_name END AS journal_out" in CELL
    # one row per record, and one name per CROSBI id
    assert 'QUALIFY ROW_NUMBER() OVER (PARTITION BY provenance, native_id ORDER BY work_id) = 1' in CELL
    assert 'GROUP BY cid' in CELL


def test_rebuild_fills_name_only():
    avesis = "CASE WHEN ajn.journal_out IS NOT NULL AND nullif(trim(t.source_name), '') IS NULL THEN ajn.journal_out\n"
    crosbi = "         WHEN cjf.journal_out IS NOT NULL AND nullif(trim(t.source_name), '') IS NULL THEN cjf.journal_out\n"
    assert REBUILD.count(avesis + crosbi + "         ELSE t.source_name END AS source_name,") == 1
    j = REBUILD.index('LEFT JOIN openalex.works.crosbi_journal_fill cjf')
    on = REBUILD[j:REBUILD.index('LEFT JOIN', j + 10)]
    for cond in ("t.provenance IN ('repo', 'repo_backfill')", "t.native_id_namespace = 'pmh'",
                 'AND t.provenance = cjf.provenance', 'AND t.native_id = cjf.native_id'):
        assert cond in on, cond
    # names only: nothing in the rebuild reads the table for a source id
    assert all(x in ('cjf.journal_out', 'cjf.provenance', 'cjf.native_id') for x in re.findall(r'cjf\.[a-z_]+', REBUILD))


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
