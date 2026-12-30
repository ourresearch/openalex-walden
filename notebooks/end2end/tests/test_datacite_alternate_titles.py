#!/usr/bin/env python3
"""Offline checks for oxjob #3662: CreateWorkAlternateTitles' DataCite leg. No warehouse, no network.

The cell that writes openalex.works.datacite_alternate_titles was run by oxjobs #3662 on Databricks over the fixture
table fixture_sql() builds from CASES below (17 Dec 2026: 22 of 22 DOIs as expected after the outside reviews' fixes), and as
its dry run on night 2026-12-17 (745,196 works gain an alternate title, none loses one; bar 60/60).
Here: the cell is there before the per-work cell, the per-work cell takes the DataCite titles after the Crossref and
PubMed ones (so the cap of 5 never drops an alternate a work served before), and the cases are well formed.

Run from any directory: python3 notebooks/end2end/tests/test_datacite_alternate_titles.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
NB = HERE.parents[0] / 'CreateWorkAlternateTitles.ipynb'
TABLE = 'openalex.works.datacite_alternate_titles'

# Fixture records: a DOI as DataCite gives it, its versions as (attributes.updated, ingested_at, titles[, id when the
# version's id is written in another case]), titles as (titleType, title) in deposit order, and the alternate_titles the
# cell writes for the DOI (None: no row).
T, A, S = 'TranslatedTitle', 'AlternativeTitle', 'Subtitle'
NOW = '2026-12-01 03:00:00'

CASES = [
    # a TranslatedTitle is taken
    ('10.3662/translated', [('2024-01-01T00:00:00Z', NOW, [(None, 'Влияние синтетических добавок'),
                                                            (T, 'Influence of synthetic additives')])],
     ['Influence of synthetic additives']),
    # an AlternativeTitle in the title's own script is not (here a subtitle)
    ('10.3662/alt-same-script', [('2024-01-01T00:00:00Z', NOW, [(None, 'Das Publikationssystem Eldorado'),
                                                                 (A, 'Stand und Planung')])],
     None),
    # an AlternativeTitle in another script is
    ('10.3662/alt-other-script', [('2024-01-01T00:00:00Z', NOW, [(None, 'Η διένεξη της Υπερδνειστερίας'),
                                                                  (A, 'The transnistrian conflict')])],
     ['The transnistrian conflict']),
    # chemical identifiers, reaction ids and e-mail addresses are never taken
    ('10.3662/guards', [('2024-01-01T00:00:00Z', NOW, [(None, 'mass spectrometry (MS) ()'),
                                                       (T, 'InChI=1S/C6H6/c1-2-4-6-5-3-1/h1-6H'),
                                                       (T, 'reaction/SA-FUHFF-UHFFFADPSC-NUHFF-ZZZ'),
                                                       (T, 'Short-RInChIKey=SA-FUHFF-XPMFNYCXXX-ZZZ'),
                                                       (T, 'InChIKey=UHOVQNZJYSORNB-UHFFFAOYSA-N'),
                                                       (T, 'Quantum_Labs_RD@pm.me'),
                                                       (T, 'Mass spectrometry of benzene')])],
     ['Mass spectrometry of benzene']),
    # the newest version wins (attributes.updated first) ...
    ('10.3662/latest', [('2020-05-01T00:00:00Z', NOW, [(None, 'Titel'), (T, 'Old English title')]),
                        ('2024-05-01T00:00:00Z', NOW, [(None, 'Titel'), (T, 'New English title')])],
     ['New English title']),
    # ... also over a version ingested later, and a version with no ingested_at (the pre-streaming backfill) counts
    ('10.3662/null-ingest', [('2025-03-01T00:00:00Z', None, [(None, 'Titel'), (T, 'Newer English title')]),
                             ('2021-03-01T00:00:00Z', NOW, [(None, 'Titel'), (T, 'Older English title')])],
     ['Newer English title']),
    # a record whose newest version dropped its translated title writes no row
    ('10.3662/dropped', [('2020-01-01T00:00:00Z', NOW, [(None, 'Titel'), (T, 'Dropped English title')]),
                         ('2025-01-01T00:00:00Z', NOW, [(None, 'Titel')])],
     None),
    # first title typed TranslatedTitle: the untyped title after it is the record's own title, taken in any script; the
    # first title (the one the work shows) is never taken, so a curated title can't bring it back (review 17 Dec)
    ('10.3662/first-translated', [('2024-01-01T00:00:00Z', NOW, [(T, 'Investigations on the topology of GPI'),
                                                                  (None, 'Untersuchungen zur Topologie von GPI')])],
     ['Untersuchungen zur Topologie von GPI']),
    ('10.3662/only-translated', [('2024-01-01T00:00:00Z', NOW, [(T, 'The only title')])], None),
    # a newer version whose id is written in another case still counts as the newest (it dropped the title)
    ('10.3662/case', [('2020-01-01T00:00:00Z', NOW, [(None, 'Titel'), (T, 'Withdrawn English title')], '10.3662/CASE'),
                      ('2025-01-01T00:00:00Z', NOW, [(None, 'Titel')])],
     None),
    # Han, Hiragana and Katakana are one script: a Japanese AlternativeTitle of a Japanese title is not taken,
    # an English one is
    ('10.3662/japanese', [('2024-01-01T00:00:00Z', NOW, [(None, '機械学習の基礎'), (A, 'きかいがくしゅうのきそ'),
                                                         (A, 'Foundations of machine learning')])],
     ['Foundations of machine learning']),
    # first title typed AlternativeTitle: the untyped title after it follows the AlternativeTitle rule
    ('10.3662/first-alt-same', [('2024-01-01T00:00:00Z', NOW, [(A, 'USAKA Kwajalein Fuel Pier Repair'),
                                                                (None, 'Environmental Standards of USAKA')])],
     None),
    ('10.3662/first-alt-other', [('2024-01-01T00:00:00Z', NOW, [(A, 'Σχεδιασμός καταστρώματος δεξαμενής LNG'),
                                                                 (None, 'Design of suspended deck of LNG Tank')])],
     ['Design of suspended deck of LNG Tank']),
    # a value records of 3 different titles declare is a series name, not the work's own other title
    ('10.3662/series-1', [('2024-01-01T00:00:00Z', NOW, [(None, 'Blatt Bonn'), (T, 'Geological map 1:25000')])], None),
    ('10.3662/series-2', [('2024-01-01T00:00:00Z', NOW, [(None, 'Blatt Köln'), (T, 'Geological Map 1:25,000')])], None),
    ('10.3662/series-3', [('2024-01-01T00:00:00Z', NOW, [(None, 'Blatt Aachen'), (T, 'Geological map 1:25000'),
                                                         (T, 'Sheet Aachen')])],
     ['Sheet Aachen']),
    # ... while versions of one work (same title) may share theirs
    ('10.3662/version-1', [('2024-01-01T00:00:00Z', NOW, [(None, 'Same work'), (T, 'Gleiches Werk')])],
     ['Gleiches Werk']),
    ('10.3662/version-2', [('2024-01-01T00:00:00Z', NOW, [(None, 'Same work'), (T, 'Gleiches Werk')])],
     ['Gleiches Werk']),
    ('10.3662/version-3', [('2024-01-01T00:00:00Z', NOW, [(None, 'Same work'), (T, 'Gleiches Werk')])],
     ['Gleiches Werk']),
    # Subtitle and Other are not other titles; deposit order is kept; the DOI is keyed in lower case
    ('10.3662/ORDER', [('2024-01-01T00:00:00Z', NOW, [(None, 'Main'), (S, 'A subtitle'), (T, 'Zweiter Titel'),
                                                      ('Other', 'Other thing'), (T, 'Troisième titre')])],
     ['Zweiter Titel', 'Troisième titre']),
    # a record with only a Subtitle never enters the cell
    ('10.3662/subtitle-only', [('2024-01-01T00:00:00Z', NOW, [(None, 'Main'), (S, 'Only a subtitle')])], None),
    # a newest version with no title at all writes no row (and must not fail the statement)
    ('10.3662/no-title', [('2020-01-01T00:00:00Z', NOW, [(None, 'Titel'), (T, 'Some English title')]),
                          ('2025-01-01T00:00:00Z', NOW, [])],
     None),
]



def _cases():
    return CASES


def _code_cells():
    cells = json.loads(NB.read_text(encoding='utf-8'))['cells']
    return [''.join(c['source']) if isinstance(c['source'], list) else c['source']
            for c in cells if c['cell_type'] == 'code']


def _q(s):
    return 'NULL' if s is None else "'" + s.replace("'", "''") + "'"


def fixture_sql(table):
    """CREATE TABLE <table> holding the cases' versions in datacite_items' shape (the columns the cell reads)."""
    rows = []
    for doi, versions, _ in _cases():
        for v in versions:
            updated, ingested, titles = v[:3]
            vid = v[3] if len(v) == 4 else doi
            ts = 'CAST(NULL AS TIMESTAMP)' if ingested is None else f"TIMESTAMP{_q(ingested)}"
            arr = ', '.join(f"named_struct('lang', CAST(NULL AS STRING), 'title', {_q(t)}, 'titleType', {_q(k)})"
                            for k, t in titles)
            arr = f"array({arr})" if titles else "CAST(array() AS ARRAY<STRUCT<lang: STRING, title: STRING, titleType: STRING>>)"
            rows.append(f"SELECT {_q(vid)} AS id, named_struct('titles', {arr}, 'updated', {_q(updated)}) "
                        f"AS attributes, {ts} AS ingested_at")
    return f"CREATE OR REPLACE TABLE {table} AS\n" + '\nUNION ALL\n'.join(rows)


def test_cell_order_and_table():
    cells = _code_cells()
    dc = [i for i, s in enumerate(cells) if re.search(r'CREATE OR REPLACE TABLE\s+' + re.escape(TABLE) + r'\b', s)]
    work = [i for i, s in enumerate(cells)
            if re.search(r'CREATE OR REPLACE TABLE\s+openalex\.works\.work_alternate_titles\b', s)]
    assert len(dc) == 1 and len(work) == 1 and dc[0] < work[0], (dc, work)
    src = cells[dc[0]]
    assert 'FROM openalex.datacite.datacite_items' in src
    # latest record as DataCite.py's apply_changes keeps it: updated first, ingested_at with NULL kept (never alone)
    assert re.search(r"try_cast\(d\.attributes\.updated AS TIMESTAMP\) AS u,\s*coalesce\(d\.ingested_at,", src)
    for guard in ('InChI=', 'R?InChIKey=', 'reaction/', '@'):
        assert guard in src, guard
    # DOIs in lower case on both sides of the candidate join (review 17 Dec)
    assert 'SELECT DISTINCT lower(id) AS doi' in src and 'cand.doi = lower(d.id)' in src
    # the first title is never a candidate
    assert "CASE WHEN i = 0 THEN NULL" in src


def test_datacite_after_crossref_and_pubmed():
    work = [s for s in _code_cells() if 'CREATE OR REPLACE TABLE openalex.works.work_alternate_titles' in s][0]
    # oxjob #3767: the second of two joined titles (pt.parallel) may come first; DataCite still follows Crossref and PubMed
    m = re.search(r'concat\((?:array\(pt\.parallel\),\s*)?coalesce\(a\.alternate_titles, array\(\)\), array\(p\.vernacular_title\),\s*'
                  r'coalesce\(d\.alternate_titles, array\(\)\)(?:, coalesce\(r\.alternate_titles, array\(\)\))?\)', work)
    assert m, 'DataCite alternates must come after the Crossref and PubMed ones'
    assert re.search(r'LEFT JOIN ' + re.escape(TABLE) + r' d\s+ON w\.doi LIKE \'https://doi\.org/%\' AND '
                     r'd\.doi = substring\(w\.doi, 17\)', work)
    assert 'OR d.doi IS NOT NULL' in work


def test_cases_well_formed():
    cases = _cases()
    dois = [c[0].lower() for c in cases]
    assert len(dois) == len(set(dois)), 'one case per DOI'
    for doi, versions, expected in cases:
        assert versions and all(len(v) in (3, 4) for v in versions), doi
        assert all(v[3].lower() == doi.lower() for v in versions if len(v) == 4), doi
        assert expected is None or (expected and all(isinstance(x, str) and x.strip() for x in expected)), doi
        newest = max(versions, key=lambda v: (v[0], v[1] or ''))[2]
        for x in expected or []:
            assert x in [t for _, t in newest], (doi, x)


def test_fixture_sql_builds():
    sql = fixture_sql('scratch.fixture')
    assert sql.count('UNION ALL') == sum(len(v) for _, v, _ in _cases()) - 1


if __name__ == '__main__':
    for name, fn in sorted(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
