#!/usr/bin/env python3
"""Offline checks for oxjob #3756: SHARE's OSF project, component and registration copies (oai:share.osf.io:<id>) go
from OSF Preprints S4306401127 to the Open Science Framework S7407050956 in CreateLocationsWithSources, after every
tier and before locations_w_sources is written, and CreateWorksBase reads a work such a copy leads as led by a
preprint repository in all three places that read the flag, so no work's type changes (#3425's 27 Dec OSF record-type
WHEN holds a fourth copy of the term: it types those works by their record's own type). No warehouse, no network.

The SQL is read from the notebooks themselves, so the cells and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_osf_node_source_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
CELLS = [''.join(c['source']) for c in json.loads((HERE / 'CreateLocationsWithSources.ipynb').read_text())['cells']]
CWB = '\n'.join(''.join(c['source']) for c in json.loads((HERE / 'CreateWorksBase.ipynb').read_text())['cells'])

FLAG = 'COALESCE(pps.is_preprint_repository, FALSE)'
TERM = ("(COALESCE(pps.is_preprint_repository, FALSE) OR COALESCE(pps.preprint_src_id = 7407050956 "
        "AND GET(s.locations_sorted, 0).native_id LIKE 'oai:share.osf.io:%', FALSE))")
RAW_TYPES = ('project', 'projectcomponent', 'registration', 'registrationcomponent')


def osf_cell():
    hits = [i for i, s in enumerate(CELLS) if s.startswith('-- oxjob #3756') and 'UPDATE openalex.works.location_sources' in s]
    assert len(hits) == 1, hits
    return hits[0]


def test_cell_after_every_tier_before_the_write():
    i = osf_cell()
    hal = next(j for j, s in enumerate(CELLS) if s.startswith('-- HAL copies (oxjob #2925'))
    write = next(j for j, s in enumerate(CELLS) if 'CREATE OR REPLACE TABLE openalex.works.locations_w_sources' in s)
    assert hal < i < write
    # nothing between this cell and the write touches these copies again: a later rule (#4157, SPIE) reads Crossref rows only
    later = [s for s in CELLS[i + 1:write] if 'location_sources' in s and 'locations_w_sources' not in s]
    assert all("ON target.provenance = 'crossref'\n   AND " in s for s in later)


def test_cell_moves_only_node_copies_still_on_osf_preprints():
    sql = CELLS[osf_cell()]
    body = '\n'.join(l for l in sql.split('\n') if not l.strip().startswith('--'))
    assert 'SET source_id = 7407050956' in body
    assert 'WHERE id = 7407050956' in body  # is_oa_source from the target source
    assert "native_id LIKE 'oai:share.osf.io:%'" in body
    assert 'AND source_id <=> 4306401127' in body
    assert "AND provenance IN ('repo', 'repo_backfill')" in body
    listed = re.search(r'LOWER\(raw_type\) IN \(([^)]*)\)', body).group(1)
    assert tuple(x.strip().strip("'") for x in listed.split(',')) == RAW_TYPES
    assert 'preprint' not in listed


def test_raw_type_match_is_case_blind_and_leaves_preprints():
    def moved(raw_type):
        return raw_type.lower() in RAW_TYPES
    for rt in ('Project', 'project', 'ProjectComponent', 'registration', 'Registration', 'RegistrationComponent'):
        assert moved(rt)
    for rt in ('Preprint', 'preprint', 'article', 'creativework', 'conferencepaper', ''):
        assert not moved(rt)


def test_createworksbase_reads_every_flag_through_the_term():
    assert CWB.count(TERM) == 4
    # every read of the flag is inside the term: no bare read left that the move would change
    assert CWB.count(FLAG) == 4
    code = '\n'.join(l for l in CWB.split('\n') if not l.strip().startswith('--'))
    assert code.count('is_preprint_repository') == 5  # those four and the pps subquery's column, in any spelling
    # the four places: the osf-record-types WHEN and #3425's 27 Dec OSF record-type WHEN (the same guard), the
    # preprint-repository WHEN, is_paratext's guard
    assert CWB.count("AND (s.type = 'preprint' OR (" + TERM + " AND (s.type IN ('article', 'other') OR s.type IS NULL)))") == 2
    assert 'WHEN ' + TERM + ' AND ctc.ctc_work_id IS NULL' in CWB
    assert "AND COALESCE(rdt.platform, '') <> 'cinii' AND NOT " + TERM in CWB


def test_term_on_made_up_leads():
    def term(src_id, nid, is_pre):
        return bool(is_pre) or (src_id == 7407050956 and nid.startswith('oai:share.osf.io:'))
    assert term(7407050956, 'oai:share.osf.io:6a8946ee-2f98-44d2-8db5-bbf69c99cc78', False)  # a moved copy leads
    assert not term(7407050956, '10.17605/osf.io/hzy9n', False)  # OSF's DataCite copy leads: as before
    assert not term(4306401687, 'oai:share.osf.io:abc', False)    # PsyArXiv's SHARE preprint: its own flag decides
    assert term(4306401127, 'oai:share.osf.io:abc', True)         # still on OSF Preprints: as before


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
