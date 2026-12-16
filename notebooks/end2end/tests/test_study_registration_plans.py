#!/usr/bin/env python3
"""Offline checks for oxjob #3395: a study's plan published as a journal paper is served as study-registration
(CreateWorksBase's type CASE), Study Protocol leaves the served study designs (CreateWorksEnriched), and every reader that
matches or merges works reads the type the work had (openalex.common.match_work_type, notebooks/work_types/MatchWorkType.sql).
No warehouse, no network: the SQL is read from the files themselves.

Run from any directory: python3 notebooks/end2end/tests/test_study_registration_plans.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
NB = ROOT / 'notebooks'


def cell_with(nb_path, marker):
    cells = [''.join(c['source']) for c in json.loads(nb_path.read_text())['cells']]
    hits = [s for s in cells if marker in s]
    assert len(hits) == 1, (nb_path.name, marker, len(hits))
    return hits[0]


def all_cells(nb_path):
    return '\n'.join(''.join(c['source']) for c in json.loads(nb_path.read_text())['cells'])


TYPE_WHEN = ("WHEN s.type IN ('article', 'review') AND ctc.ctc_work_id IS NULL AND spl.spl_work_id IS NOT NULL\n"
             "      THEN 'study-registration'\n      ELSE s.type\n    END AS type,")
CALL = "openalex.common.match_work_type({p}.type, transform({p}.locations, l -> l.location_type), {p}.primary_location.location_type)"


def test_type_rule_is_the_last_when_of_the_type_case():
    cell = cell_with(NB / 'end2end' / 'CreateWorksBase.ipynb', 'END AS type,')
    assert cell.count(TYPE_WHEN) == 1
    assert "WHERE array_contains(study_designs, 'study-protocol')) spl ON spl.spl_work_id = s.id" in cell
    hint = next(l for l in cell.split('\n') if 'BROADCAST(rdt)' in l and '/*+' in l)
    assert 'BROADCAST(spl)' in hint


def test_study_protocol_is_not_served():
    cell = cell_with(NB / 'end2end' / 'CreateWorksEnriched.ipynb', 'FROM openalex.works.works_study_design')
    served = re.search(r"FILTER\(study_designs, s -> s IN \(([^)]*)\)\)", cell).group(1)
    assert 'study-protocol' not in served and 'meta-analysis' in served
    assert "'Study Protocol'" not in cell


def test_function_body():
    sql = (NB / 'work_types' / 'MatchWorkType.sql').read_text()
    assert 'CREATE OR REPLACE FUNCTION openalex.common.match_work_type(work_type STRING, location_types ARRAY<STRING>,' in sql
    body = sql.split('RETURN', 1)[1]
    assert "WHEN work_type = 'study-registration' AND NOT coalesce(array_contains(location_types, 'study-registration'), FALSE)" in body
    assert "THEN CASE WHEN primary_location_type = 'review' THEN 'review' ELSE 'article' END" in body


def match_work_type(work_type, location_types, primary_location_type):
    """The function's body, in Python, for the cases below."""
    if work_type == 'study-registration' and 'study-registration' not in (location_types or []):
        return 'review' if primary_location_type == 'review' else 'article'
    return work_type


def test_function_cases():
    assert match_work_type('study-registration', ['article', 'article'], 'article') == 'article'      # journal plan
    assert match_work_type('study-registration', ['review'], 'review') == 'review'                   # review protocol
    assert match_work_type('study-registration', ['study-registration'], 'study-registration') == 'study-registration'
    assert match_work_type('study-registration', ['article', 'study-registration'], 'article') == 'study-registration'
    assert match_work_type('article', ['article'], 'article') == 'article'
    assert match_work_type('preprint', None, None) == 'preprint'


def test_matching_and_merging_read_the_function():
    feats = (NB / 'location_matching' / 'sql' / 'features.sql').read_text()
    assert CALL.format(p='w') + ' AS type' in feats
    qwen = (NB / 'location_matching' / 'sql' / 'qwen_pairs.sql').read_text()
    assert CALL.format(p='o') + ' AS type' in qwen
    mdl = all_cells(NB / 'end2end' / 'MergeDeclaredLinks.ipynb')
    assert mdl.count(CALL.format(p='w') + ' AS type') == 3 and mdl.count(CALL.format(p='o') + ' AS type') == 1
    assert not re.search(r'SELECT [wo]\.id, (w\.publication_year AS yr, )?[wo]\.type\b', mdl)
    mik = (NB / 'maintenance' / 'MergeIdenticalKeyWorks.py').read_text()
    assert ("openalex.common.match_work_type(type, transform(locations, l -> l.location_type), \"\n"
            "              f\"primary_location.location_type) AS type FROM {WORKS})") in mik
    # every read whose type a class or the registration guard uses goes through WORKS_READ
    assert mik.count('{WORKS_READ}') == 12
    queue = (NB / 'study_design' / 'BuildStudyDesignQueue.py').read_text()
    assert "OR (w.type = 'study-registration' AND w.primary_location.location_type IN ('article', 'review')))" in queue


def test_reread_rule():
    queue = (NB / 'study_design' / 'BuildStudyDesignQueue.py').read_text()
    assert 'REREAD_GROWTH = 1.5' in queue
    assert 'REREAD_VALUE = sd.VALUE_ID["protocol"]' in queue
    assert (" AND NOT coalesce(t.read_as_plan AND t.read_chars < {sd.ABSTRACT_CHARS}\n"
            "                  AND length(w.abstract) >= t.read_chars * {REREAD_GROWTH}, FALSE)") in queue


def test_trial_links_read_the_stored_label():
    src = (NB / 'clinical_trials' / 'links' / 'TypeTrialWorkLinks.py').read_text()
    assert 'LEFT JOIN openalex.works.works_study_design wsd ON wsd.work_id = w.id' in src
    assert 'transform(w.study_designs' not in src
    assert CALL.format(p='w') + ' AS work_type' in src


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
