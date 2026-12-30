#!/usr/bin/env python3
"""Offline checks for oxjob #3425's 27 Dec OSF record-type WHEN in CreateWorksBase (RULINGS § 3, 27 Dec 'work types' row:
every OSF project and component reads 'other', every registration 'study-registration', none stays 'preprint'). A work
whose lead record is an OSF node (a SHARE copy oai:share.osf.io:<id>, or OSF's own DOI record 10.17605/osf.io/<guid>)
with raw type Project / ProjectComponent / Registration / RegistrationComponent / StudyRegistration, and that would
otherwise read preprint, reads 'other' (project, component) or 'study-registration'. It sits below the osf-record-types
WHEN (whose dataset / software rows win) and above the preprint-repository WHEN, with the same jcp and ctc guards. No
warehouse, no network.

The SQL is read from the notebook itself, so the cell and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_osf_node_record_type_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
CWB = '\n'.join(''.join(c['source']) for c in json.loads((HERE / 'CreateWorksBase.ipynb').read_text())['cells'])

TERM = ("(COALESCE(pps.is_preprint_repository, FALSE) OR COALESCE(pps.preprint_src_id = 7407050956 "
        "AND GET(s.locations_sorted, 0).native_id LIKE 'oai:share.osf.io:%', FALSE))")
RAW_TYPES = ('project', 'projectcomponent', 'registration', 'registrationcomponent', 'studyregistration')
WHEN = ("      WHEN jcp.work_id IS NULL AND ctc.ctc_work_id IS NULL\n"
        "           AND (s.type = 'preprint' OR (" + TERM + " AND (s.type IN ('article', 'other') OR s.type IS NULL)))\n"
        "           AND LOWER(GET(s.locations_sorted, 0).raw_type) IN ('project', 'projectcomponent', 'registration', "
        "'registrationcomponent', 'studyregistration')\n"
        "           AND (LOWER(GET(s.locations_sorted, 0).native_id) LIKE 'oai:share.osf.io:%'\n"
        "                OR REGEXP_REPLACE(LOWER(GET(s.locations_sorted, 0).native_id), '^doi:', '') LIKE '10.17605/osf.io/%')\n"
        "      THEN IF(LOWER(GET(s.locations_sorted, 0).raw_type) IN ('project', 'projectcomponent'), 'other', 'study-registration')\n")


def test_when_is_in_the_type_case_once():
    assert CWB.count(WHEN) == 1


def test_when_sits_below_the_rows_and_above_the_preprint_line():
    i = CWB.index(WHEN)
    rows = CWB.index("WHEN rdt.platform = 'osf-record-types'")
    preprint = CWB.index('WHEN ' + TERM + ' AND ctc.ctc_work_id IS NULL')
    end_type = CWB.index('END AS type,', i)
    assert rows < i < preprint < end_type
    # nothing between the rows' WHEN and this one is another WHEN of the type CASE
    between = CWB[rows:i]
    assert between.count('\n      WHEN ') == 0


def test_listed_raw_types_and_mapping():
    listed = re.search(r"LOWER\(GET\(s\.locations_sorted, 0\)\.raw_type\) IN \(([^)]*)\)", WHEN).group(1)
    assert tuple(x.strip().strip("'") for x in listed.split(',')) == RAW_TYPES
    assert 'preprint' not in listed and 'text' not in listed


def rule(s_type, lead_nid, lead_raw_type, is_pre=False, src_id=7407050956, jcp=False, ctc=False):
    """Python mirror of the WHEN: the new type, or None where the CASE moves on."""
    nid = (lead_nid or '').lower()
    preprint_led = is_pre or (src_id == 7407050956 and (lead_nid or '').startswith('oai:share.osf.io:'))
    if jcp or ctc:
        return None
    if not (s_type == 'preprint' or (preprint_led and s_type in ('article', 'other', None))):
        return None
    rt = (lead_raw_type or '').lower()
    if rt not in RAW_TYPES:
        return None
    if not (nid.startswith('oai:share.osf.io:') or re.sub('^doi:', '', nid).startswith('10.17605/osf.io/')):
        return None
    return 'other' if rt in ('project', 'projectcomponent') else 'study-registration'


def test_rule_on_real_and_made_up_leads():
    share = 'oai:share.osf.io:6a8946ee-2f98-44d2-8db5-bbf69c99cc78'
    assert rule('preprint', share, 'Project') == 'other'                         # W7152338569 'SUPREME V4'
    assert rule('preprint', share, 'ProjectComponent') == 'other'
    assert rule('preprint', 'oai:share.osf.io:46000-250-EB1', 'registration') == 'study-registration'
    assert rule('preprint', 'doi:10.17605/osf.io/234vr', 'StudyRegistration') == 'study-registration'
    assert rule('preprint', '10.17605/osf.io/2uetg', 'Project') == 'other'
    assert rule('other', share, 'Project') == 'other'                            # the preprint line would have made it preprint
    assert rule('article', share, 'Project', src_id=4306401127, is_pre=True) == 'other'  # still on OSF Preprints
    # left alone
    assert rule('dataset', share, 'Project') is None                             # another type: not this rule's
    assert rule('other', 'doi:10.17605/osf.io/0hezb', 'Project') is None         # a DOI lead typed other stays other
    assert rule('preprint', 'doi:10.17605/osf.io/0hezb', 'Text') is None         # DataCite Text: record doesn't say
    assert rule('preprint', 'doi:10.31219/osf.io/abcde', 'Project') is None      # an OSF Preprints DOI
    assert rule('preprint', 'oai:share.osf.io:abc', 'Preprint') is None          # SHARE's preprint records
    assert rule('preprint', share, 'Project', jcp=True) is None
    assert rule('preprint', share, 'Project', ctc=True) is None


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
