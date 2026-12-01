"""StageCrossrefFunderMentions' re-read switch (oxjob #2373 step 4b): `reread_frozen_cut` is false on the schedule, so the
nightly run stages exactly what it staged before; true, on one run-now, marks the frozen references forward too.
Contract tests, offline. What a re-read adds was measured on dev before the switch shipped (matcher-legs-1130/CUT-CARD.md).
"""
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
NB = json.loads((ROOT / 'notebooks/awards/StageCrossrefFunderMentions.ipynb').read_text())
CODE = [''.join(c['source']) for c in NB['cells'] if c['cell_type'] == 'code']
JOB = (ROOT / 'jobs/funder_names.yaml').read_text()


def squash(s):
    return ' '.join(l for l in ' '.join(x for x in s.splitlines() if not x.strip().startswith('--')).split())


def stage_cell():
    found = [c for c in CODE if "INSERT INTO openalex.funders.funder_mentions REPLACE WHERE source='crossref'" in c]
    assert len(found) == 1
    return squash(found[0])


def test_forward_is_the_old_rule_unless_the_switch_is_true():
    s = stage_cell()
    assert ("CASE :reread_frozen_cut WHEN 'false' THEN c.reference_key IS NULL WHEN 'true' THEN true "
            "ELSE raise_error('reread_frozen_cut must be true or false') END forward") in s
    assert s.count(':reread_frozen_cut') == 1


def test_the_schedule_never_sets_it():
    task = JOB[JOB.index('- task_key: stage_crossref_funder_mentions'):JOB.index('- task_key: stage_datacite_funder_mentions')]
    assert re.search(r'base_parameters:\s+reread_frozen_cut: "false"', task)
    for job in (ROOT / 'jobs').glob('*.y*ml'):
        assert not re.search(r'reread_frozen_cut:\s*"?true', job.read_text(), re.I), job.name


def test_the_cut_itself_is_never_rewritten():
    writes = [c for c in CODE if 'crossref_funder_reference_cut' in c and re.search(r'\b(INSERT|MERGE|DELETE|UPDATE|REPLACE TABLE)\b', c)]
    assert all('CREATE TABLE IF NOT EXISTS openalex.awards.crossref_funder_reference_cut' in squash(c) or 'LEFT JOIN' in c for c in writes)
    assert not any(re.search(r'(INSERT INTO|MERGE INTO|DELETE FROM|CREATE OR REPLACE TABLE)\s+openalex\.awards\.crossref_funder_reference_cut', c)
                   for c in CODE)
