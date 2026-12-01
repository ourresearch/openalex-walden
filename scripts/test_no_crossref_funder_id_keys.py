#!/usr/bin/env python3
"""Fails if a Crossref funder ID comes back as a matching key (Kyle, 19 Nov 2026: stop matching funders by Crossref funder ID,
everywhere; oxjob #2373).

Covers the shared funder resolver and the two deposit readers and their staging notebooks. Not yet covered, because they still use the ID and are not changed on this branch: the grant-record readers
(CreateCrossrefAwards, CreateDataCiteAwards), the Funders job, and the PDF/landing-page step (name-matcher-2's port of it waits
for a rebase onto oxjob #2215's new steps 3-6).
Run: python3 scripts/test_no_crossref_funder_id_keys.py (stdlib only; also collected by pytest).
"""
import json
import re
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
AW, FU = ROOT / 'notebooks' / 'awards', ROOT / 'notebooks' / 'funders'


def cells(path):
    return [''.join(c['source']) for c in json.loads(path.read_text())['cells']]


CR, ST, DC, SD = (cells(AW / (n + '.ipynb')) for n in ('CreateCrossrefWorkFunders', 'StageCrossrefFunderMentions', 'CreateDataCiteWorkFunders',
                                                       'StageDataCiteFunderMentions'))
RESOLVER = (FU / 'resolver' / 'funder_resolver.sql').read_text()
NOTEBOOK = (FU / 'FunderResolver.sql').read_text()
KEY = re.compile(r'(?i)fundref|10\.13039|funder_doi|funder_fundref_owners|\bfk\b')
# The two places a Crossref funder ID may still appear in these files, neither of them a key:
SIGNATURE = 'xxhash64(funder_id,display_name,alternate_titles,ror_id,doi,crossref_id,merge_into_id)'     # the catalogue checksum
DISPLAY = ('SELECT funder_id, display_name, ror_id, doi', '    f.doi')                                 # the award record's funder struct


def strip_allowed(text):
    for a in (SIGNATURE,) + DISPLAY:
        text = text.replace(a, '')
    return text


class NoCrossrefFunderIdKey(unittest.TestCase):
    def test_no_key_in_the_resolver_or_the_readers(self):
        for name, text in (('resolver', RESOLVER), ('FunderResolver notebook', NOTEBOOK), ('Crossref reader', '\n'.join(CR)),
                           ('Crossref stage', '\n'.join(ST)), ('DataCite reader', '\n'.join(DC)), ('DataCite stage', '\n'.join(SD))):
            self.assertIsNone(KEY.search(text), name)
            self.assertIsNone(re.search(r'(?i)crossref_id|\.doi\b', strip_allowed(text)), name)

    def test_the_allowed_uses_are_where_they_were(self):
        self.assertEqual(sum(SIGNATURE in c for c in CR), 1)
        self.assertEqual(sum(DISPLAY[0] in c and DISPLAY[1] in c for c in CR), 1)

    def test_crossref_stages_names_and_numbers_only(self):
        refs = next(c for c in ST if 'CREATE OR REPLACE TEMP VIEW crossref_funder_references' in c)
        self.assertIn('f.name funder_name', refs)
        self.assertNotIn('f.doi', refs)
        stage = next(c for c in ST if 'INSERT INTO openalex.funders.funder_mentions' in c)
        self.assertIn('CAST(NULL AS STRING) deposit_ror', stage)                  # a ROR in a Crossref deposit is never read

    def test_reference_keys_unchanged(self):
        """The immutable cuts were keyed with these exact expressions."""
        self.assertIn("sha2(to_json(named_struct('native_id',lower(lm.native_id),'name',f.name,'ror',f.ror,'awards',array_sort(f.awards))),256) reference_key", '\n'.join(ST))
        self.assertIn("sha2(to_json(named_struct('native_id',native_id,'name',funder_name,'ror',rk,'award_number',award_number,'award_uri',award_uri)),256) reference_key", '\n'.join(SD))

    def test_crossref_reader_has_no_ladder_of_its_own(self):
        text = '\n'.join(CR)
        self.assertIn('openalex.funders.funder_mention_resolution', text)
        for gone in ('funder_name_lookup_local e ON', 'reviewed_name_holds', 'conflict_name_owners', 'ror_owners'):
            self.assertNotIn(gone, text)

    def test_only_datacite_rors_are_trusted(self):
        self.assertEqual(re.findall(r"WHEN m\.source = '(\w+)' THEN r\.funder_id END ror_funder_id", RESOLVER), ['datacite'])
        stage = next(c for c in SD if "INSERT INTO openalex.funders.funder_mentions REPLACE WHERE source='datacite'" in c)
        self.assertIn("nullif(m.rk,'') deposit_ror", stage)                       # a DataCite ROR is staged; the resolver trusts it

    def test_datacite_reader_has_no_ladder_of_its_own(self):
        dc = next(c for c in DC if 'CREATE OR REPLACE TABLE openalex.awards.datacite_work_funder_evidence' in c)
        self.assertIn("LEFT JOIN openalex.funders.funder_mention_resolution x ON x.source='datacite'", dc)
        self.assertIn("hold_reason='ror_and_name_disagree'", dc)                   # the resolver's ROR-against-name hold holds the pair
        self.assertIn('CASE WHEN m.number_kept AND m.usable', dc)                  # a name match keeps the number the resolver keeps
        for gone in ('funder_name_lookup_local e ON', 'reviewed_name_holds', 'conflict_name_owners', 'ror_owners', 'funder_match_policy',
                     'global_ror_name_owners', "resolution_path='ROR' AND m.usable"):
            self.assertNotIn(gone, dc)

    def test_resolver_notebook_is_built_from_the_resolver_files(self):
        r = subprocess.run([sys.executable, str(ROOT / 'scripts' / 'build_funder_resolver_notebook.py'), '--check'], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)

    def test_job_runs_stage_resolver_reader_in_order(self):
        """Funder Names stages every source, runs one resolver and the matcher, then the numbers (one job: two resolver runs at
        once would replace its shared tables under each other); the readers run later in their own jobs (oxjob #2373)."""
        y = (ROOT / 'jobs' / 'funder_names.yaml').read_text()
        readers = {'CreateCrossrefWorkFunders': 'crossref_work_funders', 'CreateDataCiteWorkFunders': 'datacite_work_funders'}
        stages = ('StageCrossrefFunderMentions', 'StageDataCiteFunderMentions', 'StageGrantFunderMentions', 'StagePubmedFunderMentions',
                  'StageFulltextFunderMentions')
        for stage in stages:
            order = [y.index(k) for k in ('notebooks/awards/' + stage, 'notebooks/funders/FunderResolver\n', 'notebooks/funders/FunderMatcherNightly',
                                          'notebooks/funders/FunderResolverNumbers', 'notebooks/funders/FunderMatcherCheck')]
            self.assertEqual(order, sorted(order))
            self.assertIn('            - task_key: ' + {'StageCrossrefFunderMentions': 'stage_crossref_funder_mentions',
                                                         'StageDataCiteFunderMentions': 'stage_datacite_funder_mentions',
                                                         'StageGrantFunderMentions': 'stage_grant_funder_mentions',
                                                         'StagePubmedFunderMentions': 'stage_pubmed_funder_mentions',
                                                         'StageFulltextFunderMentions': 'stage_fulltext_funder_mentions'}[stage] + '\n', y)
        self.assertLess(y.index('notebooks/funders/FunderResolverFunctions'), y.index('notebooks/awards/StageCrossrefFunderMentions'))
        self.assertEqual(y.count('- task_key: funder_functions'), 6)   # the task and the five stages' dependency
        self.assertIn('task_key: funder_matcher\n          depends_on:\n            - task_key: funder_resolver\n', y)
        self.assertIn('task_key: funder_matcher_check\n          depends_on:\n            - task_key: funder_resolver_numbers\n', y)
        self.assertIn('quartz_cron_expression: 0 30 19 * * ?', y)       # after Funders (18:45 UTC), before every reader
        # the readers: no resolver, no stage, no matcher of their own, and later the same evening
        # one reader job per source (Casey, 1 Dec): each job holds its reader alone
        for reader, job in readers.items():
            r = (ROOT / 'jobs' / (job + '.yaml')).read_text()
            self.assertIn('notebooks/awards/' + reader, r)
            self.assertEqual(r.count('- task_key:'), 1)
            for part in ('FunderResolver', 'FunderMatcher', 'Stage'):
                self.assertNotIn(part, r)
            self.assertIn('quartz_cron_expression: 0 0 23 * * ?', r)
            self.assertIn('jobs/' + job + '.yaml', (ROOT / 'databricks.yml').read_text())
        self.assertIn('jobs/funder_names.yaml', (ROOT / 'databricks.yml').read_text())

if __name__ == '__main__':
    unittest.main(verbosity=1)
