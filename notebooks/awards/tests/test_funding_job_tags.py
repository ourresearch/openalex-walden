"""Every funding job says what is inside it (Casey and Rohan, 1 Dec 2026; oxjob #2014).

Tags: area=funding; stage = where it sits in the pipeline; source = which feed it reads (comma-separated when several, "all"
when it reads every one). A new funding job or pipeline takes the same three tags, with values from these lists.
"""
import pathlib

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[3]
STAGES = {'ingest', 'funders', 'match', 'claims', 'grants', 'detail', 'serve'}
SOURCES = {'crossref', 'datacite', 'pubmed', 'europepmc', 'ror', 'funder-lists', 'paper-text', 'all'}
FUNDING = {   # job file -> (stage, source)
    'create_or_update_awards': ('ingest', 'funder-lists'), 'create_funder_sourced_awards': ('ingest', 'funder-lists'),
    'create_backfill_awards': ('ingest', 'crossref'), 'crossref_awards': ('ingest', 'crossref'), 'datacite_awards': ('ingest', 'datacite'),
    'create_or_update_funders': ('funders', 'ror'), 'funder_name_release': ('funders', 'ror'), 'sync_funders_to_elasticsearch': ('serve', 'ror'),
    'funder_names': ('match', 'crossref,datacite,pubmed,paper-text'), 'funder_claim_verdicts': ('match', 'paper-text'),
    'funder_reported_listed_match': ('match', 'funder-lists'),
    'crossref_work_funders': ('claims', 'crossref'), 'datacite_work_funders': ('claims', 'datacite'), 'pubmed_work_funders': ('claims', 'pubmed'),
    'europepmc_work_funders': ('claims', 'europepmc'), 'funder_reported_work_funders': ('claims', 'funder-lists'),
    'nightly_grants': ('grants', 'all'), 'produce_nih_pubmed_relinks': ('grants', 'pubmed'),
    'award_investigator_authors': ('detail', 'all'), 'award_topics': ('detail', 'all'),
}


def resources():
    for p in sorted((ROOT / 'jobs').glob('*.yaml')):
        res = (yaml.safe_load(p.read_text()) or {}).get('resources') or {}
        for kind in ('jobs', 'pipelines'):
            for key, r in (res.get(kind) or {}).items():
                yield p.stem, r


def test_every_funding_job_carries_its_three_tags():
    seen = {}
    for stem, r in resources():
        if stem in FUNDING:
            t = r.get('tags') or {}
            seen[stem] = (t.get('area'), t.get('stage'), t.get('source'))
    assert set(seen) == set(FUNDING), set(FUNDING) - set(seen)
    for stem, (stage, source) in FUNDING.items():
        assert seen[stem] == ('funding', stage, source), (stem, seen[stem])


def test_funding_tags_use_the_one_vocabulary():
    for stem, r in resources():
        t = r.get('tags') or {}
        if t.get('area') != 'funding':
            continue
        assert t.get('stage') in STAGES, (stem, t)
        assert t.get('source') and set(t['source'].split(',')) <= SOURCES, (stem, t)
        assert 'lane' not in t, (stem, t)   # the old lane / stage: prod tags gave way to this scheme
