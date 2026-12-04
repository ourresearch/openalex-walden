"""Every funding job says what is inside it (Casey and Rohan, 1 Dec 2026; oxjob #2014).

Tags: area=funding; stage = where it sits in the pipeline; source = which feed it reads (joined with + when several, "all"
when it reads every one). Databricks refuses a tag key or value outside TAG_CHARS at deploy time (commas included), and
`bundle validate` does not check it.

Which jobs are funding jobs is read from the repo, not kept in a list (Casey's review, 3 Dec: a list of 20 let Tag Pdf Awards
Incremental and the IATI refresh through untagged): a job or pipeline is a funding job when any of its tasks or libraries runs
code under notebooks/awards/ or notebooks/funders/, or it is already tagged area=funding. Every funding job file must be in the
bundle (databricks.yml include), or it never deploys, and must carry the three tags from these lists.
"""
import pathlib
import re

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[3]
TAG_CHARS = re.compile(r'^[\d \w\+\-=\.:/@]*$')   # Databricks' rule for job tag keys and values (deploy of 1 Dec 2026 failed on a comma)
STAGES = {'ingest', 'funders', 'match', 'claims', 'grants', 'detail', 'serve'}
SOURCES = {'crossref', 'datacite', 'pubmed', 'europepmc', 'ror', 'funder-lists', 'paper-text', 'all'}
FUNDING_CODE = re.compile(r'(^|/)notebooks/(awards|funders)/')
CODE_KEYS = {'notebook_path', 'python_file', 'path', 'file'}   # notebook and python tasks, pipeline libraries


def code_paths(node):
    if isinstance(node, dict):
        for k, v in node.items():
            if k in CODE_KEYS and isinstance(v, str):
                yield v
            else:
                yield from code_paths(v)
    elif isinstance(node, list):
        for v in node:
            yield from code_paths(v)


def resources():
    """(job file, kind, key, resource) for every job and pipeline under jobs/."""
    for p in sorted((ROOT / 'jobs').glob('*.yaml')):
        res = (yaml.safe_load(p.read_text()) or {}).get('resources') or {}
        for kind in ('jobs', 'pipelines'):
            for key, r in (res.get(kind) or {}).items():
                yield p, kind, key, r


def is_funding(r):
    return (r.get('tags') or {}).get('area') == 'funding' or any(FUNDING_CODE.search(x) for x in code_paths(r))


def bundle_includes():
    return set((yaml.safe_load((ROOT / 'databricks.yml').read_text()) or {}).get('include') or [])


def funding():
    return [(p, kind, key, r) for p, kind, key, r in resources() if is_funding(r)]


def test_the_funding_jobs_are_found_from_their_code():
    """The rule finds the jobs everyone knows are funding jobs, so a path change can't make the tests below pass on nothing."""
    stems = {p.stem for p, *_ in funding()}
    assert {'nightly_grants', 'create_or_update_awards', 'create_or_update_funders', 'crossref_work_funders', 'funder_names',
            'funder_reported_work_funders', 'tag_pdf_awards_incremental', 'crossref_awards', 'datacite_awards'} <= stems, stems
    assert len(stems) >= 20


def test_every_funding_job_file_is_in_the_bundle():
    """A funding job file the bundle doesn't include never deploys: deploy it or delete it (iati_awards_refresh.yaml, 3 Dec)."""
    inc = bundle_includes()
    missing = sorted({str(p.relative_to(ROOT)) for p, *_ in funding()} - inc)
    assert not missing, missing


def test_every_funding_job_carries_its_three_tags():
    for p, kind, key, r in funding():
        t = r.get('tags') or {}
        assert t.get('area') == 'funding', (p.name, key, t)
        assert t.get('stage') in STAGES, (p.name, key, t)
        assert t.get('source') and set(t['source'].split('+')) <= SOURCES, (p.name, key, t)
        assert 'lane' not in t, (p.name, key, t)   # the old lane / stage: prod tags gave way to this scheme


def test_the_rule_finds_a_funding_job_or_pipeline_by_its_code_or_its_tag():
    job = {'name': 'New Funder Feed', 'tasks': [{'task_key': 't', 'notebook_task': {'notebook_path': 'notebooks/awards/CreateNewFeed'}}]}
    pipeline = {'name': 'P', 'libraries': [{'notebook': {'path': '${workspace.file_path}/notebooks/funders/Thing'}}]}
    other = {'name': 'Works', 'tasks': [{'task_key': 't', 'notebook_task': {'notebook_path': 'notebooks/works/Build'}}]}
    assert is_funding(job) and is_funding(pipeline) and not is_funding(other)
    assert is_funding(dict(other, tags={'area': 'funding'}))


def test_every_tag_is_one_databricks_accepts():
    """Any job or pipeline in the bundle, funding or not: a bad tag fails the whole deploy, not just its own job."""
    for p, kind, key, r in resources():
        for k, v in (r.get('tags') or {}).items():
            assert TAG_CHARS.match(str(k)) and TAG_CHARS.match(str(v)), (p.name, k, v)
