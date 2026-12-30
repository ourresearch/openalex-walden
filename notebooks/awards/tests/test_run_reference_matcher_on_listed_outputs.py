"""RunReferenceMatcherOnListedOutputs: the reference matcher, run in test mode on funders' listed outputs (oxjob #1765).

The notebook holds no matcher code: it runs notebooks/references/matcher/MatchReferences.py, but only the reviewed bytes
(REVIEWED: a sha256 per matcher file), with seven lines substituted. The tests below that read the matcher run against those
reviewed bytes. When the matcher changes on main they SKIP, they don't fail: the job then refuses to run until the change is
reviewed and REVIEWED updated, which is the safe state and nobody else's test problem.
"""
import ast
import hashlib
import importlib.util
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]
NB = (ROOT / 'notebooks/awards/RunReferenceMatcherOnListedOutputs.py').read_text()
MATCHER_DIR = ROOT / 'notebooks/references/matcher'
JOB = yaml.safe_load((ROOT / 'jobs/funder_reported_listed_match.yaml').read_text())['resources']['jobs']['Funder_Reported_Listed_Match']
STAGES = ['prepare', 'search', 'candidates', 'reader', 'decide']
OURS, DEV = 'openalex.transient.listmatch_parity_texts', 'openalex_dev.rohan_lab.listmatch_parity_texts'


@pytest.fixture(scope='module')
def nb():
    """The notebook's first code cell: its constants and functions (no Spark, no dbutils)."""
    ns = {}
    exec(NB.split('# COMMAND ----------')[1], ns)
    return ns


@pytest.fixture(scope='module')
def matcher(nb):
    """The substituted source of the reviewed matcher; skips when main's matcher is no longer the reviewed one."""
    try:
        source = nb['reviewed_matcher'](str(MATCHER_DIR))
    except RuntimeError as e:
        pytest.skip(f'the job refuses to run until REVIEWED is updated: {e}')
    return nb['with_substitutions'](source)


def code_of(source):
    return '\n'.join(line for line in source.splitlines() if not line.lstrip().startswith('#'))


# ---------- only the reviewed matcher runs ----------

def test_a_matcher_file_that_changed_stops_the_run_before_anything_else(nb, tmp_path):
    (tmp_path / 'sql').mkdir()
    for name in nb['REVIEWED']:
        (tmp_path / name).write_bytes((MATCHER_DIR / name).read_bytes())
    reviewed = {n: hashlib.sha256((tmp_path / n).read_bytes()).hexdigest() for n in nb['REVIEWED']}
    nb['REVIEWED'].update(reviewed), None
    try:
        assert nb['reviewed_matcher'](str(tmp_path)) == (tmp_path / 'MatchReferences.py').read_text()
        for name in reviewed:                                   # one changed byte in any of the four files
            original = (tmp_path / name).read_bytes()
            (tmp_path / name).write_bytes(original + b'\n')
            with pytest.raises(RuntimeError, match=re.escape(name) + ' is not the reviewed matcher'):
                nb['reviewed_matcher'](str(tmp_path))
            (tmp_path / name).write_bytes(original)
    finally:
        exec(NB.split('# COMMAND ----------')[1], nb)           # restore the notebook's own REVIEWED


def test_reviewed_names_every_file_the_matcher_folder_runs(nb):
    # the matcher imports refmatch.py and reads sql/*.sql; its Modal app file is not run by the notebook (ours is deployed apart)
    on_disk = {str(p.relative_to(MATCHER_DIR)) for p in MATCHER_DIR.rglob('*') if p.is_file() and '__pycache__' not in p.parts}
    assert set(nb['REVIEWED']) == on_disk - {'modal_reference_matcher.py'}
    assert all(re.fullmatch(r'[0-9a-f]{64}', v) for v in nb['REVIEWED'].values())


def test_the_run_checks_parameters_then_the_matcher_before_it_writes_or_runs_anything():
    run = NB.split('# COMMAND ----------')[2]
    assert run.index('check_parameters(') < run.index('reviewed_matcher(') < run.index('spark.sql(') < run.index('check_size(') < run.index('exec(')
    assert 'with_substitutions(reviewed_matcher(MATCHER_DIR))' in run


# ---------- what a run can reach ----------

def test_the_modal_app_the_folder_the_warehouse_and_the_models_are_constants_no_parameter_reaches(nb, matcher):
    code = code_of(matcher)
    assert nb['ENDPOINT'] == 'https://wordslikethis--listed-outputs-matcher-api.us-east.modal.run'
    assert nb['OUTPUT_DIR'] == '/Volumes/openalex/works/data/listed_outputs_matcher'
    assert nb['WAREHOUSE'] == '69a583ace3bdc8d0' != '3996dc0a9b183ce3'                 # shared-m, not the jobs tier
    assert f'urllib.request.Request("{nb["ENDPOINT"]}" + path,' in code
    assert f'VOL = "{nb["OUTPUT_DIR"]}"' in code and f'"warehouse": "{nb["WAREHOUSE"]}"' in code
    assert 'TRAIN = "/Volumes/openalex/works/data/reference_matcher/model"' in code
    # the widgets are still declared by the matcher, but nothing reads them any more
    for widget in ('endpoint', 'volume_dir', 'warehouse_id'):
        assert not re.search(r'''W\[["']%s["']\]''' % widget, code), widget
    assert not ({'endpoint', 'volume_dir', 'warehouse_id', 'secret_scope', 'secret_key'} & {p['name'] for p in JOB['parameters']})


def test_every_table_the_run_names_is_ours(matcher):
    code = code_of(matcher)
    assert 'P = re.sub(r"_texts$", "_m_", W["test_texts"])' in code
    assert 'RUNS, NIGHTS = None, "openalex.transient.listmatch_runs"' in code
    assert 'LINKS = f"{P}links" if TEST else "openalex.works.reference_matcher_links"' in code
    assert 'TEST = MODE == "test"' in code
    for theirs in ('oxjob2296_test_', 'reference_matcher_night_', '"openalex.works.reference_matcher_nights"',
                   '"openalex.works.reference_matcher_runs"'):
        assert theirs not in code, theirs


def test_every_write_before_the_test_mode_return_targets_one_of_our_tables(matcher):
    # every Spark or file write the matcher makes before decide's "if TEST: return info" names {P}..., {LINKS} or NIGHTS (ours,
    # pinned above) or the run's own output folder. What comes after the return is live mode's and is not this job's concern
    code = code_of(matcher)
    guard = code.index('    if TEST:\n        return info\n')
    assert 'INSERT INTO {REFEMB}' in code[guard:] and 'MERGE INTO {WR}' in code[guard:]      # the return really is before them
    sql_writes = re.compile(r'(?:CREATE (?:OR REPLACE )?TABLE(?: IF NOT EXISTS)?|INSERT (?:INTO|OVERWRITE)(?: TABLE)?|MERGE INTO|DELETE FROM|'
                            r'DROP TABLE(?: IF EXISTS)?|TRUNCATE TABLE|ALTER TABLE|UPDATE(?! SET)|OPTIMIZE|VACUUM|RESTORE(?: TABLE)?) +(\S+)', re.I)
    api_writes = re.compile(r'\.(?:saveAsTable|insertInto|save|parquet|csv|json)\(([^)]*)\)|dbutils\.fs\.(?:put|cp|mv|rm|mkdirs)\(([^,)]*)')
    targets = [m.group(1) for m in sql_writes.finditer(code[:guard])]
    assert len(targets) >= 10, targets
    for target in targets:
        assert re.fullmatch(r'\{P\}\w*|\{LINKS\}|\{NIGHTS\}', target), target
    # OUT is a folder of ours: OUTPUT_DIR/<build>, never production's. The fitted models are saved there (the matcher, 7 Dec 2026)
    assert code.count('\nVOL = "/Volumes/openalex/works/data/listed_outputs_matcher"\n') == 1 and code.count('\nOUT = f"{VOL}/{BUILD}"\n') == 1
    assert 'MODELS = f"{OUT}/models.pkl"' in code and re.findall(r'open\((\w+), "[wax]', code) == ['MODELS']
    for m in api_writes.finditer(code[:guard]):
        target = m.group(1) if m.group(1) is not None else m.group(2)
        if m.group(0).startswith(('.parquet', '.csv', '.json')) and 'spark.read' in code[max(0, m.start() - 40):m.start()]:
            continue                                                                          # a read
        assert re.fullmatch(r'f"\{P\}\w*"|NIGHTS|out_dir|OUT', target), (m.group(0), target)


def test_the_substitutions_fit_and_a_failed_stage_fails(nb, matcher):
    ast.parse(matcher)
    tail = matcher[matcher.index('record("failed"'):]
    assert re.match(r'record\("failed", \{"error": repr\(e\)\[:3000\]\}\)\n    raise\n', tail), tail[:120]
    theirs = nb['SUBSTITUTIONS'][0][0]
    source = (MATCHER_DIR / 'MatchReferences.py').read_text()
    with pytest.raises(RuntimeError, match='found 0'):
        nb['with_substitutions'](source.replace(theirs, 'P = "elsewhere"'))
    with pytest.raises(RuntimeError, match='found 2'):
        nb['with_substitutions'](source + '\n' + theirs + '\n')


# ---------- what a run can be given ----------

def test_only_test_mode_on_a_table_of_ours_started_from_the_job(nb):
    check = nb['check_parameters']
    check('test', OURS, '', '123456789', '5000')
    check('test', OURS, DEV, '1', '2000000')
    check('test', OURS, 'openalex.awards.listed_outputs_unmatched', '1', '1')
    bad = [
        (('live', OURS, '', '1', '1'), 'test mode only'), (('shadow', OURS, '', '1', '1'), 'test mode only'), (('', OURS, '', '1', '1'), 'test mode only'),
        (('test', '', '', '1', '1'), 'test_texts must be'), (('test', 'openalex.works.work_references', '', '1', '1'), 'test_texts must be'),
        (('test', 'openalex.transient.oxjob2296_test_texts', '', '1', '1'), 'test_texts must be'),
        (('test', OURS + '\n', '', '1', '1'), 'test_texts must be'), (('test', 'openalex.transient.listmatch_x_texts; DROP TABLE y', '', '1', '1'), 'test_texts must be'),
        # a batch named foo_m would write its texts where batch foo keeps its scratch tables
        (('test', 'openalex.transient.listmatch_foo_m_texts', '', '1', '1'), 'test_texts must be'),
        (('test', OURS, 'openalex.works.work_references', '1', '1'), 'texts_from must be'), (('test', OURS, 'openalex_dev.other.t', '1', '1'), 'texts_from must be'),
        (('test', OURS, 'x; DROP TABLE y', '1', '1'), 'texts_from must be'),
        (('test', OURS, '', 'manual', '1'), 'job_run_id must be'), (('test', OURS, '', '', '1'), 'job_run_id must be'),
        (('test', OURS, '', "1' OR '1'='1", '1'), 'job_run_id must be'), (('test', OURS, '', '{{job.run_id}}', '1'), 'job_run_id must be'),
        (('test', OURS, '', '1', ''), 'max_texts must be'), (('test', OURS, '', '1', '0'), 'max_texts must be'), (('test', OURS, '', '1', '1e9'), 'max_texts must be'),
    ]
    for args, message in bad:
        with pytest.raises(ValueError, match=message):
            check(*args)


def test_the_batchs_texts_are_copied_one_row_per_text_into_our_own_table(nb):
    for source in (DEV, 'openalex.awards.listed_outputs_unmatched'):
        sql = nb['copy_texts_sql'](OURS, source)
        assert sql.startswith(f'CREATE OR REPLACE TABLE {OURS} ') and f' FROM {source} ' in sql and sql.endswith('GROUP BY text_hash, text')


def test_a_batch_over_the_cap_or_empty_is_refused_before_any_gpu_starts(nb):
    nb['check_size'](2000, 5000)
    nb['check_size'](5000, 5000)
    with pytest.raises(ValueError, match='5,001 texts, over max_texts 5,000'):
        nb['check_size'](5001, 5000)
    with pytest.raises(ValueError, match='no texts'):
        nb['check_size'](0, 5000)


# ---------- the job ----------

def test_the_job_is_started_by_hand_one_run_at_a_time_and_tells_someone_when_it_fails():
    assert not ({'schedule', 'trigger', 'continuous'} & set(JOB))
    assert JOB['max_concurrent_runs'] == 1
    assert JOB['email_notifications']['on_failure']
    assert JOB['git_source'] == {'git_url': 'https://github.com/ourresearch/openalex-walden.git', 'git_provider': 'gitHub', 'git_branch': 'main'}
    assert 'jobs/funder_reported_listed_match.yaml' in (ROOT / 'databricks.yml').read_text()


def test_the_job_runs_the_five_stages_in_order_with_timeouts_that_leave_room_for_the_gpu_stages():
    tasks = JOB['tasks']
    assert [t['task_key'] for t in tasks] == STAGES
    for i, t in enumerate(tasks):
        assert t['notebook_task'] == {'notebook_path': 'notebooks/awards/RunReferenceMatcherOnListedOutputs', 'base_parameters': {'stage': STAGES[i]}, 'source': 'GIT'}
        assert t.get('depends_on', []) == ([{'task_key': STAGES[i - 1]}] if i else [])
        assert t['environment_key'] == 'Matcher'
    p = {x['name']: x['default'] for x in JOB['parameters']}
    gpu_wait = 3 * int(p['max_minutes']) * 60                    # embed, search and reader each wait up to max_minutes
    assert JOB['timeout_seconds'] >= gpu_wait + 3600
    assert all(int(p['max_minutes']) * 60 < t['timeout_seconds'] <= JOB['timeout_seconds'] for t in tasks)


def test_the_jobs_parameters_are_the_ones_read_and_default_to_the_small_check(nb):
    p = {x['name']: x['default'] for x in JOB['parameters']}
    assert set(p) == {'test_texts', 'texts_from', 'mode', 'night', 'job_run_id', 'max_usd', 'max_minutes', 'max_texts'}
    assert (p['mode'], p['test_texts'], p['texts_from'], p['job_run_id']) == ('test', '', '', '{{job.run_id}}')
    assert int(p['max_texts']) == 5000 and int(p['max_usd']) == 10
    # the same matcher environment as production's job, so the refit models are the same
    theirs = yaml.safe_load((ROOT / 'jobs/match_references.yaml').read_text())['resources']['jobs']['Match_References']
    assert JOB['environments'][0]['spec'] == theirs['environments'][0]['spec']


# ---------- the Modal app ----------

def test_the_modal_app_is_the_matchers_with_read_only_volumes_and_no_refresh():
    spec = importlib.util.spec_from_file_location('lm', ROOT / 'scripts/local/listed_outputs_matcher_modal.py')
    lm = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(lm)
    try:
        app = lm.build()
    except SystemExit as e:
        pytest.skip(f'the matcher changed since the app was built: {e}')
    ast.parse(app)
    assert 'APP = "listed-outputs-matcher"' in app
    assert app.count('.read_only()') == 2 and 'modal.Volume.from_name("listed-outputs-matcher-work", create_if_missing=True)' in app
    assert 'refresh_delta.spawn' not in app and '_start_rebuild(warehouse)' not in app.split('def run_search')[1].split('\ndef ')[0]
    assert 'import modal_reference_matcher' not in app
    # its own checks on what it is asked to read and write are the matcher's, untouched
    production = (MATCHER_DIR / 'modal_reference_matcher.py').read_text()
    for name in ('TABLE_RX', 'OUT_RX', 'WH_RX', 'BUILD_RX'):
        line = re.search(rf'^{name} = .*$', production, re.M).group(0)
        assert line in app, name
