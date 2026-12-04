"""CreateEuropePmcWorkFunders (oxjob #477; on the shared funder name matcher, #2373, epmc-leg): Europe PMC's staged grant-list
mentions -> the matcher's final answers -> europepmc_work_funders, plus its award shells.

Contract tests, offline. The leg's behaviour on live data (pairs added, lost and renumbered against the served junction, shells)
is checked on dev copies before it ships; see oxjob #2373 (matcher-legs-1130/epmc).
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
NB = (ROOT / 'notebooks/awards/CreateEuropePmcWorkFunders.py').read_text()
CELLS = [re.sub(r'^# MAGIC ?', '', c, flags=re.M) for c in NB.split('# COMMAND ----------')]
SQL = '\n'.join(c for c in CELLS if c.lstrip().startswith('%sql'))   # the markdown's undo text is not code
LEG, RAW, PROVENANCE = 'openalex.awards.europepmc_work_funders', 'openalex.awards.openalex_awards_raw', 'europepmc_work_funders'


def code(text):
    return '\n'.join(re.sub(r'\s+--\s.*$', '', l) for l in text.splitlines() if not l.strip().startswith('--'))


def squash(s):
    return ' '.join(s.split())


def cell(needle):
    found = [c for c in CELLS if needle in c]
    assert len(found) == 1, (needle, len(found))
    return found[0]


def test_every_code_cell_is_sql():
    for c in CELLS[1:]:
        assert c.lstrip().startswith(('%sql', '%md')), c[:80]


def test_writes_only_its_leg_and_its_own_shells():
    body = code(SQL)
    writes = re.findall(r'\b(INSERT INTO|MERGE INTO|DELETE FROM|UPDATE(?! SET)|CREATE (?:OR REPLACE )?TABLE(?: IF NOT EXISTS)?)\s+(\S+)', body)
    assert writes == [('CREATE TABLE IF NOT EXISTS', LEG), ('MERGE INTO', LEG), ('MERGE INTO', RAW),
                      ('DELETE FROM', 'openalex.funders.funder_mentions'), ('DELETE FROM', 'openalex.funders.funder_mention_numbers')], writes
    for t in ('funder_mentions', 'funder_mention_numbers'):   # only its own staged rows, and only after the leg is written
        assert squash(code(cell(f'DELETE FROM openalex.funders.{t} '))).endswith(f"DELETE FROM openalex.funders.{t} WHERE source = 'europepmc'")
    raw = squash(code(cell(f'MERGE INTO {RAW}')))
    assert f"ON t.provenance = '{PROVENANCE}' AND t.id = s.id" in raw
    assert raw.rstrip().endswith(f"WHEN NOT MATCHED BY SOURCE AND t.provenance = '{PROVENANCE}' AND :old_shells = 'drop' THEN DELETE")   # never another source's rows
    assert 's.updated_date, 0)' in raw   # priority 0: a paper-side shell, never a registry record


def test_keeps_no_name_ladder_of_its_own():
    body = code(SQL).lower()
    for gone in ('udf', 'deleted_funders', 'read.json', 's3a://', 'resolve('):
        assert gone not in body, gone
    for banned in ('funder_doi', 'crossref_funder', '10.13039', 'fundref'):
        assert banned not in body, banned


def test_pairs_come_only_from_answered_unheld_mentions_with_kept_numbers():
    cand = squash(code(cell('CREATE OR REPLACE TEMPORARY VIEW epmc_candidate')))
    assert 'FROM (SELECT * FROM res WHERE keeps OR moves) a' in cand
    assert 'FROM openalex.funders.funder_mention_number_resolution WHERE kept' in cand
    assert 'GROUP BY a.work_id, a.funder_id' in cand and 'GROUP BY work_id, funder_id' in cand


def test_answers_must_be_this_stages():
    stale = squash(code(cell('EPMC_ANSWERS_STALE')))
    assert 'LEFT ANTI JOIN openalex.funders.funder_mention_resolution r' in stale and "m.source = 'europepmc'" in stale


def test_re_match_only_moves_served_claims():
    backing = squash(code(cell('CREATE OR REPLACE TEMPORARY VIEW epmc_backing')))
    assert 'FROM openalex.awards.europepmc_work_funders j' in backing and 'b.funder_id = j.funder_id' in backing
    assert "read_files('s3://openalex-ingest/awards/europepmc/nih_funder_map.json'" in cell('VIEW epmc_june_codes')
    cand = squash(code(cell('CREATE OR REPLACE TEMPORARY VIEW epmc_candidate')))
    assert 'FROM epmc_backing b JOIN openalex.funders.funder_mention_resolution r' in cand   # only strings behind served pairs
    assert 'LEFT ANTI JOIN epmc_backing b' in cand                                         # unbacked served pairs stay as served
    assert "AND NOT m.funder_name RLIKE '^[A-Z][A-Za-z&-]{1,7}$' moves" in cand   # a bare acronym alone never moves a pair
    assert 'WHERE NOT keeps AND NOT moves' in cand and 'held_over AS' in cand      # every string that doesn't move keeps its claim
    assert "source = 'europepmc'" not in cand   # no pair straight from the staged strings: only from those behind served pairs
    assert 'FROM epmc_backing b JOIN openalex.funders.funder_mention_resolution r' in cand
    merge = squash(code(cell('MERGE INTO openalex.awards.europepmc_work_funders')))
    assert merge.endswith('WHEN NOT MATCHED BY SOURCE THEN DELETE')
    assert 'WHEN MATCHED AND NOT (array_sort(array_distinct(t.award_ids)) <=> s.award_ids)' in merge   # sets, not order
    assert 'EPMC_NEW_CLAIM' in cell('EPMC_STAGE_SHORT')
    assert ':max_moved' in CELLS[1] and ':max_dropped' in CELLS[1]
    assert "'numbers must be resolved or as_served'" in CELLS[1]
    assert "'old_shells must be drop or keep'" in CELLS[1]


def test_numbers_as_served_keeps_grant_arrays_and_moves_only_served_numbers():
    cand = squash(code(cell('CREATE OR REPLACE TEMPORARY VIEW epmc_candidate')))
    assert "WHERE kept OR :numbers = 'as_served' GROUP BY mention_id" in cand   # default: only the numbers the resolver keeps
    assert "CASE WHEN :numbers = 'resolved' THEN coalesce(n.ids, array()) WHEN a.keeps THEN j.award_ids" in cand
    # a moved pair: the served array's numbers that the matcher lists for the moving strings, compared on letters and digits
    assert ("ELSE filter(coalesce(j.award_ids, array()), x -> array_contains( transform(coalesce(n.ids, array()), "
            "y -> regexp_replace(upper(y), '[^A-Z0-9]', '')), regexp_replace(upper(x), '[^A-Z0-9]', ''))) END") in cand
    assert 'j.work_id = a.work_id AND j.funder_id = a.served_funder_id' in cand   # the pair's own served array
    gates = squash(code(cell('EPMC_STAGE_SHORT')))
    assert "assert_true(:numbers = 'resolved' OR (SELECT count(*) FROM" in gates and 'EPMC_NEW_NUMBER' in gates


def test_old_shells_keep_deletes_no_shell():
    merge = squash(code(cell(f'MERGE INTO {RAW}')))
    assert "WHEN NOT MATCHED BY SOURCE AND t.provenance = 'europepmc_work_funders' AND :old_shells = 'drop' THEN DELETE" in merge
    assert merge.count('DELETE') == 1


def test_gates_run_before_any_write_and_counts_are_fixed_before_the_merge():
    order = [i for i, c in enumerate(CELLS) for needle in ('EPMC_ANSWERS_STALE', 'EPMC_STAGE_SHORT', 'SET VAR epmc_counts',
                                                          f'MERGE INTO {LEG}', f'MERGE INTO {RAW}', 'pairs_moved_in',
                                                          'DELETE FROM openalex.funders.funder_mentions ') if needle in c]
    assert order == sorted(order) and len(order) == 7, order
    gates = squash(code(cell('EPMC_STAGE_SHORT')))
    for g in ('EPMC_NULL_KEY', 'EPMC_FUNDER_NOT_LIVE', 'EPMC_NEW_CLAIM', 'EPMC_NEW_NUMBER', 'EPMC_STAGE_SHORT', 'EPMC_MOVED_CEILING',
              'EPMC_DROPPED_CEILING'):
        assert g in gates, g
    assert 'epmc_counts.moved_in pairs_moved_in' in cell('pairs_moved_in')


def test_shells_keep_the_june_rule():
    shells = squash(code(cell('CREATE OR REPLACE TEMPORARY VIEW europepmc_work_funder_awards')))
    assert f'FROM {LEG} ewf' in shells
    assert "WHERE COALESCE(g.decision, 'mint') <> 'suppress'" in shells   # the #690 guard
    assert "'europepmc_work_funders' AS provenance" in shells
    assert "ABS(XXHASH64(CONCAT(f.funder_id, ':', e.normalized_award_id))) % 9000000000 AS id" in shells
    assert 'RLIKE \'^ERC[-_ ]?(19|20)[0-9]{2}' in shells   # the ERC call-code guard


def test_one_off_job_runs_stage_then_funder_names_then_reader_and_never_by_itself():
    import yaml
    jobs = yaml.safe_load((ROOT / 'jobs/europepmc_work_funders.yaml').read_text())['resources']['jobs']
    job = jobs['EuropePMC_Work_Funders']
    assert 'schedule' not in job and 'trigger' not in job and 'continuous' not in job   # run by hand only
    assert job['max_concurrent_runs'] == 1 and job['queue']['enabled'] and job['git_source']['git_branch'] == 'main'
    assert job['email_notifications']['on_failure']
    t = {x['task_key']: x for x in job['tasks']}
    assert list(t) == ['stage_europepmc_funder_mentions', 'run_funder_names', 'create_europepmc_work_funders']
    assert t['run_funder_names']['run_job_task']['job_id'] == '${resources.jobs.Funder_Names.id}'
    assert [d['task_key'] for d in t['run_funder_names']['depends_on']] == ['stage_europepmc_funder_mentions']
    assert [d['task_key'] for d in t['create_europepmc_work_funders']['depends_on']] == ['run_funder_names']
    assert t['stage_europepmc_funder_mentions']['notebook_task']['base_parameters'] == {
        'files': 's3://openalex-ingest/awards/europepmc/europepmc_funding_*.jsonl.gz'}
    p = t['create_europepmc_work_funders']['notebook_task']['base_parameters']
    assert set(p) == {'max_moved', 'max_dropped', 'numbers', 'old_shells'}
    assert p['numbers'] == 'resolved'   # as_served only by run-now notebook_params (RUN.md fallback)
    assert p['old_shells'] == 'drop'    # keep only by run-now, the night a retirement list's targets are minted
    for k in ('max_moved', 'max_dropped'):
        assert p[k].isdigit() and 0 < int(p[k]) <= 20000000, f'set {k} from the dev re-match before the push'
    assert 'jobs/europepmc_work_funders.yaml' in (ROOT / 'databricks.yml').read_text()
