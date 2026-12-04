"""ProduceNihPubmedRelinks: the institute + serial route without a year cutoff (oxjob #2544), and the one-run catch-up window.

Contract tests on the notebook and job, plus the notebook's own candidate cell run in DuckDB on a few papers. The live sizing and
the blind check of the links it adds are in oxjob #2544.
"""
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]
SQL = (ROOT / 'notebooks/awards/ProduceNihPubmedRelinks.sql').read_text()
CELLS = SQL.split('-- COMMAND ----------')


def code(text):
    return '\n'.join(re.sub(r'\s+--\s.*$', '', l) for l in text.splitlines() if not l.strip().startswith('--'))


def cell(needle):
    found = [c for c in CELLS if needle in c]
    assert len(found) == 1, (needle, len(found))
    return code(found[0]).strip()


def test_the_institute_serial_route_has_no_year_cutoff_and_keeps_the_date_guard():
    c = ' '.join(cell('CREATE OR REPLACE TEMP VIEW nihp_candidates AS').split())
    assert 'py >= 1990' not in c                                               # no year cutoff
    assert '(py IS NULL OR first_year IS NULL OR py >= first_year - 1)' in c   # a reused serial: the project started after the paper
    assert "NOT (route = 'ic_serial' AND py < 1990 AND first_year IS NULL)" in c   # before 1990 the guard needs a start year
    assert 'HAVING count(*) = 1' in c                                          # an institute + serial on two cores is no claim


def test_rescan_from_is_validated_and_only_moves_the_window_start():
    assert "assert_true(:rescan_from = '' OR try_cast(:rescan_from AS TIMESTAMP) IS NOT NULL" in code(CELLS[1])
    uses = [c for c in CELLS if ':rescan_from' in code(c)]
    assert len(uses) == 2 and 'SET VAR nihp_wm_from' in code(uses[1])
    task = yaml.safe_load((ROOT / 'jobs/produce_nih_pubmed_relinks.yaml').read_text())
    params = task['resources']['jobs']['Produce_Nih_Pubmed_Relinks']['tasks'][0]['notebook_task']['base_parameters']
    assert params == {'relink_map': 'openalex.awards.award_relink_map', 'max_rows': '50000', 'rescan_from': ''}   # nightly: the window


def test_one_retry_lands_inside_the_start_window_and_every_run_ends_before_the_nightly_binds():
    job = yaml.safe_load((ROOT / 'jobs/produce_nih_pubmed_relinks.yaml').read_text())['resources']['jobs']['Produce_Nih_Pubmed_Relinks']
    task = job['tasks'][0]
    assert (task['max_retries'], task['min_retry_interval_millis'], task['retry_on_timeout']) == (1, 2_700_000, False)
    _, minute, hour = job['schedule']['quartz_cron_expression'].split()[:3]
    start = int(hour) * 60 + int(minute)                       # 22:30 UTC
    window = re.search(r"hour\(current_timestamp\(\)\) = 23 AND minute\(current_timestamp\(\)\) < (\d+)\)\)\s*THEN raise_error\('OUTSIDE_WINDOW", SQL)
    write_by = re.search(r"hour\(current_timestamp\(\)\) = 23 AND minute\(current_timestamp\(\)\) < (\d+)\)\)\)\) THEN\s+SIGNAL", SQL)
    assert window and write_by, 'the notebook start window and write deadline moved'
    retry = start + 1 + task['min_retry_interval_millis'] // 60_000   # the lock check fails in the first minute
    assert retry + 8 <= 23 * 60 + int(write_by.group(1)) and retry <= 23 * 60 + int(window.group(1))   # a run takes 5-8 min
    assert start + job['timeout_seconds'] // 60 <= 24 * 60      # the whole run, retry included, ends by 00:00 UTC (Nightly binds)


AWARD_KEYS = ("award_id BIGINT, funder_id BIGINT, funder_award_id VARCHAR, provenance VARCHAR, entity_kind VARCHAR, is_supplied BOOLEAN, "
              "core VARCHAR, display_name VARCHAR, pi_given VARCHAR, pi_family VARCHAR, start_year INT, end_year INT")
PUBMED_KEYS = ("work_id BIGINT, agency VARCHAR, gid VARCHAR, key VARCHAR, kind VARCHAR, is_clean BOOLEAN, keys_in_string INT, "
               "publication_year INT, is_xpac BOOLEAN, type VARCHAR, recent_main BOOLEAN")


def candidates(awards, papers):
    """The notebook's nihp_candidates cell on DuckDB copies of its inputs: awards (award_id, funder_award_id, core, start_year) and
    papers (work_id, gid, key, kind, publication_year). Returns {work_id: (route, core, net_new)}."""
    duckdb = pytest.importorskip('duckdb')
    sqlglot = pytest.importorskip('sqlglot')
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS openalex")
    con.execute('CREATE SCHEMA openalex.awards')
    con.execute('CREATE TABLE nihp_ngr_work_survivors (loser_work_id BIGINT, survivor_work_id BIGINT)')   # the pinned scratch view
    con.execute('CREATE TABLE openalex.awards.work_awards (work_id BIGINT, award STRUCT(id VARCHAR))')
    con.execute(f'CREATE TABLE nihp_award_keys ({AWARD_KEYS})')
    con.execute(f'CREATE TABLE nihp_pubmed_keys ({PUBMED_KEYS})')
    con.execute('CREATE TABLE nihp_fold_map (loser_id BIGINT, target_id BIGINT, batch_id VARCHAR, core VARCHAR)')
    for a, fid, core, start in awards:
        con.execute("INSERT INTO nihp_award_keys VALUES (?, 4320332161, ?, 'nih_exporter', 'DIRECT', true, ?, 'T', NULL, NULL, ?, NULL)",
                    [a, fid, core, start])
    for w, gid, key, kind, py in papers:
        con.execute("INSERT INTO nihp_pubmed_keys VALUES (?, 'NIGMS NIH HHS', ?, ?, ?, true, 1, ?, false, 'article', false)",
                    [w, gid, key, kind, py])
    view = sqlglot.transpile(cell('CREATE OR REPLACE TEMP VIEW nihp_candidates AS'), read='spark', write='duckdb')[0]
    con.execute(view.replace('CREATE OR REPLACE TEMPORARY VIEW', 'CREATE VIEW', 1).replace('CREATE OR REPLACE TEMP VIEW', 'CREATE VIEW', 1))
    return {w: (r, c, n) for w, r, c, n in con.execute('SELECT work_id, route, core, net_new FROM nihp_candidates').fetchall()}


def test_a_pre_1990_paper_takes_its_project_by_institute_and_serial_unless_the_serial_was_reused():
    awards = [(1, 'F32GM016224', 'F32GM016224', 1994),    # 'GM 16224' in a 1982 paper is an older grant: the serial was reused
              (2, '5R01GM024488-06', 'R01GM024488', 1979),
              (3, 'R01HL023841', 'R01HL023841', 1978), (4, 'R37HL023841', 'R37HL023841', 1983),   # one serial, two projects
              (5, '5R01AA002696-10', 'R01AA002696', 1977),
              (6, 'R01CA017290', 'R01CA017290', None), (7, 'Z01HL000328', 'Z01HL000328', None)]
    papers = [(11, 'GM 16224', 'GM016224', 'ic_serial', 1982), (12, 'GM-24488', 'GM024488', 'ic_serial', 1982),
              (13, 'HL 23841', 'HL023841', 'ic_serial', 1983), (14, 'R01 AA02696', 'R01AA002696', 'core', 1983),
              (15, 'CA17290', 'CA017290', 'ic_serial', 1984), (16, 'HL-00328', 'HL000328', 'ic_serial', 1995)]
    got = candidates(awards, papers)
    assert got[11] == ('ic_serial', 'F32GM016224', False)   # the date guard: the project started 12 years after the paper
    assert got[12] == ('ic_serial', 'R01GM024488', True)    # was held by the 1990 cutoff
    assert 13 not in got                                     # two projects carry HL023841
    assert got[14] == ('core', 'R01AA002696', True)
    assert got[15] == ('ic_serial', 'R01CA017290', False)   # before 1990 with no start year: the guard cannot tell
    assert got[16] == ('ic_serial', 'Z01HL000328', True)    # from 1990 on, as before
