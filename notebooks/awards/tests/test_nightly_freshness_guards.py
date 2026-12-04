"""The two readers of the Nightly Grants scratch (DataCite Work Funders, Produce NIH PubMed Relinks) read it as the run whose grants
are served wrote it, and count only data commits when they read a scratch table's Delta history (oxjob #1501).

Since 3 Dec 2026 each reader pins every scratch table it reads to the served run's last data commit on it (the run named by
work_awards.release_id, SUCCEEDED, its job run id and window in the history) and reads it by time travel. A later failed run that
rewrites the scratch (Wed 2 Dec: DataCite failed closed on Thu 3 Dec) no longer stops them; there is no freshness window.

Table maintenance (OPTIMIZE, VACUUM, statistics, table properties, REORG) rewrites files or metadata, not rows, and runs on
its own schedule. Prod history shows COMPUTE STATS and SET TBLPROPERTIES commits on the scratch tables, which neither guard's
old list named, and DataCite pinned max(version) of every commit, so an OPTIMIZE landing during its build failed it. Both
files now carry one list, byte-identical, and DataCite pins and re-checks the latest data version.

The behaviour tests run the notebooks' own guard SQL in DuckDB via sqlglot on a fake history and skip without them.
"""
import json
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
CELLS = json.loads((ROOT / 'notebooks/awards/CreateDataCiteWorkFunders.ipynb').read_text())['cells']
DATACITE = ''.join(''.join(c['source']) for c in CELLS)
DATACITE_CODE = '\n'.join(''.join(c['source']) for c in CELLS if c['cell_type'] == 'code')
NIH = (ROOT / 'notebooks/awards/ProduceNihPubmedRelinks.sql').read_text()
MAINTENANCE = ("('OPTIMIZE','VACUUM START','VACUUM END','ANALYZE','COMPUTE STATISTICS','COMPUTE STATS','SET TBLPROPERTIES',"
               "'UNSET TBLPROPERTIES','REORG','UPGRADE PROTOCOL','ROW TRACKING BACKFILL')")
DATA_OPS = ('WRITE', 'MERGE', 'UPDATE', 'DELETE', 'TRUNCATE', 'RESTORE', 'STREAMING UPDATE', 'CREATE TABLE AS SELECT',
            'REPLACE TABLE AS SELECT', 'CREATE OR REPLACE TABLE AS SELECT', 'CREATE TABLE', 'CREATE OR REPLACE TABLE', 'COPY INTO')


def lists(text):
    return re.findall(r"operation NOT IN (\([^)]*\))", text)


def test_one_maintenance_list_in_both_guards():
    assert lists(DATACITE) == [MAINTENANCE]        # the map's pin
    assert lists(NIH) == [MAINTENANCE] * 7         # one per scratch table
    named = set(re.findall(r"'([^']+)'", MAINTENANCE))
    assert {'COMPUTE STATS', 'SET TBLPROPERTIES'} <= named   # seen on the prod scratch tables, 20 Nov
    assert {'UPGRADE PROTOCOL', 'ROW TRACKING BACKFILL'} <= named   # work_awards gained row tracking, 30 Nov (rows unchanged)
    assert not named & set(DATA_OPS)


def test_every_history_read_is_filtered():
    for text in (DATACITE, NIH):
        for m in re.finditer(r"\(DESCRIBE HISTORY openalex\.awards\.\w+\)", text):
            assert text[m.end():m.end() + 80].lstrip().startswith('WHERE operation NOT IN'), text[m.start():m.end() + 80]


def test_every_scratch_read_is_pinned():
    # DataCite: one time-travel view; every other mention of the map is its history or the recorded relation name
    assert "FROM openalex.awards.ngr_work_key_map VERSION AS OF ' || datacite_award_key_map_version" in DATACITE
    code = '\n'.join(l for l in DATACITE_CODE.splitlines() if not l.lstrip().startswith('--'))
    after = [code[m.end():m.end() + 14] for m in re.finditer(r"openalex\.awards\.ngr_work_key_map", code)]
    assert sorted(a[0] if a[0] in ")'" else a for a in after) == sorted(["'", ')', ' VERSION AS OF'])   # name, history, pinned view
    # NIH: seven time-travel views, and outside the history reads and those views the scratch is only read through them
    tables = re.findall(r"CREATE OR REPLACE TEMP VIEW nihp_(ngr_\w+) AS SELECT \* FROM openalex\.awards\.(ngr_\w+) VERSION AS OF ' \|\| nihp_pins\['(ngr_\w+)'\]", NIH)
    assert len(tables) == 7 and all(a == b == c for a, b, c in tables)
    code = '\n'.join(l for l in NIH.splitlines() if not l.lstrip().startswith('--'))
    assert set(re.findall(r"openalex\.awards\.(ngr_\w+)", code)) == {t for t, _, _ in tables}
    assert len(re.findall(r"openalex\.awards\.ngr_\w+", code)) == 7 * 2   # each table: its history and its view
    assert {t for t in re.findall(r"\bnihp_(ngr_\w+)", code)} == {t for t, _, _ in tables}
    assert 'INTERVAL 30 HOURS' not in DATACITE and 'INTERVAL 30 HOURS' not in NIH


@pytest.fixture
def con():
    duckdb = pytest.importorskip('duckdb')
    pytest.importorskip('sqlglot')
    c = duckdb.connect()
    c.execute("CREATE TABLE runs (run_id VARCHAR, databricks_run_id VARCHAR, status VARCHAR, started_at TIMESTAMP, finished_at TIMESTAMP)")
    c.execute("INSERT INTO runs VALUES ('night', 'R1', 'SUCCEEDED', now() - INTERVAL 6 HOUR, now() - INTERVAL 4 HOUR), "
              "('older', 'R0', 'SUCCEEDED', now() - INTERVAL 50 HOUR, now() - INTERVAL 48 HOUR), "
              "('failed', 'X1', 'FAILED', now() - INTERVAL 3 HOUR, now() - INTERVAL 2 HOUR)")
    c.execute("CREATE TABLE hist (version BIGINT, timestamp TIMESTAMP, operation VARCHAR, job STRUCT(jobRunId VARCHAR))")
    c.execute("INSERT INTO hist VALUES (1, now() - INTERVAL 49 HOUR, 'CREATE OR REPLACE TABLE AS SELECT', {'jobRunId': 'R0'}), "
              "(2, now() - INTERVAL 5 HOUR, 'CREATE OR REPLACE TABLE AS SELECT', {'jobRunId': 'R1'})")
    c.execute("CREATE TABLE work_awards (release_id VARCHAR)")
    c.execute("INSERT INTO work_awards VALUES ('night'), ('night')")
    return c


def add(con, *ops, hours_ago=3):
    v = con.execute('SELECT max(version) FROM hist').fetchone()[0]
    for i, (op, owner) in enumerate(ops, 1):
        con.execute("INSERT INTO hist VALUES (?, now() - ? * INTERVAL 1 HOUR + ? * INTERVAL 1 MINUTE, ?, {'jobRunId': ?})",
                    [v + i, hours_ago, i, op, owner])


def duck(sql):
    import sqlglot
    sql = re.sub(r"\(DESCRIBE HISTORY openalex\.awards\.\w+\)", 'hist', sql)
    sql = sql.replace('openalex.awards.award_nightly_runs', 'runs').replace('openalex.awards.work_awards', 'work_awards')
    return sqlglot.parse_one(sql, read='spark').sql(dialect='duckdb')


def scalar(text, var):
    i = text.index(f'SET VAR {var} = ') + len(f'SET VAR {var} = ')
    j = text.index('\n\n', i) if text.find(';', i) < 0 or text.find('\n\n', i) < text.find(';', i) else text.index(';', i)
    return text[i:j].strip()


def served(con, text, var):
    q = scalar(text, var)
    return con.execute('SELECT ' + duck(q)).fetchone()[0]


def datacite_pin(con):
    run = served(con, DATACITE, 'datacite_award_key_run')
    q = scalar(DATACITE, 'datacite_award_key_map_version').replace('datacite_award_key_run', "'%s'" % run if run else 'NULL')
    return con.execute('SELECT ' + duck(q)).fetchone()[0]


def nih_pins(con):
    """The notebook's pin query (its CTEs and per-table max), every history read bound to the one fake history: {table: version}."""
    run = served(con, NIH, 'nihp_served_run')
    q = scalar(NIH, 'nihp_pins')
    q = q[q.index('WITH run AS'):q.index('SELECT map_from_entries')] + q[q.index('SELECT h.t, max(h.version) v'):].rstrip(')').rstrip()
    q = q.replace('nihp_served_run', "'%s'" % run if run else 'NULL')
    return dict(con.execute(duck(q)).fetchall())


def both(con):
    pins = nih_pins(con)
    assert len(set(pins.values())) <= 1
    return datacite_pin(con), (next(iter(pins.values())) if pins else None), len(pins)


def test_both_readers_pin_the_served_runs_last_data_commit(con):
    assert both(con) == (2, 2, 7)


def test_a_failed_run_that_rewrites_the_scratch_after_the_served_one_changes_nothing(con):
    add(con, ('CREATE OR REPLACE TABLE AS SELECT', 'X1'), ('WRITE', 'X1'))   # Wed 2 Dec: the failed run's v291, v292
    assert both(con) == (2, 2, 7)


def test_maintenance_commits_never_become_the_pin(con):
    add(con, ('OPTIMIZE', 'R1'), ('COMPUTE STATS', 'R1'), ('SET TBLPROPERTIES', 'M3'), ('VACUUM START', 'M4'), ('VACUUM END', 'M4'),
        ('REORG', 'M5'), hours_ago=4.5)   # inside the served run's window, some by its own job run
    assert both(con) == (2, 2, 7)


def test_a_data_commit_by_another_job_run_inside_the_window_is_not_the_runs(con):
    add(con, ('WRITE', 'Z9'), hours_ago=4.5)
    assert both(con) == (2, 2, 7)
    add(con, ('MERGE', 'R1'), hours_ago=4.2)          # the served run's own later write (v4) is its final state
    assert both(con) == (4, 4, 7)


def test_an_old_served_run_still_pins_there_is_no_freshness_window(con):
    con.execute("UPDATE work_awards SET release_id = 'older'")   # e.g. two failed nights since the last good one
    assert both(con) == (1, 1, 7)


def test_no_pin_unless_one_succeeded_run_is_served(con):
    con.execute("INSERT INTO work_awards VALUES ('failed')")      # two release ids: a half-published table
    assert both(con) == (None, None, 0)
    con.execute("DELETE FROM work_awards WHERE release_id <> 'failed'")   # served from a run that did not succeed
    assert both(con) == (None, None, 0)


def test_a_served_run_that_wrote_nothing_has_no_pin(con):
    con.execute("DELETE FROM hist WHERE job.jobRunId = 'R1'")
    assert both(con) == (None, None, 0)
