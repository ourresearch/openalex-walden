"""TagPdfAwardsIncremental, step 3a's release (oxjob #2373, 9 Dec): the works whose strings are all decided go on to steps 3b-5
oldest first, until the texts of their new tag links reach a run's budget (25,000 texts or $8 at list, counted as step 3c's
fuse counts them); the rest stay queued, decided, and go first on a later run. Before it, a run over step 3c's tag fuses
(30,000 texts, $10) stopped before step 6c, every decided work stayed queued, and each later run carried more and stopped too.
The DuckDB tests run the notebook's own release, staging and step 6c cells (sqlglot carries them over), with a small budget."""
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
SQL = (ROOT / 'notebooks/awards/TagPdfAwardsIncremental.sql').read_text()
CELLS = SQL.split('-- COMMAND ----------')

RELEASE = 'CREATE OR REPLACE TABLE openalex.pdf.funder_claims_release_run AS'
STAGING = 'INSERT OVERWRITE openalex.pdf.funder_matches_staging\nSELECT DISTINCT w.work_id'
LEAVE = 'AS released,'


def cell(needle):
    found = [c for c in CELLS if needle in c]
    assert len(found) == 1, (needle, len(found))
    return found[0]


def code(c):
    return '\n'.join(l for l in c.splitlines() if not l.strip().startswith('--')).strip().rstrip(';')


def squash(s):
    return ' '.join(code(s).split())


def test_the_release_budget_sits_under_step_3cs_fuses():
    settings = squash(cell('CREATE OR REPLACE TEMP VIEW release_settings'))
    texts, dollars = (float(x) for x in re.search(r'SELECT (\d+) AS tag_texts, ([\d.]+) AS tag_list_dollars', settings).groups())
    fuse = squash(cell('AS volume_check'))
    fuse_texts = float(re.search(r"THEN concat\(work_id, all_sections\) END\) > (\d+)", fuse).group(1))
    fuse_dollars = float(re.search(r'WHEN max\(t\.list_dollars\) > (\d+)', fuse).group(1))
    assert (texts, dollars) == (25000, 8.0) and texts < fuse_texts and dollars < fuse_dollars
    # the budget counts a text as the fuse does: list price, ~3 characters a token, the prompt's ~3,000 characters, ~400 out
    price = '(length(t.all_sections) + 3000) / 3 * 0.10 / 1000000 + 400 * 0.50 / 1000000'
    assert price in squash(cell(RELEASE)) and price.replace('t.all_sections', 'all_sections') in fuse


def test_staging_and_step_6c_read_the_release():
    staging = squash(cell(STAGING))
    assert 'LEFT SEMI JOIN openalex.pdf.funder_claims_release_run r ON r.work_id = w.work_id' in staging
    assert 'decision IS NULL' not in staging   # the release holds only works whose strings are all decided
    leave = squash(cell(LEAVE))
    assert 'bool_and(q.decision IS NOT NULL) AND bool_or(r.work_id IS NOT NULL) AS released' in leave
    assert '(d.released OR (w.decision IS NULL AND w.found_at < d.run_cutoff - INTERVAL 14 DAYS))' in leave
    stats = squash(cell('AS decided_held_for_a_later_run'))
    assert "count_if(w.decision = 'link' AND r.work_id IS NOT NULL) AS linked" in stats
    # the release comes after step 3a's decisions and before this run's staging; step 6c comes after step 4
    order = [SQL.index(x) for x in ('WHEN MATCHED AND w.decision IS NULL THEN UPDATE SET w.decision', RELEASE, STAGING,
                                    'AS volume_check', LEAVE)]
    assert order == sorted(order), order


def test_a_backlog_the_budget_never_drains_fails_the_run_after_its_writes():
    alarm = squash(cell('AS release_backlog_check'))
    assert 'raise_error' in alarm and 'count(*) > 1000' in alarm
    assert 'HAVING bool_and(w.decision IS NOT NULL) AND min(w.found_at) < max(cp.run_cutoff) - INTERVAL 5 DAYS' in alarm
    assert SQL.index('AS release_backlog_check') > SQL.index('SET window_start = run_cutoff')   # after step 6's writes


def _duck(budget_texts, budget_dollars=1000.0):
    duckdb = pytest.importorskip('duckdb')
    sqlglot = pytest.importorskip('sqlglot')
    con = duckdb.connect()
    for schema in ('pdf', 'funders'):
        con.execute(f"ATTACH IF NOT EXISTS ':memory:' AS openalex")
        con.execute(f'CREATE SCHEMA IF NOT EXISTS openalex.{schema}')
    con.execute('CREATE TABLE openalex.pdf.funder_claims (mention_id VARCHAR, work_id BIGINT, funder_name VARCHAR, all_sections VARCHAR, '
                'source VARCHAR, found_at TIMESTAMP, decision VARCHAR, decided_funder_id BIGINT)')
    con.execute('CREATE TABLE openalex.pdf.funder_award_parse_checkpoint (run_cutoff TIMESTAMP)')
    con.execute("INSERT INTO openalex.pdf.funder_award_parse_checkpoint VALUES ('2026-12-12 05:00:00')")
    con.execute('CREATE TABLE openalex.pdf.funder_matches_staging (work_id BIGINT, all_sections VARCHAR, funder_name VARCHAR, '
                'funder_display_name VARCHAR, funder_id VARCHAR, funder_id_numeric BIGINT, ror_id VARCHAR, doi VARCHAR, source VARCHAR)')
    con.execute('CREATE TABLE openalex.funders.funders_api (id BIGINT, display_name VARCHAR, ids STRUCT(ror VARCHAR, doi VARCHAR))')
    con.execute("INSERT INTO openalex.funders.funders_api VALUES (1, 'Funder One', {'ror': 'r1', 'doi': 'd1'}), "
                "(2, 'Funder Two', {'ror': 'r2', 'doi': 'd2'})")
    con.execute(f'CREATE TABLE release_settings AS SELECT {budget_texts} AS tag_texts, {budget_dollars} AS tag_list_dollars')
    duck = lambda needle: sqlglot.parse_one(code(cell(needle)), read='databricks')
    release = duck(RELEASE).sql(dialect='duckdb')
    staging = duck(STAGING).expression.sql(dialect='duckdb')
    leave = duck(LEAVE).sql(dialect='duckdb')

    def run(fuse_texts):
        """One tagger run from step 3a's release to step 6c: staging, then step 3c's tag-text count against a fuse (an upper bound
        of the fuse's own count: every staged tag text, none already linked), then step 6c. Returns (texts, stopped)."""
        con.execute(release)
        con.execute('DELETE FROM openalex.pdf.funder_matches_staging')
        con.execute('INSERT INTO openalex.pdf.funder_matches_staging ' + staging)
        texts = con.execute("SELECT count(DISTINCT (work_id, all_sections)) FROM openalex.pdf.funder_matches_staging "
                            "WHERE source = 'pdf_tag'").fetchone()[0]
        if texts > fuse_texts:
            return texts, True   # raise_error: steps 4-6 never run; the queue stays as it was
        con.execute(leave)
        return texts, False
    return con, run


def _queue(con, works, day, tag=True, decided=True, text_len=100):
    """works new works found on `day`, each with one list claim kept and (tag) one tag claim linked, on its own text."""
    rows = []
    start = con.execute('SELECT coalesce(max(work_id), 0) FROM openalex.pdf.funder_claims').fetchone()[0]
    for w in range(start + 1, start + 1 + works):
        text = f'text of W{w} ' + 'x' * text_len
        rows.append((f'm{w}a', w, 'National Institutes of Health', text, 'pdf', day, 'keep' if decided else None, 1 if decided else None))
        if tag:
            rows.append((f'm{w}b', w, 'Carlsberg Foundation', text, 'pdf_tag', day, 'link' if decided else None, 2 if decided else None))
    con.executemany('INSERT INTO openalex.pdf.funder_claims VALUES (?, ?, ?, ?, ?, ?, ?, ?)', rows)


def _left(con):
    return con.execute('SELECT count(DISTINCT work_id) FROM openalex.pdf.funder_claims').fetchone()[0]


def test_the_release_goes_oldest_first_up_to_the_budget_and_holds_the_rest_decided():
    con, run = _duck(budget_texts=5)
    _queue(con, 4, '2026-12-08 05:00:00')                   # W1-W4: the oldest
    _queue(con, 4, '2026-12-09 05:00:00')                   # W5-W8
    _queue(con, 3, '2026-12-09 05:00:00', tag=False)        # W9-W11: no tag link, always go
    _queue(con, 2, '2026-12-09 05:00:00', decided=False)    # W12-W13: a string still unanswered, stay
    assert run(fuse_texts=6) == (5, False)
    released = sorted(r[0] for r in con.execute('SELECT work_id FROM openalex.pdf.funder_claims_release_run').fetchall())
    assert released == [1, 2, 3, 4, 5, 9, 10, 11]
    staged = sorted({r[0] for r in con.execute('SELECT work_id FROM openalex.pdf.funder_matches_staging').fetchall()})
    assert staged == released
    # step 6c: the released works leave; W6-W8 stay with their decisions, and go first on the next run
    left = con.execute('SELECT work_id, count(*), count(decision) FROM openalex.pdf.funder_claims GROUP BY 1 ORDER BY 1').fetchall()
    assert left == [(6, 2, 2), (7, 2, 2), (8, 2, 2), (12, 2, 0), (13, 2, 0)]
    assert run(fuse_texts=6) == (3, False) and _left(con) == 2


def test_the_dollar_budget_holds_back_long_texts():
    con, run = _duck(budget_texts=100, budget_dollars=0.0012)
    _queue(con, 3, '2026-12-09 05:00:00', text_len=100)     # ~$0.00034 a text at list
    _queue(con, 2, '2026-12-09 06:00:00', text_len=60000)   # ~$0.0024 a text: the first of them is over the budget
    assert run(fuse_texts=100)[0] == 3
    assert sorted(r[0] for r in con.execute('SELECT work_id FROM openalex.pdf.funder_claims_release_run').fetchall()) == [1, 2, 3]


def test_a_run_that_stops_at_3c_does_not_wedge_the_queue():
    """A pile over the fuse (a re-parse batch, the 3-day drop night): with no budget each run carries the whole pile and stops
    at the fuse; with the budget each run takes its share and the queue drains, also after a run that did stop at 3c."""
    con, run = _duck(budget_texts=10 ** 9)                  # no budget: the code before the release
    _queue(con, 25, '2026-12-09 05:00:00')
    for night in range(3):
        _queue(con, 2, f'2026-12-1{night} 05:00:00')        # each night's own finds pile on top
        assert run(fuse_texts=10)[1] is True                 # stopped at 3c, every night
    assert _left(con) == 31

    con.execute('UPDATE release_settings SET tag_texts = 8')   # the budget, under the fuse of 10
    nights = []
    for night in range(5):
        _queue(con, 2, f'2026-12-1{3 + night} 05:00:00')
        nights.append(run(fuse_texts=10))
    assert nights == [(8, False), (8, False), (8, False), (8, False), (8, False)]
    assert _left(con) == 31 + 10 - 40
    # oldest first: what is left is the newest
    assert con.execute('SELECT min(found_at) FROM openalex.pdf.funder_claims').fetchone()[0].day == 17
