"""build_awards.keep_created_date, run offline: a served grant's created_date never moves later than last night's."""
import pytest
from test_funding_population import DB
import build_awards


def night(restore=False):
    c = DB()
    if restore:
        c.has_extra = lambda name: name == 'created_date_restore'
    # last night's served grants: 1 a Crossref-mention grant re-stamped every run, 2 a stable funder-list grant, 3 retired tonight
    c.sql("""CREATE TABLE awards_v AS SELECT * FROM (VALUES
      (1, TIMESTAMP '2026-12-02 15:01:00'), (2, TIMESTAMP '2026-07-13 00:00:00'), (3, TIMESTAMP '2026-09-17 00:00:00')) t(id, created_date)""")
    # tonight's candidate: the elected rows' own dates (1 re-stamped by tonight's reader run), 4 new tonight
    c.sql("""CREATE TABLE awards_candidate AS SELECT * FROM (VALUES
      (1, 'crossref_work_funders', TIMESTAMP '2026-12-03 15:01:00', 'A'),
      (2, 'nserc_open_data', TIMESTAMP '2026-07-13 00:00:00', 'B'),
      (4, 'crossref_work_funders', TIMESTAMP '2026-12-03 15:01:00', 'D')) t(id, provenance, created_date, display_name)""")
    if restore:
        c.sql("""CREATE TABLE created_date_restore_v AS SELECT * FROM (VALUES
          (1, TIMESTAMP '2024-05-01 00:00:00'), (9, TIMESTAMP '2020-01-01 00:00:00')) t(id, created_date)""")
    return c


def dates(c):
    return {r.id: str(r.created_date) for r in c.sql('SELECT id, created_date FROM awards_candidate ORDER BY id').collect()}


def test_a_restamped_grant_keeps_last_nights_date_and_a_new_one_its_own():
    c = night()
    build_awards.keep_created_date(c)
    assert dates(c) == {1: '2026-12-02 15:01:00', 2: '2026-07-13 00:00:00', 4: '2026-12-03 15:01:00'}
    assert c.checks == {'CREATED_DATE_SAME_ROWS': True, 'CREATED_DATE_KEPT': True}
    assert c.counts['created_date_kept_earlier'] == 1


def test_the_restore_puts_back_the_date_served_before_the_churn():
    c = night(restore=True)
    build_awards.keep_created_date(c)
    assert dates(c) == {1: '2024-05-01 00:00:00', 2: '2026-07-13 00:00:00', 4: '2026-12-03 15:01:00'}
    assert c.counts['created_date_kept_earlier'] == 1


def test_columns_keep_their_order():
    c = night()
    before = c.sql('SELECT * FROM awards_candidate LIMIT 0').columns
    build_awards.keep_created_date(c)
    assert c.sql('SELECT * FROM awards_candidate LIMIT 0').columns == before


PLACEHOLDERS = ['', 'NULL', 'nil', 'None', 'N/A', 'na', 'Not applicable', 'No aplica', 'UNKNOWN', 'Untitled', 'Sem título', 'SEM TÍTULO', 'Sem titulo', 'TBC',
                'tbd', 'a definir', 'A designar', 'No publicable', 'XXX', '-', '--', '0']


@pytest.mark.parametrize('text', PLACEHOLDERS)
def test_a_placeholder_is_served_as_no_value_and_the_other_field_is_untouched(text):
    c = night()
    c.sql("ALTER TABLE awards_candidate ADD COLUMN description VARCHAR")
    c.db.execute("UPDATE awards_candidate SET display_name=?, description='About mice' WHERE id=1", [f' {text} '])
    c.db.execute("UPDATE awards_candidate SET display_name='Mice', description=? WHERE id=2", [text])
    build_awards.keep_created_date(c)
    assert c.db.execute('SELECT display_name, description FROM awards_candidate WHERE id<4 ORDER BY id').fetchall() == [(None, 'About mice'), ('Mice', None)]


@pytest.mark.parametrize('text', ['Null hypothesis', 'Unknown unknowns in ecology', 'N/A-type receptors', 'Sem título: arte e museu', 'NAD', '007', '-1', 'None of the above'])
def test_a_title_that_only_contains_a_placeholder_is_kept_as_it_is(text):
    c = night()
    c.sql("ALTER TABLE awards_candidate ADD COLUMN description VARCHAR")
    c.db.execute('UPDATE awards_candidate SET display_name=?, description=? WHERE id=1', [f' {text} ', text])
    build_awards.keep_created_date(c)
    assert c.db.execute('SELECT display_name, description FROM awards_candidate WHERE id=1').fetchall() == [(f' {text} ', text)]


def test_the_gate_stops_a_night_that_moves_a_served_date_later():
    c = night()
    build_awards.keep_created_date(c)
    c.sql("UPDATE awards_candidate SET created_date = TIMESTAMP '2026-12-04 00:00:00' WHERE id = 2")
    with pytest.raises(RuntimeError, match='CREATED_DATE_KEPT'):
        c.zero('CREATED_DATE_KEPT', 'SELECT a.id FROM awards_candidate a JOIN awards_v p ON p.id=a.id WHERE a.created_date>p.created_date')


def test_project_calls_it_after_the_last_metadata_step_and_before_the_candidate_gates():
    import inspect
    src = inspect.getsource(build_awards.project)
    assert src.index('uk_lineage.winner_metadata(c)') < src.index('keep_created_date(c)') < src.index("c.zero('CANDIDATE_UNIQUE'")
