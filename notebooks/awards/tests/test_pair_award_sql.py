"""Step 5p's own SQL, run on DuckDB through sqlglot (oxjob #2952): the tagger's hold, release and step 5b cells, then the apply
step's statements, on small papers. Each test is a night that filed a wrong link, or lost evidence, before 16 Dec 2026."""
import re
import sys
from pathlib import Path

import pytest

AWARDS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(AWARDS / 'pairing'))
import apply_answers as AA  # noqa: E402

CELLS = [c.strip() for c in (AWARDS / 'TagPdfAwardsIncremental.sql').read_text().split('-- COMMAND ----------')]
cell = lambda start: next(c for c in CELLS if re.sub(r'(?m)^--.*\n', '', c).lstrip().startswith(start))
HOLD_TABLE = cell('CREATE TABLE IF NOT EXISTS openalex.pdf.award_pairing_held')
HOLD = cell('MERGE INTO openalex.pdf.award_pairing_held h')
LEAVE = cell('MERGE INTO openalex.pdf.award_matches_staging p\nUSING (SELECT DISTINCT r.work_id, r.funder_id, r.funder_award_id, r.all_sections '
             'FROM openalex.pdf.award_pairing_run r')
STEP_5B = next(c for c in CELLS if c.startswith('-- Step 5b: drop cut-short numbers'))
NSF, DOE, CNPQ, FAPESP = 1, 2, 3, 4


class Night:
    def __init__(self):
        duckdb, self.sqlglot = pytest.importorskip('duckdb'), pytest.importorskip('sqlglot')
        self.c = duckdb.connect()
        # Java's regexes have lookahead and DuckDB's don't: both calls go to Python's
        self.c.create_function('rx_like', lambda s, p: re.search(p, s, re.ASCII) is not None, ['VARCHAR', 'VARCHAR'], 'BOOLEAN')
        self.c.create_function('rx_sub', lambda s, p, r: re.sub(p, re.sub(r'\$(\d)', r'\\g<\1>', r), s), ['VARCHAR'] * 3, 'VARCHAR')
        self.c.execute("ATTACH ':memory:' AS openalex")
        for s in ('pdf', 'funders'):
            self.c.execute(f'CREATE SCHEMA openalex.{s}')
        pair = 'work_id BIGINT, funder_id BIGINT, funder_award_id STRING, all_sections STRING'
        for t in (f'award_pairing_run ({pair}, verdict STRING, why STRING, is_new BOOLEAN, paired_at TIMESTAMP)',
                  f'award_matches_staging ({pair}, award_match_pattern STRING, from_funder_feed BOOLEAN, source STRING)',
                  'funder_matches_staging (work_id BIGINT, all_sections STRING, funder_name STRING, funder_display_name STRING, funder_id_numeric BIGINT)',
                  'grobid_award_matches (paper_id BIGINT, funder_id BIGINT, funder_award_id STRING, funding_sections STRING, batch_time TIMESTAMP)',
                  f'award_pairing_asks_run ({pair}, staged_at TIMESTAMP)',
                  'landing_page_funder_rows (kind STRING, work_id BIGINT, funder_id STRING, funder_award_id STRING, logged_at TIMESTAMP)',
                  'pdf_sentence_funder_rows (kind STRING, work_id BIGINT, funder_id STRING, funder_award_id STRING, logged_at TIMESTAMP)'):
            self.run(f'CREATE TABLE openalex.pdf.{t}')
        self.run('CREATE TABLE openalex.funders.funders_api (id BIGINT, country_code STRING)')
        self.run(HOLD_TABLE)

    def run(self, sql):
        g = self.sqlglot
        tree = g.parse_one(sql, read='spark')
        for n in list(tree.find_all(g.exp.RegexpLike)):
            n.replace(g.exp.Anonymous(this='rx_like', expressions=[n.this, n.expression]))
        for n in list(tree.find_all(g.exp.RegexpReplace)):
            n.replace(g.exp.Anonymous(this='rx_sub', expressions=[n.this, n.expression, n.args['replacement']]))
        for n in list(tree.find_all(g.exp.Anonymous)):
            if n.name.lower() == 'raise_error':
                n.set('this', 'error')
            if n.name.lower() == 'forall':
                n.replace(g.exp.Anonymous(this='list_bool_and', expressions=[g.exp.Anonymous(this='list_transform', expressions=n.expressions)]))
        return self.c.execute(tree.sql(dialect='duckdb'))

    def rows(self, sql):
        return self.c.execute(sql).fetchall()

    def tagger(self, pairs, names):
        """pairs: (work, funder, number, text, verdict, source); names: the funders step 3 found in each text."""
        for w, f, n, text, v, src in pairs:
            self.c.execute("INSERT INTO openalex.pdf.award_pairing_run VALUES (?, ?, ?, ?, ?, 'why', true, now())", [w, f, n, text, v])
            self.c.execute('INSERT INTO openalex.pdf.award_matches_staging VALUES (?, ?, ?, ?, ?, false, ?)',
                           [w, f, n, text, r'\b' + re.sub(r'([\[\](){}+*?^$.|\\])', r'\\\1', n) + r'\b', src])
        for (w, text), funders in names.items():
            for f in funders:
                self.c.execute("INSERT INTO openalex.pdf.funder_matches_staging VALUES (?, ?, 'x', 'x', ?)", [w, text, f])
        self.run(HOLD)
        self.c.execute("""INSERT INTO openalex.pdf.award_pairing_asks_run
            SELECT work_id, funder_id, funder_award_id, all_sections, now() FROM openalex.pdf.award_pairing_held""")
        self.run(LEAVE)

    def step_5b(self):
        self.run(STEP_5B)

    def steps_5a_and_5b(self, removed):
        """Every cell from step 5a's flags to step 5c, in the notebook's order; the judge removes the funders in `removed`."""
        first = CELLS.index(cell('CREATE OR REPLACE TABLE openalex.pdf.award_number_candidates_run'))
        for c in CELLS[first:next(i for i, c in enumerate(CELLS) if c.startswith('-- Step 5c'))]:
            if 'INSERT INTO openalex.pdf.award_number_checks ' in c:
                self.c.execute("""INSERT INTO openalex.pdf.award_number_checks BY NAME SELECT work_id, funder_id, funder_award_id, text_sha,
                    '2' AS pick, list_contains(?, funder_id) AS removed, now()::TIMESTAMP AS checked_at
                    FROM openalex.pdf.award_number_candidates_run""", [sorted(removed)])
            elif 'award_number_checks_run' not in c:
                self.run(c)

    def award_records(self, *records):
        self.c.execute('CREATE SCHEMA openalex.awards')
        self.c.execute('CREATE MACRO openalex.awards.award_fits_format(f, n) AS false')
        self.run('CREATE TABLE openalex.awards.openalex_awards (funder_id BIGINT, funder_award_id STRING, provenance STRING)')
        self.run('CREATE TABLE openalex.funders.funder_resolver_lineage (funder_id BIGINT, ancestor_id BIGINT)')
        for funder, number in records:
            self.c.execute("INSERT INTO openalex.awards.openalex_awards VALUES (?, ?, 'funder')", [funder, number])

    def answer(self, *verdicts):
        """verdicts: (work, funder, number, 'yes' | 'no'), for the held pairs; then the apply step's statements, in order."""
        self.c.execute("""CREATE OR REPLACE TEMP TABLE pairing_answers (work_id BIGINT, funder_id BIGINT, funder_award_id VARCHAR,
            all_sections VARCHAR, pick VARCHAR, verdict VARCHAR, answer VARCHAR, endpoint VARCHAR, first_pick VARCHAR, staged_at TIMESTAMP)""")
        for w, f, n, v in verdicts:
            self.c.execute("""INSERT INTO pairing_answers SELECT work_id, funder_id, funder_award_id, all_sections, 'O1', ?, '1: O1', 'haiku', NULL,
                staged_at FROM openalex.pdf.award_pairing_asks_run WHERE work_id = ? AND funder_id = ? AND funder_award_id = ?""", [v, w, f, n])
        for q in AA.statements():
            self.run(q)

    def filed(self):
        return {tuple(r) for r in self.rows('SELECT paper_id, funder_id, funder_award_id FROM openalex.pdf.grobid_award_matches')}

    def held(self):
        return {tuple(r) for r in self.rows('SELECT work_id, funder_id, funder_award_id, all_sections FROM openalex.pdf.award_pairing_held')}


PDF, PAGE = 'Funded by FAPESP (2021/06029-7) and CNPq.', 'Funding: CNPq 2021/06029-7.'


@pytest.mark.parametrize('removed', [set(), {CNPQ}])
def test_step_5a_reads_the_held_text_of_a_pair_another_text_keeps(removed):
    d = Night()
    d.award_records((FAPESP, '2021/06029-7'))
    d.tagger([(1, CNPQ, '2021/06029-7', PDF, 'judge', 'pdf'), (1, CNPQ, '2021/06029-7', PAGE, 'keep', 'landing_page'),
              (1, FAPESP, '2021/06029-7', PDF, 'keep', 'pdf'), (1, NSF, '2021/06029-7', PDF, 'judge', 'pdf')],
             {(1, PDF): [FAPESP, CNPQ, NSF], (1, PAGE): [CNPQ]})
    # every judged text waits for its answer, whatever another text says; none is left for step 5b to file unasked
    held = {(1, NSF, '2021/06029-7', PDF), (1, CNPQ, '2021/06029-7', PDF)}
    assert d.held() == held
    assert {tuple(r) for r in d.rows('SELECT funder_id, all_sections FROM openalex.pdf.award_matches_staging')} == {(CNPQ, PAGE), (FAPESP, PDF)}
    d.steps_5a_and_5b(removed)
    # CNPq's pair is put to step 5a's judge with the PDF's text, where FAPESP has the number; the pair no text keeps is not
    assert d.rows('SELECT funder_id, all_sections, claimants FROM openalex.pdf.award_number_candidates_run') == [(CNPQ, PDF, [FAPESP])]
    # a number the judge takes from CNPq leaves every text, held ones too: a yes on the PDF's question files nothing
    assert d.held() == held - {(1, f, '2021/06029-7', PDF) for f in removed}
    d.answer((1, CNPQ, '2021/06029-7', 'yes'))
    assert d.filed() == {(1, f, '2021/06029-7') for f in {FAPESP, CNPQ} - removed}


@pytest.mark.parametrize('kept_on', ['pdf', 'page'])
def test_a_number_step_5a_removes_still_shows_its_start_is_cut_short(kept_on):
    short, full = '2020/08916', '2020/08916-8'
    pdf, page = f'We thank CAPES for travel and acknowledge grant {full} from FAPESP.', f'Funded by FAPESP. Grant {full} through CAPES.'
    d = Night()
    d.award_records((FAPESP, full))
    d.tagger([(1, CNPQ, short, {'pdf': pdf, 'page': page}[kept_on], 'keep', 'pdf'),
              (1, CNPQ, full, pdf, 'judge', 'pdf'), (1, CNPQ, full, page, 'keep', 'landing_page')],
             {(1, pdf): [CNPQ, FAPESP], (1, page): [CNPQ, FAPESP]})
    d.steps_5a_and_5b({CNPQ})
    assert d.filed() == set() and d.held() == set()


def test_the_fuse_lets_a_stopped_run_start_again():
    d, fuse = Night(), next(c for c in CELLS if c.startswith('-- Step 5p fuse'))
    fill = lambda verdict, is_new: d.c.execute('''INSERT INTO openalex.pdf.award_pairing_run
        SELECT i, 1, 'n' || i, 'text ' || i, ?, 'why', ?, now() FROM range(5001) t(i)''', [verdict, is_new])
    fill('judge', True)
    with pytest.raises(Exception, match='step 5p would hold 5001 of 5001 new pairs'):
        d.run(fuse)
    # the first try held these 5,001 and filed its 5,001 keeps before it stopped
    d.c.execute('''INSERT INTO openalex.pdf.award_pairing_held (work_id, funder_id, funder_award_id, all_sections)
        SELECT work_id, funder_id, funder_award_id, all_sections FROM openalex.pdf.award_pairing_run''')
    fill('keep', False)
    assert d.run(fuse).fetchall() == [('ok',)]


def test_a_judged_short_number_never_files_because_another_text_kept_it():
    short, full = 'PICT 2021', 'PICT 2021-I-A-00705'
    page, pdf = f'Funding: ANPCyT {full}.', 'ANPCyT PICT 2021-I-A-\n00705.'       # the PDF's line break hides the full number
    d = Night()
    d.tagger([(1, NSF, short, page, 'keep', 'landing_page'), (1, NSF, full, page, 'keep', 'landing_page'), (1, NSF, short, pdf, 'judge', 'pdf')],
             {(1, page): [NSF], (1, pdf): [NSF]})
    d.step_5b()
    assert d.filed() == {(1, NSF, full)}


ALONE, FULL = 'DOE grant DE-AC02.', 'DOE contract DE-AC02-05CH11231.'


def test_tonights_links_are_no_history_for_the_cut_short_rule():
    d = Night()
    d.tagger([(1, DOE, 'DE-AC02', ALONE, 'keep', 'pdf'), (2, DOE, 'DE-AC02', FULL, 'judge', 'pdf'), (2, DOE, 'DE-AC02-05CH11231', FULL, 'judge', 'pdf')],
             {(1, ALONE): [DOE], (2, FULL): [DOE]})
    d.step_5b()
    assert d.filed() == {(1, DOE, 'DE-AC02')}
    d.answer((2, DOE, 'DE-AC02', 'yes'), (2, DOE, 'DE-AC02-05CH11231', 'no'))
    assert d.filed() == {(1, DOE, 'DE-AC02')}                          # paper 2 cites only the full number
    assert not d.held()


def test_a_decision_carried_over_a_crash_keeps_its_own_history():
    d = Night()
    d.tagger([(2, DOE, 'DE-AC02', FULL, 'judge', 'pdf'), (2, DOE, 'DE-AC02-05CH11231', FULL, 'judge', 'pdf')], {(2, FULL): [DOE]})
    d.c.execute("INSERT INTO openalex.pdf.grobid_award_matches VALUES (1, 2, 'DE-AC02', ?, now())", [ALONE])   # the stopped night's own link
    d.c.execute("CREATE TEMP TABLE first_staged AS SELECT * FROM openalex.pdf.award_pairing_asks_run")
    d.c.execute('UPDATE openalex.pdf.award_pairing_asks_run SET staged_at = now()')                              # asked again the next night
    d.c.execute("""CREATE TEMP TABLE pairing_answers AS SELECT work_id, funder_id, funder_award_id, all_sections, 'O1' AS pick, 'yes' AS verdict,
        '1: O1' AS answer, 'haiku' AS endpoint, NULL::VARCHAR AS first_pick, staged_at FROM first_staged WHERE funder_award_id = 'DE-AC02'""")
    for q in AA.statements():
        d.run(q)
    assert d.filed() == {(1, DOE, 'DE-AC02')}


@pytest.mark.parametrize('funder, old', [(NSF, 'no'), (NSF, 'yes'), (DOE, 'yes')])
def test_an_old_answer_does_not_hide_the_history_of_tonights_yes(funder, old):
    d = Night()
    d.tagger([(2, DOE, 'DE-AC02', FULL, 'judge', 'pdf'), (2, DOE, 'DE-AC02-05CH11231', FULL, 'judge', 'pdf'),
              (5, funder, '1234567', ALONE, 'judge', 'pdf')], {(2, FULL): [DOE], (5, ALONE): [funder]})
    d.c.execute("UPDATE openalex.pdf.award_pairing_asks_run SET staged_at = TIMESTAMP '2026-12-01' WHERE work_id = 5")   # carried over a crash
    d.c.execute("INSERT INTO openalex.pdf.grobid_award_matches VALUES (9, 2, 'DE-AC02', ?, TIMESTAMP '2026-12-02')", [ALONE])
    d.answer((2, DOE, 'DE-AC02', 'yes'), (5, funder, '1234567', old))
    assert (2, DOE, 'DE-AC02') in d.filed()


def test_a_number_papers_already_cited_on_its_own_still_files():
    d = Night()
    d.c.execute("INSERT INTO openalex.pdf.grobid_award_matches VALUES (9, 2, 'DE-AC02', ?, TIMESTAMP '2026-12-01')", [ALONE])
    d.tagger([(2, DOE, 'DE-AC02', FULL, 'judge', 'pdf'), (2, DOE, 'DE-AC02-05CH11231', FULL, 'judge', 'pdf')], {(2, FULL): [DOE]})
    d.step_5b()
    d.answer((2, DOE, 'DE-AC02', 'yes'), (2, DOE, 'DE-AC02-05CH11231', 'yes'))
    assert d.filed() == {(9, DOE, 'DE-AC02'), (2, DOE, 'DE-AC02'), (2, DOE, 'DE-AC02-05CH11231')}


NIH = 'NIH R01CA123456-1a-2b.'


def test_a_dropped_middle_number_still_shows_the_shortest_is_cut_short():
    short, middle, full = 'R01CA123456', 'R01CA123456-1a', 'R01CA123456-1a-2b'
    d = Night()
    d.tagger([(1, NSF, short, NIH, 'judge', 'pdf'), (1, NSF, middle, NIH, 'keep', 'pdf'), (1, NSF, full, NIH, 'judge', 'pdf')], {(1, NIH): [NSF]})
    assert dict(d.rows('SELECT funder_award_id, longer FROM openalex.pdf.award_pairing_held')) == {short: [middle, full], full: []}
    d.step_5b()
    assert d.filed() == set()                                          # the held full number explains the middle one
    d.answer((1, NSF, short, 'yes'), (1, NSF, full, 'yes'))
    assert d.filed() == {(1, NSF, full)}


def test_an_answer_for_another_text_logs_no_source_for_the_link():
    d = Night()
    d.tagger([(1, CNPQ, 'A1', PAGE, 'judge', 'landing_page')], {(1, PAGE): [CNPQ]})
    q = AA.statements()
    logged = next(i for i, s in enumerate(q) if 'TEMP VIEW pairing_yes' in s)
    d.c.execute("""CREATE TEMP TABLE pairing_answers AS SELECT work_id, funder_id, funder_award_id, all_sections, 'O1' AS pick, 'yes' AS verdict,
        '1: O1' AS answer, 'haiku' AS endpoint, NULL::VARCHAR AS first_pick, staged_at FROM openalex.pdf.award_pairing_asks_run""")
    for s in q[:logged]:                                               # the answer is logged, then the run stops before filing
        d.run(s)
    d.c.execute("INSERT INTO openalex.pdf.grobid_award_matches VALUES (1, 3, 'A1', ?, now())", [PDF])   # the next night's PDF files the pair
    for s in q:
        d.run(s)
    assert d.filed() == {(1, CNPQ, 'A1')} and d.rows('SELECT * FROM openalex.pdf.landing_page_funder_rows') == []
    # and the ordinary case: filed from the landing page, so logged as such
    e = Night()
    e.tagger([(1, CNPQ, 'A1', PAGE, 'judge', 'landing_page')], {(1, PAGE): [CNPQ]})
    e.answer((1, CNPQ, 'A1', 'yes'))
    assert e.rows('SELECT work_id, funder_id, funder_award_id FROM openalex.pdf.landing_page_funder_rows') == [(1, '3', 'A1')]
