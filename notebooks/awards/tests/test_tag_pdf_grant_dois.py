"""TagPdfAwardsIncremental step 5e (oxjob #3124): a text that cites the DOI one of our grants carries is logged with that DOI.

The rule's statement runs here in DuckDB (sqlglot) on small fixtures: spaces the parser puts inside a DOI, the hard end after it,
two held DOIs reading from one place, and which records' DOIs count. The log and the step's place are contract tests.
"""
import re
from pathlib import Path

import pytest

duckdb = pytest.importorskip('duckdb')
sqlglot = pytest.importorskip('sqlglot')

ROOT = Path(__file__).resolve().parents[3]
SQL = (ROOT / 'notebooks/awards/TagPdfAwardsIncremental.sql').read_text()
CELLS = SQL.split('-- COMMAND ----------')
RULE = 'CREATE OR REPLACE TABLE openalex.pdf.grant_doi_mentions_run AS'
TABLES = [('openalex.pdf.funder_sections_run', 'sections'), ('openalex.awards.openalex_awards', 'awards'), ('openalex.works.openalex_works', 'works')]
TITLE, SURNAMES = 'Magnetic order in thin films', ['Okafor', 'Lindqvist']
PAPER = (TITLE, 'article', ['Ada Okafor', 'Per Lindqvist'])

FWF, FCT, DOE, WELLCOME = 1, 2, 3, 4
AWARDS = [
    (FWF, 'P 36413', 'fwf_grants', 'https://doi.org/10.55776/P36413'),
    (FWF, 'P 3', 'fwf_grants', 'https://doi.org/10.55776/P3'),
    (FCT, 'UIDB/50006/2020', 'crossref_work', 'https://doi.org/10.54499/UIDB/50006/2020'),
    (DOE, '60008299', 'osti_facility', 'https://doi.org/10.46936/10.25585/60008299'),
    (DOE, '183392', 'osti_facility', 'https://doi.org/10.46936/APS-183392/60011389'),
    (WELLCOME, '203139', 'crossref_work', 'doi:10.35802/203139'),
]


def code(text):
    return '\n'.join(re.sub(r'\s+--\s.*$', '', l) for l in text.splitlines() if not l.strip().startswith('--'))


def squash(s):
    return ' '.join(s.split())


def cell(needle):
    found = [c for c in CELLS if needle in code(c)]
    assert len(found) == 1, (needle, len(found))
    return squash(code(found[0]))


def rule_select():
    stmt = code([c for c in CELLS if RULE in code(c)][0]).replace(RULE, '', 1).strip().rstrip(';')
    for prod, local in TABLES:
        stmt = stmt.replace(prod, local)
    mark = "concat(chr(36), '1¦', chr(36), '2')"                 # Databricks' back-references; DuckDB writes \\1
    assert stmt.count(mark) == 1
    return sqlglot.transpile(stmt.replace(mark, "'MARK'"), read='databricks', write='duckdb')[0].replace("'MARK'", "'\\1¦\\2'")


def run(texts, awards=AWARDS, works=None, pdf=(TITLE, SURNAMES), queued=()):
    """texts: (work_id, text) or (work_id, text, source). works: {work_id: (title, type, authors)}; pdf: the title and surnames each
    PDF shows; queued: (work_id, text) the backfills queued (oxjob #2952), as step 2 adds them. Returns sorted (work_id, doi, source)."""
    con = duckdb.connect()
    con.execute('CREATE TABLE sections (work_id BIGINT, all_sections VARCHAR, source VARCHAR, pdf_title VARCHAR, pdf_surnames VARCHAR[], retag BOOLEAN)')
    for work_id, text in queued:
        con.execute("INSERT INTO sections VALUES (?, ?, 'pdf', '', [], true)", [work_id, text])
    con.execute('CREATE TABLE works (id BIGINT, title VARCHAR, type VARCHAR, authorships STRUCT(author STRUCT(display_name VARCHAR), raw_author_name VARCHAR)[])')
    for work_id, (title, kind, authors) in ({1: PAPER, 2: PAPER} if works is None else works).items():
        con.execute('INSERT INTO works VALUES (?, ?, ?, ?)', [work_id, title, kind, [{'author': {'display_name': a}, 'raw_author_name': a} for a in authors]])
    con.execute('CREATE TABLE awards (funder_id BIGINT, funder_award_id VARCHAR, provenance VARCHAR, doi VARCHAR)')
    for t in texts:
        t = (t + ('pdf',))[:3]
        con.execute('INSERT INTO sections VALUES (?, ?, ?, ?, ?, false)', [*t, *(('', []) if t[2] == 'landing_page' else pdf)])
    con.executemany('INSERT INTO awards VALUES (?, ?, ?, ?)', list(awards))
    return sorted(con.execute(f'SELECT work_id, doi, source FROM ({rule_select()})').fetchall())


def test_a_text_the_backfills_queued_is_not_read_here():
    # oxjob #2952 (one door): read here when first parsed; the queue carries no title or authors, and a text naming nobody passes
    text = 'Funded by https://doi.org/10.55776/P36413.'
    assert run([], queued=[(1, text)]) == []
    # a fresh PDF of the same paper with the same text, in this run's window beside the queued copy, is still read (Codex, 18 Dec)
    assert run([(1, text, 'pdf')], queued=[(1, text)]) == [(1, '10.55776/p36413', 'pdf')]


def dois(text, **kw):
    return [r[1] for r in run([(1, text)], **kw)]


def test_a_cited_grant_doi_is_found_in_any_dress():
    for text in ('Funded by https://doi.org/10.55776/P36413.', 'Grant DOI: 10.55776/P36413, open access', 'doi:10.55776/p36413',
                 'grant-doi 10.55776/P36413', '(10.55776/P36413)', 'the FWF [10.55776/P36413] and others'):
        assert dois(text) == ['10.55776/p36413'], text


def test_spaces_the_parser_puts_inside_a_doi_are_allowed():
    for text in ('10.55776/ P36413 .', '10.55776/P 36413 and', '10 .55776 /P36413', '10. 55776/P364 13,', '10.55776/\n  P36413'):
        assert dois(text) == ['10.55776/p36413'], text
    assert dois('proposal (10.46936/ APS-183392/60011389)') == ['10.46936/aps-183392/60011389']
    assert dois('proposal (10.46936/APS–183392/60011389)') == ['10.46936/aps-183392/60011389']      # an en dash


def test_the_next_word_is_not_glued_on():
    assert dois('Grants 10.55776/P36413 and 10.55776/P99999 were') == ['10.55776/p36413']
    assert dois('10.55776/P36413 2020') == []                          # may be a longer number the parser broke: no link
    assert dois('10.55776/P36413 - a title') == ['10.55776/p36413']


def test_a_held_doi_that_starts_a_longer_one_is_not_cited():
    assert dois('10.55776/P36414.') == []                              # P3 is held, P36414 is not
    assert dois('10.55776/P3-N28') == dois('10.55776/P3- N28') == dois('10.55776/P3+N28') == dois('10.55776/P3/ 2020') == []
    assert dois('10.55776/P3 6414') == []
    assert dois('10.55776/P3/2020') == []
    assert dois('10.55776/P3.') == dois('10.55776/P3. We') == dois('10.55776/P3-') == dois('10.55776/P3 ') == ['10.55776/p3']
    assert dois('10.55776/P3') == ['10.55776/p3']


def test_of_two_held_dois_at_one_place_the_longer_is_meant():
    assert dois('10.55776/P3 6413.') == ['10.55776/p36413']
    assert dois('10.55776/P3, 10.55776/P36413') == ['10.55776/p3', '10.55776/p36413']


def test_several_dois_in_one_text_each_count():
    text = 'FCT (https://doi.org/10.54499/UIDB/50006/2020) and FWF 10.55776/P36413; Wellcome 10.35802/203139.'
    assert dois(text) == ['10.35802/203139', '10.54499/uidb/50006/2020', '10.55776/p36413']


def test_a_prefix_inside_a_suffix_belongs_to_it():
    assert dois('EMSL award 10.46936/10.25585/60008299.') == ['10.46936/10.25585/60008299']
    assert dois('(https:// doi . org/ 10. 46936/ 10 . 25585/ 60008 299 ) conducted by') == ['10.46936/10.25585/60008299']
    inner = AWARDS + [(WELLCOME, 'x', 'crossref_work', '10.25585/60008299')]
    assert dois('EMSL award 10.46936/10.25585/60008299.', awards=inner) == ['10.46936/10.25585/60008299']


def test_a_doi_does_not_start_inside_a_number():
    assert dois('in 2010.55776/P36413') == []


def test_only_a_grants_own_record_lends_its_doi():
    for provenance in ('crossref_work_funders', 'crossref_work.grants', 'europepmc_work_funders', 'datacite_work_funders',
                       'pubmed_work_funders'):
        assert dois('10.55776/P1', awards=[(FWF, '10.55776/P1', provenance, '10.55776/P1')]) == [], provenance
    for provenance in ('crossref_work', 'fwf_grants', None):
        assert dois('10.55776/P1', awards=[(FWF, 'P1', provenance, '10.55776/P1')]) == ['10.55776/p1'], provenance


def test_one_row_per_paper_and_doi():
    text = 'FWF 10.55776/P36413'
    assert run([(1, text, 'landing_page'), (1, text + '.', 'pdf'), (1, text + ' and 10.55776/P36413', 'pdf'), (2, text, 'landing_page')]) == [
        (1, '10.55776/p36413', 'pdf'), (2, '10.55776/p36413', 'landing_page')]
    assert run([(1, text, 'pdf_sentence')]) == []                        # step 3c's check of a body sentence is not for the grant
    assert run([(1, text, 'pdf_sentence_open')]) == []                   # nor of an open sentence (oxjob #2737)


def cited(pdf, work=PAPER, source='pdf'):
    return len(run([(1, 'FWF 10.55776/P36413', source)], works={1: work}, pdf=pdf))


def test_another_papers_text_makes_no_link():
    """16 Dec 2026's blind: a 1985 cattle article carried a worm-treatment paper's file, an Alzheimer's paper a polyphenol paper's."""
    cattle = ('Pregnancy diagnosis in cattle', 'article', ['David Noakes'])
    assert cited(('Improving anthelmintic treatment for schistosomiasis', ['Walker', 'Freitas', 'Halder']), cattle) == 0
    assert cited(('Pregnancy diagnosis in cattle', ['Noakes']), cattle) == 1
    assert cited(('', ['Walker']), cattle) == 0                           # names alone can tell


def test_the_title_or_the_authors_are_enough():
    assert cited((TITLE, ['Parsererror'])) == 1
    assert cited(('Ordre magnétique dans les couches minces', ['Okafor'])) == 1        # the record's title is a translation
    assert cited(('MAGNETIC ORDER IN <i>THIN</i>', ['X'])) == 1                          # cut short
    assert cited(('Magnetic &quot;fields&quot;', ['X'])) == 0                            # one word of four
    assert cited(('Something else', ["O'Neill", 'Garc\u00eda-Barrios']), (TITLE, 'article', ['Jorge Garc\u00eda Barrios'])) == 1


def test_a_pdf_that_names_nobody_is_not_held_against_the_paper():
    assert cited(('', [])) == cited(('LIST OF FIGURES', [])) == 1
    assert cited(('', []), source='landing_page') == 1


def test_one_author_among_an_abstract_books_dozens_is_not_enough():
    assert cited(('Opening session', ['Okafor'] + ['Other%d' % i for i in range(5)])) == 0
    assert cited(('Opening session', ['Okafor'] + ['Other%d' % i for i in range(4)])) == 1


def test_a_peer_review_or_a_conference_abstract_makes_no_link():
    for kind, links in (('peer-review', 0), ('conference-abstract', 0), ('conference-paper', 1), (None, 1)):
        assert cited((TITLE, SURNAMES), (TITLE, kind, PAPER[2])) == links, kind


def test_a_paper_we_do_not_serve_makes_no_link():
    assert run([(3, 'FWF 10.55776/P36413')]) == []


def test_step_2_reads_the_pdfs_own_title_and_surnames():
    view = cell('CREATE OR REPLACE TEMP VIEW funder_sections AS')
    title = re.search(r"regexp_extract\(substring_index\(xml_content, '</teiHeader>', 1\), '([^']+)', 1\) AS pdf_title", view).group(1).replace('\\\\', '\\')
    names = re.search(r"regexp_extract_all\(substring_index\(xml_content, '</teiHeader>', 1\), '([^']+)', 1\) AS pdf_surnames", view).group(1)
    tei = ('<TEI><teiHeader xml:lang="en"><fileDesc><titleStmt>\n<title level="a" type="main">Magnetic order</title><funder/></titleStmt><sourceDesc>'
           '<author><persName><forename>Ada</forename><surname>Okafor</surname></persName></author></sourceDesc></fileDesc></teiHeader>'
           '<text><listBibl><title>Cited</title><surname>Nobody</surname></listBibl></text></TEI>')
    head = tei.split('</teiHeader>')[0]
    assert re.search(title, head).group(1) == 'Magnetic order' and re.findall(names, head) == ['Okafor']
    assert view.count('pdf_title, pdf_surnames, false AS retag FROM raw_sections') == 1   # retag: oxjob #2952's one door
    assert "'' AS pdf_title, CAST(array() AS ARRAY<STRING>) AS pdf_surnames, false AS retag FROM page_sections" in view


def at(needle):
    found = [i for i, c in enumerate(CELLS) if needle in code(c)]
    assert len(found) == 1, (needle, found)
    return found[0]


def test_finds_go_to_their_own_table_only():
    """A cited DOI is not a number to match: it must not reach grobid_award_matches, whose readers make placeholders and fold grants."""
    assert sum('INSERT INTO openalex.pdf.grobid_award_matches' in code(c) for c in CELLS) == 1
    log = code(CELLS[at('INSERT INTO openalex.pdf.grant_doi_mentions\nSELECT')])
    assert 'LEFT ANTI JOIN openalex.pdf.grant_doi_mentions m ON m.work_id = r.work_id AND m.doi = r.doi' in squash(log)
    moves = [i for i, c in enumerate(CELLS) if re.search(r'(UPDATE|INSERT OVERWRITE|MERGE INTO) openalex\.pdf\.funder_award_parse_checkpoint', code(c))]
    assert at(RULE) < at('INSERT INTO openalex.pdf.grant_doi_mentions\nSELECT') < max(moves) < at('AS grant_doi_check')


def test_a_run_that_finds_far_too_many_is_held_and_fails_after_its_writes():
    """The rows go in held (NightlyGrants leaves them out); the checkpoint and the other steps are not stopped."""
    insert = squash(code(CELLS[at('INSERT INTO openalex.pdf.grant_doi_mentions\nSELECT')])).rstrip(';')
    for table, name in (('openalex.pdf.grant_doi_mentions_run', 'run'), ('openalex.pdf.grant_doi_mentions', 'mentions')):
        insert = insert.replace(table, name)
    insert = sqlglot.transpile(insert, read='databricks', write='duckdb')[0]
    alarm = re.search(r'CASE WHEN (count\(\*\) > \d+)', cell('AS grant_doi_check')).group(1)
    for found, held in ((405, False), (10000, False), (10001, True)):
        con = duckdb.connect()
        con.execute(f"CREATE TABLE run AS SELECT i AS work_id, '10.1/a' AS doi, 't' AS all_sections, 'pdf' AS source FROM range({found}) r(i)")
        con.execute('CREATE TABLE mentions (work_id BIGINT, doi VARCHAR, funding_sections VARCHAR, source VARCHAR, added_at TIMESTAMPTZ, held BOOLEAN)')
        for _ in range(2):                                                 # a run that failed later and runs again adds nothing
            con.execute(insert)
        assert con.execute('SELECT count(*), bool_or(held), bool_and(held) FROM mentions').fetchone() == (found, held, held)
        assert con.execute(f'SELECT {alarm} FROM run').fetchone()[0] == held


def test_the_rule_survives_a_job_run():
    """A Databricks job blanks a literal dollar reference in notebook SQL (scripts/check_notebook_sql_dollar.py), so it is built."""
    assert not re.search(r'\$[\w{]', code(CELLS[at(RULE)])) and "concat(chr(36), '1¦', chr(36), '2')" in cell(RULE)
