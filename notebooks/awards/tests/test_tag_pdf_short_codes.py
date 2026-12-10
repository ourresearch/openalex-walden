"""TagPdfAwardsIncremental step 5s (oxjob #2952): a short number is filed only when its funder is named beside it.

Step 5 links every number on file for a funder the text names, wherever the number stands. A code of 6 digits or fewer, or of
5 characters or fewer, also stands in other funders' grants, years and longer codes ("50006" inside "UIDB/50006/2020"). Step 5s
keeps such a row only when one of the funder's names (display, alternates, keep list, lineage both ways, the award's
funder_scheme) is within 300 characters of a place where the number stands on its own, or the text cites the award's DOI. The
rule's statement runs here in DuckDB (sqlglot) on small fixtures; the log, the delete and the fuse are contract tests.
"""
import re
from pathlib import Path

import pytest

duckdb = pytest.importorskip('duckdb')
sqlglot = pytest.importorskip('sqlglot')

ROOT = Path(__file__).resolve().parents[3]
SQL = (ROOT / 'notebooks/awards/TagPdfAwardsIncremental.sql').read_text()
CELLS = SQL.split('-- COMMAND ----------')
RULE = 'CREATE OR REPLACE TABLE openalex.pdf.award_short_codes_run AS'
TABLES = [('openalex.pdf.award_matches_staging', 'staging'), ('openalex.pdf.grobid_award_matches', 'grobid'),
          ('openalex.awards.openalex_awards', 'awards'), ('openalex.funders.funder_resolver_lineage', 'lineage'),
          ('openalex.funders.funders_api', 'funders_api'), ('openalex.common.funder_names_keep', 'names_keep')]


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
    return sqlglot.transpile(stmt, read='databricks', write='duckdb')[0]


DOE, FCT, SNSF, WELLCOME, NIH, NCI, JSPS = 1, 2, 3, 4, 5, 6, 7
FUNDERS = [
    (DOE, 'U.S. Department of Energy', ['DOE', 'Department of Energy']),
    (FCT, 'Fundação para a Ciência e a Tecnologia', ['FCT']),
    (SNSF, 'Swiss National Science Foundation', ['SNSF']),
    (WELLCOME, 'Wellcome Trust', []),
    (NIH, 'National Institutes of Health', ['NIH']),
    (NCI, 'National Cancer Institute', ['NCI']),
    (JSPS, 'Japan Society for the Promotion of Science (JSPS)', []),
]


def gap(n):
    """n characters between a name and a number: a space, n - 2 letters, a space (none of them a name)."""
    return ' ' + 'x' * (n - 2) + ' '


def run(rows, awards=(), grobid=(), lineage=(), keep_names=()):
    """rows: (work_id, funder_id, number, text). awards: (funder_id, number, provenance, doi, funder_scheme). Returns
    {(work_id, number, text): keep}."""
    con = duckdb.connect()
    con.execute('CREATE TABLE staging (work_id BIGINT, funder_id BIGINT, funder_award_id VARCHAR, from_funder_feed BOOLEAN, '
                'award_match_pattern VARCHAR, all_sections VARCHAR, source VARCHAR)')
    con.execute('CREATE TABLE grobid (paper_id BIGINT, funder_id BIGINT, funder_award_id VARCHAR, funding_sections VARCHAR, '
                'batch_time TIMESTAMP)')
    con.execute('CREATE TABLE awards (funder_id BIGINT, funder_award_id VARCHAR, provenance VARCHAR, doi VARCHAR, '
                'funder_scheme VARCHAR)')
    con.execute('CREATE TABLE lineage (funder_id BIGINT, ancestor_id BIGINT, depth INT, via VARCHAR)')
    con.execute('CREATE TABLE funders_api (id BIGINT, display_name VARCHAR, alternate_titles VARCHAR[])')
    con.execute('CREATE TABLE names_keep (id VARCHAR, name VARCHAR)')
    on_file = {(f, n) for _, f, n, _ in rows}
    for sql, values in [('INSERT INTO funders_api VALUES (?, ?, ?)', FUNDERS),
                        ("INSERT INTO staging VALUES (?, ?, ?, false, '', ?, 'pdf')", list(rows)),
                        ('INSERT INTO awards VALUES (?, ?, ?, ?, ?)',
                         list(awards) + [(f, n, 'crossref_work', None, None) for f, n in on_file
                                         if not any(a[:2] == (f, n) for a in awards)]),
                        ('INSERT INTO grobid VALUES (?, ?, ?, ?, now())', list(grobid)),
                        ('INSERT INTO lineage VALUES (?, ?, 1, NULL)', list(lineage)),
                        ('INSERT INTO names_keep VALUES (?, ?)', [(f'https://openalex.org/F{f}', n) for f, n in keep_names])]:
        if values:
            con.executemany(sql, values)
    out = con.execute(f'SELECT work_id, funder_award_id, all_sections, keep FROM ({rule_select()})').fetchall()
    return {(w, n, t): k for w, n, t, k in out}


def keep(row, **kw):
    out = run([row], **kw)
    assert len(out) == 1, out
    return next(iter(out.values()))


def test_a_number_inside_a_longer_code_does_not_count():
    # FCT's unit code 50006 inside its programme code: the funder is named, but the number never stands on its own
    assert keep((1, FCT, '50006', 'Funded by FCT, Portugal, through project UIDB/50006/2020 (LAQV-REQUIMTE).')) is False
    assert keep((1, FCT, '50006', 'Funded by FCT, Portugal, through grant 50006 (LAQV-REQUIMTE).')) is True
    assert keep((1, FCT, '50006', 'Funded by FCT, Portugal (grant UID/50006/2020).')) is False
    assert keep((1, FCT, '50006', 'Funded by FCT, Portugal (grant 50006/2020).')) is True       # a suffix after '/'
    assert keep((1, FCT, '50006', 'Funded by FCT, Portugal (grant 50006).')) is True          # sentence punctuation is fine


def test_a_prefix_or_a_suffix_after_a_separator_is_fine():
    assert keep((1, SNSF, '503757', 'Supported by the SNSF under CSP-503757.')) is True
    assert keep((1, SNSF, '49615', 'Swiss National Science Foundation proposal ID 49615.')) is True
    # Wellcome prints its grant with the scheme and year after it, SNSF with a part number (Mon 7 Dec's night)
    assert keep((1, WELLCOME, '203139', 'core funding from the Wellcome Trust (203139/Z/16/Z).')) is True
    assert keep((1, SNSF, '134709', 'the Swiss National Science Foundation (Grant 134709/1).')) is True
    assert keep((1, SNSF, '134709', 'the Swiss National Science Foundation (Grant 134709x).')) is False   # no separator


def test_a_fragment_record_that_runs_straight_into_a_longer_code_does_not_count():
    # records cut from longer codes: "2025/" of FAPESP's 2025/12345-6, "13039" of the funder registry DOI prefix
    assert keep((1, SNSF, '2025/', 'SNSF and FAPESP grant 2025/12345-6.')) is False
    assert keep((1, SNSF, '13039', 'funded by SNSF/10.13039/501100011033.')) is False
    assert keep((1, SNSF, '/2007', 'SNSF letter F.1-17.1/2007 (SA-II).')) is False


def test_the_name_must_be_within_300_characters_either_side():
    assert keep((1, SNSF, '66483', 'SNSF' + gap(290) + '66483 and more.')) is True
    assert keep((1, SNSF, '66483', 'SNSF' + gap(320) + '66483 and more.')) is False
    assert keep((1, SNSF, '66483', 'Grant 66483' + gap(290) + 'from the SNSF.')) is True
    assert keep((1, SNSF, '66483', 'Grant 66483' + gap(320) + 'from the SNSF.')) is False
    # no name of this funder at all: another funder named next to it does not back it
    assert keep((1, WELLCOME, '61917', 'This work was supported by the Swiss National Science Foundation (61917).')) is False


def test_the_award_doi_keeps_a_number_whatever_the_names():
    awards = [(WELLCOME, '61917', 'crossref_work', 'https://doi.org/10.35802/061917', None)]
    assert keep((1, WELLCOME, '61917', 'Award 61917, see https://doi.org/10.35802/061917.'), awards=awards) is True
    assert keep((1, WELLCOME, '61917', 'Award 61917, see DOI 10.35802/999999.'), awards=awards) is False
    # the parser breaks DOIs with spaces; the DOI still counts
    assert keep((1, WELLCOME, '61917', 'Award 61917, see https://doi.org/10.35802/ 061917 .'), awards=awards) is True


def test_lineage_both_ways_and_keep_list_names_count():
    rows = [(1, NIH, '12345', 'Supported by the National Cancer Institute (12345).')]
    assert keep(rows[0]) is False
    assert keep(rows[0], lineage=[(NCI, NIH)]) is True                         # a child named, the parent's number
    assert keep((1, NCI, '12345', 'NIH grant 12345.'), lineage=[(NCI, NIH)]) is True    # the parent named, the child's
    assert keep((1, WELLCOME, '61917', 'The Wellcome foundation, award 61917.')) is False
    assert keep((1, WELLCOME, '61917', 'The Wellcome foundation, award 61917.'),
                keep_names=[(WELLCOME, 'Wellcome foundation')]) is True


def test_funder_scheme_counts_and_a_name_with_its_acronym_counts_as_both():
    awards = [(SNSF, '66483', 'snsf_grants', None, 'Sinergia')]
    assert keep((1, SNSF, '66483', 'This was a Sinergia project (66483).'), awards=awards) is True
    # 'Japan Society for the Promotion of Science (JSPS)' is also 'Japan Society for the Promotion of Science' and 'JSPS'
    assert keep((1, JSPS, '947006', 'JSPS grant 947006.')) is True
    assert keep((1, JSPS, '947006', 'the Japan Society for the Promotion of Science, 947006.')) is True


def test_an_acronym_counts_in_its_own_case_only_and_on_word_bounds():
    assert keep((1, SNSF, '66483', 'the snsf, 66483.')) is False
    assert keep((1, SNSF, '66483', 'the SNSFX 66483.')) is False
    assert keep((1, WELLCOME, '61917', 'the WELLCOME TRUST, 61917.')) is True                 # a name in any case


def test_only_short_numbers_and_only_rows_step_5b_would_add():
    out = run([(1, SNSF, '1234567', 'no name 1234567'), (2, SNSF, 'AB1234', 'no name AB1234'), (3, SNSF, 'AB123', 'no name AB123'),
               (4, SNSF, '66483', 'no name 66483')],
              grobid=[(4, SNSF, '66483', 'filed by an earlier run')])
    assert [k[1] for k in out] == ['AB123']                    # 7 digits and 6 characters are long; an earlier run's row is kept


def test_each_text_is_tested_on_its_own():
    out = run([(1, SNSF, '66483', 'SNSF grant 66483.'), (1, SNSF, '66483', 'Funded by project 66483 of another body.')])
    assert sorted(out.values()) == [False, True]


def test_osti_facility_numbers_keep_todays_match_until_kyle_has_seen_the_rule():
    awards = [(DOE, '51934', 'osti_facility', 'https://doi.org/10.46936/expl.proj.2020.51934/60000253', 'expl')]
    assert run([(1, DOE, '51934', 'Proposal 51934 at a user facility.')], awards=awards) == {}
    assert keep((1, DOE, '51934', 'Proposal 51934 at a user facility.')) is False        # the same number from paper metadata


def test_drops_are_logged_then_removed_before_step_5a():
    order = [i for i, c in enumerate(CELLS) if RULE in code(c)]
    log = [i for i, c in enumerate(CELLS) if 'INSERT INTO openalex.pdf.award_short_code_drops' in code(c)]
    drop = [i for i, c in enumerate(CELLS) if 'MERGE INTO openalex.pdf.award_matches_staging m' in code(c)]
    fuse = [i for i, c in enumerate(CELLS) if 'AS short_code_check' in code(c)]
    step5 = [i for i, c in enumerate(CELLS) if 'CREATE OR REPLACE TABLE openalex.pdf.award_matches_staging AS' in code(c)]
    step5a = [i for i, c in enumerate(CELLS) if 'CREATE OR REPLACE TABLE openalex.pdf.award_number_candidates_run' in code(c)]
    assert step5[0] < order[0] < fuse[0] < log[0] < drop[0] < step5a[0]
    merge = cell('MERGE INTO openalex.pdf.award_matches_staging m')
    assert ('USING (SELECT work_id, funder_id, funder_award_id, all_sections FROM openalex.pdf.award_short_codes_run WHERE NOT keep) r '
            'ON m.work_id = r.work_id AND m.funder_id = r.funder_id AND m.funder_award_id = r.funder_award_id '
            'AND m.all_sections = r.all_sections WHEN MATCHED THEN DELETE') in merge
    insert = cell('INSERT INTO openalex.pdf.award_short_code_drops')
    assert 'SELECT r.work_id, r.funder_id, r.funder_award_id, r.all_sections, now() FROM openalex.pdf.award_short_codes_run r' in insert
    assert 'AND d.funding_sections = r.all_sections WHERE NOT r.keep' in insert          # a re-run logs a drop once
    assert 'funding_sections STRING, dropped_at TIMESTAMP' in cell('CREATE TABLE IF NOT EXISTS openalex.pdf.award_short_code_drops')


def test_a_run_that_would_drop_most_short_numbers_stops_first():
    fuse = cell('AS short_code_check')
    assert 'WHEN count_if(NOT keep) > greatest(1000, 0.5 * count(*)) THEN raise_error(' in fuse
    assert 'FROM openalex.pdf.award_short_codes_run' in fuse


def test_one_general_rule_names_are_data():
    rule = cell(RULE)
    assert not re.search(r'\b43\d{8}\b|F\d{6,}', rule)                                     # no funder ids
    assert not re.search(r'EMSL|JGI|Wellcome|\bNIH\b|\bDOE\b', rule)                       # no funder names
