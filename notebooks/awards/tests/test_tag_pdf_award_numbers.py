"""TagPdfAwardsIncremental step 5a (oxjob #2205): which funder a grant number found in the text is filed under.

Step 5 offers every number on file for every funder a paper names. Step 5a flags a (funder, number) when nothing backs the funder
(its own records, its number format, its name the nearest before the number) and another funder the same text names, outside its
lineage, holds the number in its own records or fits its format. A judge reading the text (step 3c's pattern) decides each flag;
the number leaves the funder only when the judge names another organisation. Contract tests, offline; the judge's effect on a
day's links and its blind check are in oxjob #2205.
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SQL = (ROOT / 'notebooks/awards/TagPdfAwardsIncremental.sql').read_text()
CELLS = SQL.split('-- COMMAND ----------')


def code(text):
    return '\n'.join(re.sub(r'\s+--\s.*$', '', l) for l in text.splitlines() if not l.strip().startswith('--'))


def squash(s):
    return ' '.join(s.split())


def cell(needle):
    found = [c for c in CELLS if needle in code(c)]
    assert len(found) == 1, (needle, len(found))
    return squash(code(found[0]))


FLAGS = 'CREATE OR REPLACE TABLE openalex.pdf.award_number_candidates_run'
JUDGE = 'CREATE OR REPLACE TABLE openalex.pdf.award_number_checks_run'
REMOVE = 'MERGE INTO openalex.pdf.award_matches_staging t'


def test_it_flags_only_numbers_another_named_funder_claims():
    flags = cell(FLAGS)
    assert 'WHERE NOT m.from_funder_feed AND NOT coalesce(openalex.awards.award_fits_format(m.funder_id, m.funder_award_id), false)' in flags
    # only the pairs step 5b would add (its key): a number already filed is never re-asked
    assert ('LEFT ANTI JOIN openalex.pdf.grobid_award_matches g ON m.work_id = g.paper_id AND m.funder_id = g.funder_id '
            'AND m.funder_award_id = g.funder_award_id') in flags
    assert 'AND x.all_sections = c.all_sections AND x.named_id = c.funder_id' in flags          # A's name the nearest before it
    assert 'LEFT ANTI JOIN openalex.funders.funder_resolver_lineage l1 ON l1.funder_id = u.funder_id AND l1.ancestor_id = n.funder_id_numeric' in flags
    assert 'LEFT ANTI JOIN openalex.funders.funder_resolver_lineage l2 ON l2.funder_id = n.funder_id_numeric AND l2.ancestor_id = u.funder_id' in flags
    assert 'coalesce(openalex.awards.award_fits_format(o.claimant, o.funder_award_id), false)' in flags
    assert not re.search(r'\b43\d{8}\b|F\d{6,}', flags)   # one general rule: no funder ids in it


def test_the_judge_is_step_3cs_pattern_and_asks_each_flag_once():
    judge = cell(JUDGE)
    checks3c = cell('CREATE OR REPLACE TABLE openalex.pdf.pdf_sentence_checks_run')
    model = re.search(r"ai_query\('([^']+)'", checks3c).group(1)
    assert f"ai_query('{model}', prompt, failOnError => false)" in judge                       # the same model as step 3c
    assert 'LEFT ANTI JOIN openalex.pdf.award_number_checks k' in judge and 'AND k.pick IS NOT NULL' in judge
    # removed only when the pick names another organisation: a claimant (2, 3, ...) or "other"
    assert "coalesce(pick = 'other' OR (pick RLIKE '^[0-9]+$' AND pick <> '1'), false) AS removed" in judge


def test_a_run_with_many_unanswered_checks_stops_before_the_insert():
    alarm = cell('AS number_check')
    assert 'count_if(pick IS NULL) > greatest(25, 0.05 * count(*))' in alarm and 'raise_error' in alarm


def test_it_runs_between_the_match_and_the_insert():
    order = [SQL.index(n) for n in ('CREATE OR REPLACE TABLE openalex.pdf.award_matches_staging AS', FLAGS, JUDGE,
                                    'INSERT INTO openalex.pdf.award_number_checks SELECT', 'AS number_check',
                                    'USING (\n  SELECT DISTINCT c.work_id, c.funder_id, c.funder_award_id, c.all_sections',
                                    'INSERT INTO openalex.pdf.grobid_award_matches')]
    assert order == sorted(order), order


def test_it_removes_only_on_the_stored_verdict():
    remove = [c for c in CELLS if 'FROM openalex.pdf.award_number_candidates_run c' in code(c) and REMOVE in code(c)]
    assert len(remove) == 1
    r = squash(code(remove[0]))
    assert 'max_by(removed, checked_at) AS removed FROM openalex.pdf.award_number_checks WHERE pick IS NOT NULL' in r
    assert 'WHERE k.removed' in r and r.rstrip(';').endswith('WHEN MATCHED THEN DELETE')
