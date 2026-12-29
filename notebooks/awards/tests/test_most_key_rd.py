"""National Key R&D Program of China projects from the ministry's public lists (source most_key_rd; oxjob #2014).

One saved object, made once from PDF lists; the Awards job's most_key_rd mapping (notebooks/awards/sources/most_key_rd.sql) maps it.
These tests check the mapping's contract; the dev check runs it on Spark.
"""
import csv
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
MAP = (ROOT / 'notebooks/awards/sources/most_key_rd.sql').read_text()
SQL = ' '.join(' '.join(l for l in MAP.splitlines() if not l.strip().startswith('--')).split())
ROWS = list(csv.DictReader(open(ROOT / 'notebooks/awards/sources.csv')))
KEY_RD = 4320335777


def test_sources_row_is_one_saved_object():
    r, = [r for r in ROWS if r['source'] == 'most_key_rd']
    assert (r['priority'], r['funder_ids'], r['fetch_cadence'], r['row_floor_pct']) == ('94', f'F{KEY_RD}', 'frozen', '98')
    assert r['s3_path'].startswith('s3://openalex-ingest/awards/most_key_rd/') and r['s3_path'].endswith('.parquet')
    assert [x['source'] for x in ROWS if x['priority'] == '94'] == ['most_key_rd']


def test_id_is_the_one_a_paper_side_grant_with_the_same_number_has():
    key = "abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(r.number)))) % 9000000000"
    assert f'{key} AS id,' in SQL and f'{key}) AS works_api_url' in SQL
    assert f'WHERE funder_id = {KEY_RD}' in SQL and "'most_key_rd' AS provenance" in SQL and 'r.number AS funder_award_id' in SQL


def test_ranks_as_the_funders_own_data():
    sys.path.insert(0, str(ROOT / 'notebooks/awards/nightly_grants/lib'))
    try:
        import award_source_rank as r
    finally:
        sys.path.pop(0)
    assert r.rank('most_key_rd', 94, KEY_RD) == 1 and r.rank('crossref_work_funders', 1, KEY_RD) == 4


def test_every_record_says_which_list_it_came_from():
    assert "WHEN 'proposed' THEN 'From the Ministry of Science and Technology list of projects proposed for approval, not a list of final awards.'" in SQL
    assert "WHEN 'evaluated' THEN 'From the Ministry of Science and Technology list of final evaluation results for finished projects.'" in SQL
    assert 'END AS description' in SQL and ' ELSE ' not in SQL.split('CASE g.list_kind')[1].split('END AS description')[0]


def test_the_evaluation_verdict_is_never_read():
    assert 'g.evaluation' not in SQL and 'g.result' not in SQL


def test_title_is_the_lists_own_and_no_dates_are_made_up():
    assert 'r.title AS display_name' in SQL
    assert 'CAST(NULL AS DATE) AS start_date, CAST(NULL AS DATE) AS end_date, r.award_year AS start_year, CAST(NULL AS INT) AS end_year' in SQL


def test_amount_and_currency_come_together():
    assert 'CASE WHEN g.amount > 0 THEN g.amount END AS amount' in SQL
    assert "CASE WHEN r.amount IS NOT NULL THEN 'CNY' END AS currency" in SQL


def test_lead_is_whole_in_family_name_and_a_row_without_one_keeps_its_host():
    assert 'CASE WHEN r.person IS NOT NULL OR r.institution IS NOT NULL THEN struct(' in SQL
    assert 'CAST(NULL AS STRING) AS given_name, r.person AS family_name, CAST(NULL AS STRING) AS orcid' in SQL


def test_country_only_with_a_host_institution_and_research_default():
    assert "CASE WHEN r.institution LIKE '香港%' THEN 'HK' WHEN r.institution IS NOT NULL THEN 'CN' END AS country" in SQL
    look = [r for r in csv.DictReader(open(ROOT / 'notebooks/awards/nightly_grants/country/award_country_lookup.csv'))
            if r['provenance_scope'] == 'most_key_rd']
    feed = [r for r in csv.DictReader(open(ROOT / 'notebooks/awards/nightly_grants/research/feed_defaults.csv'))
            if r['provenance'] == 'most_key_rd']
    assert len(look) == 1 and look[0]['value'] == '*' and len(feed) == 1 and feed[0]['is_research'] == 'true'


def test_no_doubled_quote():
    # Databricks reads 'Technology''s' as two strings side by side and serves "Technologys"
    for f in ('most_key_rd', 'cpsf'):
        m = (ROOT / f'notebooks/awards/sources/{f}.sql').read_text()
        assert not re.search(r"\w''\w", '\n'.join(l for l in m.splitlines() if not l.strip().startswith('--')))
