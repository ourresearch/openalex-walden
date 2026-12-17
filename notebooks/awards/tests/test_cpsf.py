"""China Postdoctoral Science Foundation grants from the foundation's published award lists (source cpsf; oxjob #2014).

notebooks/awards/fetchers/lib/cpsf_awards.py writes one row per grant number from the foundation's PDF lists; the Awards job's cpsf mapping
(notebooks/awards/sources/cpsf.sql) maps it. These tests check the mapping's contract; the dev check runs it on Spark.
"""
import csv
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
MAP = (ROOT / 'notebooks/awards/sources/cpsf.sql').read_text()
SQL = ' '.join(' '.join(l for l in MAP.splitlines() if not l.strip().startswith('--')).split())
ROWS = list(csv.DictReader(open(ROOT / 'notebooks/awards/sources.csv')))
CPSF = 4320321543


def test_sources_row_reads_the_monthly_prefix():
    rows = [r for r in ROWS if r['source'] == 'cpsf']
    assert len(rows) == 1, rows
    r = rows[0]
    assert (r['priority'], r['funder_ids'], r['fetch_cadence'], r['row_floor_pct']) == ('98', f'F{CPSF}', 'monthly', '98')
    assert r['s3_path'] == 's3://openalex-ingest/awards/cpsf/'
    assert [x['source'] for x in ROWS if x['priority'] == '98'] == ['cpsf']


def test_id_is_the_one_a_paper_side_grant_with_the_same_number_has():
    key = "abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(r.number)))) % 9000000000"
    assert f'{key} AS id,' in SQL and f'{key}) AS works_api_url' in SQL
    assert f'WHERE funder_id = {CPSF}' in SQL and "'cpsf' AS provenance" in SQL and 'r.number AS funder_award_id' in SQL


def test_ranks_as_the_funders_own_data():
    sys.path.insert(0, str(ROOT / 'notebooks/awards/nightly_grants/lib'))
    try:
        import award_source_rank as r
    finally:
        sys.path.pop(0)
    assert r.rank('cpsf', 98, CPSF) == 1 and r.rank('crossref_work_funders', 1, CPSF) == 4


def test_amount_and_currency_come_together_and_no_dates_are_made_up():
    assert 'CASE WHEN g.amount > 0 THEN g.amount END AS amount' in SQL
    assert "CASE WHEN r.amount IS NOT NULL THEN 'CNY' END AS currency" in SQL
    assert 'CAST(NULL AS DATE) AS start_date, CAST(NULL AS DATE) AS end_date, r.award_year AS start_year' in SQL


def test_no_title_is_made_up_and_the_scheme_says_kind_and_batch():
    assert 'CAST(NULL AS STRING) AS display_name' in SQL and 'CAST(NULL AS STRING) AS description' in SQL
    assert "concat_ws(', ', r.scheme, concat('batch ', r.batch)) AS funder_scheme" in SQL


def test_a_row_without_a_name_keeps_its_host():
    assert 'CASE WHEN r.person IS NOT NULL OR r.institution IS NOT NULL THEN struct(' in SQL


def test_the_person_is_whole_in_family_name_and_the_registry_id_is_never_read():
    assert 'CAST(NULL AS STRING) AS given_name, r.person AS family_name, CAST(NULL AS STRING) AS orcid' in SQL
    assert 'postdoc' not in SQL.lower().replace('china postdoctoral', '')


def test_country_only_with_a_host_institution_and_research_default():
    assert "CASE WHEN r.institution IS NOT NULL THEN 'CN' END AS country" in SQL
    look = [r for r in csv.DictReader(open(ROOT / 'notebooks/awards/nightly_grants/country/award_country_lookup.csv'))
            if r['provenance_scope'] == 'cpsf']
    feed = [r for r in csv.DictReader(open(ROOT / 'notebooks/awards/nightly_grants/research/feed_defaults.csv'))
            if r['provenance'] == 'cpsf']
    assert len(look) == 1 and look[0]['value'] == '*' and len(feed) == 1 and feed[0]['is_research'] == 'true'
