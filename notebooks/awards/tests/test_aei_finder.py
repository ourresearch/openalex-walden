"""AEI grants from AEI's own awarded-grants finder (source aei_finder; oxjob #3301, IAMHRF item 3).

openalex-ingest aei_awards.py writes one row per AEI reference from the finder's per-call-year CSV exports; the Awards
job's aei_finder mapping (notebooks/awards/sources/aei_finder.sql) maps it. These tests check the mapping's contract (the
sources.csv row, ids, rank, the Nightly rows) and that its holds use Nightly's own keys; the dev check runs it on Spark.
"""
import csv
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
MAP = (ROOT / 'notebooks/awards/sources/aei_finder.sql').read_text()
ROWS = list(csv.DictReader(open(ROOT / 'notebooks/awards/sources.csv')))
AEI = 4320335598


def squash(s):
    return ' '.join(s.split())


def lib(name):
    sys.path.insert(0, str(ROOT / 'notebooks/awards/nightly_grants/lib'))
    try:
        return __import__(name)
    finally:
        sys.path.pop(0)


def test_sources_row_reads_the_monthly_prefix_for_aei():
    rows = [r for r in ROWS if r['source'] == 'aei_finder']
    assert len(rows) == 1, rows
    r = rows[0]
    assert (r['priority'], r['funder_ids'], r['fetch_cadence'], r['row_floor_pct']) == ('99', f'F{AEI}', 'monthly', '98')
    assert r['s3_path'] == 's3://openalex-ingest/awards/aei_finder/'
    assert not [x for x in ROWS if x['priority'] == '99' and x['source'] != 'aei_finder']


def test_id_is_the_one_a_paper_side_grant_with_the_same_number_has():
    # paper-side AEI grants are keyed abs(xxhash64(funder_id:lower(number))) % 9e9: the finder row lands on the same id, so
    # the grant keeps its id and gains AEI's record (PID2021-124572OB-C31 is such a stub)
    s = squash(MAP)
    assert "abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(r.reference)))) % 9000000000 AS id," in s
    assert "abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(r.reference)))) % 9000000000) AS works_api_url" in s
    assert f'WHERE funder_id = {AEI}' in s and "'aei_finder' AS provenance" in s
    assert 'r.reference AS funder_award_id' in s


def test_finder_ranks_as_aei_own_data():
    r = lib('award_source_rank')
    assert r.rank('aei_finder', 99, AEI) == 1
    assert r.rank('crossref_work_funders', 1, AEI) == 4


def test_country_only_from_a_spanish_region_and_research_default():
    rows = [r for r in csv.DictReader(open(ROOT / 'notebooks/awards/nightly_grants/country/award_country_lookup.csv'))
            if r['value'] == '*' and r['provenance_scope'] == 'aei_finder']
    assert len(rows) == 1 and rows[0]['meaning'] == 'organisation', rows
    assert "CASE WHEN r.region IS NOT NULL AND r.region != 'EXTRANJERO' THEN 'ES' END AS country" in squash(MAP)
    assert "nullif(upper(trim(g.region)), '') AS region" in squash(MAP)
    feed = [r for r in csv.DictReader(open(ROOT / 'notebooks/awards/nightly_grants/research/feed_defaults.csv'))
            if r['provenance'] == 'aei_finder']
    assert len(feed) == 1 and feed[0]['is_research'] == 'true', feed


def test_no_person_is_invented_and_the_start_is_aeis_own_date_or_the_call_year():
    s = squash(MAP)
    assert 'CAST(NULL AS STRING) AS given_name, CAST(NULL AS STRING) AS family_name, CAST(NULL AS STRING) AS orcid' in s
    assert ('d.start_date, CAST(NULL AS DATE) AS end_date, COALESCE(year(d.start_date), r.call_year) AS start_year') in s
    assert (f'FROM openalex.awards.award_official_dates WHERE funder_id = {AEI} AND start_date IS NOT NULL') in s
    assert 'LEFT JOIN aei_finder_dates d ON d.reference_lower = lower(r.reference)' in s, 'a grant without a date is kept'
    assert 'gender' not in MAP.lower()


def test_a_partner_listed_twice_at_the_same_amount_counts_once():
    s = squash(MAP)
    assert ('CASE WHEN g.amount > 0 THEN round(aggregate( array_distinct(transform(g.entities, e -> '
            'struct(e.cif AS cif, e.name AS name, CAST(e.amount AS DOUBLE) AS amount))), '
            'CAST(0 AS DOUBLE), (total, e) -> total + e.amount), 2) END AS amount,') in s


def test_calls_before_2014_are_not_served():
    s = squash(MAP)
    assert 'SELECT 2014 AS first_call_year' in s
    assert 'CAST(g.call_year AS INT) >= sc.first_call_year' in s


def test_holds_use_nightly_generic_key_so_they_agree_with_the_fold():
    g = lib('stable_award_ids').generic_sql
    s = squash(MAP)
    for expr in ('r.reference', 'a.funder_award_id'):
        assert squash(g(expr)) in s, expr


def test_holds_read_bdns_and_served_awards_and_never_this_source():
    s = squash(MAP)
    assert "read_files('s3://openalex-ingest/awards/aei/aei_grants.parquet', format => 'parquet')" in s
    assert "FROM openalex.awards.awards_api a WHERE a.funder_award_id IS NOT NULL AND NOT (a.provenance <=> 'aei_finder')" in s
    assert 'LEFT ANTI JOIN aei_finder_held h ON h.reference = r.reference' in s
    assert 'LEFT ANTI JOIN aei_finder_held_elsewhere e ON e.reference = r.reference' in s


def spark_key(s):
    """The mapping's (prefix, year, number) block key and the tail after it, with Spark's regexp_extract done in Python."""
    pat = re.search(r"regexp_extract\(upper\(r\.reference\), '([^']+)', 1\) AS p", MAP).group(1)
    m = re.search(pat, s.upper())
    if not m:
        return '', ''
    return f'{m.group(1)}{m.group(2)}-{int(m.group(3))}', re.sub('[^a-z0-9]', '', m.group(4).lower())


def test_block_key_ties_truncated_prefixed_and_zero_dropped_spellings_and_skips_bare_codes():
    assert spark_key('CPP2021-009045-P01') == ('CPP2021-9045', 'p01')
    assert spark_key('CPP2021-009045')[0] == spark_key('CPP2021-9045')[0] == spark_key('MINECO CPP2021-009045')[0] == 'CPP2021-9045'
    assert spark_key('AGL2014-52396-P') == spark_key('MINECO AGL2014-52396-P') == ('AGL2014-52396', 'p')
    assert spark_key('PID2021-124572OB-C31') == ('PID2021-124572', 'obc31')
    assert spark_key('RYC-2014-14956') == ('RYC2014-14956', '')
    assert spark_key('AEDM15-BE-3319') == ('', '')
    # the served side takes every number in the id, each with its own tail
    ex = re.search(r"regexp_extract_all\(id_upper, '([^']+)', 1\) AS ps", MAP).group(1)
    assert ex == re.search(r"regexp_extract\(upper\(r\.reference\), '([^']+)', 1\) AS p", MAP).group(1)


def test_a_sibling_sub_project_holds_nothing_a_truncated_prefixed_or_zero_dropped_copy_does():
    # the copy test of aei_finder_held_elsewhere: same block key, and one generic key inside the other or one tail
    # starting the other
    s = squash(MAP)
    assert ('AND (instr(t.gkey, u.gkey) > 0 OR startswith(u.gkey, t.gkey) '
            'OR startswith(t.tail, u.tail) OR startswith(u.tail, t.tail))') in s
    key = lambda x: re.sub('[^a-z0-9]', '', x.lower())

    def held(ref, served):
        (ut, utail), (tt, ttail) = spark_key(ref), spark_key(served)
        if not ut or ut != tt or key(ref) == key(served):
            return False
        return (key(ref) in key(served) or key(ref).startswith(key(served))
                or ttail.startswith(utail) or utail.startswith(ttail))
    assert held('CPP2021-009045-P01', 'CPP2021-009045')
    assert held('CPP2021-009045-P01', 'CPP2021-9045')            # leading zeros dropped
    assert held('CPP2021-009045-P01', 'MINECO CPP2021-009045')   # prefixed and truncated
    assert held('AGL2014-52396-P', 'MINECO AGL2014-52396-P')
    assert held('RTI2018-093528-B-I00', 'RTI2018-093528-B-I0')
    assert not held('AGL2014-56653-C3-2-R', 'AGL2014-56653-C3-1-R')
    assert not held('PID2021-124572OB-C31', 'PID2021-124572OB-C32')


def test_bdns_holds_exact_split_and_unmatched_rows_of_the_same_programme():
    s = squash(MAP)
    assert 'ON b.cif = k.cif AND b.amount = k.amount AND (b.call_year IS NULL OR b.call_year = k.call_year)' in s
    assert 'k.amount = round(a.amount + b.amount, 2)' in s          # a grant BDNS split in two
    assert "SELECT DISTINCT m.call_title, regexp_extract(m.reference, '^([A-Z]+)', 1) AS prefix FROM aei_finder_bdns_matched m" in s
    for cte in ('aei_finder_bdns_matched', 'aei_finder_bdns_pairs', 'aei_finder_bdns_left'):
        assert f'FROM {cte}' in s, cte


def test_a_held_reference_is_released_only_with_its_copies():
    """A BDNS hold lifts for a reference on the reviewed list only; the other hold for copies the ministry rule folds only."""
    s = squash(MAP)
    assert "FROM openalex.awards.award_feed_twins WHERE rule = 'aei_bdns'" in s
    assert "LEFT ANTI JOIN aei_finder_held h ON h.reference = r.reference AND l.reference_lower IS NULL" in s
    assert "m.funder_id = s.funder_id AND u.call_year >= m.first_call_year WHERE s.funder_id != f.funder_id AND m.funder_id IS NULL" in s
    assert "LEFT ANTI JOIN aei_finder_held_elsewhere e ON e.reference = r.reference )" in s, "never lifted by the list"
