"""NCN grants from Poland's POLON registry (source polon_ncn; IAMHRF item 4).

scripts/local/polon_ncn_to_s3.py builds one row per NCN registration number (UMO number) from RAD-on's open projects API;
the Awards job's polon_ncn mapping (notebooks/awards/sources/polon_ncn.sql) maps it. The script tests build small records;
the mapping tests check its contract (ids, provenance, the sources.csv row, the rank) and run its row filter in DuckDB.
"""
import csv
import importlib.util
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
MAP = (ROOT / 'notebooks/awards/sources/polon_ncn.sql').read_text()
ROWS = list(csv.DictReader(open(ROOT / 'notebooks/awards/sources.csv')))


def squash(s):
    return ' '.join(s.split())


def between(text, start, end):
    i = text.index(start)
    return text[i:text.index(end, i)]


# ---------------------------------------------------------------- mapping contract

def test_sources_row_is_one_frozen_object_for_ncn():
    rows = [r for r in ROWS if r['source'] == 'polon_ncn']
    assert len(rows) == 1, rows
    r = rows[0]
    assert (r['priority'], r['funder_ids'], r['fetch_cadence']) == ('32', 'F4320322511', 'frozen')
    assert r['s3_path'].startswith('s3://openalex-ingest/awards/ncn/polon_ncn_') and r['s3_path'].endswith('.parquet')


def test_id_is_the_one_a_paper_side_grant_with_the_bare_number_has():
    # paper-side NCN grants (crossref_work_funders, europepmc_work_funders, ...) are keyed abs(xxhash64(funder_id:lower(number)))
    # % 9e9; the registry row must land on the same id, so the grant keeps its id and gains the title (G2350980330 for
    # 2017/25/N/NZ5/01875, measured 3 Dec 2026)
    s = squash(MAP)
    assert "abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(s.funder_award_id)))) % 9000000000 AS id," in s
    assert "abs(xxhash64(CONCAT(f.funder_id, ':', LOWER(s.funder_award_id)))) % 9000000000) AS works_api_url" in s
    assert 'WHERE funder_id = 4320322511' in s and "'polon_ncn' AS provenance" in s


def test_registry_ranks_as_ncn_own_data_like_ncbr():
    sys.path.insert(0, str(ROOT / 'notebooks/awards/nightly_grants/lib'))
    try:
        import award_source_rank as r
    finally:
        sys.path.pop(0)
    assert r.rank('polon_ncn', 32, 4320322511) == 1   # NCN's projects as the registry holds them: the funder's own data, like ncbr
    assert r.rank('ncn_ranking_lists', 32, 4320322511) == 3   # the ranking lists give way to the registry (title_lead_twin.py)
    assert r.rank('ncn_ranking_lists', 32, 4320322650) == 1   # only for NCN


def test_country_is_a_usable_constant_for_this_source():
    rows = [r for r in csv.DictReader(open(ROOT / 'notebooks/awards/nightly_grants/country/award_country_lookup.csv'))
            if r['value'] == '*' and r['provenance_scope'] == 'polon_ncn']
    assert len(rows) == 1 and rows[0]['meaning'] == 'assumed_domestic' and rows[0]['confidence'] in ('high', 'medium')
    assert "'Poland' END AS country" in squash(MAP)


def test_the_hand_run_notebook_and_task_are_gone():
    assert not (ROOT / 'notebooks/awards/CreateNCNAwards.ipynb').exists()
    assert 'CreateNCNAwards' not in (ROOT / 'jobs/create_funder_sourced_awards.yaml').read_text()


# ---------------------------------------------------------------- mapping behaviour (its row filter, in DuckDB)

def run_src(rows, mapping=MAP, cols_out='funder_award_id, amount, start_date, pi_orcid, title'):
    duckdb = pytest.importorskip('duckdb')
    sqlglot = pytest.importorskip('sqlglot')
    lang = between(mapping, 'polon_ncn_language AS (', '\n),') + '\n)'
    src = between(mapping, 'src AS (', '\n),') + '\n)'
    spark = f"WITH {lang}, {src} SELECT {cols_out} FROM src ORDER BY funder_award_id"
    q = sqlglot.transpile(spark, read='spark', write='duckdb')[0]
    c = duckdb.connect()
    c.execute("CREATE MACRO try_to_date(s, f) AS CAST(try_strptime(s, '%Y-%m-%d') AS DATE)")   # Spark's, for the one format used
    cols = ['funder_award_id', 'title', 'title_lang', 'description', 'description_lang', 'amount', 'start_date_raw', 'end_date_raw',
            'pi_given', 'pi_family', 'pi_orcid', 'institution', 'scheme']
    c.execute(f"CREATE TABLE polon_ncn_input({', '.join(x + ' VARCHAR' for x in cols)})")
    c.executemany(f"INSERT INTO polon_ncn_input VALUES ({','.join('?' * len(cols))})", rows)
    return [tuple(str(v) if v is not None else None for v in r) for r in c.execute(q).fetchall()]


def test_mapping_keeps_well_formed_numbers_and_real_values_only():
    row = lambda n, t='A title', amt='1000', start='2019-10-01', orcid='0000-0002-0671-094x': (
        n, t, 'en', 'Summary text', 'en', amt, start, '2022-09-30', 'Anna', 'Nowak', orcid, 'Uniwersytet Warszawski', 'OPUS')
    got = run_src([row('2018/29/B/HS1/02676'), row('UMO-2018/29/B/HS1/02677'), row('2018/29/B/HS1/0267'),
                   row('2019/35/B/HS5/04444', t=' ', amt='0', start='bad', orcid='0000-0002-0671')])
    assert got == [('2018/29/B/HS1/02676', '1000.0', '2019-10-01', 'https://orcid.org/0000-0002-0671-094X', 'A title'),
                   ('2019/35/B/HS5/04444', None, None, None, None)], got


# ---------------------------------------------------------------- the build script

def load_script():
    spec = importlib.util.spec_from_file_location('polon_ncn_to_s3', ROOT / 'scripts/local/polon_ncn_to_s3.py')
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    return m


NCN = [{'financingInstitutionName': 'Narodowe Centrum Nauki'}]


def rec(number, uuid, **kw):
    r = {'projectNumber': number, 'projectUuid': uuid, 'financingInstitutions': NCN, 'lastRefresh': '1',
         'projectTitleEn': 'English title', 'projectTitlePl': 'Polski tytuł',
         'projectAbstractEn': 'An English summary that is long enough to count as one.', 'projectAbstractPl': None,
         'projectStartDate': '2019-10-01', 'projectEndDate': '2022-09-30', 'nationalFunds': '500000',
         'projectClassification': 'OPUS', 'entityShowingAchievementsName': 'Uniwersytet Warszawski',
         'entityShowingAchievementsUuid': 'i1', 'implementingInstitutions': [{'institutionUuid': 'i1', 'leader': 'Tak'}],
         'projectManagers': [{'kindManager': 'Kierownik Projektu', 'firstName': 'Anna', 'lastName': 'Nowak',
                              'ORCID': '0000-0002-0671-0949', 'institutionName': 'Uniwersytet Warszawski', 'endDate': None}]}
    r.update(kw)
    return r


def test_only_ncn_projects_with_a_well_formed_number_and_prefixes_dropped():
    m = load_script()
    report = {}
    rows = m.build([rec('2018/29/B/HS1/02676', 'a'), rec('UMO-2018/29/B/HS1/02677', 'b'), rec('DEC‐2013/08/M/NZ9/00138', 'c'),
                    rec('umo 2016/21/N/ST8/01332', 'd'), rec('2020/37/B/HS4/0078', 'e'), rec('DEC-2018/02/X/ST10/02051/2', 'f'),
                    rec('2018/29/B/HS1/02678', 'g', financingInstitutions=[{'financingInstitutionName': 'Narodowe Centrum Badań i Rozwoju'}])],
                   report)
    assert [r['funder_award_id'] for r in rows] == ['2013/08/M/NZ9/00138', '2016/21/N/ST8/01332', '2018/29/B/HS1/02676', '2018/29/B/HS1/02677']
    assert report['counts'] == {'projects': 7, 'ncn_projects': 6, 'ncn_left_out_number': 2, 'rows': 4}


def test_one_row_per_number_english_first_amount_only_when_reports_agree():
    m = load_script()
    rows = m.build([
        rec('2017/26/D/NZ1/01234', 'a', projectTitleEn=None, projectAbstractEn=None, projectAbstractPl='Polskie streszczenie projektu, wystarczająco długie.',
            projectStartDate='2018-03-01', implementingInstitutions=[{'institutionUuid': 'i1', 'leader': 'Nie'}, {'institutionUuid': 'i2', 'leader': 'Tak'}]),
        rec('2017/26/D/NZ1/01234', 'b', entityShowingAchievementsUuid='i2', projectEndDate='2023-01-31',
            implementingInstitutions=[{'institutionUuid': 'i1', 'leader': 'Nie'}, {'institutionUuid': 'i2', 'leader': 'Tak'}]),
        rec('2016/21/N/ST1/01465', 'c', nationalFunds='54645.92'), rec('2016/21/N/ST1/01465', 'd', nationalFunds='80550'),
    ])
    a, b = rows
    assert a['funder_award_id'] == '2016/21/N/ST1/01465' and a['amount'] is None and a['reports'] == '2'
    assert (b['title'], b['title_lang'], b['description_lang'], b['amount'], b['currency']) == ('English title', 'en', 'en', '500000', 'PLN')
    assert (b['start_date_raw'], b['end_date_raw'], b['polon_uuids']) == ('2018-03-01', '2023-01-31', 'a|b')


def test_polish_text_when_no_english_and_placeholders_are_not_text():
    m = load_script()
    [r] = m.build([rec('2019/35/B/HS5/04444', 'a', projectTitleEn='brak', projectAbstractEn='-', projectAbstractPl='do uzupełnienia',
                       projectClassification='Inna')])
    assert (r['title'], r['title_lang'], r['description'], r['description_lang'], r['scheme']) == ('Polski tytuł', 'pl', None, None, None)
    assert not m.real('Teoria') is None and m.real('x') is None and m.real('nie dotyczy') is None
    assert m.real('Short.', m.MIN_SUMMARY) is None


def test_lead_is_the_current_project_leader_with_a_well_formed_orcid():
    m = load_script()
    managers = [{'kindManager': 'Kierownik zespołu badawczego', 'firstName': 'Piotr', 'lastName': 'Zieliński', 'ORCID': '0000-0001-0000-0001'},
                {'kindManager': 'Kierownik Projektu', 'firstName': 'Ewa', 'lastName': 'Kowalska', 'ORCID': '0000-0002', 'endDate': '2020-01-01',
                 'institutionName': 'Politechnika Gdańska'},
                {'kindManager': 'Kierownik Projektu', 'firstName': 'Jan', 'lastName': 'Wiśniewski', 'ORCID': 'https://orcid.org/0000-0003-1234-567x',
                 'institutionName': 'Uniwersytet Jagielloński', 'endDate': None}]
    [r] = m.build([rec('2019/35/B/HS5/04444', 'a', projectManagers=managers)])
    assert (r['pi_given'], r['pi_family'], r['pi_orcid'], r['institution']) == ('Jan', 'Wiśniewski', '0000-0003-1234-567X', 'Uniwersytet Jagielloński')
    [r] = m.build([rec('2019/35/B/HS5/04444', 'a', projectManagers=managers[:2][1:]) | {}])
    assert (r['pi_family'], r['pi_orcid']) == ('Kowalska', None)


def test_fetch_stops_on_a_block_instead_of_working_around_it(monkeypatch):
    m = load_script()
    import urllib.error
    def blocked(req, timeout):
        raise urllib.error.HTTPError(req.full_url, 403, 'Forbidden', {}, None)
    monkeypatch.setattr(m.urllib.request, 'urlopen', blocked)
    with pytest.raises(SystemExit) as e:
        m.get(m.BASE)
    assert 'HTTP 403' in str(e.value)
    assert m.UA == 'research-script' and m.PAUSE_S >= 1.5


def test_language_switch_is_one_line_and_english_only_drops_polish_text():
    rows = [('2018/29/B/HS1/02676', 'English title', 'en', 'English summary', 'en', None, None, None, None, None, None, None, None),
            ('2018/29/B/HS1/02677', 'Polski tytuł', 'pl', 'Polskie streszczenie', 'pl', None, None, None, None, None, None, None, None),
            ('2018/29/B/HS1/02678', 'English title', 'en', 'Polskie streszczenie', 'pl', None, None, None, None, None, None, None, None)]
    lines = re.findall(r'SELECT (?:true|false) AS polish_when_no_english', MAP)
    assert len(lines) == 1   # the one switch line, whichever way it is set (the kit's English-only kind flips it)
    cols = 'funder_award_id, title, description'
    polish = run_src(rows, mapping=MAP.replace(lines[0], 'SELECT true AS polish_when_no_english'), cols_out=cols)
    assert polish == [r[:1] + (r[1], r[3]) for r in rows]
    english_only = run_src(rows, mapping=MAP.replace(lines[0], 'SELECT false AS polish_when_no_english'), cols_out=cols)
    assert english_only == [('2018/29/B/HS1/02676', 'English title', 'English summary'), ('2018/29/B/HS1/02677', None, None),
                            ('2018/29/B/HS1/02678', 'English title', None)]


def test_lead_short_and_capitalised_names_and_the_leader_institution_first():
    S = load_script()
    m = lambda first, last: {'kindManager': 'Kierownik Projektu', 'firstName': first, 'lastName': last, 'ORCID': None, 'institutionName': 'U', 'endDate': None}
    partner = rec('2017/27/B/ST6/02720', 'p', projectTitleEn='An English title', lastRefresh='9', entityShowingAchievementsUuid='i2',
                  implementingInstitutions=[{'institutionUuid': 'i1', 'leader': 'Tak'}, {'institutionUuid': 'i2', 'leader': 'Nie'}],
                  projectManagers=[m('Maciej', 'Górecki')])
    leader = rec('2017/27/B/ST6/02720', 'q', projectTitleEn=None, entityShowingAchievementsUuid='i1',
                 implementingInstitutions=[{'institutionUuid': 'i1', 'leader': 'Tak'}, {'institutionUuid': 'i2', 'leader': 'Nie'}],
                 projectManagers=[m('PAWEŁ', 'GÓRECKI-RAK')])
    (row,) = S.build([partner, leader])
    assert (row['title'], row['pi_given'], row['pi_family']) == ('An English title', 'Paweł', 'Górecki-Rak')
    (row,) = S.build([rec('2018/31/B/NZ1/00001', 'r', projectManagers=[m('Jan', 'Rak')])])
    assert (row['pi_given'], row['pi_family']) == ('Jan', 'Rak')
    (row,) = S.build([rec('2018/31/B/NZ1/00002', 's', projectManagers=[m('Jan', '-')])])
    assert row['pi_family'] is None


def test_lead_orcid_from_another_report_of_the_same_person():
    S = load_script()
    m = lambda last, orcid: {'kindManager': 'Kierownik Projektu', 'firstName': 'Lidia', 'lastName': last, 'ORCID': orcid, 'institutionName': 'U', 'endDate': None}
    a = rec('2016/23/B/HS4/00616', 'a', projectManagers=[m('Ogiela', None)])
    b = rec('2016/23/B/HS4/00616', 'b', entityShowingAchievementsUuid='i2', projectManagers=[m('OGIELA', '0000-0002-0671-0949')],
            implementingInstitutions=[{'institutionUuid': 'i1', 'leader': 'Tak'}, {'institutionUuid': 'i2', 'leader': 'Nie'}])
    (row,) = S.build([a, b])
    assert (row['pi_family'], row['pi_orcid']) == ('Ogiela', '0000-0002-0671-0949')
    c = rec('2016/23/B/HS4/00617', 'c', projectManagers=[m('Ogiela', None)])
    d = rec('2016/23/B/HS4/00617', 'd', entityShowingAchievementsUuid='i2', projectManagers=[m('Kowalska', '0000-0002-0671-0949')],
            implementingInstitutions=[{'institutionUuid': 'i1', 'leader': 'Tak'}, {'institutionUuid': 'i2', 'leader': 'Nie'}])
    (row,) = S.build([c, d])
    assert (row['pi_family'], row['pi_orcid']) == ('Ogiela', None)
