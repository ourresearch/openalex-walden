"""CreateCordisRecipients.py (oxjob #123.5): CORDIS/ERC recipients built from the CORDIS feed, every role, every Awards run.

The rows query runs in DuckDB on a CORDIS-shaped fixture (the notebook's own SQL, transpiled); the rest pins the contract
with the Nightly (roles, unique key, staging id) and with the Awards job (same pin, task after the main one)."""
import json
import re
import types
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]
NB = ROOT / 'notebooks/awards/CreateCordisRecipients.py'
TEXT = NB.read_text()
CELLS = TEXT.split('# COMMAND ----------')
PROD = {'target': 'openalex.awards.award_recipients_raw', 'awards_raw': 'openalex.awards.openalex_awards_raw'}
COLUMNS = ['staging_id', 'funder_id', 'award_key', 'provenance', 'funder_award_id', 'kind', 'country_code', 'region_code',
           'region_vocabulary', 'basis', 'share', 'share_basis', 'source_field', 'asserted_by', 'adapter_version', 'asserted_at',
           'name', 'role', 'ror']   # openalex.awards.award_recipients_raw, in order


def cell0(**widgets):
    values = {**PROD, 'object': '', 'max_removed': '', 'mode': 'apply', **widgets}
    w = types.SimpleNamespace(text=lambda *a: None, dropdown=lambda *a: None, get=values.__getitem__)
    ns = {'dbutils': types.SimpleNamespace(widgets=w)}
    exec(CELLS[0], ns)
    return ns


NS = cell0()
PIC_FILE = ROOT / 'notebooks/awards/cordis_pic_rors.csv'
ETH, TWIN = 'https://ror.org/05a28rw58', 'https://ror.org/027bh9e22'
PICS = f"SELECT * FROM VALUES ('9ETH','{ETH}'),('9Twi','{TWIN}'),('9Hal','{TWIN}') AS pic_rors(pic, ror)"


def duck_struct(ddl):
    """Spark's array<struct<a:string,...>> as DuckDB from_json's structure."""
    fields = re.match(r'array<struct<(.*)>>$', ddl).group(1).split(',')
    return json.dumps([{f.split(':')[0]: {'string': 'VARCHAR', 'boolean': 'BOOLEAN'}[f.split(':')[1]] for f in fields}])


def run(sql):
    duckdb = pytest.importorskip('duckdb')
    sqlglot = pytest.importorskip('sqlglot')
    q = sqlglot.transpile(sql, read='spark', write='duckdb')[0]
    spark_json = f"FROM_JSON(organisations_json, '{NS['ORGANISATIONS']}')"
    assert spark_json in q
    q = q.replace(spark_json, f"from_json(organisations_json, '{duck_struct(NS['ORGANISATIONS'])}')")
    db = duckdb.connect()
    db.execute("CREATE OR REPLACE MACRO xxhash64(x) AS hash(x)")
    db.execute("ATTACH ':memory:' AS openalex")
    db.execute("CREATE SCHEMA openalex.common")
    db.execute("CREATE TABLE openalex.common.countries AS SELECT * FROM (VALUES ('fi'),('hr'),('ba'),('gr'),('gb'),('ch'),('us'),('de')) v(id)")
    db.execute("CREATE TABLE awards_raw AS SELECT * FROM (VALUES ('cordis', 1, '101346268'), ('cordis', 1, '777541'), "
               "('erc', 2, '101000001'), ('cordis', 1, '200'), ('nih', 3, '101346268'), ('cordis', 1, '300'), ('cordis', 1, '400')) "
               "v(provenance, funder_id, funder_award_id)")
    org = lambda role, name, country, ec=None, pic=None: {'role': role, 'name': name, 'country': country, 'ec_contribution': ec,
                                                'organisation_id': pic or '9' + name[:3], 'order': '1', 'terminated': False}
    projects = {
        '101346268': [org('coordinator', 'MUON  SOLUTIONS OY ', 'FI', '600'), org('participant', 'Rudnik', 'BA', '100'),
                      org('participant', 'SVEUCILISTE U ZAGREBU', 'HR', '300'),
                      org('thirdParty', 'Linked Lab', 'EL', '50'), org('associatedPartner', 'ETH', 'CH'),
                      org('internationalPartner', 'MIT', 'US'), org('partner', 'Host DE', 'DE')],
        '777541': [org('coordinator', '"NATIONAL CENTER ""DEMOKRITOS"""', 'EL', '10'), org('participant', 'Uni UK', 'UK', None)],
        '101000001': [org('coordinator', 'ERC Host', 'GB', '1500000')],
        '200': [],
        # two CORDIS entries with one name, role and country (ASM EUROPE BV on 662338, two PICs): one row, their sum
        '300': [org('coordinator', 'Lead DE', 'DE', '50'), org('participant', 'Twin BV', 'DE', '30'),
                org('participant', 'Twin BV', 'DE', '20'), org('participant', 'Unpaid GmbH', 'DE', '0'),
                # one name, two PICs, only one of them in cordis_pic_rors.csv: no ROR
                org('associatedPartner', 'Half Known', 'DE'), org('associatedPartner', 'Half Known', 'DE', pic='900000000')],
        # a beneficiary without a country: organisation shares still, country shares not
        '400': [org('coordinator', 'Nowhere', None, '70'), org('participant', 'Somewhere', 'DE', '30')],
        '999': [org('coordinator', 'Not an award here', 'DE', '1')],
    }
    db.execute("CREATE TABLE src AS SELECT * FROM (VALUES " + ",".join(
        f"('{p}', '{json.dumps(o).replace(chr(39), chr(39) * 2)}')" for p, o in projects.items()) + ") v(cordis_project_id, organisations_json)")
    return db, db.execute(q)


def rows():
    db, cur = run(NS['rows_sql']('src', 'awards_raw', PICS))
    cols = [d[0] for d in cur.description]
    return cols, [dict(zip(cols, r)) for r in cur.fetchall()]


def test_every_cordis_role_kept_with_its_label():
    cols, out = rows()
    assert cols == COLUMNS
    orgs = sorted((r['funder_award_id'], r['role'], r['name'], r['country_code']) for r in out if r['kind'] == 'organisation')
    assert orgs == [
        ('101000001', 'lead', 'ERC Host', 'GB'),
        ('101346268', 'associated_partner', 'ETH', 'CH'),
        ('101346268', 'international_partner', 'MIT', 'US'),
        ('101346268', 'lead', 'MUON SOLUTIONS OY', 'FI'),          # spaces collapsed, as af1016
        ('101346268', 'partner', 'Rudnik', 'BA'),
        ('101346268', 'partner', 'SVEUCILISTE U ZAGREBU', 'HR'),
        ('101346268', 'partner_organisation', 'Host DE', 'DE'),     # CORDIS's own MSCA `partner`
        ('101346268', 'third_party', 'Linked Lab', 'GR'),           # EL -> GR
        ('300', 'associated_partner', 'Half Known', 'DE'),
        ('300', 'lead', 'Lead DE', 'DE'),
        ('300', 'partner', 'Twin BV', 'DE'),                        # two entries, one row
        ('300', 'partner', 'Unpaid GmbH', 'DE'),
        ('400', 'lead', 'Nowhere', None),
        ('400', 'partner', 'Somewhere', 'DE'),
        ('777541', 'lead', 'NATIONAL CENTER "DEMOKRITOS"', 'GR'),   # CSV-quoted name unquoted
        ('777541', 'partner', 'Uni UK', 'GB')]                      # UK -> GB
    assert {r['provenance'] for r in out if r['funder_award_id'] == '101000001'} == {'erc'}
    assert all(r['funder_id'] != 3 for r in out)                    # a cordis/erc award only: the nih row with that number is not one
    assert not [r for r in out if r['funder_award_id'] in ('200', '999')]   # no organisations / not an award: nothing
    for r in out:
        assert r['staging_id'] is not None and r['award_key'] == r['funder_award_id'].lower() and r['asserted_by'] == 'funder'
        assert r['adapter_version'] == 'cordis-recipients-v2' and r['region_code'] is None
        assert (r['kind'], r['basis'], r['source_field']) in {('organisation', 'funder_reported', 'organisations_json.name'),
                                                             ('country', 'organisation_location', 'organisations_json.country')}
        assert (r['share'] is None) == (r['share_basis'] is None)
        assert r['kind'] == 'country' or r['role'] in NS['BENEFICIARIES'] or r['share'] is None   # shares: beneficiaries only


def test_country_rows_and_shares_come_from_beneficiaries_only():
    _, out = rows()
    countries = sorted((r['funder_award_id'], r['country_code'], r['share']) for r in out if r['kind'] == 'country')
    # 101346268: coordinator + 2 participants, 1000 in all; the third party's 50 and the other roles' countries are not shares
    assert countries == [('101000001', 'GB', 1.0), ('101346268', 'BA', 0.1), ('101346268', 'FI', 0.6), ('101346268', 'HR', 0.3),
                         ('300', 'DE', 1.0), ('400', 'DE', None),        # a beneficiary without a country: no country shares
                         ('777541', 'GB', None), ('777541', 'GR', None)]   # a beneficiary without a contribution: no shares
    assert {r['share_basis'] for r in out if r['share'] is not None} == {'ec_contribution'}


def test_an_unmapped_cordis_role_is_found_before_any_write():
    db, cur = run(NS['unknown_roles_sql']('src', 'awards_raw', PICS))
    assert cur.fetchall() == []
    db.execute("""UPDATE src SET organisations_json = '[{"role": "observer", "name": "New", "country": "DE"}]' WHERE cordis_project_id = '200'""")
    q = pytest.importorskip('sqlglot').transpile(NS['unknown_roles_sql']('src', 'awards_raw', PICS), read='spark', write='duckdb')[0]
    q = q.replace(f"FROM_JSON(organisations_json, '{NS['ORGANISATIONS']}')",
                  f"from_json(organisations_json, '{duck_struct(NS['ORGANISATIONS'])}')")
    assert db.execute(q).fetchall() == [('observer',)]
    assert TEXT.index('CORDIS_ROLE_UNKNOWN') < TEXT.index('MERGE INTO')


def test_roles_and_key_are_the_nightlys():
    lib = (ROOT / 'notebooks/awards/nightly_grants/lib/award_recipients.py').read_text()
    org_roles = eval(re.search(r'ORG_ROLES = (\([^)]*\))', lib).group(1))
    assert set(NS['ROLES'].values()) <= set(org_roles) and set(NS['BENEFICIARIES']) == {'lead', 'partner'}
    assert "role IN ({lit(ORG_ROLES)})" in lib
    unique = re.search(r'RECIPIENT_RAW_UNIQUE", f"""SELECT ([a-z_,]+)', lib).group(1).split(',')
    assert list(NS['KEY']) == unique
    raw = json.loads((ROOT / 'notebooks/awards/CreateAwardRecipientsRaw.ipynb').read_text())
    shape = ''.join(raw['cells'][4]['source'])
    assert all(f"'{r}'" in shape for r in org_roles)                     # the producer's shape cell allows the same roles
    assert 'dbutils.notebook.run("./CreateCordisRecipients"' in ''.join(raw['cells'][-1]['source'])   # a rebuild keeps CORDIS
    # same staging id as every other recipients producer and the awards themselves
    assert "abs(xxhash64(concat(funder_id, ':', lower(funder_award_id)))) % 9000000000 staging_id" in NS['rows_sql']('s', 'a', PICS)
    assert "abs(xxhash64(concat(b.funder_id, ':', lower(b.funder_award_id)))) % 9000000000" in ''.join(raw['cells'][1]['source'])


def test_pins_the_object_the_awards_run_loaded():
    awards = (ROOT / 'notebooks/awards/CreateOrUpdateAwards.sql').read_text()
    pin = 'max_by(_metadata.file_path, struct(_metadata.file_modification_time, _metadata.file_path))'
    assert pin in NS['pin_sql'](NS['PREFIX']) and pin in awards
    assert f"'{NS['PREFIX']}*.parquet'" in awards and f"'{NS['PREFIX']}*.parquet'" in NS['pin_sql'](NS['PREFIX'])
    # an object without organisations_json: skipped before the feed first carried it, a stop after (never a silent freeze)
    skip = TEXT.index('"organisations_json" not in cols')
    block = TEXT[skip:TEXT.index('# COMMAND ----------', skip)]
    assert skip < TEXT.index('MERGE INTO') and '"SKIPPED"' in block and 'CORDIS_RECIPIENTS_NO_COLUMN' in block
    assert block.index("adapter_version = '{ADAPTER}'") < block.index('CORDIS_RECIPIENTS_NO_COLUMN') < block.index('"SKIPPED"')


def test_writes_only_its_slice_and_only_after_every_guard():
    merge = TEXT.index('MERGE INTO {TARGET} t USING cordis_recipients_new s ON {on}')
    for guard in ('CORDIS_RECIPIENTS_SHAPE', 'CORDIS_RECIPIENTS_EMPTY', 'CORDIS_RECIPIENTS_REMOVED', 'if MODE == "dry"'):
        assert TEXT.index(guard) < merge, guard
    assert "WHEN NOT MATCHED BY SOURCE AND t.{SLICE} THEN DELETE" in TEXT and NS['SLICE'] == "provenance IN ('cordis','erc')"
    assert TEXT.index('CORDIS_RECIPIENTS_WRITE') > merge
    assert 'cache' not in TEXT.lower().replace('a temp view, not a cache', '')   # serverless: no CACHE TABLE / .cache()
    with pytest.raises(ValueError):
        cell0(target='openalex.awards.some_other_table')
    with pytest.raises(ValueError):
        cell0(awards_raw='openalex_dev.rohan_lab.x')                     # a prod target needs the prod awards raw too
    assert cell0(target='openalex_dev.rohan_lab.x_recipients')['TARGET'] == 'openalex_dev.rohan_lab.x_recipients'


def test_awards_job_runs_it_after_the_main_task():
    job = yaml.safe_load((ROOT / 'jobs/create_or_update_awards.yaml').read_text())['resources']['jobs']['Create_Or_Update_Awards']
    task = next(t for t in job['tasks'] if t['task_key'] == 'create_cordis_recipients')
    assert (ROOT / (task['notebook_task']['notebook_path'] + '.py')).read_text() == TEXT
    assert 'base_parameters' not in task['notebook_task']                   # the defaults: the prod pair, newest object
    assert task['depends_on'] == [{'task_key': 'create_or_update_awards'}]


def test_beneficiaries_carry_their_share_of_the_ec_contribution():
    """oxjob #3291 (ZD 29720): a lead or partner row's share is its EC contribution over the beneficiaries' total."""
    _, out = rows()
    orgs = {(r['funder_award_id'], r['name']): (r['share'], r['share_basis']) for r in out if r['kind'] == 'organisation'}
    ec = (lambda s: (s, 'ec_contribution'))
    assert orgs[('101346268', 'MUON SOLUTIONS OY')] == ec(0.6)
    assert orgs[('101346268', 'Rudnik')] == ec(0.1) and orgs[('101346268', 'SVEUCILISTE U ZAGREBU')] == ec(0.3)
    for other in ('Linked Lab', 'ETH', 'MIT', 'Host DE'):                # no EU money of their own: no share
        assert orgs[('101346268', other)] == (None, None), other
    assert orgs[('101000001', 'ERC Host')] == ec(1.0)                   # ERC: the host institution holds the whole grant
    assert orgs[('300', 'Twin BV')] == ec(0.5) and orgs[('300', 'Lead DE')] == ec(0.5)   # 30 + 20 of 100
    assert orgs[('300', 'Unpaid GmbH')] == ec(0.0)                      # CORDIS reports 0: share 0, not unknown
    assert orgs[('400', 'Nowhere')] == ec(0.7) and orgs[('400', 'Somewhere')] == ec(0.3)
    assert orgs[('777541', 'NATIONAL CENTER "DEMOKRITOS"')] == (None, None)   # a beneficiary without a contribution: none
    assert orgs[('777541', 'Uni UK')] == (None, None)
    # per award, the organisation shares sum to 1; per country, to the country's share
    for award in ('101346268', '101000001', '300', '400'):
        assert abs(sum(r['share'] for r in out if r['funder_award_id'] == award and r['kind'] == 'organisation'
                       and r['share'] is not None) - 1) < 1e-9, award
    country = {(r['funder_award_id'], r['country_code']): r['share'] for r in out if r['kind'] == 'country'}
    for (award, cc), share in country.items():
        if share is not None:
            assert abs(sum(r['share'] or 0 for r in out if r['kind'] == 'organisation' and r['funder_award_id'] == award
                           and r['country_code'] == cc) - share) < 1e-6, (award, cc)


def test_an_organisation_takes_its_pics_ror():
    """oxjob #2118 (ZD 27257, 29720): ror comes from cordis_pic_rors.csv by PIC, and never splits or repeats a row."""
    _, out = rows()
    assert {(r['funder_award_id'], r['name']): r['ror'] for r in out if r['ror']} == {
        ('101346268', 'ETH'): ETH, ('300', 'Twin BV'): TWIN}               # 'Half Known': its two PICs don't both give one
    keys = [tuple(r[k] for k in NS['KEY']) for r in out]
    assert len(keys) == len(set(keys))


def test_the_pic_file_is_valid_and_a_bad_one_stops_the_run(tmp_path):
    sql = NS['pic_rors_sql'](PIC_FILE)
    assert sql.count("('9") + sql.count("('8") == len(PIC_FILE.read_text(encoding='utf-8').splitlines()) - 1 == 2146
    assert "('999990849','https://ror.org/05xvt9f17')" in sql              # Academisch Ziekenhuis Leiden -> LUMC
    assert "('999951467','https://ror.org/050y0ba80')" in sql              # same homepage: RINA Consulting -> D'Appolonia, renamed
    assert not any(pic in sql for pic in ('953542496', '964802353', '997874988',   # their ROR record is the owner, not them
                                              '997692046', '998111862'))              # an older name or a faculty has its own record
    assert not any(pic in sql for pic in ('996823508', '999988715', '986525794',   # same homepage, sister body: Fundacion Deusto
                                              '936556147', '997904185', '996623494', '953796151'))   # subsidiary to its group: OeBB
    bad = tmp_path / 'p.csv'
    for body in ('', '999990849,https://ror.org/05xvt9f17,A,B\n' * 2, '99999084,https://ror.org/05xvt9f17,A,B\n', '999990849,05xvt9f17,A,B\n'):
        bad.write_text('pic,ror,cordis_name,institution\n' + body)
        with pytest.raises(ValueError, match='CORDIS_PIC_RORS_INVALID'):
            NS['pic_rors_sql'](bad)
    assert 'pic_rors_sql(os.path.join(os.getcwd(), "cordis_pic_rors.csv"))' in TEXT and PIC_FILE.parent == NB.parent
