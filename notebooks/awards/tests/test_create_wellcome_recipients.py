"""CreateWellcomeRecipients.py (oxjob #4091): Wellcome's lead and funded partner organisations, and the countries of both.

The rows query runs in DuckDB on the ingest loader's own additional_locations_json shape; the rest pins the contract with the
Nightly (roles, unique key, staging id) and with the Awards job (test_create_or_update_awards.py has the task)."""
import json
import re
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
TEXT = (ROOT / 'notebooks/awards/CreateWellcomeRecipients.py').read_text()
PROD = {'target': 'openalex.awards.award_recipients_raw', 'awards_raw': 'openalex.awards.openalex_awards_raw'}


def cell0(**widgets):
    values = {**PROD, 'max_removed': '', 'mode': 'apply', **widgets}
    w = types.SimpleNamespace(text=lambda *a: None, dropdown=lambda *a: None, get=values.__getitem__)
    ns = {'dbutils': types.SimpleNamespace(widgets=w)}
    exec(TEXT.split('# COMMAND ----------')[0], ns)
    return ns


NS = cell0()
at = lambda funded, name, country: {'funded': funded, 'name': name, 'city': None, 'country': country}
GRANTS = [   # grant, lead, its country, the second sheet's rows
    ('227076/Z/23/Z', 'Imperial College London', 'United Kingdom', [at('Yes', 'Biomedical Research & Training Institute, Harare', 'Zimbabwe')]),
    ('1/Z/20/Z', 'University of Oxford', 'United Kingdom', [at('Yes', 'Unit A', 'Viet Nam'), at('Yes', 'Unit A', 'Viet Nam'),
                                                             at('Yes', 'Sister ', 'United Kingdom'), at('No', 'Field Site', 'Kenya')]),
    ('2/Z/20/Z', 'University of Cape Town', 'South Africa', []),
    ('3/Z/20/Z', "Institut d'Abidjan", "Cote d'Ivoire", [at('Yes', 'Old State Institute', 'Serbia and Montenegro'), at('Yes', 'Lab', 'Sao Tome & Principe')]),
    ('999/Z/20/Z', 'Not an award here', 'Kenya', [])]


@pytest.fixture
def db():
    pytest.importorskip('sqlglot')
    con = pytest.importorskip('duckdb').connect()
    con.execute('CREATE MACRO xxhash64(x) AS hash(x)')
    con.execute('CREATE TABLE src(grant_ref VARCHAR, recipient_org_name VARCHAR, recipient_orgcountry VARCHAR, recipient_org_id VARCHAR, additional_locations_json VARCHAR)')
    con.executemany("INSERT INTO src VALUES (?,?,?,'360G-Wellcome-ORG:x',?)", [(g, n, c, json.dumps(l)) for g, n, c, l in GRANTS])
    con.execute('CREATE TABLE countries(id VARCHAR, alpha_3 VARCHAR, display_name VARCHAR, full_name VARCHAR)')
    con.executemany('INSERT INTO countries VALUES (?,?,?,NULL)', [('GB', 'GBR', 'United Kingdom'), ('ZW', 'ZWE', 'Zimbabwe'), ('ZA', 'ZAF', 'South Africa'),
                                                                   ('KE', 'KEN', 'Kenya'), ('CI', 'CIV', 'Ivory Coast'), ('VN', 'VNM', 'Vietnam')])
    con.execute("CREATE TABLE raw AS SELECT * FROM (VALUES ('wellcome_trust',7,'227076/Z/23/Z'),('wellcome_trust',7,'1/Z/20/Z'),('wellcome_trust',7,'2/Z/20/Z'),"
                "('wellcome_trust',7,'3/Z/20/Z'),('crossref',7,'999/Z/20/Z')) v(provenance,funder_id,funder_award_id)")
    return con


def spark(con, sql):
    import sqlglot
    q = sqlglot.transpile(sql, read='spark', write='duckdb')[0]
    ddl = f"FROM_JSON(additional_locations_json, '{NS['LOCATIONS']}')"
    return con.execute(q.replace(ddl, """from_json(additional_locations_json, '[{"funded":"VARCHAR","name":"VARCHAR","city":"VARCHAR","country":"VARCHAR"}]')"""))


def rows(con, sql):
    cur = spark(con, sql)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def test_lead_and_funded_partners_with_their_countries(db):
    out = rows(db, NS['rows_sql']('src', 'raw', 'countries'))
    assert list(out[0]) == ['staging_id', 'funder_id', 'award_key', 'provenance', 'funder_award_id', 'kind', 'country_code', 'region_code',
                            'region_vocabulary', 'basis', 'share', 'share_basis', 'source_field', 'asserted_by', 'adapter_version', 'asserted_at',
                            'name', 'role', 'ror']                      # openalex.awards.award_recipients_raw, in order
    lead, more = 'recipient_orgcountry', 'additional_locations_json.country'
    assert sorted((r['funder_award_id'], r['country_code'], r['source_field']) for r in out if r['kind'] == 'country') == [
        ('1/Z/20/Z', 'GB', lead), ('1/Z/20/Z', 'VN', more),             # Kenya's row says no money went there
        ('2/Z/20/Z', 'ZA', lead), ('227076/Z/23/Z', 'GB', lead), ('227076/Z/23/Z', 'ZW', more),      # ticket 31213's example
        ('3/Z/20/Z', 'CI', lead), ('3/Z/20/Z', 'ST', more)]
    assert sorted((r['funder_award_id'], r['role'], r['name'], r['country_code']) for r in out if r['kind'] == 'organisation') == [
        ('1/Z/20/Z', 'lead', 'University of Oxford', 'GB'), ('1/Z/20/Z', 'partner', 'Sister', 'GB'), ('1/Z/20/Z', 'partner', 'Unit A', 'VN'),
        ('2/Z/20/Z', 'lead', 'University of Cape Town', 'ZA'), ('227076/Z/23/Z', 'lead', 'Imperial College London', 'GB'),
        ('227076/Z/23/Z', 'partner', 'Biomedical Research & Training Institute, Harare', 'ZW'), ('3/Z/20/Z', 'lead', "Institut d'Abidjan", 'CI'),
        ('3/Z/20/Z', 'partner', 'Lab', 'ST'), ('3/Z/20/Z', 'partner', 'Old State Institute', None)]
    assert {(r['kind'], r['basis']) for r in out} == {('country', 'organisation_location'), ('organisation', 'funder_reported')}
    assert all(r['share'] is None and r['ror'] is None and r['staging_id'] is not None for r in out)
    assert [r['country'] for r in rows(db, NS['unmapped_sql']('src', 'raw', 'countries'))] == ['Serbia and Montenegro']


def test_guards_and_a_grant_the_object_leaves_out_keeps_its_rows(db):
    spark(db, 'CREATE TABLE ok AS ' + NS['rows_sql']('src', 'raw', 'countries'))
    assert [spark(db, NS[c]('ok')).fetchone()[0] for c in ('bad_rows_sql', 'duplicate_keys_sql')] == [0, 0]
    db.execute("CREATE TABLE twice AS SELECT * FROM ok UNION ALL SELECT * FROM ok WHERE funder_award_id='227076/Z/23/Z'")
    assert spark(db, NS['duplicate_keys_sql']('twice')).fetchone()[0] == 4
    db.execute("CREATE TABLE odd AS SELECT * REPLACE ('host' AS role) FROM ok")
    assert spark(db, NS['bad_rows_sql']('odd')).fetchone()[0] == 16
    db.execute("DELETE FROM src WHERE grant_ref='2/Z/20/Z'")
    assert {(r['funder_award_id'], r['kind']) for r in rows(db, NS['kept_sql']('src', 'ok'))} == {('2/Z/20/Z', 'country'), ('2/Z/20/Z', 'organisation')}


def test_contract_with_the_nightly():
    lib = (ROOT / 'notebooks/awards/nightly_grants/lib/award_recipients.py').read_text()
    assert list(NS['KEY']) == re.search(r'RECIPIENT_RAW_UNIQUE", f"""SELECT ([a-z_,]+)', lib).group(1).split(',')
    assert "abs(xxhash64(concat(funder_id, ':', lower(funder_award_id)))) % 9000000000 staging_id" in NS['rows_sql']('s', 'a')
    awards = (ROOT / 'notebooks/awards/CreateOrUpdateAwards.sql').read_text()
    assert f"'{NS['PREFIX']}*.parquet'" in awards and f"'{NS['PREFIX']}*.parquet'" in NS['pin_sql'](NS['PREFIX'])
    pin = 'max_by(_metadata.file_path, struct(_metadata.file_modification_time, _metadata.file_path))'
    assert pin in NS['pin_sql'](NS['PREFIX']) and pin in awards         # the object the Awards run loaded
    raw = json.loads((ROOT / 'notebooks/awards/CreateAwardRecipientsRaw.ipynb').read_text())['cells']
    assert 'dbutils.notebook.run("./CreateWellcomeRecipients"' in ''.join(raw[-1]['source'])     # a full rebuild keeps them
    aliases = re.findall(r"\('((?:[^'\\]|\\')+)','([A-Z]{2})'\)", ''.join(raw[2]['source']))
    assert len(aliases) == 17 and all(NS['ALIASES'][k.replace("\\'", "'")] == v for k, v in aliases)   # the other feeds' spellings


def test_writes_only_its_slice_and_only_after_every_guard():
    merge = TEXT.index('MERGE INTO {TARGET} t USING wellcome_recipients_new s ON {on}')
    for guard in ('WELLCOME_RECIPIENTS_NO_COLUMN', 'WELLCOME_RECIPIENTS_SHAPE', 'WELLCOME_RECIPIENTS_EMPTY', 'WELLCOME_RECIPIENTS_REMOVED', 'if MODE == "dry"'):
        assert TEXT.index(guard) < merge, guard
    assert "WHEN NOT MATCHED BY SOURCE AND t.{SLICE} THEN DELETE" in TEXT and NS['SLICE'] == "provenance = 'wellcome_trust'"
    for wrong in ({'target': 'openalex.awards.some_other_table'}, {'awards_raw': 'openalex_dev.rohan_lab.x'}):
        with pytest.raises(ValueError):
            cell0(**wrong)
