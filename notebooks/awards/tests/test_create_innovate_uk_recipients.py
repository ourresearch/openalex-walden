"""CreateInnovateUKRecipients.py (oxjob #2014): UKRI's partners of each Innovate UK project, with their shares of the award.

The rows query runs in DuckDB on the loader's own organisations_json shape; the rest pins the contract with the Nightly (roles,
unique key, staging id), with sources.csv (one object) and with the Awards job (test_create_or_update_awards.py has the task)."""
import csv
import json
import re
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
TEXT = (ROOT / 'notebooks/awards/CreateInnovateUKRecipients.py').read_text()
PROD = {'target': 'openalex.awards.award_recipients_raw', 'awards_raw': 'openalex.awards.openalex_awards_raw'}


def cell0(**widgets):
    values = {**PROD, 'max_removed': '', 'mode': 'apply', **widgets}
    w = types.SimpleNamespace(text=lambda *a: None, dropdown=lambda *a: None, get=values.__getitem__)
    ns = {'dbutils': types.SimpleNamespace(widgets=w)}
    exec(TEXT.split('# COMMAND ----------')[0], ns)
    return ns


NS = cell0()
org = lambda role, name, award, country='GB': {'role': role, 'name': name, 'country': country, 'award': award}
PROJECTS = [
    (160080, 1000.0, [org('lead', 'Catapult', 100.0), org('partner', "Queen's University", 650.0), org('partner', 'Abroad SA', 250.0, None)]),
    (508345, 112427.0, [org('lead', 'University', 112427.0), org('partner', 'Company Ltd', None)]),   # a KTP: the company has no award
    (3, None, [org('lead', 'No Figure Ltd', None)]), (4, 0.0, [org('lead', 'Zero Ltd', 0.0)]),
    (5, 90.0, [org('lead', 'Named Ltd', 60.0)]),                                                     # UKRI left the other partner's name blank
    (6, 10.0, None), (999, 5.0, [org('lead', 'Not an award here', 5.0)])]


@pytest.fixture
def db():
    pytest.importorskip('sqlglot')
    con = pytest.importorskip('duckdb').connect()
    con.execute('CREATE MACRO xxhash64(x) AS hash(x)')
    con.execute('CREATE TABLE src(project_number BIGINT, award_amount DOUBLE, organisations_json VARCHAR)')
    con.executemany('INSERT INTO src VALUES (?,?,?)', [(n, t, o and json.dumps(o)) for n, t, o in PROJECTS])
    con.execute("CREATE TABLE raw AS SELECT * FROM (VALUES ('innovate_uk',1,'160080'),('innovate_uk',1,'508345'),('innovate_uk',1,'3'),"
                "('innovate_uk',1,'4'),('innovate_uk',1,'5'),('innovate_uk',1,'6'),('nih',2,'160080')) v(provenance,funder_id,funder_award_id)")
    return con


def spark(con, sql):
    import sqlglot
    q = sqlglot.transpile(sql, read='spark', write='duckdb')[0]
    ddl = f"FROM_JSON(organisations_json, '{NS['ORGANISATIONS']}')"
    return con.execute(q.replace(ddl, """from_json(organisations_json, '[{"role":"VARCHAR","name":"VARCHAR","country":"VARCHAR","award":"DOUBLE"}]')"""))


def test_every_partner_once_with_its_share(db):
    cur = spark(db, NS['rows_sql']('src', 'raw'))
    cols = [d[0] for d in cur.description]
    out = [dict(zip(cols, r)) for r in cur.fetchall()]
    assert cols == ['staging_id', 'funder_id', 'award_key', 'provenance', 'funder_award_id', 'kind', 'country_code', 'region_code',
                    'region_vocabulary', 'basis', 'share', 'share_basis', 'source_field', 'asserted_by', 'adapter_version', 'asserted_at',
                    'name', 'role', 'ror']                      # openalex.awards.award_recipients_raw, in order
    assert sorted((r['funder_award_id'], r['role'], r['name'], r['country_code'], r['share']) for r in out) == [
        ('160080', 'lead', 'Catapult', 'GB', 0.1), ('160080', 'partner', 'Abroad SA', None, 0.25), ('160080', 'partner', "Queen's University", 'GB', 0.65),
        ('3', 'lead', 'No Figure Ltd', 'GB', None), ('4', 'lead', 'Zero Ltd', 'GB', None), ('5', 'lead', 'Named Ltd', 'GB', 0.666667),
        ('508345', 'lead', 'University', 'GB', 1.0), ('508345', 'partner', 'Company Ltd', 'GB', None)]   # 999 is no award; 6 lists nobody
    assert {(r['provenance'], r['funder_id'], r['kind'], r['basis'], r['asserted_by']) for r in out} == {('innovate_uk', 1, 'organisation', 'funder_reported', 'funder')}
    assert all((r['share'] is None) == (r['share_basis'] is None) and r['staging_id'] is not None for r in out)


def test_guards_pass_the_rows_and_catch_bad_ones(db):
    spark(db, 'CREATE TABLE ok AS ' + NS['rows_sql']('src', 'raw'))
    checks = ('bad_rows_sql', 'duplicate_keys_sql', 'shares_over_sql')
    assert [spark(db, NS[c]('ok')).fetchone()[0] for c in checks] == [0, 0, 0]
    db.execute("CREATE TABLE twice AS SELECT * FROM ok UNION ALL SELECT * FROM ok WHERE funder_award_id='160080'")
    assert [spark(db, NS[c]('twice')).fetchone()[0] for c in checks] == [0, 3, 1]
    db.execute("CREATE TABLE odd AS SELECT * REPLACE ('observer' AS role) FROM ok")
    assert spark(db, NS['bad_rows_sql']('odd')).fetchone()[0] == 8


def test_contract_with_the_nightly_and_the_list():
    lib = (ROOT / 'notebooks/awards/nightly_grants/lib/award_recipients.py').read_text()
    assert list(NS['KEY']) == re.search(r'RECIPIENT_RAW_UNIQUE", f"""SELECT ([a-z_,]+)', lib).group(1).split(',')
    assert "abs(xxhash64(concat(funder_id, ':', lower(funder_award_id)))) % 9000000000 staging_id" in NS['rows_sql']('s', 'a')
    with open(ROOT / 'notebooks/awards/sources.csv', newline='') as fh:
        row = next(r for r in csv.reader(fh) if r[0] == 'innovate_uk')
    assert NS['OBJECT'] in row, 'the partners come from the object the amounts come from'
    rebuild = json.loads((ROOT / 'notebooks/awards/CreateAwardRecipientsRaw.ipynb').read_text())['cells'][-1]['source']
    assert 'dbutils.notebook.run("./CreateInnovateUKRecipients"' in ''.join(rebuild)     # a full rebuild keeps them


def test_writes_only_its_slice_and_only_after_every_guard():
    merge = TEXT.index('MERGE INTO {TARGET} t USING iuk_recipients_new s ON {on}')
    for guard in ('IUK_RECIPIENTS_SHAPE', 'IUK_RECIPIENTS_EMPTY', 'IUK_RECIPIENTS_REMOVED', 'if MODE == "dry"'):
        assert TEXT.index(guard) < merge, guard
    assert "WHEN NOT MATCHED BY SOURCE AND t.{SLICE} THEN DELETE" in TEXT and NS['SLICE'] == "provenance = 'innovate_uk'"
    for wrong in ({'target': 'openalex.awards.some_other_table'}, {'awards_raw': 'openalex_dev.rohan_lab.x'}):
        with pytest.raises(ValueError):
            cell0(**wrong)
    assert cell0(target='openalex_dev.rohan_lab.x_recipients')['TARGET'] == 'openalex_dev.rohan_lab.x_recipients'
