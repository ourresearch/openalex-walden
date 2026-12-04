"""NIH full project summaries as the award description (IAMHRF ask 2, oxjob #2427).

scripts/local/nih_abstracts_to_s3.py builds one text per application id from ExPORTER's yearly abstract files; the Awards
job's nih_exporter mapping (notebooks/awards/sources/nih_exporter.sql) joins it by application id, and the description is the
abstract, else the public health relevance statement (PHR). The mapping tests run its own join and description SQL in DuckDB
(via sqlglot); the script tests build small zips.
"""
import importlib.util
import io
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
MAP = (ROOT / 'notebooks/awards/sources/nih_exporter.sql').read_text()
NOTEBOOK = (ROOT / 'notebooks/awards/CreateOrUpdateAwards.sql').read_text()


def squash(s):
    return ' '.join(s.split())


def between(text, start, end):
    i = text.index(start)
    return text[i:text.index(end, i)]


# ---------------------------------------------------------------- mapping contract

def test_mapping_reads_the_abstracts_file_and_no_empty_text():
    s = squash(MAP)
    assert ("FROM read_files('s3://openalex-ingest/awards/nih/nih_abstracts.parquet', format => 'parquet') "
            "WHERE abstract_text IS NOT NULL AND TRIM(abstract_text) <> ''") in s
    assert 'LEFT JOIN nih_abstracts ab ON ab.application_id = CAST(r.application_id AS STRING)' in s
    assert 'ab.abstract_text as nih_abstract,' in s   # not abstract_text: the source object may gain that column


def test_description_is_the_abstract_else_the_phr_for_projects_and_sub_projects():
    s = squash(MAP)
    assert 'COALESCE(g.nih_abstract, g.phr) as description,' in s and 'g.phr as description' not in s
    union = squash(between(MAP, 'parsed_grants AS (', 'awards_transformed AS ('))
    assert union.count('nih_abstract') == 2   # both branches carry it: a sub-project shows its own latest row's text


def test_the_generated_notebook_carries_the_mapping():
    assert squash(between(MAP, 'nih_abstracts AS (', '),')) in squash(NOTEBOOK)
    assert 'COALESCE(g.nih_abstract, g.phr) as description' in NOTEBOOK


# ---------------------------------------------------------------- mapping behaviour (the mapping's own SQL, in DuckDB)

def run_description(rows, abstracts):
    duckdb = pytest.importorskip('duckdb')
    sqlglot = pytest.importorskip('sqlglot')
    cte = between(MAP, 'nih_abstracts AS (', '\n),') + '\n)'
    join = between(MAP, 'LEFT JOIN nih_abstracts ab', '    -- never for a sub-project')
    desc = between(MAP, 'COALESCE(g.nih_abstract, g.phr)', ' as description,')
    spark = (f"WITH {cte}, parsed_all AS (SELECT r.*, ab.abstract_text as nih_abstract FROM nih_grants_raw r {join}) "
             f"SELECT g.application_id, {desc} AS description FROM parsed_all g ORDER BY g.application_id")
    spark = spark.replace("read_files('s3://openalex-ingest/awards/nih/nih_abstracts.parquet', format => 'parquet')", 'abstracts_file')
    q = sqlglot.transpile(spark, read='spark', write='duckdb')[0]
    c = duckdb.connect()
    c.execute('CREATE TABLE nih_grants_raw(application_id VARCHAR, subproject_id VARCHAR, phr VARCHAR)')
    c.execute('CREATE TABLE abstracts_file(application_id VARCHAR, abstract_text VARCHAR, fiscal_year BIGINT)')
    c.executemany('INSERT INTO nih_grants_raw VALUES (?,?,?)', rows)
    c.executemany('INSERT INTO abstracts_file VALUES (?,?,?)', abstracts)
    return dict(c.execute(q).fetchall())


def test_abstract_first_phr_otherwise_never_another_rows_text():
    got = run_description(
        rows=[('2001', None, 'Short PHR.'),     # an abstract and a PHR: the abstract
              ('2002', None, 'Only a PHR.'),    # no abstract: keeps the PHR
              ('2003', None, None),             # an abstract, no PHR
              ('2004', None, None),             # neither: no description
              ('2005', '0001', 'Sub PHR.'),     # a sub-project row: its own application's abstract
              ('2006', None, 'PHR kept.')],     # a blank abstract in the file counts as none
        abstracts=[('2001', 'Full summary one.', 2020), ('2003', 'Full summary three.', 1995), ('2005', 'Sub summary.', 2001),
                   ('2006', '   ', 2010), ('9999', 'An application no row has.', 2012)])
    assert got == {'2001': 'Full summary one.', '2002': 'Only a PHR.', '2003': 'Full summary three.', '2004': None,
                   '2005': 'Sub summary.', '2006': 'PHR kept.'}, got


# ---------------------------------------------------------------- the build script

def load_script():
    pytest.importorskip('pandas')
    spec = importlib.util.spec_from_file_location('nih_abstracts_to_s3', ROOT / 'scripts/local/nih_abstracts_to_s3.py')
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    return m


def make_zip(path, csv_bytes, name='RePORTER_PRJABS_C_FY2000.csv'):
    with zipfile.ZipFile(path, 'w') as zf:
        zf.writestr(name, csv_bytes)
    return path


def test_read_zip_decodes_utf8_and_windows_1252(tmp_path):
    m = load_script()
    u = make_zip(tmp_path / 'abstracts_2020.zip', '"APPLICATION_ID","ABSTRACT_TEXT"\n"11","Café “quoted”"\n'.encode('utf-8'))
    w = make_zip(tmp_path / 'abstracts_1990.zip', 'APPLICATION_ID,ABSTRACT_TEXT\n12," Naïve  text "\n'.encode('cp1252'))
    a, b = m.read_zip(u, 2020), m.read_zip(w, 1990)
    assert a.to_dict('records') == [{'application_id': '11', 'abstract_text': 'Café “quoted”', 'fiscal_year': 2020}]
    assert b.to_dict('records') == [{'application_id': '12', 'abstract_text': 'Naïve  text', 'fiscal_year': 1990}]


def test_build_keeps_one_text_per_application_newest_year_then_longest():
    import pandas as pd
    m = load_script()
    f = lambda rows: pd.DataFrame(rows, columns=['application_id', 'abstract_text', 'fiscal_year'])
    T = lambda s: s + ' ' + 'summary text ' * 4   # long enough to be a summary
    df = m.build([f([('21', T('old'), 1998), ('22', '', 1998), ('30', T('only'), 1999), ('x1', T('bad id'), 1999), ('31', 'Abstract not provided', 1999)]),
                  f([('21', T('newer'), 1999), ('23', T('a'), 2000), ('23', T('aa'), 2000)])])
    assert df.to_dict('records') == [{'application_id': '21', 'abstract_text': T('newer'), 'fiscal_year': 1999},
                                     {'application_id': '23', 'abstract_text': T('aa'), 'fiscal_year': 2000},
                                     {'application_id': '30', 'abstract_text': T('only'), 'fiscal_year': 1999}]


def test_placeholders_and_labels_are_not_summaries():
    m = load_script()
    real = 'We will test whether early treatment of diabetic retinopathy slows vision loss in adults.'
    for t in ('ABSTRACT NOT PROVIDED', 'No Abstract Provided.', 'SUBPROJECT ABSTRACT NOT AVAILABLE', 'N/A', 'TBD', 'No text', 'Aging',
              'RELEVANCE (See instructions):', 'Per instructions in PAR-14-021, this section left blank.',
              'The project summary/abstract has been addressed in the Overall component per the RFA.',
              'No summary has been provided to the Smithsonian Science Information Exchange.'):
        assert not m.is_summary(t), t
    assert m.is_summary(real)
    assert m.is_summary(real + ' Data are not available elsewhere, so ' + 'x' * 200)   # a long text that says "not available" is real


def test_a_file_neither_utf8_nor_cp1252_stops_the_build(tmp_path):
    m = load_script()
    bad = make_zip(tmp_path / 'abstracts_1999.zip', b'APPLICATION_ID,ABSTRACT_TEXT\n13,"caf\xe9 \x81"\n')   # 0x81: undefined in cp1252
    with pytest.raises(UnicodeDecodeError):
        m.read_zip(bad, 1999)


def test_download_skips_files_it_has_and_pauses_between_requests(tmp_path):
    m = load_script()
    make_zip(tmp_path / 'abstracts_2001.zip', b'APPLICATION_ID,ABSTRACT_TEXT\n1,x\n')
    buf = io.BytesIO(); make_zip(buf, b'APPLICATION_ID,ABSTRACT_TEXT\n2,y\n')

    class Session:
        def __init__(self): self.urls = []
        def get(self, url, headers, timeout):
            assert '@' not in headers['User-Agent']
            self.urls.append(url)
            return type('R', (), {'raise_for_status': lambda s: None, 'content': buf.getvalue()})()
    s, waits = Session(), []
    paths = m.download(tmp_path, years=range(2001, 2004), session=s, sleep=waits.append)
    assert s.urls == ['https://reporter.nih.gov/exporter/abstracts/download/2002', 'https://reporter.nih.gov/exporter/abstracts/download/2003']
    assert waits == [m.PAUSE_S, m.PAUSE_S] and [p.name for p in paths] == ['abstracts_2001.zip', 'abstracts_2002.zip', 'abstracts_2003.zip']
