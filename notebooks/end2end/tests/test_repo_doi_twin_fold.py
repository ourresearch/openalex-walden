#!/usr/bin/env python3
"""oxjob #3497: a repository's OAI record folds into its own Crossref DOI copy of the same item.

Two parts, both read from the notebooks, so the SQL tested is the SQL that runs:
- CreateWorksBaseInputs builds openalex.works.repository_doi_twin_pairs (which OAI record is which DOI, by an exact id).
- CreateWorksBase folds each named record into its DOI's copy (locations_hosted, after #3638's locations_hosted_3638).

Offline (python3 or pytest): the notebooks carry both parts once, the merged copy lists the location fields in the
order #2592's merged copy does, and the fixture SQL below builds from the notebook text.

On Databricks: `python3 notebooks/end2end/tests/test_repo_doi_twin_fold.py --sql > /tmp/fx.sql`, then run /tmp/fx.sql
(dbsql, or a SQL cell). It runs the notebooks' own SQL on constructed rows (every counterexample of the 17 Dec 2026
outside reviews: years, 'v1 0', 'item 1', query-string ids, handle '-2', collection ids, menu pages, the three-copy PDF
case, a closed Crossref copy beside an open submitted manuscript, two Crossref candidates, NULLs, 0 / 1 / 100 / 101
locations) and of the 17 Dec re-review (two empty ids, a page naming another DOI, id families of other lengths, a URL
another DOI is registered to, two DOIs each named by a rule, a handle half matching, an open member's other PDF, page-only
route or stored file, a doi.org PDF link, held hosts, 100 / 101 records per source) and of the 18 Dec re-review (a held
PNNL DOI that makes a record ambiguous, a registration shared outside the population or one of two that contradicts the
record's handle, a record's page and id handles that differ, a held or contradicting row beside a closed repo_backfill
row of one OAI id, the relay sources, a PNNL DOI with no registered URL) and returns one row per case with ok = true
when the output is the expected one.
"""
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent


def cells(name):
    return [''.join(c['source']) for c in json.loads((HERE / name).read_text(encoding='utf-8'))['cells']]


MAIN = next(s for s in cells('CreateWorksBase.ipynb') if 'AS locations_hosted_3638,' in s)
INPUTS = next(s for s in cells('CreateWorksBaseInputs.ipynb')
              if 'CREATE OR REPLACE TABLE openalex.works.repository_doi_twin_pairs' in s)

FIELDS = ['provenance', 'native_id', 'doi', 'sort_score', 'is_oa', 'landing_page_url', 'pdf_url', 'url_sort_score',
          'oa_status', 'is_published', 'is_accepted', 'source', 'raw_source_name', 'raw_type', 'apc_prices', 'apc_usd',
          'license', 'license_id', 'version', 'host_type', 'endpoint_id', 'pmh_id', 'is_unpaywall_record', 'pdf_s3_id',
          'grobid_s3_id', 'location_type', 'updated']


def fold_expr():
    """The #3497 expression from the main cell, without its alias."""
    start = MAIN.index('AS locations_hosted_3638,\n') + len('AS locations_hosted_3638,\n')
    end = MAIN.index(') AS locations_hosted,\n') + 1
    return MAIN[start:end]


def helper_select():
    """The pair table's SELECT from the inputs cell."""
    return INPUTS[INPUTS.index('\nAS\n') + len('\nAS\n'):].strip()


# ---------------------------------------------------------------------------------------------------- fixture builders
def q(v):
    return 'NULL' if v is None else "'" + str(v).replace("'", "''") + "'"


def loc(prov, nid, src='S1', oa=False, pdf=None, ver=None, lic=None, s3=None, lp=None, upd='2026-01-01', doi=None, nid_sql=None):
    """One location struct, every field typed as locations_hosted's are."""
    vals = {
        'provenance': q(prov), 'native_id': nid_sql or q(nid), 'doi': q(doi), 'sort_score': '0' if prov == 'crossref' else '3',
        'is_oa': 'NULL' if oa is None else ('TRUE' if oa else 'FALSE'), 'landing_page_url': q(lp), 'pdf_url': q(pdf),
        'url_sort_score': 'CAST(NULL AS INT)', 'oa_status': q('green' if oa else 'closed'),
        'is_published': 'TRUE' if ver == 'publishedVersion' else 'FALSE',
        'is_accepted': 'TRUE' if ver in ('acceptedVersion', 'publishedVersion') else 'FALSE',
        'source': f"NAMED_STRUCT('id', {q(src)}, 'display_name', {q(src)}, 'type', 'repository')",
        'raw_source_name': 'CAST(NULL AS STRING)', 'raw_type': 'CAST(NULL AS STRING)',
        'apc_prices': 'CAST(NULL AS ARRAY<STRUCT<price: INT, currency: STRING>>)', 'apc_usd': 'CAST(NULL AS INT)',
        'license': q(lic), 'license_id': q(lic), 'version': q(ver), 'host_type': q('repository'),
        'endpoint_id': q('ep-' + nid if prov == 'repo' and nid else None), 'pmh_id': q('pmh-' + nid if prov == 'repo' and nid else None),
        'is_unpaywall_record': 'FALSE', 'pdf_s3_id': q(s3), 'grobid_s3_id': q(s3), 'location_type': q('report'),
        'updated': f'TIMESTAMP {q(upd)}'}
    return 'NAMED_STRUCT(' + ', '.join(f"'{f}', CAST({vals[f]} AS {TYPES[f]})" for f in FIELDS) + ')'


TYPES = {f: 'STRING' for f in FIELDS}
TYPES.update(sort_score='INT', is_oa='BOOLEAN', url_sort_score='INT', is_published='BOOLEAN', is_accepted='BOOLEAN',
             source='STRUCT<id: STRING, display_name: STRING, type: STRING>', apc_prices='ARRAY<STRUCT<price: INT, currency: STRING>>',
             apc_usd='INT', is_unpaywall_record='BOOLEAN', updated='TIMESTAMP')


def arr(*locs):
    return 'ARRAY(' + ', '.join(locs) + ')'


def pairs(*ps):
    """rdu: the pair table's row for the work; ps = (source_id, doi, oai_id)."""
    if not ps:
        return "IF(FALSE, NAMED_STRUCT('pairs', ARRAY(NAMED_STRUCT('source_id', 'x', 'doi', 'x', 'oai_id', 'x', 'rules', ARRAY('id')))), NULL)"
    return "NAMED_STRUCT('pairs', ARRAY(" + ', '.join(
        f"NAMED_STRUCT('source_id', {q(s)}, 'doi', {q(d)}, 'oai_id', {q(o)}, 'rules', ARRAY('id'))" for s, d, o in ps) + '))'


def sig(prov, nid, oa, pdf='-', ver='-', lic='-', s3='-', lp='-', pmh='-', upd='2026-01-01 00:00:00'):
    return '|'.join([prov, nid, 'true' if oa else 'false', pdf or '-', ver or '-', lic or '-', s3 or '-', lp or '-', pmh or '-', upd])


SIG_SQL = ("CONCAT_WS('|', l.provenance, l.native_id, CAST(COALESCE(l.is_oa, FALSE) AS STRING), COALESCE(l.pdf_url, '-'), "
           "COALESCE(l.version, '-'), COALESCE(l.license, '-'), COALESCE(l.pdf_s3_id, '-'), COALESCE(l.landing_page_url, '-'), "
           "COALESCE(l.pmh_id, '-'), CAST(l.updated AS STRING))")

C = '10.2172/61209'
R = 'oai:osti.gov:61209'
P1 = pairs(('S1', C, R))
c_closed = loc('crossref', C, ver='publishedVersion', lp='https://doi.org/10.2172/61209')
r_open = loc('repo', R, oa=True, pdf='https://www.osti.gov/servlets/purl/61209', ver='submittedVersion', lic='cc-by', s3='s3r',
             lp='https://www.osti.gov/biblio/61209', upd='2026-02-01')
MERGED_OPEN = sig('crossref', C, True, 'https://www.osti.gov/servlets/purl/61209', 'submittedVersion', 'cc-by', 's3r',
                  'https://doi.org/10.2172/61209', 'pmh-' + R, '2026-02-01 00:00:00')
other_open = loc('repo', 'oai:hal:hal-1', src='S2', oa=True, pdf='https://hal.science/hal-1/document', ver='publishedVersion',
                 lp='https://hal.science/hal-1')
OTHER = sig('repo', 'oai:hal:hal-1', True, 'https://hal.science/hal-1/document', 'publishedVersion', '-', '-',
            'https://hal.science/hal-1', 'pmh-oai:hal:hal-1')
FILLER = ("TRANSFORM(SEQUENCE(1, {n}), n -> " + loc('repo', None, src='S9', nid_sql="CONCAT('oai:x:', n)") + ")")

# (name, locations_hosted_3638 SQL, rdu SQL, expected list of signatures, or None for NULL)
MAIN_CASES = [
    ('closed DOI copy + open OAI record: one copy, open, every access field from the record (version too)',
     arr(c_closed, r_open), P1, [MERGED_OPEN]),
    ('closed Crossref publishedVersion beside an open submittedVersion manuscript is never relabelled published',
     arr(c_closed, r_open), P1, [MERGED_OPEN]),
    ('three-copy PDF case: OAI A open A.pdf, another record B open, Crossref A open C.pdf: C.pdf would be lost, no fold',
     arr(loc('repo', R, oa=True, pdf='https://x/A.pdf', ver='submittedVersion', lp='https://www.osti.gov/biblio/61209'),
         other_open,
         loc('crossref', C, oa=True, pdf='https://x/C.pdf', ver='publishedVersion', lp='https://doi.org/10.2172/61209')),
     P1, None),
    ('three-copy case with one PDF link: OAI A open A.pdf, another record B open, Crossref A closed -> A.pdf at A\'s place',
     arr(loc('repo', R, oa=True, pdf='https://x/A.pdf', ver='submittedVersion', lp='https://www.osti.gov/biblio/61209'),
         other_open,
         loc('crossref', C, ver='publishedVersion', lp='https://doi.org/10.2172/61209')),
     P1, [sig('crossref', C, True, 'https://x/A.pdf', 'submittedVersion', '-', '-', 'https://doi.org/10.2172/61209', 'pmh-' + R), OTHER]),
    ('another record\'s open copy sorts before the donor: no fold',
     arr(c_closed, other_open, r_open), P1, None),
    ('another record\'s open copy sorts before the whole group: no fold',
     arr(other_open, c_closed, r_open), P1, None),
    ('open OAI record with no PDF link (its page is the only access route): no fold',
     arr(c_closed, loc('repo', R, oa=True, ver='submittedVersion', lp='https://www.osti.gov/biblio/61209')), P1, None),
    ('blank PDF link counts as none: no fold',
     arr(c_closed, loc('repo', R, oa=True, pdf='  ', ver='submittedVersion', lp='https://www.osti.gov/biblio/61209')), P1, None),
    ('open Crossref copy with no PDF first, open record with a PDF: the PDF would be lost, no fold',
     arr(loc('crossref', C, oa=True, ver='publishedVersion', lp='https://doi.org/10.2172/61209'), r_open), P1, None),
    ('open Crossref copy with its PDF first, open record with another PDF link and a stored file: no fold',
     arr(loc('crossref', C, oa=True, pdf='https://x/C.pdf', ver='publishedVersion', lic='cc0', lp='https://doi.org/10.2172/61209'), r_open),
     P1, None),
    ('open Crossref copy with its PDF first, the record gives the same PDF link and no stored file: the Crossref copy donates',
     arr(loc('crossref', C, oa=True, pdf='https://x/C.pdf', ver='publishedVersion', lic='cc0', lp='https://doi.org/10.2172/61209'),
         loc('repo', R, oa=True, pdf='https://x/C.pdf', ver='submittedVersion', lp='https://www.osti.gov/biblio/61209', upd='2026-02-01')),
     P1, [sig('crossref', C, True, 'https://x/C.pdf', 'publishedVersion', 'cc0', '-', 'https://doi.org/10.2172/61209', '-', '2026-02-01 00:00:00')]),
    ('open Crossref copy with no PDF first, open record with no PDF (its full-text page is its only route): no fold',
     arr(loc('crossref', C, oa=True, ver='publishedVersion', lp='https://doi.org/10.2172/61209'),
         loc('repo', R, oa=True, ver='submittedVersion', lp='https://www.osti.gov/biblio/61209')), P1, None),
    ('second open record with no PDF beside an open donor with one: its page would be lost, no fold',
     arr(c_closed, r_open, loc('repo', 'oai:osti.gov:61209-b', oa=True, ver='submittedVersion', lp='https://www.osti.gov/biblio/61209?b')),
     pairs(('S1', C, R), ('S1', C, 'oai:osti.gov:61209-b')), None),
    ('second open record with the donor\'s PDF link and no stored file: both fold into one copy',
     arr(c_closed, r_open, loc('repo', 'oai:osti.gov:61209-b', oa=True, pdf='https://www.osti.gov/servlets/purl/61209', ver='submittedVersion')),
     pairs(('S1', C, R), ('S1', C, 'oai:osti.gov:61209-b')), [MERGED_OPEN]),
    ('closed Crossref copy holds a stored file the donor does not: no fold',
     arr(loc('crossref', C, ver='publishedVersion', s3='s3c', lp='https://doi.org/10.2172/61209'), r_open), P1, None),
    ('all closed, the record holds a stored file: no fold',
     arr(c_closed, loc('repo', R, pdf='https://x/r.pdf', ver='submittedVersion', s3='s3r')), P1, None),
    ('donor\'s PDF link is a doi.org link (not a file): no fold',
     arr(c_closed, loc('repo', R, oa=True, pdf='https://doi.org/10.2172/61209', ver='submittedVersion', lp='https://www.osti.gov/biblio/61209')),
     P1, None),
    ('all closed: the Crossref copy as it was, the record leaves, updated = the latest',
     arr(c_closed, loc('repo', R, pdf='https://x/r.pdf', ver='submittedVersion', upd='2026-03-01')), P1,
     [sig('crossref', C, False, '-', 'publishedVersion', '-', '-', 'https://doi.org/10.2172/61209', '-', '2026-03-01 00:00:00')]),
    ('two open records with different PDFs, licences and stored files: 2.pdf would be lost, no fold',
     arr(c_closed,
         loc('repo', R, oa=True, pdf='https://x/1.pdf', ver='acceptedVersion', lic='cc-by', s3='s3a'),
         loc('repo', 'oai:osti.gov:61209-b', oa=True, pdf='https://x/2.pdf', ver='submittedVersion', lic='cc0', s3='s3b')),
     pairs(('S1', C, R), ('S1', C, 'oai:osti.gov:61209-b')), None),
    ('two Crossref copies with the named DOI: no fold',
     arr(c_closed, loc('crossref', C, ver='publishedVersion'), r_open), P1, None),
    ('a pair for another source never folds',
     arr(c_closed, r_open), pairs(('S7', C, R)), None),
    ('no pair row for the work (rdu NULL): unchanged',
     arr(c_closed, r_open), pairs(), None),
    ('a record the pair table does not name stays',
     arr(c_closed, loc('repo', 'oai:osti.gov:61210', oa=True, pdf='https://x/61210.pdf')), P1, None),
    ('one location: unchanged', arr(c_closed), P1, None),
    ('NULL list: NULL', f'IF(FALSE, {arr(c_closed)}, NULL)', P1, 'NULL'),
    ('empty list: empty', f'FILTER({arr(c_closed)}, x -> FALSE)', P1, []),
    ('100 locations: folds', f'CONCAT({arr(c_closed, r_open)}, {FILLER.format(n=98)})', P1, 'FOLDED99'),
    ('101 locations: unchanged', f'CONCAT({arr(c_closed, r_open)}, {FILLER.format(n=99)})', P1, None),
]


def main_fixture_sql():
    rows = []
    for name, locs, rdu, expect in MAIN_CASES:
        if expect is None:  # unchanged: the input's own signatures
            exp_sql = f"TRANSFORM({locs}, l -> {SIG_SQL})"
        elif expect == 'NULL':
            exp_sql = 'CAST(NULL AS ARRAY<STRING>)'
        elif expect == 'FOLDED99':
            exp_sql = f"CONCAT(ARRAY({q(MERGED_OPEN)}), TRANSFORM({FILLER.format(n=98)}, l -> {SIG_SQL}))"
        else:
            exp_sql = 'CAST(ARRAY(' + ', '.join(q(e) for e in expect) + ') AS ARRAY<STRING>)'
        rows.append(f"  SELECT {q(name)} AS name, {locs} AS locations_hosted_3638, {rdu} AS rdu, {exp_sql} AS expect")
    return ("WITH cases AS (\n" + "\n  UNION ALL\n".join(rows) + "\n), got AS (\n  SELECT name, expect, TRANSFORM(\n"
            + fold_expr() + f", l -> {SIG_SQL}) AS got\n  FROM cases\n)\n"
            "SELECT 'fold' AS part, name, got <=> expect AS ok, got, expect FROM got")


# helper fixture: (work_id, provenance, source_id, native_id, landing_page_url, pdf_url, best_doi), registered URLs, expected pairs
HELPER_CASES = [
    # name, rows, {doi: [registered URLs]}, expected 'doi>oai_id:rules' list for the case's work
    ('OSTI id', [('crossref', 1, '10.2172/61209', 'https://doi.org/10.2172/61209', None, None),
                 ('repo', 1, 'oai:osti.gov:61209', 'https://www.osti.gov/biblio/61209', None, None)],
     {'10.2172/61209': ['https://www.osti.gov/biblio/61209']}, ['10.2172/61209>oai:osti.gov:61209:id+page']),
    ('OSTI query-string id of another report: never', [('crossref', 1, '10.2172/61209', None, None, None),
                 ('repo', 1, 'oai:osti.gov:61210', 'https://www.osti.gov/biblio/61210?related=61209', None, None)],
     {'10.2172/61209': ['https://www.osti.gov/biblio/61209']}, []),
    ('USP year never an id', [('crossref', 2, '10.11606/d.9.2012.tde-12092012-100134', None, None, None),
                 ('repo', 2, 'oai:repo:2012', 'https://repo.example/2012', None, None)], {}, []),
    ('USP tde id', [('crossref', 2, '10.11606/d.9.2012.tde-12092012-100134', None, None, None),
                 ('repo', 2, 'oai:teses.usp.br:tde-12092012-100134', 'https://teses.usp.br/teses/disponiveis/9/9131/tde-12092012-100134/', None, None)],
     {}, ['10.11606/d.9.2012.tde-12092012-100134>oai:teses.usp.br:tde-12092012-100134:tde']),
    ('collection ids never an item id', [('crossref', 1, '10.1234/collectiona.12345', None, None, None),
                 ('repo', 1, 'oai:repo:collectionB:12345', 'https://repo.example/collections/12345/items/98765', None, None)],
     {'10.1234/collectiona.12345': ['https://repo.example/items/99999?parent=12345']}, []),
    ('report id in a collection path never an item id', [('crossref', 1, '10.1234/report.12345', None, None, None),
                 ('repo', 1, 'oai:repo:98765', 'https://repo.example/collections/12345/items/98765', None, None)], {}, []),
    ('handle -2 is another handle', [('crossref', 3, '10.32657/10356/155243', None, None, None),
                 ('repo', 3, 'oai:dr.ntu.edu.sg:10356/155243-2', 'https://hdl.handle.net/10356/155243-2', None, None)],
     {'10.32657/10356/155243': ['https://hdl.handle.net/10356/155243']}, []),
    ('handle with a further path part never names the handle', [('crossref', 3, '10.5353/th_b1', None, None, None),
                 ('repo', 3, 'oai:hub.hku.hk:x1', 'https://repo.example/handle/10722/32724/A', None, None)],
     {'10.5353/th_b1': ['https://repo.example/handle/10722/32724/B']}, []),
    ('HKU handle whole', [('crossref', 3, '10.5353/th_b3120687', None, None, None),
                 ('repo', 3, 'oai:hub.hku.hk:10722/32724', 'http://hdl.handle.net/10722/32724', None, None)],
     {'10.5353/th_b3120687': ['https://repo.example/handle/10722/32724']}, ['10.5353/th_b3120687>oai:hub.hku.hk:10722/32724:handle']),
    ('Louisville year in another page', [('crossref', 4, '10.18297/etd/2018', None, None, None),
                 ('repo', 4, 'oai:ir.library.louisville.edu:conf-1055', 'https://ir.library.louisville.edu/conf/2018/55', None, None)],
     {'10.18297/etd/2018': ['https://ir.library.louisville.edu/etd/2018']}, []),
    ('Louisville registered page = record page', [('crossref', 4, '10.18297/etd/1064', None, None, None),
                 ('repo', 4, 'oai:ir.library.louisville.edu:etd-2063', 'https://ir.library.louisville.edu/etd/1064', None, None)],
     {'10.18297/etd/1064': ['http://ir.library.louisville.edu/etd/1064/']}, ['10.18297/etd/1064>oai:ir.library.louisville.edu:etd-2063:page']),
    ("'v1 0' and 'item 1' never ids", [('crossref', 5, '10.1234/doc/v1.0', None, None, None),
                 ('repo', 5, 'oai:repo.edu:item/1', 'https://repo.example/v1/0/item.1.2020', None, None)], {}, []),
    ('BHL title vs item of the same number: never', [('crossref', 6, '10.5962/bhl.title.78162', None, None, None),
                 ('repo', 6, 'oai:biodiversitylibrary.org:item/78162', 'https://biodiversitylibrary.org/item/78162', None, None)],
     {}, []),
    ('BHL title', [('crossref', 6, '10.5962/bhl.title.94684', None, None, None),
                 ('repo', 6, 'oai:biodiversitylibrary.org:title/94684', 'https://biodiversitylibrary.org/bibliography/94684', None, None)],
     {}, ['10.5962/bhl.title.94684>oai:biodiversitylibrary.org:title/94684:bhl']),
    ('theses.fr NNT', [('crossref', 7, '10.70675/077a', None, None, None),
                 ('repo', 7, '2017INPT0071', 'https://theses.fr/2017INPT0071/document', None, None)],
     {'10.70675/077a': ['https://theses.fr/2017INPT0071']}, ['10.70675/077a>2017INPT0071:nnt']),
    ('OSF id and the SHARE record whose page is the DOI', [('crossref', 8, '10.31234/osf.io/23p4m_v1', None, None, None),
                 ('repo', 8, 'oai:share.osf.io:28d2e9b0', 'https://osf.io/23p4m', None, None),
                 ('repo', 8, 'oai:share.osf.io:E0231-5EA', 'http://doi.org/10.31234/OSF.IO/23P4M_V1', None, None)],
     {'10.31234/osf.io/23p4m_v1': ['https://osf.io/23p4m_v1']},
     ['10.31234/osf.io/23p4m_v1>oai:share.osf.io:28d2e9b0:osf', '10.31234/osf.io/23p4m_v1>oai:share.osf.io:E0231-5EA:doi_page']),
    ('record naming another DOI: never', [('crossref', 9, '10.31223/x5jh29', None, None, None),
                 ('repo', 9, 'oai:EA:id:4865', 'https://eartharxiv.org/repository/view/4865/', None, '10.1680/jgeot.23.00023')],
     {'10.31223/x5jh29': ['https://eartharxiv.org/repository/view/4865/']}, []),
    ('one PDF link', [('crossref', 10, '10.31223/x5z02v', None, 'https://eartharxiv.org/repository/object/2387/download/6009/', None),
                 ('repo', 10, 'oai:EA:id:2387', 'https://eartharxiv.org/x', 'http://eartharxiv.org/repository/object/2387/download/6009', None)],
     {}, ['10.31223/x5z02v>oai:EA:id:2387:pdf']),
    ('PDF links differing in case are two files', [('crossref', 11, '10.9999/a1', None, 'https://repo.example/files/AbC123.pdf', None),
                 ('repo', 11, 'oai:repo:a', 'https://repo.example/a', 'https://repo.example/files/abc123.pdf', None)], {}, []),
    ('menu page two DOIs are registered to: never', [('crossref', 12, '10.1596/1813-9450-5087', None, None, None),
                 ('repo', 12, 'oai:openknowledge.worldbank.org:10986/4279', 'https://repo.example/external/default/main?menuPK=64187510', None, None),
                 ('crossref', 13, '10.1596/1813-9450-5088', None, None, None),
                 ('repo', 13, 'oai:openknowledge.worldbank.org:10986/4280', 'https://repo.example/external/default/main?menuPK=64187510', None, None)],
     {'10.1596/1813-9450-5087': ['https://repo.example/external/default/main?menuPK=64187510'],
      '10.1596/1813-9450-5088': ['https://repo.example/external/default/main?menuPK=64187510']}, []),
    ('a DOI registered to two URLs gives no registered page', [('crossref', 14, '10.9999/b1', None, None, None),
                 ('repo', 14, 'oai:repo:b-1', 'https://repo.example/b/1', None, None)],
     {'10.9999/b1': ['https://repo.example/b/1', 'https://repo.example/b/2']}, []),
    ('a page two DOIs are registered to gives none', [('crossref', 15, '10.9999/c1', None, None, None),
                 ('crossref', 15, '10.9999/c1x', None, None, None),
                 ('repo', 15, 'oai:repo:c-1', 'https://repo.example/c/1', None, None)],
     {'10.9999/c1': ['https://repo.example/c/1'], '10.9999/c1x': ['https://repo.example/c/1/']}, []),
    ('ids of one form that differ contradict a shared PDF', [('crossref', 16, '10.2172/71209', None, 'https://x/same.pdf', None),
                 ('repo', 16, 'oai:osti.gov:71210', 'https://www.osti.gov/biblio/71210', 'https://x/same.pdf', None)], {}, []),
    # 17 Dec 2026 re-review (Gemini, GPT)
    ('two empty id extractions are no match', [('crossref', 17, 'doi:not-a-doi', None, None, None),
                 ('repo', 17, 'oai:host/sub:123', 'https://repo.example/r/123', None, None)], {}, []),
    ('the record page names another DOI (one Crossref record): never', [('crossref', 18, '10.2172/61209', None, None, None),
                 ('repo', 18, 'oai:osti.gov:61209', 'https://doi.org/10.2172/61210', None, None)], {}, []),
    ('the record page names another DOI (two Crossref records): neither', [('crossref', 19, '10.2172/61209', None, None, None),
                 ('crossref', 19, '10.2172/61210', None, None, None),
                 ('repo', 19, 'oai:osti.gov:61209', 'https://doi.org/10.2172/61210', None, None)], {}, []),
    ('the page names the DOI and the other DOI of the same thesis: the named one', [('crossref', 20, '10.11606/d.75.2012.tde-09112011-163650', None, None, None),
                 ('crossref', 20, '10.11606/d.75.2011.tde-09112011-163650', None, None, None),
                 ('repo', 20, 'oai:teses.usp.br:tde-09112011-163650', 'https://doi.org/10.11606/D.75.2012.tde-09112011-163650', None, None)],
     {}, ['10.11606/d.75.2012.tde-09112011-163650>oai:teses.usp.br:tde-09112011-163650:doi_page+tde']),
    ('ids of one family and other lengths contradict a shared PDF (99999 / 100000)', [('crossref', 21, '10.2172/99999', None, 'https://x/same2.pdf', None),
                 ('repo', 21, 'oai:osti.gov:100000', 'https://www.osti.gov/biblio/100000', 'https://x/same2.pdf', None)], {}, []),
    ('a URL another DOI (with no OAI record) is registered to gives no registered page', [('crossref', 22, '10.9999/d1', None, None, None),
                 ('repo', 22, 'oai:repo:d-1', 'https://repo.example/d/1', None, None)],
     {'10.9999/d1': ['https://repo.example/d/1'], '10.9999/zz-elsewhere': ['http://repo.example/d/1/']}, []),
    ('two DOIs each named by a rule: none', [('crossref', 23, '10.9999/aaa.1', None, None, None),
                 ('crossref', 23, '10.9999/bbb.2', None, 'https://repo.example/files/item77.pdf', None),
                 ('repo', 23, 'oai:repo:item-77', 'https://repo.example/item/77', 'https://repo.example/files/item77.pdf', None)],
     {'10.9999/aaa.1': ['https://repo.example/item/77']}, []),
    ('the registered handle is the page handle but not the id handle: never', [('crossref', 24, '10.5353/th_b9', None, None, None),
                 ('repo', 24, 'oai:hub.hku.hk:10722/99999', 'https://repo.example/handle/10722/32724', None, None)],
     {'10.5353/th_b9': ['https://hdl.handle.net/10722/32724']}, []),
    ('an open record whose PDF is on a held host (teses.usp.br): held', [('crossref', 25, '10.11606/d.9.2012.tde-12092012-100135', None, None, None),
                 ('repo', 25, 'oai:teses.usp.br:tde-12092012-100135', 'https://repo.example/tde-12092012-100135',
                  'https://teses.usp.br/teses/disponiveis/9/9131/tde-12092012-100135/publico/x.pdf', None, True)], {}, []),
    ('a closed record on a held host still pairs', [('crossref', 26, '10.11606/d.9.2012.tde-12092012-100136', None, None, None),
                 ('repo', 26, 'oai:teses.usp.br:tde-12092012-100136', 'https://teses.usp.br/teses/disponiveis/9/9131/tde-12092012-100136/',
                  'https://teses.usp.br/teses/disponiveis/9/9131/tde-12092012-100136/publico/x.pdf', None, False)],
     {}, ['10.11606/d.9.2012.tde-12092012-100136>oai:teses.usp.br:tde-12092012-100136:tde']),
    ('an open record whose PDF is a Digital Commons viewcontent link: held', [('crossref', 27, '10.18297/etd/1065', None, None, None),
                 ('repo', 27, 'oai:ir.library.louisville.edu:etd-2064', 'https://ir.library.louisville.edu/etd/1065',
                  'https://ir.library.louisville.edu/context/etd/article/2064/viewcontent/x.pdf', None, True)],
     {'10.18297/etd/1065': ['https://ir.library.louisville.edu/etd/1065']}, []),
    ('an open record whose PDF link is on a host shown to serve (OSTI purl) pairs', [('crossref', 30, '10.2172/8', None, None, None),
                 ('repo', 30, 'oai:osti.gov:8', 'https://www.osti.gov/biblio/8', 'https://www.osti.gov/servlets/purl/8', None, True)],
     {'10.2172/8': ['https://www.osti.gov/biblio/8']}, ['10.2172/8>oai:osti.gov:8:id+page']),
    ('an open record with no PDF link is not paired (its page is its only route)', [('crossref', 31, '10.2172/10', None, None, None),
                 ('repo', 31, 'oai:osti.gov:10', 'https://www.osti.gov/biblio/10', None, None, True)], {}, []),
    ('an open record of a DOI whose Crossref record names PNNL: held', [('crossref', 32, '10.2172/9', None, None, None),
                 ('repo', 32, 'oai:osti.gov:9', 'https://www.osti.gov/biblio/9', 'https://www.osti.gov/servlets/purl/9', None, True)],
     {'10.2172/9': ['https://www.osti.gov/biblio/9']}, []),
    ('100 OAI records of one source on a work: pairs', [('crossref', 28, '10.2172/5', None, None, None),
                 ('repo', 28, 'oai:osti.gov:5', None, None, None)] + [('repo', 28, f'oai:osti.gov:x{i}', None, None, None) for i in range(99)],
     {}, ['10.2172/5>oai:osti.gov:5:id']),
    ('101 OAI records of one source on a work: none (CreateWorksBase reads 100 locations)', [('crossref', 29, '10.2172/5', None, None, None),
                 ('repo', 29, 'oai:osti.gov:5', None, None, None)] + [('repo', 29, f'oai:osti.gov:x{i}', None, None, None) for i in range(100)],
     {}, []),
    # 18 Dec 2026 re-review (work/review_2026-12-18: GPT blockers 1-3, Gemini nits). Numbers differ from the reviewers'
    # (61209 / 61210, 10356/155243) only so that no other case's DOI shares a registration or the PNNL flag.
    ('GPT blocker 1 (its 61209 / 61210 example): an open record named by a PNNL DOI (page) and another DOI (pdf): none, the held DOI still counts',
     [('crossref', 40, '10.2172/71309', None, None, None),
      ('crossref', 40, '10.2172/71310', None, 'https://www.osti.gov/servlets/purl/71309', None),
      ('repo', 40, 'oai:osti.gov:report-77', 'https://www.osti.gov/biblio/71309', 'https://www.osti.gov/servlets/purl/71309', None, True)],
     {'10.2172/71309': ['https://www.osti.gov/biblio/71309']}, []),
    ('GPT blocker 2 (its 10356/155243 example): registered handle shared with a DOI outside the population, record id = DOI suffix, page = that handle: never',
     [('crossref', 41, '10.32657/10356/255243', None, None, None),
      ('repo', 41, 'oai:dr.ntu.edu.sg:10356/255243', 'https://hdl.handle.net/10356/255244', None, None)],
     {'10.32657/10356/255243': ['https://hdl.handle.net/10356/255244'], '10.32657/zz-outside-1': ['https://hdl.handle.net/10356/255244']}, []),
    ('a shared registered handle the record id is not (record with no page): never',
     [('crossref', 42, '10.32657/10356/255245', None, None, None),
      ('repo', 42, 'oai:dr.ntu.edu.sg:10356/255245', None, None, None)],
     {'10.32657/10356/255245': ['https://hdl.handle.net/10356/255246'], '10.32657/zz-outside-2': ['https://hdl.handle.net/10356/255246']}, []),
    ('the record page handle and id handle differ (no registration): never',
     [('crossref', 43, '10.32657/10356/255247', None, None, None),
      ('repo', 43, 'oai:dr.ntu.edu.sg:10356/255247', 'https://hdl.handle.net/10356/255248', None, None)], {}, []),
    ('a DOI registered to two URLs, one a handle the record id is not: never',
     [('crossref', 44, '10.32657/10356/255249', None, None, None),
      ('repo', 44, 'oai:dr.ntu.edu.sg:10356/255249', None, None, None)],
     {'10.32657/10356/255249': ['https://hdl.handle.net/10356/255250', 'https://repo.example/x/255249']}, []),
    ('a DOI registered (shared) to the record\'s own handle: the id still pairs (no positive evidence, no veto)',
     [('crossref', 45, '10.32657/10356/255251', None, None, None),
      ('repo', 45, 'oai:dr.ntu.edu.sg:10356/255251', 'https://hdl.handle.net/10356/255251', None, None)],
     {'10.32657/10356/255251': ['https://hdl.handle.net/10356/255251'], '10.32657/zz-outside-3': ['https://hdl.handle.net/10356/255251']},
     ['10.32657/10356/255251>oai:dr.ntu.edu.sg:10356/255251:id']),
    ('a vetoed DOI still counts: record named by DOI A (id, vetoed by A\'s shared registration) and DOI B (pdf): none',
     [('crossref', 46, '10.32657/10356/255253', None, None, None),
      ('crossref', 46, '10.9999/ntu-b', None, 'https://repo.example/files/255253.pdf', None),
      ('repo', 46, 'oai:dr.ntu.edu.sg:10356/255253', None, 'https://repo.example/files/255253.pdf', None)],
     {'10.32657/10356/255253': ['https://hdl.handle.net/10356/255254'], '10.32657/zz-outside-4': ['https://hdl.handle.net/10356/255254']}, []),
    ('GPT blocker 3: closed repo_backfill row + open repo row (held host, best DOI naming another DOI) of one OAI id: none',
     [('crossref', 47, '10.2172/71409', None, None, None),
      ('repo_backfill', 47, 'oai:osti.gov:71409', 'https://www.osti.gov/biblio/71409', None, None, False),
      ('repo', 47, 'oai:osti.gov:71409', 'https://repo.example/71409', 'https://teses.usp.br/x/71409.pdf', '10.2172/71410', True)], {}, []),
    ('closed repo_backfill row + open repo row on a held host (no other DOI) of one OAI id: none',
     [('crossref', 48, '10.2172/71411', None, None, None),
      ('repo_backfill', 48, 'oai:osti.gov:71411', 'https://www.osti.gov/biblio/71411', None, None, False),
      ('repo', 48, 'oai:osti.gov:71411', 'https://www.osti.gov/biblio/71411', 'https://teses.usp.br/x/71411.pdf', None, True)], {}, []),
    ('closed repo_backfill row + open repo row with no PDF link of one OAI id: none',
     [('crossref', 49, '10.2172/71412', None, None, None),
      ('repo_backfill', 49, 'oai:osti.gov:71412', 'https://www.osti.gov/biblio/71412', None, None, False),
      ('repo', 49, 'oai:osti.gov:71412', 'https://www.osti.gov/biblio/71412', None, None, True)], {}, []),
    ('closed repo_backfill row + open repo row on a host shown to serve (OSTI purl) of one OAI id: pairs',
     [('crossref', 50, '10.2172/71413', None, None, None),
      ('repo_backfill', 50, 'oai:osti.gov:71413', 'https://www.osti.gov/biblio/71413', None, None, False),
      ('repo', 50, 'oai:osti.gov:71413', 'https://www.osti.gov/biblio/71413', 'https://www.osti.gov/servlets/purl/71413', None, True)],
     {}, ['10.2172/71413>oai:osti.gov:71413:id']),
    ('Gemini (3): an LA Referencia record and its Crossref copy of one id: never (relays are #3638\'s)',
     [('crossref', 51, '10.2172/71509', None, None, None, False, 4306402641),
      ('repo', 51, 'oai:osti.gov:71509', 'https://www.osti.gov/biblio/71509', None, None, False, 4306402641)], {}, []),
    ('an Americanae record and its Crossref copy of one id: never',
     [('crossref', 52, '10.2172/71510', None, None, None, False, 4306400786),
      ('repo', 52, 'oai:osti.gov:71510', 'https://www.osti.gov/biblio/71510', None, None, False, 4306400786)], {}, []),
    ('Gemini nit 2: an open record of a PNNL DOI with no registered URL: held',
     [('crossref', 53, '10.2172/71609', None, None, None),
      ('repo', 53, 'oai:osti.gov:71609', 'https://www.osti.gov/biblio/71609', 'https://www.osti.gov/servlets/purl/71609', None, True)],
     {'10.2172/71609': [None]}, []),
]


PNNL_DOIS = {'10.2172/9', '10.2172/71309', '10.2172/71609'}
INST_TYPE = 'ARRAY<STRUCT<acronym: ARRAY<STRING>, name: STRING>>'


def helper_fixture_sql():
    lmc, cr = [], []
    for n, (name, rows, reg, _) in enumerate(HELPER_CASES):
        for row in rows:  # work ids: 1000 per case, so no two cases share a work
            prov, w, nid, lp, pdf, bd = row[:6]
            oa = 'TRUE' if len(row) > 6 and row[6] else 'FALSE'
            src = row[7] if len(row) > 7 else 1
            lmc.append(f"({1000 * n + w}L, {q(prov)}, {src}L, {q(nid)}, {q(lp)}, {q(pdf)}, {q(bd)}, {oa})")
        for d, urls in reg.items():
            inst = ("ARRAY(NAMED_STRUCT('acronym', ARRAY('PNNL'), 'name', 'Pacific Northwest National Laboratory (PNNL)'))"
                    if d in PNNL_DOIS else f"CAST(NULL AS {INST_TYPE})")
            cr += [f"({q(d)}, NAMED_STRUCT('primary', NAMED_STRUCT('URL', CAST({q(u)} AS STRING))), {inst})" for u in urls]
    exp = ', '.join(f"({1000 * n + rows[0][1]}L, {q(name)}, CAST(ARRAY({', '.join(q(e) for e in sorted(want))}) AS ARRAY<STRING>))"
                    for n, (name, rows, _, want) in enumerate(HELPER_CASES))
    body = (helper_select()
            .replace('openalex.works.locations_mapped_curated', 'fx_lmc')
            .replace('openalex.sources.sources', 'fx_src')
            .replace('openalex.crossref.crossref_deduplicated', 'fx_cr'))
    assert body.startswith('WITH ')
    return ("WITH fx_lmc AS (SELECT * FROM VALUES " + ', '.join(lmc)
            + " AS t(work_id, provenance, source_id, native_id, landing_page_url, pdf_url, best_doi, is_oa)),\n"
            "fx_src AS (SELECT * FROM VALUES (1L, 'repository'), (4306402641L, 'repository'), (4306400786L, 'repository') AS t(id, type)),\n"
            "fx_cr AS (SELECT * FROM VALUES " + ', '.join(cr) + " AS t(native_id, resource, institution)),\n"
            "fx_out AS (" + body + "),\n"
            "fx_exp AS (SELECT * FROM VALUES " + exp + " AS t(work_id, name, want))\n"
            "SELECT 'pairs' AS part, e.name, ARRAY_SORT(COALESCE(TRANSFORM(o.pairs, p -> CONCAT(p.doi, '>', p.oai_id, ':', "
            "ARRAY_JOIN(p.rules, '+'))), ARRAY())) <=> e.want AS ok, "
            "ARRAY_SORT(COALESCE(TRANSFORM(o.pairs, p -> CONCAT(p.doi, '>', p.oai_id, ':', ARRAY_JOIN(p.rules, '+'))), ARRAY())) AS got, "
            "e.want AS expect FROM fx_exp e LEFT JOIN fx_out o ON o.work_id = e.work_id")


def fixture_sql():
    """Both parts; run on Databricks: every row must read ok = true."""
    return main_fixture_sql() + ';\n' + helper_fixture_sql() + ';\n'


# ------------------------------------------------------------------------------------------------------ offline tests
def test_notebooks_carry_the_fold_once():
    assert MAIN.count('AS locations_hosted_3638,') == 1 and MAIN.count(') AS locations_hosted,') == 1
    assert MAIN.count('LEFT JOIN openalex.works.repository_doi_twin_pairs rdu ON rdu.work_id = collect_all_values.work_id') == 1
    block = re.sub(r"'(?:[^']|'')*'", "''", re.sub(r'--[^\n]*', '', fold_expr()))
    assert block.count('(') == block.count(')')
    # no token containment, no lookups of the old rules in the main cell
    assert 'INSTR(' not in fold_expr() and 'REGEXP' not in fold_expr()
    # (b) of the 17 Dec re-review: no other member's open PDF, page-only route or stored file is lost
    for part in ("(k[y].oa AND k[y].repo AND NOT k[y].pdf)", "NOT (k[a].pdf AND k[y].url <=> k[a].url)",
                 "NOT (k[y].s3 <=> k[a].s3)", "NOT (k[y].gs3 <=> k[a].gs3)"):
        assert part in fold_expr(), part


def test_merged_copy_field_order():
    expr = fold_expr()
    struct = expr[expr.rindex('STRUCT(\n'):]
    names = [re.sub(r'.*\.', '', re.sub(r'\s+AS\s+(\w+)$', r' \1', p.strip())).split()[-1]
             for p in re.sub(r'--[^\n]*', '', struct[len('STRUCT('):struct.index(')), 0)')]).split(',') if p.strip()]
    assert names == FIELDS, names


def test_access_fields_come_from_one_donor():
    expr = fold_expr()
    for f in ('is_oa', 'pdf_url', 'oa_status', 'is_published', 'is_accepted', 'license', 'license_id', 'version',
              'endpoint_id', 'pmh_id', 'pdf_s3_id', 'grobid_s3_id'):
        assert f'm.a.{f},' in expr or f'm.a.{f}\n' in expr, f
    for f in ('provenance', 'native_id', 'doi', 'sort_score', 'landing_page_url', 'url_sort_score', 'source', 'host_type',
              'location_type'):
        assert f'm.c.{f}' in expr, f


def test_helper_rules():
    sel = helper_select()
    for rule in ("'id'", "'bhl'", "'tde'", "'doi_page'", "'osf'", "'page'", "'handle'", "'nnt'", "'pdf'"):
        assert rule in sel, rule
    assert 'INSTR(' not in sel and 'HAVING COUNT(DISTINCT url) = 1' in sel and 'COUNT(DISTINCT work_id) > 1' in sel
    assert 'WHERE n_doi = 1' in sel
    assert "IF(s <> '' AND k <> '' AND s = k, 'id', NULL)" in sel and '(pdoi <> \'\' AND pdoi <> doi)' in sel
    assert 'BETWEEN 1 AND 100' in sel and 'dup_url' in sel
    # 18 Dec re-review: holds and vetoes are read over every row and every matched DOI, and drop a pair only at the end;
    # the relay sources are never paired
    assert 'FROM one WHERE n_doi = 1 AND NOT held AND NOT veto' in sel and 'BOOL_OR(held) AS held' in sel
    assert 'BOOL_OR(veto) AS veto' in sel and 'AND l.source_id NOT IN (4306402641, 4306400786)' in sel
    head = sel[:sel.index('\n), m AS (')]
    assert 'WHERE NOT (r.is_oa AND hd.doi IS NOT NULL)' not in sel and 'AND NOT (l.is_oa AND NOT' not in head


def test_fixture_builds():
    sql = fixture_sql()
    assert fold_expr() in sql and 'fx_lmc' in sql and 'openalex.works.locations_mapped_curated' not in sql
    assert len(MAIN_CASES) >= 28 and len(HELPER_CASES) >= 53


if __name__ == '__main__':
    if '--sql' in sys.argv:
        sys.stdout.write(fixture_sql())
    else:
        for name, fn in list(globals().items()):
            if name.startswith('test_') and callable(fn):
                fn()
                print('ok', name)
