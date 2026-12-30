#!/usr/bin/env python3
"""Checks for oxjob #3638: CreateWorksBase drops a LA Referencia / Americanae relay of the journal's own article page
(the page a journal copy's DOI registers at Crossref) beside that journal copy.

Two parts, both reading the notebooks' own text so they can't drift apart:
- offline (pytest, no warehouse): the fold keeps #3017's guards and the stored-file identity guards; the helper vetoes a
  DOI whose page has any shared key; the narrow column is a set difference of record ids; the join and the
  any_repository_has_fulltext clause are in place; no '$n' backreference (a job run blanks it).
- the SQL itself, end to end: `python3 test_relay_page_fold_rule.py --sql > fixture.sql` prints one SELECT that runs the
  helper cell's own SELECT (its relay_works / dois / reg / keyed / keyed_works / shared steps) on constructed Crossref
  records and work records, then the main cell's fold expression, relay_records_folded and any_repository_has_fulltext
  expression verbatim on constructed locations, and returns one row per case with the kept landing pages, the expected
  ones, the flag and ok. Each case's hosts, DOIs and pids are made its own (c<n>.example.org ...), so cases never share a
  key unless a case says so. Run it on any SQL warehouse (it reads no table): every row must say ok = true.
  17 Dec 2026 (fix round 1): 73 / 73 ok on the lanes' Small warehouse.
  Since oxjob #3497 (18 Dec 2026) the fold's output is locations_hosted_3638 and #3497's fold makes the final
  locations_hosted; the fixture runs #3638's fold alone (no #3497 pair), so its output stands in for the final list.

Run from any directory: python3 notebooks/end2end/tests/test_relay_page_fold_rule.py   (also collected by pytest)
"""
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
MAIN = next(''.join(c['source']) for c in json.loads((HERE / 'CreateWorksBase.ipynb').read_text())['cells']
            if 'AS locations_hosted_2902' in ''.join(c['source']))
INPUTS = next(''.join(c['source']) for c in json.loads((HERE / 'CreateWorksBaseInputs.ipynb').read_text())['cells']
              if 'CREATE OR REPLACE TABLE openalex.works.doi_registered_page_keys' in ''.join(c['source']))

BLOCK = MAIN[MAIN.index(' AS locations_hosted_3017,\n') + len(' AS locations_hosted_3017,\n'):MAIN.index(' AS locations_hosted_3638,\n')]
EXPR = BLOCK[BLOCK.index('      IF(dpk.work_id IS NULL'):]
FOLD = MAIN[MAIN.index('IF(SIZE(locations_hosted) < SIZE(locations_hosted_2902),'):MAIN.index(' AS relay_records_folded,')]
ARHF = MAIN[MAIN.index('      COALESCE(EXISTS(\n        s.locations_sorted,'):MAIN.index(' AS any_repository_has_fulltext')]
HELPER_SELECT = INPUTS[INPUTS.index('WITH relay_works AS ('):].rstrip().rstrip(';')


def test_guards_and_wiring():
    for needle in ("(COALESCE(locations_hosted_3017[j].is_oa, FALSE) OR NOT COALESCE(l.is_oa, FALSE))",
                   "(NULLIF(TRIM(l.pdf_s3_id), '') IS NULL OR TRIM(l.pdf_s3_id) <=> TRIM(locations_hosted_3017[j].pdf_s3_id))",
                   "(NULLIF(TRIM(l.grobid_s3_id), '') IS NULL OR TRIM(l.grobid_s3_id) <=> TRIM(locations_hosted_3017[j].grobid_s3_id))",
                   "l.license_id = 'https://openalex.org/licenses/other-oa'",
                   "COALESCE(locations_hosted_3017[j].source.type = 'journal', FALSE)",
                   "locations_hosted_3017[j].provenance <=> 'crossref'",
                   "SIZE(locations_hosted_3017) NOT BETWEEN 2 AND 100"):
        assert needle in EXPR, needle
    assert MAIN.count('LEFT JOIN openalex.works.doi_registered_page_keys dpk ON dpk.work_id = collect_all_values.work_id') == 1
    assert "AND NOT COALESCE(ARRAY_CONTAINS(s.relay_records_folded, CONCAT(x.provenance, '|', x.native_id)), FALSE)" in ARHF
    assert MAIN.count(') AS relay_records_folded,') == 1
    # the narrow column: a set difference of record ids; no lambda reads locations_hosted (lateral alias)
    assert 'ARRAY_EXCEPT(' in FOLD and 'TRANSFORM(locations_hosted, z -> CONCAT(z.provenance' in FOLD
    assert not re.search(r'->[^()]*locations_hosted\b(?!_)', FOLD)
    assert 'y.is_oa' in FOLD
    assert "HAVING COUNT(DISTINCT TRIM(resource.primary.URL)) = 1" in INPUTS
    for kind in ('url_key', 'ojs_key', 'pid_key'):
        assert f"GROUP BY {kind} HAVING COUNT(DISTINCT w) > 1" in INPUTS, kind
    # the veto: a DOI with any shared key gets none
    assert 'AND su.page_key IS NULL AND so.page_key IS NULL AND sp.page_key IS NULL' in INPUTS


def test_no_dollar_backreference():
    for text in (EXPR, INPUTS, FOLD, ARHF):
        assert not re.search(r"\$[0-9A-Za-z_{]", text)


# ---- the SQL fixture -------------------------------------------------------------------------------------------------
LAR, AM, DOAJ = 'https://openalex.org/S4306402641', 'https://openalex.org/S4306400786', 'https://openalex.org/S4306401280'
IR = 'https://openalex.org/S4306400001'  # an institutional repository (any repository-type source)
JSRC = 'https://openalex.org/S4210198498'
_seq = [0]


def q(v):
    return 'CAST(NULL AS STRING)' if v is None else "'" + str(v).replace("'", "''") + "'"


def loc(url, sid=LAR, stype='repository', prov='repo', native=None, oa=True, pdf=None, lic=None, s3=None, gx=None, host=None):
    if native is None:
        _seq[0] += 1
        native = f'oai:x:{_seq[0]}'
    oa_sql = 'CAST(NULL AS BOOLEAN)' if oa is None else str(oa).upper()
    host = host or ('publisher' if stype == 'journal' else 'repository')
    status = 6 if not oa else (1 if host == 'publisher' else 5)
    return (f"NAMED_STRUCT('provenance', {q(prov)}, 'native_id', {q(native)}, 'is_oa', {oa_sql}, "
            f"'landing_page_url', {q(url)}, 'pdf_url', {q(pdf)}, 'license_id', {q(lic)}, 'pdf_s3_id', {q(s3)}, "
            f"'grobid_s3_id', {q(gx)}, 'source', NAMED_STRUCT('id', {q(sid)}, 'type', {q(stype)}), "
            f"'host_type', {q(host)}, 'oa_status', CAST({status} AS INT))")


NULL_LOC = ('CAST(NULL AS STRUCT<provenance: STRING, native_id: STRING, is_oa: BOOLEAN, landing_page_url: STRING, '
            'pdf_url: STRING, license_id: STRING, pdf_s3_id: STRING, grobid_s3_id: STRING, source: STRUCT<id: STRING, '
            'type: STRING>, host_type: STRING, oa_status: INT>)')
CC, NC, OO = 'https://openalex.org/licenses/cc-by', 'https://openalex.org/licenses/cc-by-nc', 'https://openalex.org/licenses/other-oa'
D = '10.5216/sig.v16i2.3741'
REG = 'http://www.example.org/index.php/sig/article/view/3741'
P = 'S0718-18762019000200109'
SD = '10.4067/s0718-18762019000200109'
SREG = f'http://example.com/scielo.php?script=sci_arttext&pid={P}&lng=en&nrm=iso&tlng=en'


def J(doi=D, oa=True, pdf='https://www.example.org/index.php/sig/article/download/3741/3503', lic=CC, stype='journal', s3=None, gx=None):
    return loc(f'https://doi.org/{doi}', sid=JSRC, stype=stype, prov='crossref', native=doi, oa=oa, pdf=pdf, lic=lic, s3=s3, gx=gx)


R0 = 'https://example.org/sig/article/view/3741'
SJ = J(doi=SD, pdf='https://scielo.conicyt.cl/pdf/jtaer/v14n2/x.pdf')
SR = f'https://example.com/scielo.php?script=sci_abstract&pid={P}'
W, O, N = 'W', 'O', '-'  # a registration's DOI sits on the case's work, on another work, or on no work
# (case, locations, registrations [(doi, registered url, W | O | -)], expected kept landing pages in order ('J' = the journal
# copy), expected any_repository_has_fulltext or None, records only locations_sorted holds)
CASES = [
    ('ojs_same_page_index_php_www', [J(), loc(R0)], [(D, REG, W)], ['J'], False),
    ('ojs_galley_id', [J(), loc(R0 + '/3503')], [(D, REG, W)], ['J'], None),
    ('ojs_other_article', [J(), loc(R0[:-1] + '2')], [(D, REG, W)], ['J', R0[:-1] + '2'], True),
    ('ojs_other_journal', [J(), loc('https://example.org/abc/article/view/3741')], [(D, REG, W)], ['J', 'https://example.org/abc/article/view/3741'], None),
    ('ojs_other_host', [J(), loc('https://example.com/sig/article/view/3741')], [(D, REG, W)], ['J', 'https://example.com/sig/article/view/3741'], None),
    ('ojs_id_in_query_only', [J(), loc('https://example.org/sig/article/view/12?x=3741')], [(D, REG, W)], ['J', 'https://example.org/sig/article/view/12?x=3741'], None),
    ('ojs_id_with_suffix', [J(), loc(R0 + 'abc')], [(D, REG, W)], ['J', R0 + 'abc'], None),
    ('ojs_journal_case_differs', [J(), loc('https://example.org/SIG/article/view/3741')], [(D, REG, W)], ['J', 'https://example.org/SIG/article/view/3741'], None),
    ('ojs_path_prefix_differs', [J(), loc('https://example.org/ojs/sig/article/view/3741')], [(D, REG, W)], ['J', 'https://example.org/ojs/sig/article/view/3741'], None),
    ('uppercase_scheme_and_index_php', [J(), loc('HTTPS://Example.org/Index.php/sig/article/view/3741')], [(D, REG, W)], ['J'], None),
    ('port_nondefault_on_relay_kept', [J(), loc('https://example.org:8080/sig/article/view/3741')], [(D, REG, W)], ['J', 'https://example.org:8080/sig/article/view/3741'], None),
    ('port_default_443_folds', [J(), loc('https://example.org:443/sig/article/view/3741')], [(D, REG, W)], ['J'], None),
    ('port_80_on_https_kept', [J(), loc('https://example.org:80/sig/article/view/3741')], [(D, REG, W)], ['J', 'https://example.org:80/sig/article/view/3741'], None),
    # SciELO pid: same site only (scielo.conicyt.cl = scielo.cl)
    ('pid_same_site', [SJ, loc(SR)], [(SD, SREG, W)], ['J'], None),
    ('pid_same_pid_other_host_kept', [SJ, loc(f'https://x.org/scielo.php?script=sci_arttext&pid={P}')], [(SD, SREG, W)], ['J', f'https://x.org/scielo.php?script=sci_arttext&pid={P}'], None),
    ('pid_scielo_cl_alias', [SJ, loc(f'https://scielo.conicyt.cl/scielo.php?script=sci_abstract&pid={P}')],
     [(SD, f'http://scielo.cl/scielo.php?script=sci_arttext&pid={P}', W)], ['J'], None),
    ('pid_other', [SJ, loc(SR[:-1] + '0')], [(SD, SREG, W)], ['J', SR[:-1] + '0'], None),
    ('pid_twice_in_url', [SJ, loc(SR + '&pid=S0718-18762019000200110')], [(SD, SREG, W)], ['J', SR + '&pid=S0718-18762019000200110'], None),
    ('pid_lowercase_s', [SJ, loc(SR.replace('pid=S', 'pid=s'))], [(SD, SREG, W)], ['J'], None),
    ('pid_after_rapid_param', [SJ, loc(f'https://example.com/scielo.php?rapid=1&pid={P}')], [(SD, SREG, W)], ['J'], None),
    ('pid_pdf_same_file_old_host', [SJ, loc(SR, pdf='https://scielo.cl/pdf/jtaer/v14n2/x.pdf')], [(SD, SREG, W)], ['J'], None),
    # url key: authority + path + query, digit in the path
    ('url_same_not_ojs', [J(), loc('https://x.org/journal/a1')], [(D, 'http://x.org/journal/a1/', W)], ['J'], None),
    ('url_query_differs_kept', [J(), loc('https://x.org/j/a1?lang=pt')], [(D, 'https://x.org/j/a1?lang=en', W)], ['J', 'https://x.org/j/a1?lang=pt'], None),
    ('url_digit_only_in_query_kept', [J(), loc('https://x.org/journal/home?year=2026')], [(D, 'https://x.org/journal/home?year=2026', W)], ['J', 'https://x.org/journal/home?year=2026'], None),
    ('url_index_php_not_ojs_kept', [J(), loc('https://x.org/a1')], [(D, 'https://x.org/index.php/a1', W)], ['J', 'https://x.org/a1'], None),
    ('host_only_page', [J(), loc('https://example.org/')], [(D, 'https://example.org', W)], ['J', 'https://example.org/'], None),
    ('page_path_without_digit', [J(), loc('https://example.org/journal/sig')], [(D, 'https://www.example.org/journal/sig', W)], ['J', 'https://example.org/journal/sig'], None),
    # the helper's shared step, run for real: keys DOIs on two or more works register
    ('url_shared_by_two_works', [J(), loc('https://x.org/journal/a7')], [(D, 'https://x.org/journal/a7', W), ('10.5216/other.2', 'https://x.org/journal/a7', O)], ['J', 'https://x.org/journal/a7'], None),
    ('ojs_page_shared_across_works', [J(), loc(R0)], [(D, REG, W), ('10.5216/other.2', REG, O)], ['J', R0], None),
    ('ojs_id_shared_vetoes_exact_url', [J(), loc('https://example.org/sig/article/view/143?lang=en')],
     [(D, 'https://example.org/sig/article/view/143?lang=en', W), ('10.5216/other.2', 'https://example.org/sig/article/view/143?lang=pt', O)],
     ['J', 'https://example.org/sig/article/view/143?lang=en'], True),
    ('pid_shared_vetoes_exact_url', [SJ, loc(SREG)],
     [(SD, SREG, W), ('10.4067/other.2', SREG.replace('lng=en', 'lng=pt'), O)], ['J', SREG], None),
    ('pid_shared_across_works', [SJ, loc(SR)], [(SD, SREG, W), ('10.4067/other.2', SREG, O)], ['J', SR], None),
    ('page_shared_with_doi_on_no_work', [J(), loc(R0)], [(D, REG, W), ('10.5216/other.3', REG, N)], ['J', R0], None),
    ('two_dois_of_one_work_keep_key', [J(), loc(R0)], [(D, REG, W), ('10.5216/other.4', REG, W)], ['J'], None),
    # guards
    ('relay_open_journal_closed', [J(oa=False), loc(R0)], [(D, REG, W)], ['J', R0], True),
    ('relay_closed_journal_closed', [J(oa=False), loc(R0, oa=False)], [(D, REG, W)], ['J'], False),
    ('relay_is_oa_null', [J(), loc(R0, oa=None)], [(D, REG, W)], ['J'], None),
    ('pdf_same_file_other_form', [J(), loc(R0, pdf='http://example.org/sig/article/download/3741/3503')], [(D, REG, W)], ['J'], None),
    ('pdf_other_file', [J(), loc(R0, pdf='https://example.org/sig/article/download/3741/9999')], [(D, REG, W)], ['J', R0], None),
    ('pdf_journal_has_none', [J(pdf=None), loc(R0, pdf='https://example.org/sig/article/download/3741/3503')], [(D, REG, W)], ['J', R0], None),
    ('pdf_blank_on_relay', [J(), loc(R0, pdf='  ')], [(D, REG, W)], ['J'], None),
    ('pdf_not_http', [J(), loc(R0, pdf='ftp://example.org/x.pdf')], [(D, REG, W)], ['J', R0], None),
    ('pdf_nondefault_port_kept', [J(pdf='https://example.org/sig/article/download/3741/3503'), loc(R0, pdf='https://example.org:8443/sig/article/download/3741/3503')], [(D, REG, W)], ['J', R0], None),
    ('pdf_default_port_folds', [J(pdf='https://example.org/sig/article/download/3741/3503'), loc(R0, pdf='https://example.org:443/sig/article/download/3741/3503')], [(D, REG, W)], ['J'], None),
    ('pdf_index_php_off_ojs_route_kept', [J(pdf='https://example.org/archive/index.php/a.pdf'), loc(R0, pdf='https://example.org/archive/a.pdf')], [(D, REG, W)], ['J', R0], None),
    ('pdf_index_php_in_query_kept', [J(pdf='https://example.org/file?src=/index.php/a'), loc(R0, pdf='https://example.org/file?src=/a')], [(D, REG, W)], ['J', R0], None),
    ('pdf_query_differs_kept', [J(pdf='https://example.org/f.pdf?v=1'), loc(R0, pdf='https://example.org/f.pdf?v=2')], [(D, REG, W)], ['J', R0], None),
    ('stored_pdf_relay_only', [J(), loc(R0, s3='abc123')], [(D, REG, W)], ['J', R0], None),
    ('stored_pdf_both_sides_differ_kept', [J(s3='s3-j'), loc(R0, s3='s3-r')], [(D, REG, W)], ['J', R0], True),
    ('stored_pdf_same_id_folds', [J(s3='s3-j'), loc(R0, s3=' s3-j')], [(D, REG, W)], ['J'], False),
    ('grobid_relay_only', [J(), loc(R0, gx='g1')], [(D, REG, W)], ['J', R0], None),
    ('grobid_both_sides_differ_kept', [J(gx='g-j'), loc(R0, gx='g-r')], [(D, REG, W)], ['J', R0], None),
    ('grobid_same_id_folds', [J(gx='g-j'), loc(R0, gx='g-j')], [(D, REG, W)], ['J'], None),
    ('licence_conflict', [J(), loc(R0, lic=NC)], [(D, REG, W)], ['J', R0], None),
    ('licence_other_oa_beside_cc', [J(), loc(R0, lic=OO)], [(D, REG, W)], ['J'], None),
    ('licence_relay_only', [J(lic=None), loc(R0, lic=CC)], [(D, REG, W)], ['J', R0], None),
    ('licence_other_oa_journal_none', [J(lic=None), loc(R0, lic=OO)], [(D, REG, W)], ['J', R0], None),
    # shape
    ('repository_doi_not_journal', [J(stype='repository'), loc(R0)], [(D, REG, W)], ['J', R0], None),
    ('relay_leads', [loc(R0), loc('https://doaj.org/article/1', sid=DOAJ), J()], [(D, REG, W)], ['J', 'https://doaj.org/article/1'], True),
    ('leading_relay_kept_by_guard', [loc(R0, lic=NC), J()], [(D, REG, W)], [R0, 'J'], None),
    ('two_relays_both_go', [J(), loc(R0, sid=LAR), loc('https://www.example.org/sig/article/view/3741', sid=AM)], [(D, REG, W)], ['J'], False),
    ('non_relay_same_page_stays', [J(), loc(R0, sid=DOAJ)], [(D, REG, W)], ['J', R0], True),
    ('relay_without_page', [J(), loc(None)], [(D, REG, W)], ['J', None], None),
    ('doi_not_on_work', [J(), loc(R0)], [('10.9999/other', REG, W)], ['J', R0], None),
    ('no_helper', [J(), loc(R0)], [(D, REG, W)], ['J', R0], None),
    ('second_journal_copy_matches', [J(doi='10.5216/other.1', pdf=None, lic=None), J(), loc(R0)],
     [('10.5216/other.1', 'https://example.org/sig/article/view/9999', W), (D, REG, W)], ['J', 'J'], None),
    ('null_element_in_list', [J(), NULL_LOC, loc(R0)], [(D, REG, W)], ['J', None], None),
    ('one_location', [loc(R0)], [(D, REG, W)], [R0], None),
    ('over_100_locations', [J(), loc(R0)] + [loc(f'https://doaj.org/article/{i}', sid=DOAJ) for i in range(99)], [(D, REG, W)],
     ['J', R0] + [f'https://doaj.org/article/{i}' for i in range(99)], None),
    # any_repository_has_fulltext: record identity, not source + page
    ('arhf_open_relay_dropped_closed_twin_kept', [J(), loc(R0, native='oai:a'), loc(R0, native='oai:b', oa=False, lic=NC)], [(D, REG, W)], ['J', R0], False),
    ('arhf_other_open_repository_kept', [J(), loc(R0), loc('https://repo.example.org/handle/1/5', sid=IR)], [(D, REG, W)], ['J', 'https://repo.example.org/handle/1/5'], True),
    ('arhf_hidden_record_same_page_other_id', [J(), loc(R0, native='oai:a')], [(D, REG, W)], ['J'], True,
     [loc(R0, sid=IR, prov='repo', native='oai:member:7')]),
    ('arhf_hidden_record_same_id_as_dropped', [J(), loc(R0, native='oai:a')], [(D, REG, W)], ['J'], False,
     [loc(R0, native='oai:a')]),
]

DUMMY = loc('https://doaj.org/article/dummy-0', sid=DOAJ, oa=False, native='dummy:0')  # never qualifies


def rewrite(s, n):
    """make a case's hosts, DOIs and pids its own, so cases share no key across the fixture"""
    s = re.sub(r'(?<![\w.])(www\.)?(example\.(?:org|com))', lambda m: f"{m.group(1) or ''}c{n}.{m.group(2)}", s, flags=re.I)
    s = re.sub(r'(?<![\w.])x\.org', f'c{n}.x.org', s)
    s = re.sub(r'(?<![\w.])(10\.(?:5216|4067|9999)/)', rf'\g<1>c{n}.', s)
    s = re.sub(r'([Ss]0718-1876)2019(00020\d{4})', lambda m: f'{m.group(1)}{n:04d}{m.group(2)}', s)
    return s


def fixture_sql():
    parts = []
    for i, case in enumerate(CASES):
        name, locs, regs, exp, exp_arhf = case[:5]
        hidden = case[5] if len(case) > 5 else []
        regs_sql = ', '.join(f"NAMED_STRUCT('doi', {q(d)}, 'url', {q(u)}, 'at', {q(a)})" for d, u, a in regs)
        exp_sql = 'ARRAY(' + ', '.join(q(e) for e in exp) + ')'
        arhf_sql = 'CAST(NULL AS BOOLEAN)' if exp_arhf is None else str(exp_arhf).upper()
        row = (f"SELECT {i} AS n, {q(name)} AS name, ARRAY({', '.join(locs)}) AS locations_hosted_2902, "
               f"ARRAY({', '.join(hidden + [DUMMY])}) AS hidden, ARRAY({regs_sql}) AS regs, {exp_sql} AS expected, {arhf_sql} AS exp_arhf")
        parts.append(rewrite(row, i))
    cases = '\n  UNION ALL '.join(parts)
    helper = (HELPER_SELECT.replace('openalex.works.locations_mapped_curated', 'fx_lmc')
              .replace('openalex.crossref.crossref_deduplicated', 'fx_cr'))
    return f"""-- oxjob 3638 fixture: the helper cell's SELECT, then CreateWorksBase's #3638 fold, relay_records_folded and
-- any_repository_has_fulltext, verbatim from the notebooks, on constructed records
WITH cases AS (
  {cases}
), fx_lmc AS (
  -- the case's work (n * 10 + 1) holds a relay record and the Crossref records of the DOIs registered 'W'; another work
  -- (n * 10 + 2) holds the ones registered 'O'; a DOI registered '-' is in Crossref only
  SELECT n * 10 + 1 AS work_id, CAST(4306402641 AS BIGINT) AS source_id, 'repo' AS provenance, 'oai' AS native_id_namespace,
    CONCAT('oai:case:', n) AS native_id
  FROM cases
  UNION ALL
  SELECT n * 10 + IF(r.at = 'W', 1, 2), CAST(NULL AS BIGINT), 'crossref', 'doi', r.doi
  FROM cases LATERAL VIEW EXPLODE(regs) t AS r WHERE r.at IN ('W', 'O')
), fx_cr AS (
  SELECT r.doi AS native_id, NAMED_STRUCT('primary', NAMED_STRUCT('URL', r.url)) AS resource
  FROM cases LATERAL VIEW EXPLODE(regs) t AS r
), helper AS (
{helper}
), f AS (
  SELECT c.n, c.name, c.expected, c.exp_arhf, c.hidden, c.locations_hosted_2902, c.locations_hosted_2902 AS locations_hosted_3017,
    dpk.work_id, dpk.doi_page_keys
  FROM cases c LEFT JOIN helper dpk ON dpk.work_id = c.n * 10 + 1 AND c.name <> 'no_helper'
), g AS (
  SELECT n, name, expected, exp_arhf, hidden, locations_hosted_2902,
{EXPR.replace('dpk.work_id', 'work_id').replace('dpk.doi_page_keys', 'doi_page_keys')} AS locations_hosted
  FROM f
), h AS (
  SELECT g.*, {FOLD} AS relay_records_folded, CONCAT(locations_hosted_2902, hidden) AS locations_sorted
  FROM g
), s AS (SELECT * FROM h)
SELECT n, name,
  TRANSFORM(locations_hosted, l -> IF(l.provenance = 'crossref', 'J', l.landing_page_url)) AS kept,
  expected,
{ARHF} AS arhf,
  exp_arhf,
  relay_records_folded,
  TRANSFORM(locations_hosted, l -> IF(l.provenance = 'crossref', 'J', l.landing_page_url)) <=> expected
    AND (exp_arhf IS NULL OR exp_arhf = {ARHF.strip()}) AS ok
FROM s ORDER BY n
"""


if __name__ == '__main__':
    if '--sql' in sys.argv:
        print(fixture_sql())
        sys.exit(0)
    test_guards_and_wiring(); test_no_dollar_backreference()
    print(f'relay page fold (#3638): offline checks pass; {len(CASES)} SQL cases (--sql prints the fixture)')
