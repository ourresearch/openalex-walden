"""oxjob #3361 wave 5: the issue year a journal's own OJS page states for a DOI whose Crossref record states only its online
day (doi_page_issue_dates), the one scan of stored pages it shares with doi_page_ranges (doi_page_tags), and the swap.
Run: python3 notebooks/end2end/tests/test_doi_page_issue_date_rule.py (offline; no Databricks)."""
import datetime, json, re
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent


def cells(name):
    return [''.join(c['source']) for c in json.loads((HERE / name).read_text(encoding='utf-8'))['cells']]


INPUTS = cells('CreateWorksBaseInputs.ipynb')
TABLE = 'CREATE OR REPLACE TABLE openalex.works.'
DATES = next(s for s in INPUTS if TABLE + 'doi_page_issue_dates' in s)
TAGS = next(s for s in INPUTS if TABLE + 'doi_page_tags' in s)
MAIN = next(s for s in cells('CreateWorksBase.ipynb') if 'FROM openalex.works.doi_page_issue_dates' in s)
PICK = 'TRY_CAST(get_highest_priority_value(published_dates, published_dates.published_date) AS DATE)'
YEAR = re.search(r"REGEXP_EXTRACT\(GET\(citation_dates, 0\), '(\^\(19\|20\)\[0-9\]\{2\})', 0\)", DATES).group(1)
D = datetime.date


def issue_year(citation_dates, today=D(2026, 12, 19)):
    """The page CTE: the bare issue year one page states, or None."""
    if len(citation_dates) != 1:
        return None
    m = re.match(YEAR, citation_dates[0])
    return int(m.group(0)) if m and m.group(0) == citation_dates[0] and int(m.group(0)) <= today.year else None


def swap(online, citation_dates, issued, pick, doi='10.1/x', batch=True):
    """The date the main statement serves for a back-catalogue candidate (one Crossref record, online-only)."""
    y = issue_year(citation_dates)
    if y is None or online.year - y < 2 or not batch or pick != online:
        return pick
    suffix = doi.split('/', 1)[1]
    if re.search(r'(^|[^0-9])%d([^0-9]|$)' % online.year, suffix) and not re.search(r'(^|[^0-9])%d([^0-9]|$)' % y, suffix):
        return pick
    return issued if issued and issued.year == y else D(y, 1, 1)


def test_years():
    assert issue_year(['1962']) == 1962
    assert issue_year(['1873']) is None                                   # pre-1900 waits for its own check
    assert issue_year(['2021/10/19']) is None and issue_year(['1962', '2021']) is None and issue_year(['2031']) is None


def test_swap():
    on = D(2021, 10, 19)
    assert swap(on, ['1962'], None, on) == D(1962, 1, 1)                  # Kazan medical journal 43(6), 10.17816/kazmj83355
    assert swap(on, ['1962'], D(1962, 6, 1), on) == D(1962, 6, 1)         # DC.Date.issued in the issue year: the issue's day
    assert swap(on, ['1962'], on, on) == D(1962, 1, 1)                    # issued says the upload day: not the issue's
    assert swap(on, ['2020'], None, on) == on                             # one year: the issue may really be late
    assert swap(on, ['1962'], None, D(1962, 3, 1)) == D(1962, 3, 1)       # the pick is no longer the online day
    assert swap(on, ['1962'], None, on, batch=False) == on                # outside a back catalogue: waits
    assert swap(D(2015, 1, 1), ['1978'], None, D(2015, 1, 1), doi='10.5586/aa.1978.012') == D(1978, 1, 1)
    assert swap(on, ['2018'], None, on, doi='10.3324/haematol.2021.284417') == on  # the DOI names the online year
    assert swap(on, ['1962'], None, on, doi='10.2021/abc.12') == D(1962, 1, 1)         # a year-like prefix names nothing


def test_crossref_record_states_only_the_online_day():
    for part in ["`published-online`.`date-parts` = issued.`date-parts`",
                 "GET(GET(`published-print`.`date-parts`, 0), 0) IS NULL",
                 "(GET(GET(published.`date-parts`, 0), 0) IS NULL OR published.`date-parts` = issued.`date-parts`)",
                 "COALESCE(type, '') <> 'proceedings-article'",
                 "HAVING COUNT(DISTINCT LOWER(native_id)) > 1"]:
        assert part in DATES, part


def test_page_and_journal_guards():
    for part in ["(SIZE(date_page_dois) = 0 OR date_page_dois = ARRAY(doi))",      # the page is this DOI's
                 "NOT COALESCE(j.cr_volume <> j.page_volume, FALSE)",                # volumes agree where both state one
                 "j.online_year - j.issue_year >= 2",
                 "HAVING COUNT(DISTINCT issue_year) >= 3",                           # back catalogues only
                 "HAVING COUNT_IF(YEAR(l.published_date) - p.stated_year <= 1) > 0.1 * COUNT(*)",  # rolling issues, over every record
                 "'10.37896', '10.52783', '10.57030', '10.53555', '10.68089',",     # stolen titles' prefixes
                 "'10.82044', '10.48047', '10.18682')"]:
        assert part in DATES, part


def test_one_scan_keeps_the_range_columns():
    assert TAGS.count('openalex.landing_page.meta_tags') == 2                       # the FROM and the COMMENT
    assert 'landing_page.meta_tags' not in DATES.split('\nAS\n')[1]
    body = TAGS.split('\nAS\n')[1]
    assert 'GROUP BY doi' in body and 'ROW_NUMBER()' not in body and not re.search(r'\bJOIN\b', body)  # one pass, no self-join
    assert ("NAMED_STRUCT('t', COALESCE(-UNIX_MICROS(fetched_at), 9223372036854775807), 'f', ARRAY_JOIN(first_pages, '|'),\n"
            "        'l', ARRAY_JOIN(last_pages, '|'), 'd', ARRAY_JOIN(page_dois, '|'))) FILTER (WHERE has_first_page) AS r") in TAGS
    assert "FILTER (WHERE journal_software AND SIZE(citation_dates) > 0) AS dp" in TAGS
    assert "COALESCE(r.f, ARRAY()) AS first_pages" in TAGS
    at = lambda name: next(i for i, s in enumerate(INPUTS) if TABLE + name in s)
    assert at('doi_page_tags') < at('doi_page_issue_dates')


def test_one_row_per_work_and_a_full_online_day():
    assert 'GROUP BY c.work_id\nHAVING COUNT(DISTINCT c.online_date) = 1' in DATES
    assert "SIZE(GET(`published-online`.`date-parts`, 0)) = 3 AND online_day IS NOT NULL" in DATES
    assert "c.online_day = l.published_date" in DATES
    assert "CONCAT('issn:', NULLIF(LOWER(TRIM(GET(ISSN, 0))), ''))" in DATES       # an empty ISSN never names a journal
    assert "REGEXP_EXTRACT(j.doi, '^[^/]+/(.*)$', 1) RLIKE" in DATES               # the DOI's suffix, not its prefix


def publisher_year(values, today=D(2026, 12, 19)):
    """The publisher half of the page CTE (oxjob #4152): the year one value states, or None."""
    pattern = re.search(r"REGEXP_EXTRACT\(GET\(publisher_dates, 0\), '([^']+)', 1\)", DATES).group(1)
    empty = re.search(r"GET\(publisher_dates, 0\) RLIKE '([^']+)'", DATES).group(1)
    m = re.match(pattern, values[0]) if len(values) == 1 and not re.match(empty, values[0]) else None
    return int(m.group(1)) if m and int(m.group(1)) <= today.year else None


def test_publisher_years():
    assert publisher_year(['1957/01/01']) == 1957                         # 10.1002/bs.3830020303, 'The Concept of Power'
    assert publisher_year(['1955']) == 1955 and publisher_year(['1880/03']) == 1880 and publisher_year(['1871/12/01']) == 1871
    assert publisher_year(['1939/01/12']) == 1939                         # Wiley prints some dates year/day/month: only the year is read
    assert publisher_year(['1728001234']) is None                         # seconds since 1970, not the year 1728
    assert publisher_year(['1970/01/01']) is None and publisher_year(['1970']) == 1970
    assert publisher_year(['1970/01/10']) == 1970 and publisher_year(['1970-01-01T00:00:00Z']) is None
    assert publisher_year(['2010-12-30T00:00:00+01:00']) == 2010 and publisher_year(['2011 - 2012']) is None
    assert publisher_year(['Vol. 60 (2005)']) is None and publisher_year(['2011-2012']) is None and publisher_year(['1957', '1958']) is None


def test_publisher_pages():
    five = "('10.1159', '10.1111', '10.1002', '10.7202', '10.1055')"
    assert TAGS.count("SUBSTRING_INDEX(native_id, '/', 1) IN " + five) == 1 and TAGS.count("SUBSTRING_INDEX(doi, '/', 1) IN " + five) == 1
    assert 'AND NOT journal_software AS publisher_page' in TAGS
    assert 'WHERE SIZE(publisher_dates) > 0 AND SIZE(citation_dates) = 0)' in DATES      # an OJS page decides alone
    assert 'WHERE SIZE(publisher_page_dois) = 0 OR publisher_page_dois = ARRAY(doi)' in DATES
    guard = DATES[DATES.index("AND (j.site = 'ojs' OR ("):DATES.index('-- digitised back catalogues: a journal')]
    for part in ["j.type = 'journal-article'", 'COALESCE(j.issue_print_year, j.issue_year) = j.issue_year',   # never over a print date
                 'j.work_id NOT IN (SELECT work_id FROM openalex.works.backfile_online_pubmed_dates']:
        assert part in guard, part
    for part in ['ON r.site = j.site AND', 'JOIN batches b ON b.site = c.site AND', 'GROUP BY 1, 2, 3 HAVING COUNT(DISTINCT issue_year) >= 3']:
        assert part in DATES, part                                        # the two kinds of page never mix, so the OJS rows stay as they were
    at = lambda name: next(i for i, s in enumerate(INPUTS) if TABLE + name in s)
    assert at('backfile_online_pubmed_dates') < at('doi_page_issue_dates')


def test_main_statement():
    # its row reaches the statement through work_date_fixes, the one join of all the date lookups (oxjob #2856)
    assert MAIN.count("SELECT work_id, 'dpd', online_date, issue_date, CAST(NULL AS INT) FROM openalex.works.doi_page_issue_dates") == 1
    assert "IF(k = 'dpd', NAMED_STRUCT('online_date', a, 'issue_date', b), NULL)) AS dpd" in MAIN
    assert MAIN.count('LEFT JOIN work_date_fixes ON work_date_fixes.fixed_work_id = collect_all_values.work_id') == 1
    assert 'WHEN %s = dpd.online_date\n           THEN dpd.issue_date' % PICK in MAIN
    assert MAIN.index('THEN pid.issue_date') < MAIN.index('THEN dpd.issue_date') < MAIN.index('END AS date_pick')


if __name__ == '__main__':
    for name, f in list(globals().items()):
        if name.startswith('test_'):
            f()
    print('ok')
