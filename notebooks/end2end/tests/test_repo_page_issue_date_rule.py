"""oxjob #3361 wave 2: the issue year a journal's own page states, and the one swap that uses it (repo_page_issue_dates).
Run: python3 notebooks/end2end/tests/test_repo_page_issue_date_rule.py (offline; no Databricks)."""
import datetime, json, re
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent


def cells(name):
    return [''.join(c['source']) for c in json.loads((HERE / name).read_text(encoding='utf-8'))['cells']]


INPUTS = cells('CreateWorksBaseInputs.ipynb')
TABLE = 'CREATE OR REPLACE TABLE openalex.works.'
DATES = next(s for s in INPUTS if TABLE + 'repo_page_issue_dates' in s)
TAGS = next(s for s in INPUTS if TABLE + 'repo_page_tags' in s)
RANGES = next(s for s in INPUTS if TABLE + 'repo_page_ranges' in s)
MAIN = next(s for s in cells('CreateWorksBase.ipynb') if 'FROM openalex.works.repo_page_issue_dates' in s)
YEAR = next(r for r in re.findall(r"REGEXP_EXTRACT\(GET\(citation_dates, 0\), '([^']+)', 0\)", DATES) if '|20' in r)
PICK = 'TRY_CAST(get_highest_priority_value(published_dates, published_dates.published_date) AS DATE)'


def issue_year(citation_dates):
    """The pages CTE: the issue year one page states, or None."""
    if len(citation_dates) != 1:
        return None
    m = re.match(YEAR, citation_dates[0])
    return int(m.group(0)) if m and m.group(0) == citation_dates[0] else None


def swap(pages, pick, registry=False):
    """The date the main statement serves. pages: (record's upload date, citation_date values, DC.Date.issued or None)."""
    years = [issue_year(p[1]) for p in pages]
    upload = min(p[0].year for p in pages)
    if registry or None in years or len(set(years)) != 1 or upload - years[0] < 2 or pick.year != upload:
        return pick
    days = [p[2] for p in pages if p[2] and p[2].year == years[0]]
    return min(days) if days else datetime.date(years[0], 1, 1)


D = datetime.date


def test_years():
    assert issue_year(['1961']) == 1961
    assert issue_year(['2024/03/01']) is None and issue_year(['2024-03-01']) is None
    assert issue_year(['1961', '2024']) is None and issue_year(['0000']) is None and issue_year(['19612']) is None


def test_swap():
    up = D(2024, 5, 2)
    assert swap([(up, ['1961'], None)], up) == D(1961, 1, 1)
    assert swap([(up, ['1961'], D(1961, 3, 1))], up) == D(1961, 3, 1)
    assert swap([(up, ['1961'], up)], up) == D(1961, 1, 1)                  # issued says the upload day: not the issue's
    assert swap([(up, ['2023'], None)], up) == up                           # one year: the issue may really be late
    assert swap([(up, ['1961'], None)], up, registry=True) == up            # a registry record keeps its date
    assert swap([(up, ['1961'], None)], D(1990, 1, 1)) == D(1990, 1, 1)     # another copy dates it to another year
    assert swap([(up, ['1961'], None), (up, ['1962'], None)], up) == up     # two pages disagree
    assert swap([(up, ['1961'], None), (up, ['2024/05/02'], None)], up) == up


def rolling(uploads, year):
    """The rolling CTE: an issue the journal keeps adding new articles to (uploads: each article's upload year)."""
    late = {u for u in uploads if u - year >= 2}
    return sum(u - year <= 1 for u in uploads) > 0.1 * len(uploads) and len(late) >= 2


def test_rolling_issues_are_left_out():
    assert rolling([2018] * 16 + [2021, 2023], 2018)
    assert not rolling([2018] * 16 + [2021] * 4, 2018)               # one late batch
    assert not rolling([2019, 2020, 2021], 1975)                     # a back issue put up over several years
    for part in ['HAVING COUNT_IF(upload_year - stated_year <= 1) > 0.1 * COUNT(*)',
                 'COUNT(DISTINCT CASE WHEN upload_year - stated_year >= 2 THEN upload_year END) >= 2']:
        assert part in DATES, part


def test_rule_in_cell():
    for part in ["c.is_ojs OR (c.has_submitted AND COALESCE(l.landing_page_url, '') LIKE '%/article/view/%') AS journal_software",
                 'WHERE o.rn = 1 AND o.journal_software', 'IF(r.host IS NULL, o.issue_year, NULL) AS issue_year',
                 '<= YEAR(CURRENT_DATE())',
                 "REGEXP_EXTRACT(dc_issued, '^[0-9]{4}-[0-9]{2}-[0-9]{2}', 0)",
                 'WHERE l.work_id IS NOT NULL AND l.published_date IS NOT NULL AND (c.rn = 1 OR c.shared)',
                 'OR (LEAST(LENGTH(title_key), LENGTH(rec_title_key)) >= 15 AND (',
                 'HAVING COUNT(*) = COUNT(issue_year) AND COUNT(DISTINCT issue_year) = 1 AND MIN(upload_year) - MIN(issue_year) >= 2',
                 'COALESCE(p.issue_day, MAKE_DATE(p.issue_year, 1, 1)) AS issue_date',
                 "provenance IN (/*DOI_RA*/ 'crossref', 'datacite', 'medra', 'kisti', 'op', 'airiti', 'pubmed')"]:
        assert part in DATES, part
    for col in ['AS citation_dates', 'AS dc_issued', 'AS dc_submitted']:
        assert col in TAGS, col
    assert [i for i, s in enumerate(INPUTS) if s is TAGS][0] < [i for i, s in enumerate(INPUTS) if s is DATES][0]


def test_main_statement():
    assert f'WHEN YEAR({PICK}) = pid.upload_year\n           THEN pid.issue_date' in MAIN
    assert MAIN.index('THEN bod.pubmed_date') < MAIN.index('THEN pid.issue_date')     # last of the swaps
    # its row reaches the statement through work_date_fixes, the one join of all the date lookups (oxjob #2856)
    assert MAIN.count("SELECT work_id, 'pid', CAST(NULL AS DATE), issue_date, upload_year FROM openalex.works.repo_page_issue_dates") == 1
    assert "IF(k = 'pid', NAMED_STRUCT('upload_year', y, 'issue_date', b), NULL)) AS pid" in MAIN
    assert MAIN.count('LEFT JOIN work_date_fixes ON work_date_fixes.fixed_work_id = collect_all_values.work_id') == 1


def test_no_dollar_in_sql():
    assert '$' not in DATES and '$' not in TAGS


if __name__ == '__main__':
    for k, f in list(globals().items()):
        if k.startswith('test_'):
            f(); print('ok', k)
