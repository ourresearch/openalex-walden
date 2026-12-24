"""oxjob #3953: padded_year_doi_dates reads a book record's 31 December as the bare year, exactly where Crossref.py (oxjob
#3644) does, and only a DOI Crossref still keeps gives such a work its day.
Run: python3 notebooks/end2end/tests/test_padded_year_end_rule.py (offline; no Databricks)."""
import json, re
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
CELL = next(s for s in (''.join(c['source']) for c in json.loads((HERE / 'CreateWorksBaseInputs.ipynb').read_text(encoding='utf-8'))['cells'])
            if 'CREATE OR REPLACE TABLE openalex.works.padded_year_doi_dates' in s)
SQL = CELL[CELL.index('CREATE OR REPLACE TABLE'):]


def types(text):
    return sorted(re.findall(r"'([a-z-]+)'", text))


def test_same_book_types_everywhere():
    crossref = (HERE.parent / 'ingest' / 'Crossref.py').read_text(encoding='utf-8')
    want = types(re.search(r'BOOK_TYPES_SQL = \((.*?)\)"\)', crossref, re.S).group(1))
    assert len(want) == 10, want
    assert types(re.search(r'raw_type IN \((.*?)\)', SQL, re.S).group(1)) == want
    precision = (HERE / 'CreateWorkDatePrecision.sql').read_text(encoding='utf-8')
    found = re.findall(r"CASE WHEN \(raw_type IN \((.*?)\)", precision)
    assert found and all(types(f) == want for f in found)


def test_guards():
    assert 'x.p >= 3 AND MONTH(x.d) = 12 AND DAY(x.d) = 31' in SQL and "TRUNC(x.d, 'YEAR')" in SQL
    # a 31 December is no second padded year (W7726235), and is marked wherever the plain bare-year test would have dropped it
    assert 'COUNT(DISTINCT CASE WHEN NOT p.from_year_end THEN p.padded_date END) AS n_padded' in SQL and 'WHERE n_padded <= 1' in SQL
    assert 'EXISTS(pd_stated, x -> x.d IS NOT NULL AND x.p >= 2 AND YEAR(x.d) = YEAR(y1)) AS from_year_end' in SQL
    assert 'YEAR(d) = YEAR(padded_date) AND d > padded_date' in SQL         # no year changes, never earlier
    assert 'AND NOT EXISTS(rec_dates, d -> d <= padded_date)' in SQL        # a retired DOI's date still blocks
    assert 'NOT r.is_retired' in SQL and 'pw.has_datacite = 0 AND pw.year_end_date = pw.padded_date THEN pw.cr_live_dates' in SQL


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn(); print('ok', name)
