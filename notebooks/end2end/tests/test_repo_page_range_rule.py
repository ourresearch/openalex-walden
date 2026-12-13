#!/usr/bin/env python3
"""Offline checks for oxjob #3361: a work no record gives a page takes the range the landing pages of its repository
records state in their citation_firstpage / citation_lastpage meta tags (CreateWorksBaseInputs cells
openalex.works.repo_page_tags and repo_page_ranges), fill-only in the main statement's biblio. No warehouse, no network.

The SQL regexes are read from the notebook itself and run here with Python's re, so the cells and these checks can't
drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_repo_page_range_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NBS = [Path(__file__).resolve().parents[1] / f for f in
       ('CreateWorksBaseInputs.ipynb', 'CreateWorksBaseBylines.ipynb', 'CreateWorksBase.ipynb')]
CELLS = [''.join(c['source']) for nb in NBS for c in json.loads(nb.read_text())['cells']]
TAGS = next(c for c in CELLS if 'CREATE OR REPLACE TABLE openalex.works.repo_page_tags' in c)
VOLUMES = next(c for c in CELLS if 'CREATE OR REPLACE TABLE openalex.works.repo_page_volumes' in c)
RANGES = next(c for c in CELLS if 'CREATE OR REPLACE TABLE openalex.works.repo_page_ranges' in c)
MAIN = next(c for c in CELLS if 'CREATE OR REPLACE TABLE openalex.works.openalex_works_base' in c
            or 'LEFT JOIN openalex.works.crossref_article_numbers crn' in c)


def py(rx):
    """A SQL string literal's regex in Python's syntax."""
    return re.sub(r'\\x\{([0-9A-Fa-f]{4})\}', lambda m: '\\u' + m.group(1), rx.replace('\\\\', '\\'))


LITS = [py(x) for x in re.findall(r"(?:REGEXP_EXTRACT|RLIKE)\(?[^']*'((?:[^'\\]|\\.)*)'", RANGES)]
NUM = next(r for r in LITS if r == '^0*[1-9][0-9]{0,5}')
WHOLE = next(r for r in LITS if r.startswith('^0*[1-9][0-9]{0,5} ?['))
LAST_OF_WHOLE = next(r for r in LITS if r.startswith('[-') and r.endswith('([0-9]+)'))
FIELD_RANGE = next(r for r in LITS if r.startswith('([0-9]+)\\s*['))


def full(rx, s):
    m = re.search(rx, s) if s is not None else None
    return bool(m) and m.group(0) == s


def page(first, last, field=None, ojs=False):
    """(first_page, last_page) one page states, or None (the typed, numbered and parsed CTEs). first and last are the
    page's one value each (last None: no tag)."""
    software = ojs or field is not None
    whole = (last is None or last == first) and full(WHOLE, first)
    if full(NUM, first):
        f, l = int(first), int(last) if full(NUM, last) else None
    elif whole:
        f, l = int(re.match('^([0-9]+)', first).group(1)), int(re.search(LAST_OF_WHOLE, first).group(1))
    else:
        return None
    if l is None or not f <= l <= f + 500 or not (f > 1 or software):
        return None
    m = re.search(FIELD_RANGE, field or '')
    if l == f and software and not whole and not (m and int(m.group(1)) == int(m.group(2)) == f):
        l = None
    return f, l


def work(statements):
    """The final SELECT: every page that states any gives one first page, and no two give different last pages."""
    said = [s for s in statements if s]
    firsts, lasts = {f for f, _ in said}, {l for _, l in said if l is not None}
    return (firsts.pop(), lasts.pop() if lasts else None) if len(firsts) == 1 and len(lasts) <= 1 else None


def test_plain_ranges():
    assert page('31', '34', '31-34', ojs=True) == (31, 34)              # W2988549123
    assert page('50143', '50162') == (50143, 50162)                      # W4400292786, proceedings.mlr.press
    assert page('0091', '0099') == (91, 99)
    assert page('429-431', None) == (429, 431)
    assert page('253\u2013275', '253\u2013275', '253\u2013275', ojs=True) == (253, 275)


def test_not_a_range():
    for f, l in [('0', '295'), ('147', '61'), ('1193', '11920'), ('e27801', 'e27801'), ('S213', 'S213'), ('XI', 'XII'),
                 ('4319-4320-4321', None), ('12', 'e15'), ('2200860', None), ('Epub', 'Epub')]:
        assert page(f, l) is None, (f, l)


def test_lone_start_page():
    # OJS prints a lone start page as the last page too: start known, end unknown (Jason, 4 Dec 2026, #2859)
    assert page('37', '37', 'Pag. 37', ojs=True) == (37, None)
    assert page('646', '646', None, ojs=True) == (646, None)
    assert page('525', '525', '525-525', ojs=True) == (525, 525)
    assert page('2', '2', '2 - 2', ojs=True) == (2, 2)
    assert page('17-17', None, None, ojs=True) == (17, 17)
    assert page('25', '25', '25-30', ojs=True) == (25, None)             # a field that names another range confirms nothing
    # Persee states a one-page article
    assert page('319', '319') == (319, 319)
    # no last-page tag: Neliti prints an id, HAL a thesis's page count
    assert page('744660', None) is None and page('255', None) is None


def test_range_from_page_one_needs_journal_software():
    assert page('1', '10', '1-10', ojs=True) == (1, 10)
    assert page('1', '10', '1-10') == (1, 10)                            # DergiPark prints the raw field
    assert page('1', '12') is None                                       # DOAJ, IRIS: the length of the file
    assert page('1', '1') is None


def test_work_agreement():
    assert work([(16, 26), (16, 26)]) == (16, 26)
    assert work([(16, 26), None]) == (16, 26)
    assert work([(16, None), (16, 26)]) == (16, 26)
    assert work([(37, 54), (34, 50)]) is None                            # W2738879263
    assert work([(265, 270), (265, 272)]) is None                        # W7234691079
    assert work([None]) is None


def test_volumes_read_the_same_rows():
    assert "LOWER(x) LIKE '%citation_volume%') AS has_volume_tag" in TAGS
    assert 'WHERE has_volume_tag' in VOLUMES and 'FROM openalex.landing_page.meta_tags' not in VOLUMES


def test_shared_ids_need_the_title():
    """Shared record ids are found as in repo_page_volumes, but a page under one counts only with the record's own title:
    on the host alone its first page was right 40% of the time (5,552 works beside a record's own page, 12 Dec 2026)."""
    for part in ['RANK() OVER (PARTITION BY p.pmh_id ORDER BY p.fetched_at DESC) AS rn',
                 'WHERE l.work_id IS NOT NULL AND (c.rn = 1 OR c.shared)',
                 "COUNT(DISTINCT NULLIF(LEFT(title_key, 40), '')) > 1 AS shared"]:
        assert part in VOLUMES and part in RANGES, part
    assert 'ARRAYS_OVERLAP' not in RANGES and 'title_key = rec_title_key' in RANGES


def test_two_values_on_one_page_state_nothing():
    assert 'SIZE(first_pages) = 1 AND SIZE(last_pages) < 2 AS one_value' in RANGES
    assert 'COALESCE(one_value AND last_page BETWEEN first_page AND first_page + 500' in RANGES
    # ... and the page still takes part in the newest-page ranking, so it hides the older ones
    assert 'WHERE SIZE(first_pages) > 0\n' in RANGES


def test_curations_win():
    assert "ARRAY_CONTAINS(curated_fields, 'biblio.first_page') OR ARRAY_CONTAINS(curated_fields, 'biblio.last_page')" in RANGES


def test_main_statement_fills_only():
    assert 'LEFT JOIN openalex.works.repo_page_ranges rpg ON rpg.work_id = s.id' in MAIN
    assert ('COALESCE(s.first_page, IF(s.last_page IS NULL, COALESCE(crn.article_number, s.repo_cited_pages.first_page, '
            'IF(s.repo_cited_pages IS NULL, COALESCE(rpg.first_page, dpg.first_page), NULL)), NULL)) AS first_page') in MAIN
    assert 'IF(s.repo_cited_pages IS NULL, IF(rpg.first_page IS NULL, dpg.last_page, rpg.last_page), s.repo_cited_pages.last_page), NULL)' in MAIN
    order = [CELLS.index(c) for c in (TAGS, VOLUMES, RANGES, MAIN)]
    assert order == sorted(order)


def test_no_dollar_in_sql():
    # oxjob #1932: a job run blanks $1 / $name in notebook SQL
    assert '$' not in TAGS + VOLUMES + RANGES


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
