"""Crossref's own test and demo deposits never become awards or award links (oxjob #2827).

Crossref member 7822 "Test accounts" holds 10.18810, 10.9876, 10.5555 and 10.88888; member 17333 "Society of Psychoceramics",
Crossref's demo member, holds 10.32013 (https://api.crossref.org/members/7822 and /members/17333, 2 Dec 2026). Grant deposits
carry their member, so CreateCrossrefAwards drops them by member. Works tables keep no member, so the work-side readers drop
works on those members' prefixes: CreateCrossrefWorkFunders, CreateBackfillAwards and Nightly Grants' work observations. This
file keeps the three prefix lists equal to the members' prefixes, and checks the prefix rule on edge cases in DuckDB.
"""
import importlib.util
import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
AWARDS = ROOT / 'notebooks/awards'
MEMBERS = ['7822', '17333']
PREFIXES = ['10.18810', '10.9876', '10.5555', '10.88888', '10.32013']   # members 7822 (first four) and 17333
PREFIX_SQL = "regexp_extract(lower(doi), '(10[.][0-9]+)/', 1) IN ('10.18810','10.9876','10.5555','10.88888','10.32013')"


def cells(name):
    return [''.join(c['source']) for c in json.loads((AWARDS / name).read_text())['cells']]


def work_awards():
    sys.path.insert(0, str(AWARDS / 'nightly_grants/lib'))
    spec = importlib.util.spec_from_file_location('work_awards_2827', AWARDS / 'nightly_grants/lib/work_awards.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_grant_deposits_drop_the_two_members():
    src = cells('CreateCrossrefAwards.ipynb')[1]
    assert 'CROSSREF_TEST_MEMBERS = ["7822", "17333"]' in src
    grants = src[src.index('def crossref_grants():'):src.index('@dlt.table(name="crossref_grants_deduplicated")')]
    # a record with no member stays: ~isin alone would turn NULL into a silent drop
    assert '.filter(F.col("member").isNull() | ~F.col("member").isin(CROSSREF_TEST_MEMBERS))' in grants


def test_work_funders_mark_test_works_and_leave_them_out():
    cs = cells('CreateCrossrefWorkFunders.ipynb')
    trap = next(i for i, s in enumerate(cs) if "SET e.disposition='distrusted'" in s)
    test = next(i for i, s in enumerate(cs) if "SET e.disposition='crossref_test'" in s)
    junction = next(i for i, s in enumerate(cs) if 'CREATE OR REPLACE TABLE openalex.awards.crossref_work_funders\n' in s)
    assert (trap + 1, test + 1) == (test, junction)
    assert PREFIX_SQL in ' '.join(cs[test].split())
    assert cs[junction].rstrip().endswith("WHERE disposition NOT IN ('distrusted','crossref_test')")


def test_backfill_leaves_test_works_out():
    src = cells('CreateBackfillAwards.ipynb')[1]
    awards = src[src.index('WITH awards AS ('):src.index('funders AS (')]
    assert 'AND paper_id NOT IN (SELECT id FROM openalex.works.openalex_works' in awards
    assert PREFIX_SQL in ' '.join(awards.split())


def test_nightly_drops_test_works_from_every_leg():
    wa = work_awards()
    assert list(wa.CROSSREF_TEST_PREFIXES) == PREFIXES
    run = Path(wa.__file__).read_text()
    assert "o LEFT ANTI JOIN {r}crossref_test_works t ON t.work_id=o.work_id" in run
    assert "regexp_extract(lower(doi),'(10[.][0-9]+)/',1) IN ({prefixes})" in run


def test_the_three_lists_match():
    found = []
    for text in ('\n'.join(cells('CreateCrossrefWorkFunders.ipynb')), '\n'.join(cells('CreateBackfillAwards.ipynb'))):
        lists = re.findall(r"IN \(('10\.[^)]*)\)", text)
        assert len(lists) == 1, lists
        found.append(re.findall(r"'([^']+)'", lists[0]))
    found.append(list(work_awards().CROSSREF_TEST_PREFIXES))
    assert found == [PREFIXES] * 3


def test_prefix_rule_in_duckdb():
    duckdb = pytest.importorskip('duckdb')
    sqlglot = pytest.importorskip('sqlglot')
    con = duckdb.connect()
    con.execute('CREATE TABLE works (id BIGINT, doi VARCHAR)')
    rows = [(1, 'https://doi.org/10.5555/all-fields-grant-0919'), (2, 'https://doi.org/10.32013/9651ZYO-1'),
            (3, 'https://doi.org/10.88888/x'), (4, 'https://doi.org/10.18810/y'), (5, 'https://doi.org/10.9876/z'),
            (6, 'https://doi.org/10.55551/not-test'), (7, 'https://doi.org/10.1021/10.5555/real-first'),
            (8, 'https://doi.org/10.13003/crossref-real'), (9, None)]
    con.executemany('INSERT INTO works VALUES (?, ?)', rows)
    sql = sqlglot.transpile(f'SELECT id FROM works WHERE {PREFIX_SQL} ORDER BY id', read='spark', write='duckdb')[0]
    assert [r[0] for r in con.execute(sql).fetchall()] == [1, 2, 3, 4, 5]
