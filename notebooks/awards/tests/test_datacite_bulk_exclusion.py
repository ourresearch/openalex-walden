"""The DataCite reader's bulk-tag exclusion (oxjob #478, scoped 4 Dec).

One repository, the NIFS data repository (DOI prefix 10.57451), tags every deposit with the National Institute for Fusion
Science, the National Institutes of Natural Science and JSPS. NIFS and NINS are excluded everywhere; JSPS only on that
repository's deposits, so JSPS grants deposited elsewhere (Zenodo, figshare, Dryad...) are kept. The test runs the notebook's own
`excluded` expression on DuckDB.
"""
import json
import pathlib
import re

import duckdb
import sqlglot

ROOT = pathlib.Path(__file__).resolve().parents[3]
CELL = next(''.join(c['source']) for c in json.loads((ROOT / 'notebooks/awards/CreateDataCiteWorkFunders.ipynb').read_text())['cells']
            if 'AS excluded' in ''.join(c['source']))
EXPR = re.search(r'f\.merge_into_id IS NULL AS funder_served,\n(.*?) AS excluded,', CELL, re.S).group(1)

JSPS_NAME, JSPS = 'Japan Society for the Promotion of Science (JSPS)', 'Japan Society for the Promotion of Science'
NIFS, NINS = 'National Institute for Fusion Science', 'National Institutes of Natural Science'
ROWS = [  # funder_name as deposited, the resolved funder's display name, the deposit's DOI, excluded?
    (JSPS_NAME, JSPS, '10.57451/lhd.a.cxsmap7_nustar.101329.1', True),    # the bulk repository's JSPS tag
    (JSPS, JSPS, '10.57451/lhd.s.101329', True),                          # resolved to JSPS from another spelling
    (JSPS, JSPS, '10.5061/dryad.fn2z34tpt', False),                       # a Dryad deposit's KAKENHI grant
    (JSPS_NAME, None, '10.5281/zenodo.12660591', False),                  # unresolved, not the bulk repository
    (NIFS, NIFS, '10.5281/zenodo.1', True),                               # NIFS and NINS: everywhere
    (NINS, None, '10.57451/x.1', True),
    ('National Science Foundation', 'National Science Foundation', '10.57451/x.2', False),
    (None, None, None, False),
]


def test_jsps_is_excluded_only_on_the_bulk_repository_and_nifs_nins_everywhere():
    sql = sqlglot.transpile(f'SELECT id, {EXPR} AS excluded FROM t r JOIN t f USING (id) ORDER BY id', read='databricks', write='duckdb')[0]
    con = duckdb.connect()
    con.execute('CREATE TABLE t (id INT, funder_name VARCHAR, display_name VARCHAR, native_id VARCHAR)')
    con.executemany('INSERT INTO t VALUES (?, ?, ?, ?)', [(i, n, d, doi) for i, (n, d, doi, _) in enumerate(ROWS)])
    assert [x for _, x in con.execute(sql).fetchall()] == [want for *_, want in ROWS]
