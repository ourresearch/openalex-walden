#!/usr/bin/env python3
"""Offline checks for oxjob #1773 (ZD 21970): CreateWorksBase reads an Infoscience (EPFL) repository copy open when its
record number's newest stored record reads open under either OAI id (oai:infoscience.epfl.ch:<n> or
oai:infoscience.tind.io:<n>). The record set is a CTE in the main statement (infoscience_open_records), so no table is
written. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_infoscience_open_records_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateWorksBase.ipynb'

# The SQL exactly as the notebook must carry it (Python mirrors below; Java and Python regex agree on this subset).
ID_RLIKE = "'^oai:infoscience[.](epfl[.]ch|tind[.]io):[0-9]+$'"
NUMBER_SQL = "REGEXP_EXTRACT(native_id, ':([0-9]+)$', 1)"
NEWEST_SQL = "MAX_BY(is_oa, STRUCT(updated_date, ingested_at)) AS newest_is_oa"
ENDPOINT_SQL = "WHERE endpoint_id = '7760ae59248d04d82fd'"
WHEN_SQL = ("WHEN is_open_infoscience_copy AND NOT COALESCE(array_contains(curated_fields, 'is_oa'), FALSE) "
            "THEN TRUE -- oxjob #1773")


def record_number(native_id):
    """Python mirror of the join key: the plain record number of an Infoscience OAI id, else None (NULL joins nothing)."""
    if not re.search(r'^oai:infoscience[.](epfl[.]ch|tind[.]io):[0-9]+$', native_id):
        return None
    return re.search(r':([0-9]+)$', native_id).group(1)


def open_records(rows):
    """Python mirror of the CTE: rows are (native_id, updated_date, ingested_at, is_oa) of the EPFL endpoint; a record
    number is in the set when its newest row (by updated_date, then ingested_at), under either id, reads open."""
    newest = {}
    for native_id, updated, ingested, is_oa in rows:
        n = record_number(native_id)
        if n is None:
            continue
        if n not in newest or (updated, ingested) > newest[n][0]:
            newest[n] = ((updated, ingested), is_oa)
    return {n for n, (_, is_oa) in newest.items() if is_oa}


def test_python_mirror():
    assert record_number('oai:infoscience.epfl.ch:305972') == '305972'
    assert record_number('oai:infoscience.tind.io:305972') == '305972'
    assert record_number('oai:infoscience.epfl.ch:20.500.14299/123') is None   # handle ids: another numbering
    assert record_number('oai:infoscience.epfl.ch:') is None
    assert record_number('oai:www.zora.uzh.ch:20.500.14742/1') is None
    rows = [
        # the stale epfl.ch id is closed, the newer tind.io delivery of the same record is open: open
        ('oai:infoscience.epfl.ch:1', '2024-01-01', '2024-01-02T00:00', False),
        ('oai:infoscience.tind.io:1', '2025-06-01', '2025-06-02T00:00', True),
        # EPFL took the record out of fulltext-public: the newer closed row wins, so the rule does not open it
        ('oai:infoscience.epfl.ch:2', '2024-01-01', '2024-01-02T00:00', True),
        ('oai:infoscience.tind.io:2', '2025-06-01', '2025-06-02T00:00', False),
        # same date: the later ingest decides
        ('oai:infoscience.tind.io:3', '2025-06-01', '2025-06-02T00:00', False),
        ('oai:infoscience.epfl.ch:3', '2025-06-01', '2025-06-03T00:00', True),
        # one id only, closed: not in the set
        ('oai:infoscience.epfl.ch:4', '2025-06-01', '2025-06-02T00:00', False),
        # a handle id never counts
        ('oai:infoscience.epfl.ch:20.500.14299/5', '2025-06-01', '2025-06-02T00:00', True),
    ]
    assert open_records(rows) == {'1', '3'}


def test_notebook_carries_the_rule():
    nb = json.loads(NB.read_text())
    sql = '\n'.join(''.join(c['source']) for c in nb['cells'])
    cte = sql[sql.index('  infoscience_open_records AS ('):sql.index('  base AS (')]
    assert ENDPOINT_SQL in cte and ID_RLIKE in cte and NUMBER_SQL in cte and NEWEST_SQL in cte, \
        'CTE changed: update the constants and open_records() together'
    assert 'GROUP BY 1' in cte and 'WHERE newest_is_oa' in cte, 'one row per record number, open ones only'
    # inline, never a table written (the push gate holds a new production table)
    assert not re.search(r'(?i)CREATE\s+(OR\s+REPLACE\s+)?TABLE\s+\S*infoscience_open_records', sql)
    # the join: repository copies only, the same id shape and key
    assert 'LEFT JOIN infoscience_open_records ir' in sql
    assert ("WHEN lm.provenance IN ('repo', 'repo_backfill')\n                  AND lm.native_id RLIKE " + ID_RLIKE) in sql
    assert "THEN REGEXP_EXTRACT(lm.native_id, ':([0-9]+)$', 1)" in sql
    assert 'ir.record_number IS NOT NULL AS is_open_infoscience_copy' in sql
    assert 'BROADCAST(ir)' in sql
    assert 'is_embargoed_pmc_copy, is_open_infoscience_copy, language' in sql, 'must be in the outer EXCEPT list'
    # the WHEN: a curated is_oa wins, and it comes after every closing WHEN, last before ELSE is_oa
    case = sql[sql.index("WHEN is_researchgate_copy AND NOT COALESCE(array_contains(curated_fields, 'is_oa'), FALSE)"):]
    case = case[:case.index('END AS is_oa,')]
    lines = [ln.strip() for ln in case.strip().splitlines()]
    assert lines[-1] == 'ELSE is_oa' and lines[-2] == WHEN_SQL, lines[-3:]
    assert sum(ln.endswith('THEN FALSE') or 'THEN FALSE --' in ln for ln in lines[:-2]) >= 7, 'closing WHENs come first'
    # the job run blanks '$1' and friends in notebook SQL (oxjob #1932): the rule must use none
    assert not re.search(r'\$[0-9A-Za-z_{]', cte + ID_RLIKE + NUMBER_SQL)


if __name__ == '__main__':
    test_python_mirror()
    test_notebook_carries_the_rule()
    print('ok')
