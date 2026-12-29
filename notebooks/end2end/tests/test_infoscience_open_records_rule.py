#!/usr/bin/env python3
"""Offline checks for oxjob #1773 (ZD 21970): CreateWorksBase reads an Infoscience (EPFL) repository copy open when its
record number's newest stored record reads open under either OAI id (oai:infoscience.epfl.ch:<n> or
oai:infoscience.tind.io:<n>), or when openalex.works.infoscience_open_evidence holds open evidence for it (EPFL's COAR
label or a PDF we fetched) newer than its newest stored record. The record set is a CTE in the main statement
(infoscience_open_records), so no table is written. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_infoscience_open_records_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateWorksBase.ipynb'

# The SQL exactly as the notebook must carry it (Python mirrors below; Java and Python regex agree on this subset).
ID_RLIKE = "'^oai:infoscience[.](epfl[.]ch|tind[.]io):[0-9]+$'"
NUMBER_SQL = "REGEXP_EXTRACT(native_id, ':([0-9]+)$', 1)"
REPO_ROW_SQL = "AS record_number, is_oa AS is_open,\n               updated_date AS d, ingested_at AS ing"
EVIDENCE_SQL = ("SELECT record_number, TRUE, seen_on, CAST(seen_on AS TIMESTAMP)\n"
                "        FROM openalex.works.infoscience_open_evidence")
NEWEST_SQL = "MAX_BY(is_open, STRUCT(d, ing)) AS newest_is_open"
ENDPOINT_SQL = "WHERE endpoint_id = '7760ae59248d04d82fd'"
WHEN_SQL = ("WHEN is_open_infoscience_copy AND NOT COALESCE(array_contains(curated_fields, 'is_oa'), FALSE) "
            "THEN TRUE -- oxjob #1773")


def record_number(native_id):
    """Python mirror of the join key: the plain record number of an Infoscience OAI id, else None (NULL joins nothing)."""
    if not re.search(r'^oai:infoscience[.](epfl[.]ch|tind[.]io):[0-9]+$', native_id):
        return None
    return re.search(r':([0-9]+)$', native_id).group(1)


def open_records(rows, evidence=()):
    """Python mirror of the CTE: rows are (native_id, updated_date, ingested_at, is_oa) of the EPFL endpoint, evidence is
    (record_number, seen_on) of infoscience_open_evidence, each an open row dated seen_on at midnight. A record number is
    in the set when its newest row (by date, then ingest time), under either id or from the evidence, reads open."""
    newest = {}
    keyed = [(record_number(native_id), updated, ingested, is_oa) for native_id, updated, ingested, is_oa in rows]
    keyed += [(n, seen_on, seen_on + 'T00:00', True) for n, seen_on in evidence]
    for n, updated, ingested, is_oa in keyed:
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
    evidence = [
        ('4', '2026-11-30'),   # EPFL's COAR label, newer than the closed delivery of 2025-06-01: open
        ('6', '2026-11-30'),   # but EPFL sent record 6 closed after that: the newer closed delivery wins
        ('7', '2026-12-16'),   # a PDF we fetched, for a record in no repo_works row: open
        ('1', '2026-11-30'),   # already open: still one record number
    ]
    rows += [('oai:infoscience.tind.io:6', '2026-12-10', '2026-12-11T00:00', False)]
    assert open_records(rows, evidence) == {'1', '3', '4', '7'}
    # a delivery on the evidence's own date but ingested later wins over it (midnight)
    assert open_records([('oai:infoscience.epfl.ch:8', '2026-11-30', '2026-11-30T09:00', False)],
                        [('8', '2026-11-30')]) == set()


def test_notebook_carries_the_rule():
    nb = json.loads(NB.read_text())
    sql = '\n'.join(''.join(c['source']) for c in nb['cells'])
    cte = sql[sql.index('  infoscience_open_records AS ('):sql.index('  base AS (')]
    assert ENDPOINT_SQL in cte and ID_RLIKE in cte and NUMBER_SQL in cte and NEWEST_SQL in cte, \
        'CTE changed: update the constants and open_records() together'
    assert (NUMBER_SQL + ' ' + REPO_ROW_SQL) in cte, 'repo_works rows: record number, own is_oa, date, ingest time'
    assert ('UNION ALL\n        ' + EVIDENCE_SQL) in cte, 'the evidence rows: open, dated seen_on, in the same newest-wins'
    assert 'GROUP BY 1' in cte and 'WHERE newest_is_open' in cte, 'one row per record number, open ones only'
    # inline, never a table written (the push gate holds a new production table); the evidence table is only read here
    assert not re.search(r'(?i)CREATE\s+(OR\s+REPLACE\s+)?TABLE\s+\S*infoscience_open_(records|evidence)', sql)
    reads = 'FROM openalex.works.infoscience_open_evidence'
    assert sql.count(reads) == 1 and cte.count(reads) == 1, 'the evidence table is read in the CTE only'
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
