#!/usr/bin/env python3
"""Offline checks for oxjob #1161 (ZD 31187): in CreateWorksBase, a Crossref record typed 'journal' on a work that also
holds a Crossref record of the item itself joins crossref_alias_records, so it gives way to the item's record for the
work's DOI, primary location and title (no registration date in the tie-break, title_priority +1), as a Crossref alias
does (#2663). Green Publication deposits 10.53555/jaz.v45i1.3230 (journal-article) and 10.53555//jaz.v45i1.3230
(journal, 'Journal of Advanced Zoology'), and the double slash sorted first. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_crossref_journal_record_rule.py   (also collected by pytest)
"""
import json
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateWorksBase.ipynb'

# Crossref types that are not the item: a journal, issue, volume, proceedings volume, series or component.
NOT_ITEM = ('journal', 'journal-issue', 'journal-volume', 'proceedings', 'proceedings-series',
            'book-series', 'book-set', 'report-series', 'component')
NOT_ITEM_SQL = ("WHERE wr.raw_type NOT IN ('journal', 'journal-issue', 'journal-volume', 'proceedings', 'proceedings-series',\n"
                "        'book-series', 'book-set', 'report-series', 'component')")


def main_sql():
    nb = json.loads(NB.read_text(encoding='utf-8'))
    return next(''.join(c['source']) for c in nb['cells'] if 'crossref_alias_records AS (' in ''.join(c['source']))


def journal_records(records):
    """Python mirror of the branch: records are (work_id, native_id, raw_type) of Crossref DOI records. A 'journal' record
    is listed when its work holds a record whose type is known and not in NOT_ITEM."""
    item_works = {w for w, _, t in records if t is not None and t not in NOT_ITEM}
    return {(w, n) for w, n, t in records if t == 'journal' and w in item_works}


def pick_doi(records, flagged):
    """Mirror of the DOI tie-break among same-priority Crossref records: newest registration first (a flagged record has
    none), then the alphabetically first DOI. records are (native_id, registered)."""
    def key(r):
        n, reg = r
        reg = None if n in flagged else reg
        return (-(reg or 0), n)
    return min(records, key=key)[0]


def test_notebook_carries_branch():
    sql = main_sql()
    branch = sql[sql.index('crossref_alias_records AS ('):sql.index('-- oxjob #1773 (ZD 21970)')]
    assert 'LOWER(TRIM(native_id)) AS doi, raw_type' in sql
    assert 'UNION\n    SELECT jr.provenance, jr.native_id_namespace, jr.native_id, jr.work_id' in branch
    assert "WHERE jr.raw_type = 'journal'" in branch
    assert NOT_ITEM_SQL in branch
    # the alias plumbing the branch relies on is still there
    assert "CASE WHEN a.provenance = 'crossref' AND cra.native_id IS NULL THEN a.created_date END AS cr_registered" in sql
    assert '+ IF(is_crossref_alias, 1, 0) AS title_priority' in sql


def test_mirror_on_made_up_works():
    recs = [
        (1, '10.53555//jaz.v45i1.3230', 'journal'), (1, '10.53555/jaz.v45i1.3230', 'journal-article'),  # the ticket's pair
        (2, '10.1234/journal', 'journal'), (2, '10.1234/journal.2020.1', 'journal-issue'),  # an issue is not the item
        (3, '10.1234/only-journal', 'journal'),  # alone: nothing to give way to
        (4, '10.1234/j', 'journal'), (4, '10.1234/x', None),  # unknown type is not counted as the item
        (5, '10.1234/k', 'journal'), (5, '10.1234/k.ch1', 'book-chapter'),
    ]
    assert journal_records(recs) == {(1, '10.53555//jaz.v45i1.3230'), (5, '10.1234/k')}
    pair = [('10.53555//jaz.v45i1.3230', 20240125), ('10.53555/jaz.v45i1.3230', 20240125)]
    assert pick_doi(pair, set()) == '10.53555//jaz.v45i1.3230'  # before: the double slash sorts first
    assert pick_doi(pair, {'10.53555//jaz.v45i1.3230'}) == '10.53555/jaz.v45i1.3230'  # after


if __name__ == '__main__':
    test_notebook_carries_branch()
    test_mirror_on_made_up_works()
    print('ok: notebook branch in place; 2 of 5 made-up works flag their journal record; the ticket pair picks the item DOI')
