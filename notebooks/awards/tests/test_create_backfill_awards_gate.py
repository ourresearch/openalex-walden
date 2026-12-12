"""Create Backfill Awards' size gate (oxjob #2205): a hand run can't quietly withdraw thousands of grants.

The job has no schedule. It rebuilds raw's whole crossref_work.grants slice from the frozen legacy snapshot, DELETE then INSERT.
On 3 Dec an unsized run carried the snapshot's 22 Nov funder corrections into raw and would have withdrawn 62,553 grants. The
cell now builds the rows it writes as a view, fails closed before the DELETE when more than 5,000 of raw's (funder, number) keys
would not come back (the same number as Nightly Grants' gone_fuse), and inserts that view. Contract tests, offline.
"""
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
BACKFILL = ROOT / 'notebooks/awards/CreateBackfillAwards.ipynb'


def write_cell():
    cells = [''.join(c['source']) for c in json.loads(BACKFILL.read_text())['cells']]
    found = [c for c in cells if 'INSERT INTO openalex.awards.openalex_awards_raw' in c]
    assert len(found) == 1
    return found[0]


def code(text):
    return ' '.join(' '.join(l for l in text.splitlines() if not l.strip().startswith('--')).split())


def gate_at(c):
    return re.search(r'SELECT CASE WHEN gone > \d+ THEN raise_error\(', c).start()


def test_the_gate_runs_before_the_delete():
    c = code(write_cell())
    view = c.index('CREATE OR REPLACE TEMP VIEW backfill_raw_next AS SELECT')
    gate = gate_at(c)
    delete = c.index('DELETE FROM openalex.awards.openalex_awards_raw')
    insert = c.index('INSERT INTO openalex.awards.openalex_awards_raw')
    assert view < gate < delete < insert
    assert c.count('DELETE FROM') == 1 and c.count('INSERT INTO') == 1


def test_the_gate_and_the_insert_read_one_view():
    c = code(write_cell())
    assert c.endswith('INSERT INTO openalex.awards.openalex_awards_raw SELECT * FROM backfill_raw_next;')
    # the guards stay inside the view (the #690 verdict guard and the ERC call-code guard)
    view = c[c.index('CREATE OR REPLACE TEMP VIEW backfill_raw_next'):gate_at(c)]
    assert "WHERE COALESCE(g.decision, 'mint') <> 'suppress'" in view
    assert 'AND NOT (coalesce(f.display_name' in view
    assert 'FROM openalex.awards.backfill_awards b' in view


def test_gone_counts_raws_keys_the_run_would_not_write_back():
    c = code(write_cell())
    assert ("SELECT funder_id, lower(funder_award_id) FROM openalex.awards.openalex_awards_raw "
            "WHERE provenance = 'crossref_work.grants' AND priority IN (0, 2) "
            "EXCEPT SELECT funder_id, lower(funder_award_id) FROM backfill_raw_next") in c
    # the gate's slice is the slice the DELETE removes
    assert c.count("WHERE provenance = 'crossref_work.grants' AND priority IN (0, 2)") == 2


def test_the_fuse_is_5000_and_the_message_says_so():
    # the gate's own number: it counts raw keys leaving this slice, not Nightly's withdrawn grants, so it is pinned here rather
    # than read from Nightly's config (raising Nightly's fuse for one night must not move this one)
    c = code(write_cell())
    assert re.findall(r'WHEN gone > (\d+)', c) == ['5000']
    assert '(fuse 5,000)' in c
