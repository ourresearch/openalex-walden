"""python3 -m pytest notebooks/review_links/test_review_state.py: when a review counts as withdrawn, run after run."""
import os
import sys
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from review_state import next_state

T0 = datetime(2026, 12, 30, 0, 30)


def run(steps, work=None, gap=12):
    """steps: one {doi: status} per run. Returns (withdrawn, confirmed) after each run."""
    prev, out = {}, []
    for i, step in enumerate(steps):
        m = (work[i] if isinstance(work, list) else work) or {d: 1 for d in step}
        rows, w, c = next_state(prev, m, set(), {d: (s, "") for d, s in step.items()}, T0 + timedelta(hours=gap * i))
        prev = {r["doi"]: r for r in rows}
        out.append((w, c))
    return out


def test_two_gone_answers_confirm():
    assert run([{"a": "live"}, {"a": "gone"}, {"a": "gone"}]) == [(set(), set()), ({1}, set()), ({1}, {1})]


def test_gone_then_no_answer_never_confirms():
    assert run([{"a": "gone"}, {"a": "unknown"}, {"a": "unknown"}])[-1] == ({1}, set())
    assert run([{"a": "gone"}, {"a": "unknown"}, {"a": "gone"}])[-1] == ({1}, {1})


def test_a_retry_within_the_hour_does_not_confirm():
    assert run([{"a": "gone"}, {"a": "gone"}], gap=1)[-1] == ({1}, set())


def test_live_restarts_the_clock_and_restores():
    assert run([{"a": "gone"}, {"a": "live"}, {"a": "gone"}])[-1] == ({1}, set())
    assert run([{"a": "gone"}, {"a": "gone"}, {"a": "live"}])[-1] == (set(), set())


def test_a_confirmed_review_stays_out_when_nobody_answers():
    assert run([{"a": "gone"}, {"a": "gone"}, {"a": "unknown"}])[-1] == ({1}, {1})


def test_one_live_version_keeps_the_work():
    assert run([{"a": "gone", "b": "live"}] * 3)[-1] == (set(), set())
    assert run([{"a": "gone"}, {"a": "gone"}, {"a": "gone", "b": "live"}])[-1] == (set(), set())


def test_old_answers_count_as_withdrawn_but_not_as_confirmed():
    # a gone yesterday and silent today, b gone only today: withdrawn (so the safety stop counts it), not confirmed
    assert run([{"a": "gone", "b": "live"}, {"a": "unknown", "b": "gone"}])[-1] == ({1}, set())


def test_never_answered_is_not_withdrawn():
    assert run([{"a": "unknown"}, {"a": "unknown"}])[-1] == (set(), set())


def test_a_merge_moves_the_answers_to_the_new_work():
    got = run([{"a": "gone"}, {"a": "gone"}, {"a": "gone", "b": "live"}], work=[{"a": 900}, {"a": 900}, {"a": 100, "b": 100}])
    assert got[1:] == [({900}, {900}), (set(), set())]
