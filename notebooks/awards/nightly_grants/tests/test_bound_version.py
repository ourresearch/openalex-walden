"""Which version Nightly Grants reads of an input whose newest commit is a DELETE (nightly_runtime.Nightly.bound_version).

1 Dec 2026: award_topics_v2's newest commit was a lone DELETE (09:28 PT); the version before it, a 16 Nov VACUUM, was past Delta's
time travel, so a check run 4 h later failed reading it. A recent DELETE is still read as the first half of a producer rewrite,
unless the version before it can no longer be read.
"""
import sys
from pathlib import Path
from types import SimpleNamespace as H

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'lib'))
from nightly_runtime import Nightly  # noqa: E402

bound = Nightly.bound_version


def h(version, operation, recent=False, past=False, maintenance=False):
    return H(version=version, operation=operation, recent=recent, past_time_travel=past, maintenance=maintenance)


def test_a_write_is_read_as_is():
    hist = [h(9, 'MERGE', recent=True), h(8, 'DELETE')]
    assert bound(hist) == (hist[0], None)


def test_a_recent_delete_reads_the_version_before_it():
    hist = [h(9, 'DELETE', recent=True), h(8, 'WRITE', recent=True)]
    assert bound(hist) == (hist[1], ('_skipped_trailing_delete', 9))


def test_an_old_delete_is_the_final_state():
    hist = [h(9, 'DELETE'), h(8, 'WRITE')]
    assert bound(hist) == (hist[0], ('_trailing_delete_bound', 9))


def test_a_recent_delete_after_a_week_untouched_is_the_final_state():
    hist = [h(6, 'DELETE', recent=True), h(5, 'VACUUM END', past=True, maintenance=True), h(4, 'WRITE', past=True)]
    assert bound(hist) == (hist[0], ('_recent_delete_bound_prior_past_time_travel', 6))


def test_maintenance_after_the_delete_keeps_its_rule():
    hist = [h(10, 'OPTIMIZE', recent=True, maintenance=True), h(9, 'DELETE', recent=True), h(8, 'WRITE', recent=True)]
    assert bound(hist) == (hist[2], ('_skipped_trailing_delete', 9))
    hist = [h(10, 'OPTIMIZE', recent=True, maintenance=True), h(9, 'DELETE', recent=True), h(8, 'WRITE', past=True)]
    assert bound(hist) == (hist[0], ('_recent_delete_bound_prior_past_time_travel', 9))


def test_a_recent_delete_without_its_prior_version_stops():
    hist = [h(9, 'DELETE', recent=True)]
    assert bound(hist) == (None, ('INPUT_ENDS_IN_DELETE_WITHOUT_PRIOR_VERSION', 9))
