"""Which version of work_clinical_trials a release copies (oxjob #3261): the one written with the trial_link_counts gold
read, whatever versions Databricks' own upkeep added to either table. The first case is the night of 20 Dec 2026."""
import sys
from collections import namedtuple
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import trials_mapping as tm

H = namedtuple("H", "version timestamp operation")
T = datetime(2026, 12, 20, 0, 29)
CRTAS = "CREATE OR REPLACE TABLE AS SELECT"


def h(version, hours, op=CRTAS, seconds=0):
    return H(version, T + timedelta(hours=hours, seconds=seconds), op)


LINKS = [h(18, 24), h(17, 17.4, "VACUUM END"), h(16, 17.4, "VACUUM START"), h(15, 0)]
COUNTS = [h(16, 24, seconds=3), h(15, 0, seconds=3)]


def test_a_vacuum_of_one_table_does_not_shift_the_release():
    assert tm.links_gold_read(LINKS, COUNTS, 16).version == 18


def test_equal_numbers_still_match():
    assert tm.links_gold_read([h(15, 0), h(14, -24)], COUNTS, 15).version == 15


def test_an_older_gold_gets_the_links_written_with_it():
    assert tm.links_gold_read(LINKS, COUNTS, 15).version == 15


def test_gold_read_a_version_a_vacuum_made():
    counts = [h(18, 24.1, "VACUUM END"), h(17, 24.1, "VACUUM START")] + COUNTS
    assert tm.links_gold_read(LINKS, counts, 18).version == 18


def test_a_later_links_write_is_not_the_one_gold_read():
    assert tm.links_gold_read([h(19, 25)] + LINKS, COUNTS, 16).version == 18


def test_no_recorded_version_means_the_last_real_write():
    assert tm.links_gold_read([h(19, 25, "OPTIMIZE")] + LINKS).version == 18


def test_nothing_to_release():
    assert tm.links_gold_read([], COUNTS, 16) is None
    assert tm.links_gold_read(LINKS, [], 16) is None
    assert tm.links_gold_read([h(0, 0, "VACUUM END")]) is None
