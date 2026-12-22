#!/usr/bin/env python3
"""Offline checks of the release notes sync_to_public.py publishes (oxjob #1040). No warehouse, no network.

Runs the notebook's own functions on git's RELEASE_NOTES.txt.
Run from any directory: python3 notebooks/snapshot/tests/test_release_notes.py   (also collected by pytest)
"""
import re
import sys
from datetime import date
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
SOURCE = (HERE / "sync_to_public.py").read_text()
GIT_NOTES = (HERE / "RELEASE_NOTES.txt").read_text()

ns = {"re": re}
start, end = SOURCE.index("RELEASE_NOTES_TITLE ="), SOURCE.index('dbutils.widgets.text("public_release"')
exec(SOURCE[start:end], ns)
next_release_entry, with_release_entry = ns["next_release_entry"], ns["with_release_entry"]
PUBLIC = ns["NEXT_RELEASE_BLOCK"].sub("", GIT_NOTES)  # what the bucket holds before the release

DRAFT = """T

NEXT RELEASE 2027-04-14 (draft)

WHAT TO RELOAD
- reload works (oxjob #12, #34)

FIXED
- fixed a (b) thing (oxjob #5)
  on two lines

DAILY SNAPSHOTS ONLY
- daily thing

- another daily thing

RELEASE 2027-01-13
- reload works
"""
ENTRY = "WHAT TO RELOAD\n- reload works\n\nFIXED\n- fixed a (b) thing\n  on two lines"


def test_entry_drops_job_numbers_and_daily_section_only():
    assert next_release_entry(DRAFT, "RELEASE 2027-01-13\n- reload works\n") == ENTRY


def test_a_used_undated_or_missing_block_gives_the_generic_line():
    generic = ns["RELEASE_ENTRY_LINE"]
    assert next_release_entry(DRAFT, "RELEASE 2027-04-14\n- x\n") == generic
    assert next_release_entry(DRAFT, "RELEASE 2027-04-15\n- x\n") == generic  # published a day late
    assert next_release_entry(DRAFT.replace("2027-04-14 ", ""), "RELEASE 2027-01-13\n") == generic
    assert next_release_entry("T\n\nRELEASE 2027-01-13\n- x\n", "") == generic


def test_git_notes_publish_cleanly():
    draft = ns["NEXT_RELEASE_BLOCK"].search(GIT_NOTES)
    assert draft, "RELEASE_NOTES.txt needs a 'NEXT RELEASE YYYY-MM-DD (draft)' block"
    day = date.fromisoformat(draft.group(1))
    entry = next_release_entry(GIT_NOTES, PUBLIC)
    once = with_release_entry(PUBLIC, day, entry)
    assert f"RELEASE {day}\n{entry}\n\nRELEASE 20" in once
    assert "NEXT RELEASE" not in once and "DAILY SNAPSHOTS" not in once
    assert "oxjob" not in entry, "job numbers belong in (oxjob #N) at the end of a line"
    # a rerun recomputes the entry against the published notes and changes nothing
    assert with_release_entry(once, day, next_release_entry(GIT_NOTES, once)) == once


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
    sys.exit(0)
