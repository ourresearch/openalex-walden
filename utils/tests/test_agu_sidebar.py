"""Tests for the AGU first-page sidebar reader (oxjob #2075). Pages are drawn here in AGU's layout (601 x 788 pt, a
sidebar from x 31 to 150); the words are from W7152384189 and W4408378818, trimmed."""
import os
import sys

import pytest

pymupdf = pytest.importorskip("pymupdf")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))
from utils.agu_sidebar import statement  # noqa: E402
from utils.credit_statements import parse  # noqa: E402

BYLINE = ["Kathryn A. Bennett", "Carolina Voigt", "N. Meyer-Vernet"]
PAGE1 = ["Author Contributions:", "Conceptualization: Kathryn", "A. Bennett, Carolina Voigt"]
LICENCE = ["© 2026 The Author(s).", "This is an open access article under", "terms of the Software: license"]
PAGE2 = ["Supervision: N. Meyer-", "Vernet", "Writing - original draft: Kathryn", "A. Bennett"]


def pdf(*pages):
    """Each page: a list of sidebar paragraphs (lists of lines), drawn next to body text."""
    doc = pymupdf.open()
    for paragraphs in pages:
        page, y = doc.new_page(width=601, height=788), 100
        for k in range(30):
            page.insert_text((165, 100 + 11 * k), "Validation: body text that is never part of the sidebar", fontsize=8)
        for lines in paragraphs:
            for line in lines:
                page.insert_text((31, y), line, fontsize=7)
                y += 10
            y += 20
    return doc.tobytes()


def test_statement_runs_on_into_the_next_page():
    text = statement(pdf([PAGE1, LICENCE], [PAGE2], [["References"]]))
    assert text == ("Author Contributions: Conceptualization: Kathryn A. Bennett, Carolina Voigt "
                    "Supervision: N. Meyer-Vernet Writing - original draft: Kathryn A. Bennett")
    res = parse(text, BYLINE)
    assert res.status == "ok"
    assert res.roles == {0: ["conceptualization", "writing-original-draft"], 1: ["conceptualization"], 2: ["supervision"]}


def test_first_page_behind_a_repository_cover_sheet():
    assert statement(pdf([["HAL Id: insu-05020446"]], [PAGE1 + PAGE2, LICENCE])).endswith("original draft: Kathryn A. Bennett")


def test_a_list_cut_before_its_writing_lines_is_not_used():
    assert statement(pdf([PAGE1, LICENCE], [["1. Introduction"]])) is None


def test_no_sidebar_statement():
    assert statement(pdf([["Key Points:"], LICENCE], [PAGE2])) is None
