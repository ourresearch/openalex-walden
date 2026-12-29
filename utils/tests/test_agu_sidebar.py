"""Tests for the AGU first-page sidebar reader (oxjob #2075). Pages are drawn here in AGU's layout (601 x 788 pt, a
sidebar from x 31 to 150); the words are from W7152384189 and W4408378818, trimmed, and each case below is a layout found
in AGU's PDFs."""
import os
import sys

import pytest

pymupdf = pytest.importorskip("pymupdf")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))
from utils.agu_sidebar import read  # noqa: E402
from utils.credit_statements import parse  # noqa: E402

BYLINE = ["Kathryn A. Bennett", "Carolina Voigt", "N. Meyer-Vernet"]
PAGE1 = ["Author Contributions:", "Conceptualization: Kathryn", "A. Bennett, Carolina Voigt"]
LICENCE = ["© 2026 The Author(s).", "This is an open access article under", "terms of the Software: license"]
PAGE2 = ["Supervision: N. Meyer-", "Vernet", "Writing - original draft: Kathryn", "A. Bennett"]


DOI = "https://doi.org/10.1029/2026JG009893"


def pdf(*pages, body_x=165):
    """Each page: a list of sidebar paragraphs (lists of lines), drawn next to body text, with AGU's header and footer."""
    doc = pymupdf.open()
    for n, paragraphs in enumerate(pages, 1):
        page, y = doc.new_page(width=601, height=788), 98
        page.insert_text((31, 55), "10.1029/2026JG009893", fontsize=7)
        page.insert_text((31, 768), "BENNETT ET AL.", fontsize=7)
        for k in range(55):
            page.insert_text((body_x, 98 + 11 * k), "Validation: body text that is never part of the sidebar " * 2, fontsize=7)
        for lines in paragraphs:
            for line in lines:
                page.insert_text((31, y), line, fontsize=7)
                y += 9
            y += 20
    return doc.tobytes()


def statement(*args, **kw):
    return read(pdf(*args, **kw))[0]


def test_list_runs_on_into_the_next_page():
    text, doi = read(pdf([PAGE1, LICENCE], [PAGE2], [["References"]]))
    assert text == ("Author Contributions: Conceptualization: Kathryn A. Bennett, Carolina Voigt "
                    "Supervision: N. Meyer-Vernet Writing - original draft: Kathryn A. Bennett")
    assert doi == "10.1029/2026jg009893"
    res = parse(text, BYLINE)
    assert res.status == "ok"
    assert res.roles == {0: ["conceptualization", "writing-original-draft"], 1: ["conceptualization"], 2: ["supervision"]}


def test_names_alone_run_on_into_the_next_page():
    # W4401955006: page 1 ends inside "Writing - review & editing", page 2's column opens with the other names
    first = ["Author Contributions:", "Writing - review & editing: Kathryn", "A. Bennett,"]
    assert statement([first, LICENCE], [["Carolina Voigt, N. Meyer-", "Vernet"]]).endswith("Voigt, N. Meyer-Vernet")


def test_list_that_starts_on_page_2_leaves_the_footer_out():
    # W4386000723: the footer "MICHALEK ET AL." sits under the list
    assert statement([["Key Points:"], LICENCE], [PAGE1 + PAGE2]).endswith("original draft: Kathryn A. Bennett")


def test_first_page_behind_a_repository_cover_sheet():
    assert statement([["HAL Id: insu-05020446"]], [PAGE1 + PAGE2, LICENCE]).endswith("original draft: Kathryn A. Bennett")


def test_a_list_cut_short_is_not_used():
    assert statement([PAGE1, LICENCE], [["1. Introduction"]]) is None  # no Writing line
    open_list = ["Author Contributions:", "Writing - original draft: Kathryn", "A. Bennett,"]
    assert statement([open_list, LICENCE], []) is None  # ends inside a list of names


def test_body_text_across_the_page_is_not_a_sidebar():
    # a manuscript with no sidebar: short lines would fit the column, long ones would be lost
    assert statement([PAGE1 + PAGE2], body_x=31) is None


def test_no_sidebar_statement():
    assert statement([["Key Points:"], LICENCE], [PAGE2]) is None
