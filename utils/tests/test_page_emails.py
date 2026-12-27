"""utils/page_emails.py: the Frontiers and MDPI readers (oxjob #3620) on trimmed copies of their page layouts in
fixtures/page_emails/. Every name and address there is made up (reserved .test domains)."""
import gzip
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))
from utils import page_emails as pe  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), "fixtures", "page_emails")


def page(name):
    with open(os.path.join(FIX, name), "rb") as f:
        return f.read()


def ties(result):
    return {(t["pos"], t["email"], t["how"]) for t in result["ties"]}


def test_frontiers_linked_addresses_tie_to_the_names_before_them():
    r = pe.read(page("frontiers_peoplelist.html"), ["Ann Lee", "Bo Chen", "Carla Diaz"])
    assert r["platform"] == "frontiers"
    assert ties(r) == {(0, "ann.lee@uni-a.test", "frontiers"), (1, "bchen@inst-b.test", "frontiers")}


def test_frontiers_base64_and_entity_encoded_addresses():
    r = pe.read(page("frontiers_authors_div.html"), ["Evans, Dana", "Fox, Eli", "Hall, Gus"])
    assert r["platform"] == "frontiers"
    # the data-availability address and the copy of the line inside a script are not read
    assert ties(r) == {(0, "dana.evans@uni-c.test", "frontiers"), (1, "eli.fox@inst-d.test", "frontiers")}
    assert r["n_cands"] == 2


def test_frontiers_lines_that_must_not_tie():
    names = ["Gil Hart", "Ivy Jones", "Kai Lu", "Mo Ng", "Pat Quinn", "Rui Sato", "Uma Vance"]
    r = pe.read(page("frontiers_correspondence_edges.html"), names)
    # Prof. Gil Hart with his affiliation and two addresses ties both; "Ivy Jones & Kai Lu" is two people; Mo Ng's address
    # names Pat Quinn; the text before Rui Sato's address names Quinn too; a role mailbox never ties
    assert ties(r) == {(0, "g.hart@uni-e.test", "frontiers"), (0, "gil.hart@lab-f.test", "frontiers")}


def test_mdpi_addresses_in_the_author_links_tie_to_their_own_author():
    names = ["Rosa Silva", "Tomas Uriarte", "Vera Wu", "Xu Yang"]
    r = pe.read(gzip.compress(page("mdpi_classic.html")), names)
    assert r["platform"] == "mdpi"
    # Tomas Uriarte's link is a token only MDPI's server can answer (after a captcha): never read. Xu Yang's address
    # names Rosa Silva: no tie. The share link's address is outside the author list.
    assert ties(r) == {(0, "rosa.silva@uni-g.test", "mdpi"), (2, "vwu@uni-g.test", "mdpi")}
    assert r["n_cands"] == 3


def test_no_tie_without_a_byline_match():
    r = pe.read(page("mdpi_classic.html"), ["Someone Else", "Another Person"])
    assert r["platform"] == "mdpi" and r["ties"] == []
    assert pe.read(page("frontiers_peoplelist.html"), [])["ties"] == []


def test_platform_markers_and_order():
    assert pe.platform('<link rel="canonical" href="https://www.frontiersin.org/articles/x">') == "frontiers"
    assert pe.platform('<link rel="stylesheet" href="https://pub.mdpi-res.com/a.css">') == "mdpi"
    # the three earlier platforms keep their pages, whatever else a page links
    assert pe.platform('<script src="https://sdfestaticassets.example/x.js"></script><link href="https://www.frontiersin.org/x">') == "sciencedirect"
    assert pe.platform('<link href="/pb-assets/x.css"><img src="https://pub.mdpi-res.com/i.png">') == "atypon"
    # a reference that links a publisher in the text names no platform
    assert pe.platform('<p><a href="https://www.frontiersin.org/articles/10.3389/x">ref</a></p>') == "other"


def test_reader_version():
    assert pe.VERSION == "pages-v4"
