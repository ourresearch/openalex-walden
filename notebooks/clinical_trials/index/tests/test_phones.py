"""Phone numbers are taken out of the snapshot's trials as the API takes them out (oxjob #3261). Made-up names and numbers.
Run: python3 -m pytest notebooks/clinical_trials/index/tests/test_phones.py"""
import copy
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import phones


@pytest.mark.parametrize("raw, served", [
    ("Example Medical Center, Tel Aviv, Israel. Phone: 972-3-5550123", "Example Medical Center, Tel Aviv, Israel."),
    ("Telephone: 886-2-55501234 Ext. 65025", ""),
    ("Tel Aviv Sourasky Medical Center", "Tel Aviv Sourasky Medical Center"),
    ("University of Cincinnati Cincinnati, OH 45267-0562", "University of Cincinnati Cincinnati, OH 45267-0562"),
    ("Medicine Invention Design, Inc. - IORG0007849 - NPI 1023387701",) * 2,
])
def test_affiliations(raw, served):
    assert phones.strip_phones(raw) == served


@pytest.mark.parametrize("raw, served", [
    ("Princess Alexandra Hospital +61(7)5550 1234", "Princess Alexandra Hospital"),
    ("1160.25.49012 Boehringer Ingelheim Investigational Site",) * 2,      # a site code, not a phone
    ("the Danish Medical Research Council (grant number 09-066323/FSS)",) * 2,
])
def test_site_and_sponsor_names(raw, served):
    assert phones.strip_sure_phones(raw) == served


def test_investigators():
    out = phones.clean_investigators([{
        "raw_author_name": "Jane Example, 5550123456", "author": {"id": None, "display_name": "Jane Example, 5550123456"},
        "raw_affiliation_strings": ["Example University", "15550123456"], "countries": ["CN"],
        "affiliations": [{"raw_affiliation_string": "Haifa. Phone: 972-3-5550123", "institution_ids": ["x"]},
                         {"raw_affiliation_string": "Telephone: 886-2-55501234 Ext. 65025", "institution_ids": []},
                         {"raw_affiliation_string": "Telephone: 886-2-55501234 Ext. 65025", "institution_ids": ["y"]}]},
        {"raw_author_name": None, "author": None, "raw_affiliation_strings": None, "affiliations": None}])
    assert out[0]["raw_author_name"] == out[0]["author"]["display_name"] == "Jane Example"
    assert out[0]["raw_affiliation_strings"] == ["Example University"] and out[0]["countries"] == ["CN"]
    # an entry that was only a phone goes, unless it is matched to an institution
    assert [(a["raw_affiliation_string"], a["institution_ids"]) for a in out[0]["affiliations"]] == [("Haifa.", ["x"]), (None, ["y"])]
    assert out[1] == {"raw_author_name": None, "author": None, "raw_affiliation_strings": None, "affiliations": None}


def test_places_and_secondary_ids():
    out = phones.clean_places([
        {"raw_institution_name": "Jane Example 5550123456", "institution": {"id": None, "display_name": "Jane Example 5550123456"}},
        {"raw_institution_name": "+86 555 01234567", "institution": None},
        {"raw_institution_name": "Klinika Tel.: +420 555 012 345", "institution": {"id": "I1", "display_name": "K 5550123456"}}])
    assert [p["raw_institution_name"] for p in out] == ["Jane Example", None, "Klinika"]
    assert out[0]["institution"]["display_name"] == "Jane Example"
    assert out[2]["institution"]["display_name"] == "K 5550123456"         # a matched institution's own name is ours
    assert phones.clean_secondary_ids(["2009-016178-33", "Phone: 55501234/ 5-55 55 55", "5550123456"]) == ["2009-016178-33", "5550123456"]


def test_nothing_to_clean_is_unchanged():
    sites = [{"raw_institution_name": "Example Hospital", "institution": {"id": "I1", "display_name": "Example"}, "city": "Oslo"}]
    assert phones.clean_places(copy.deepcopy(sites)) == sites
