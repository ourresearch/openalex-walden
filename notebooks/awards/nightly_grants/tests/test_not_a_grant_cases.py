"""grant_doi.not_a_grant (oxjob #2373, the rules from #2952) on the 333 real numbers of #2952's cases.csv: each expect_usable=false
number is caught by its own sub-rule (the first true, in NOT_A_GRANT's order), and no true one is caught. DuckDB's RE2 has no
lookbehind, so the module's regexes run in Python re, under the catch logic not_a_grant renders as SQL. HELD: a bare period
('2014-2020'), no grant in these cases, is not caught yet (some funders number grants that way: Neon review, 9 Dec)."""
import csv
import pathlib
import re

import pytest

from test_nih_fold import load

ROOT = pathlib.Path(__file__).resolve().parents[1]
CASES = pathlib.Path(__file__).resolve().parent / "data" / "not_a_grant_cases.csv"
gd = load("gd_nag", ROOT / "lib" / "grant_doi.py")


def extract(k, rx, i):   # Spark regexp_extract: '' when no match or the group took no part
    m = re.search(rx, k)
    return (m.group(i) or "") if m else ""


def span(k, rx, i1, i2):   # k RLIKE rx AND y2-y1 BETWEEN 1 AND MAX_SPAN
    y1, y2 = extract(k, rx, i1), extract(k, rx, i2)
    return bool(y1 and y2) and 1 <= int(y2) - int(y1) <= gd.MAX_SPAN


def left(k):   # the registry residual leaves no digit or under 4 characters
    return re.search(gd.A_LEFT, re.sub(gd.A_WORDS, "", re.sub(gd.A_STRIP, " ", k).upper())) is not None


SQL_LOGIC = {
    "A_registry_doi": lambda k: bool(re.search(gd.A_REGISTRY_DOI, k)) and left(k),
    "A_registry_id": lambda k: bool(re.search(gd.A_REGISTRY_ID, k)) and left(k),
    "B_year_span_wrapped": lambda k: span(k, gd.B_WRAPPED, 2, 5),
    "B_year_span_glued": lambda k: span(k, gd.B_GLUED, 2, 4),
    "B_programme_start_year": lambda k: bool(re.search(gd.B_WRAPPED, k)) and extract(k, gd.B_WRAPPED, 5) == "",
    "A_agency_truncated": lambda k: (bool(re.search(gd.A_ENDS_10, k)) and bool(re.search(gd.A_AGENCY, k.upper()))
                                     and re.sub(gd.A_WORDS, "", k.upper()) == "10"),
}


HELD = {"B_year_span"}


def caught_by(k):
    return next((r for r in gd.NOT_A_GRANT if SQL_LOGIC[r](k)), None)


def rows():
    with open(CASES, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_cases_hold_every_sub_rule():
    rs = rows()
    assert len(rs) == 333 and list(SQL_LOGIC) == list(gd.NOT_A_GRANT)
    assert {r["rule"] for r in rs if r["expect_usable"] == "false"} == set(gd.NOT_A_GRANT) | HELD
    assert all((r["expect_usable"] == "true") == (r["rule"] == "") for r in rs)


def test_each_case_caught_by_its_sub_rule_or_kept():
    bad = [(r["funder_award_id"], r["rule"], caught_by(r["funder_award_id"])) for r in rows()
           if caught_by(r["funder_award_id"]) != ((r["rule"] if r["rule"] not in HELD else "") or None)]
    assert not bad, bad


@pytest.mark.parametrize("number", ["2016YFC1303904", "EP/R513039/1", "PID2019-106099RB-C43/AEI/10.13039/501100011033", "1937/12",
                                    "/2017", "2019/2046",
                                    # 13039 in a real number (Neon review, 9 Dec): 39 on file after a letter, others after a separator
                                    "23K13039", "13N13039", "IRT13039", "MC_PC_13039", "COST CZ project LD13039", "HL-13039", "CA-13039",
                                    "R01-13039", "P 13039-MAT", "MC-PC-13039", "BO 13039/1", "13039/14", "13039A", "13039X10",
                                    "01/13039-5", "#13039",
                                    # a grant number after a registry DOI and id is not eaten with it
                                    "10.13039/501100011033, 123456", "10.13039/100000001, 2012345", "10.13039/501100011033 1234567",
                                    # nor one after a bare prefix or beside the DOI (GPT review, 9 Dec)
                                    "10.13039, 4321", "10.13039/100000001, 12 345", "10.13039 390685813",
                                    "10.13039/501100001659, 390685813", "10.13039/501100011033, HL-13039",
                                    "10.13039/501100011033, 13039", "01/13039/1000",
                                    "130395011", "10.13039, 50112345", "10.13039/100000001 12 345",
                                    "10.13039/501100011033, 2020.13039",
                                    # a bare period: Cariplo's grant 2008-2015
                                    "2008-2015", "2019–2021"])
def test_still_a_grant(number):
    assert caught_by(number) is None


@pytest.mark.parametrize("number,rule", [("13039", "A_registry_doi"), (".13039/501100011033", "A_registry_doi"),
                                         ("MCIN/AEI/10.13039/5011000011033", "A_registry_doi"),   # an id typed 13 digits long
                                         ("MCIN/AEI/10.13039/501 100 011 033", "A_registry_doi"), ("13039/50110001103", "A_registry_doi"),
                                         ("MCIN/ EI/ 0.13039/0115 00011033", "A_registry_doi"), ("GS501100001809", "A_registry_id"),
                                         # the id after the DOI: split, after a space, a second DOI, cut short (GPT review, 9 Dec)
                                         ("10.13039/501,100,011,033", "A_registry_doi"), ("10.13039 7 501100011033", "A_registry_doi"),
                                         ("10.13039 501100011033", "A_registry_doi"), ("13039/100000001", "A_registry_doi"),
                                         ("10.13039/501100011033,10.13039/ 501100011033", "A_registry_doi"),
                                         ("MCIN/AEI/10.13039/MCIN/AEI/10.13039/501100011033", "A_registry_doi"),
                                         ("10.13039501100011033", "A_registry_doi"), ("MCIN/AEI/ 10 13039 501100011033", "A_registry_doi"),
                                         ("ID 10 13039 100019599", "A_registry_doi"), ("INCa- DGOSInserm_10.13039/501100006364", "A_registry_doi"), ("0.13039/501", "A_registry_doi"),
                                         ("https://doi.org/10.13039/501100011033", "A_registry_doi")])
def test_registry_dois_still_caught(number, rule):
    assert caught_by(number) == rule


def test_each_regex_sits_in_a_sql_literal_as_it_is():
    """No quote or semicolon to break the literal or a statement splitter; backslashes doubled, nothing else changed."""
    sql = gd.not_a_grant("k")
    for rx in (gd.A_REGISTRY_DOI, gd.A_REGISTRY_ID, gd.A_STRIP, gd.A_WORDS, gd.A_LEFT, gd.B_WRAPPED, gd.B_GLUED,
               gd.A_AGENCY, gd.A_ENDS_10):
        assert "'" not in rx and ";" not in rx and "'" + rx.replace("\\", "\\\\") + "'" in sql
