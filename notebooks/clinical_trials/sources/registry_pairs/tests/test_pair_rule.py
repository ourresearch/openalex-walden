"""Tests for the ISRCTN <-> ClinicalTrials.gov pair rule (oxjob #3265)."""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, ".."), os.path.join(HERE, "..", "..", "isrctn")]
import pair_rule as pr  # noqa: E402


def side_i(num, ncts, title, sponsor="University of Oxford", acronym=None, sci=None):
    return {"number": num, "ncts": ncts, "title": title, "sci": sci, "acronym": acronym, "sponsor": sponsor, "collabs": []}


def side_n(nct, cites, title, sponsor="University of Oxford", acronym=None):
    return {"nct": nct, "cites": cites, "title": title, "sci": None, "acronym": acronym, "sponsor": sponsor, "collabs": []}


def test_both_cite_groups_and_one_way_needs_more():
    isr = {"ISRCTN11111111": side_i("ISRCTN11111111", ["NCT00000001"], "Aspirin after stroke in older adults"),
           "ISRCTN22222222": side_i("ISRCTN22222222", ["NCT00000002"], "Walking programme for knee pain", sponsor="X")}
    ct = {"NCT00000001": side_n("NCT00000001", ["ISRCTN11111111"], "Aspirin for older adults after stroke"),
          "NCT00000002": side_n("NCT00000002", [], "Diet and knee osteoarthritis", sponsor="Y")}
    rows = {(r["isrctn"], r["nct"]): r for r in pr.decide(isr, ct)}
    assert rows[("ISRCTN11111111", "NCT00000001")]["decision"] == "group"
    assert rows[("ISRCTN11111111", "NCT00000001")]["evidence"] == "both cite"
    assert rows[("ISRCTN22222222", "NCT00000002")]["hold_reason"] == "no agreement"


def test_conflict_substudy_and_missing():
    isr = {"ISRCTN11111111": side_i("ISRCTN11111111", ["NCT00000001", "NCT00000009"], "Trial A of aspirin"),
           "ISRCTN33333333": side_i("ISRCTN33333333", ["NCT00000003"], "Process evaluation of the HOPE trial", acronym="HOPE")}
    ct = {"NCT00000001": side_n("NCT00000001", ["ISRCTN11111111"], "Trial A of aspirin"),
          "NCT00000003": side_n("NCT00000003", ["ISRCTN33333333"], "The HOPE trial", acronym="HOPE")}
    rows = {(r["isrctn"], r["nct"]): r for r in pr.decide(isr, ct)}
    assert rows[("ISRCTN11111111", "NCT00000001")]["hold_reason"] == "conflict"
    assert rows[("ISRCTN11111111", "NCT00000009")]["hold_reason"] == "record not found"
    assert rows[("ISRCTN33333333", "NCT00000003")]["hold_reason"] == "sub-study"


def test_verdicts_group_only_on_same_high_with_a_matching_signature():
    isr = {"ISRCTN22222222": side_i("ISRCTN22222222", ["NCT00000002"], "Walking programme for knee pain", sponsor="X")}
    ct = {"NCT00000002": side_n("NCT00000002", [], "Exercise and knee osteoarthritis", sponsor="Y")}
    row = pr.decide(isr, ct)[0]
    v = {"signature": row["signature"], "verdict": "same", "confidence": "high", "judge": "j"}
    assert pr.apply_verdicts(pr.decide(isr, ct), {("ISRCTN22222222", "NCT00000002"): v})[0]["decision"] == "group"
    for bad in ({**v, "confidence": "medium"}, {**v, "signature": "stale"}, {**v, "verdict": "different"}):
        assert pr.apply_verdicts(pr.decide(isr, ct), {("ISRCTN22222222", "NCT00000002"): bad})[0]["decision"] == "hold"


def test_a_record_never_joins_two_groups():
    isr = {"ISRCTN44444444": side_i("ISRCTN44444444", ["NCT00000004", "NCT00000005"], "Trial B")}
    ct = {"NCT00000004": side_n("NCT00000004", [], "Trial B"), "NCT00000005": side_n("NCT00000005", [], "Trial B")}
    rows = pr.decide(isr, ct)
    verd = {(r["isrctn"], r["nct"]): {"signature": r["signature"], "verdict": "same", "confidence": "high", "judge": "j"}
            for r in rows}
    assert all(r["decision"] == "hold" for r in pr.apply_verdicts(rows, verd))
