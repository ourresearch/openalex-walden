"""Offline tests for the Health Canada harvester and parser (oxjob #3265), on made-up records."""
import copy
import json
import os
import re
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..", "..", "..")
for d in (os.path.dirname(HERE), os.path.join(ROOT, "sources", "common"), os.path.join(ROOT, "trial_build", "lib")):
    sys.path.insert(0, d)
import harvest_healthcanada as h  # noqa: E402
import parse_healthcanada as p  # noqa: E402

SCHEMA = os.path.join(ROOT, "trial_build", "contract", "schema.json")
PROTOCOL = {
    "protocol_id": 7, "protocol_no": "XYZ-101", "submission_no": "999001", "status_id": 1, "start_date": "2020-02-03",
    "end_date": None, "nol_date": "2020-01-02", "protocol_title": "A STUDY OF EXAMPLIMAB\rIN MADE-UP DISEASE",
    "medConditionList": [{"med_condition_id": 9, "med_condition": "SECOND DISEASE"},
                         {"med_condition_id": 2, "med_condition": "MADE-UP DISEASE"}],
    "studyPopulationList": [{"study_population_id": 2, "study_population": "ADULT FEMALE"},
                            {"study_population_id": 1, "study_population": "ADULT MALE"}]}
PRODUCT = {"protocol_id": 7, "submission_no": "999001", "brand_id": 5, "manufacturer_id": 3,
           "manufacturer_name": "EXAMPLE PHARMA INC", "brand_name": "EXAMPLIMAB (EX-1 / EX-2) / PLACEBO"}
WORDS = [{"status_id": 1, "status": "ONGOING"}, {"status_id": 2, "status": "CLOSED"}, {"status_id": 3, "status": "PENDING"}]


@pytest.fixture(autouse=True)
def _fresh():
    h.DROPPED_UNKNOWN.clear()


def raw(product=None, status="ONGOING", **protocol):
    return h.row({**copy.deepcopy(PROTOCOL), **protocol}, [{**PRODUCT, **(product or {})}], status)["raw"]


def lists(monkeypatch, protocols, products, words=WORDS):
    monkeypatch.setattr(h, "call", lambda name: {"protocol": protocols, "drugproduct": products, "status": words}[name])


# --- harvest ---

def test_row_keeps_reviewed_fields_and_counts_the_rest():
    r = h.row({**PROTOCOL, "contact": "someone"}, [{**PRODUCT, "plant": "x"}], "ONGOING")
    d = json.loads(r["raw"])
    assert r["registration_number"] == "999001" and r["rights"] == "ogl-canada" and r["registry_last_updated"] is None
    assert "contact" not in d and "plant" not in d["drugProductList"][0] and d["status"] == "ONGOING"
    assert dict(h.DROPPED_UNKNOWN) == {"protocol/contact": 1, "drugproduct/plant": 1}
    assert [c["med_condition_id"] for c in d["medConditionList"]] == [2, 9]   # id order: the text stays the same


def test_row_cuts_emails_and_labelled_phones_but_not_codes():
    d = json.loads(raw(protocol_title="A STUDY (a.person@example.org), TEL: +1 555 010 0000", protocol_no="201-555-0100"))
    assert d["protocol_title"] == "A STUDY" and d["protocol_no"] == "201-555-0100"


def test_row_stops_when_a_reviewed_field_is_gone_or_the_number_is_bad():
    for gone in ("nol_date", "medConditionList"):
        with pytest.raises(ValueError, match=gone):
            h.row({k: v for k, v in PROTOCOL.items() if k != gone}, [PRODUCT], "ONGOING")
    for bad in (None, "", " 999001", "AB1"):
        with pytest.raises(ValueError, match="control number"):
            h.row({**PROTOCOL, "submission_no": bad}, [PRODUCT], "ONGOING")


def test_harvest_joins_the_lists_and_expected_counts_them(monkeypatch):
    two = {**PROTOCOL, "protocol_id": 4, "submission_no": "999000", "status_id": 2}
    lists(monkeypatch, [PROTOCOL, two], [PRODUCT, {**PRODUCT, "brand_id": 1}, {**PRODUCT, "protocol_id": 4, "submission_no": "999000"}])
    rows = list(h.harvest(log=lambda *_: None))
    assert h.expected() == 2 and [r["registration_number"] for r in rows] == ["999000", "999001"]
    assert [len(json.loads(r["raw"])["drugProductList"]) for r in rows] == [1, 2]
    assert [json.loads(r["raw"])["status"] for r in rows] == ["CLOSED", "ONGOING"]


def test_harvest_refuses_lists_that_dont_fit(monkeypatch):
    quiet = {"log": lambda *_: None}
    lists(monkeypatch, [PROTOCOL], [{**PRODUCT, "protocol_id": 8}])
    with pytest.raises(RuntimeError, match="out of step"):
        list(h.harvest(**quiet))
    lists(monkeypatch, [{**PROTOCOL, "status_id": 4}], [PRODUCT])
    with pytest.raises(RuntimeError, match="status 4"):
        list(h.harvest(**quiet))
    lists(monkeypatch, [PROTOCOL, {**PROTOCOL, "protocol_id": 8}], [PRODUCT, {**PRODUCT, "protocol_id": 8}])
    with pytest.raises(RuntimeError, match="two protocols"):
        list(h.harvest(**quiet))


class Answer:
    def __init__(self, body, status=200):
        self.content, self.status = body, status

    def raise_for_status(self):
        if self.status != 200:
            raise h.requests.HTTPError(str(self.status))


def test_call_retries_then_fails_loud(monkeypatch):
    monkeypatch.setattr(h.time, "sleep", lambda s: None)
    answers = [Answer(b"", 503), Answer(b'[{"a": 1}, {"b"'), Answer(b"[]"), Answer('[{"a": "é"}]'.encode())]
    monkeypatch.setattr(h.requests, "get", lambda *a, **k: answers.pop(0))
    assert h.call("protocol") == [{"a": "é"}]
    monkeypatch.setattr(h.requests, "get", lambda *a, **k: Answer(b"<html>", 200))
    with pytest.raises(RuntimeError, match="5 tries"):
        h.call("protocol")


# --- parse ---

def test_a_record():
    study, rec, slots = p.parse(raw())
    reg = rec["primary_registration"]
    assert rec["registration_number"] == "999001" and rec["ids"]["healthcanada"] == "999001"
    assert rec["display_name"] == rec["scientific_title"] == "A STUDY OF EXAMPLIMAB IN MADE-UP DISEASE"
    assert reg["landing_page_url"].endswith("search_api_fulltext=999001") and reg["license"] == "other-oa"
    assert rec["secondary_ids"] == ["XYZ-101"] and p.side(study)["protocol"] == ["XYZ-101"]
    assert rec["sponsors"][0]["raw_institution_name"] == "EXAMPLE PHARMA INC" and rec["sponsors"][0]["is_lead"] is True
    assert rec["conditions"] == ["MADE-UP DISEASE", "SECOND DISEASE"] and rec["countries"] == ["CA"]
    assert [i["display_name"] for i in rec["interventions"]] == ["EXAMPLIMAB (EX-1 / EX-2)", "PLACEBO"]
    assert all(i["type"] is None for i in rec["interventions"]) and slots["lead_sponsor"]["class"] is None
    assert [d["display_name"] for d in rec["study_designs"]] == ["Clinical Trial"]
    assert rec["phases"] == [] and rec["masking"] is None and rec["is_masked"] is None


def test_the_canadian_part_stays_on_the_registration():
    rec = p.parse(raw(status_id=2, status="CLOSED", end_date="2021-05-06"))[1]
    reg = rec["primary_registration"]
    assert (reg["start_date"], reg["completion_date"]) == ("2020-02-03", "2021-05-06")
    assert reg["start_date_precision"] == "day" and reg["start_date_is_estimated"] is None
    assert rec["start_date"] is None and rec["completion_date"] is None and rec["status"] is None
    assert reg["registration_date"] is None and rec["registration_year"] is None   # the No Objection Letter isn't one


@pytest.mark.parametrize("word", ["PENDING", "ONGOING", "CLOSED"])
def test_no_status_word_means_a_trial_status(word):
    reg = p.parse(raw(status=word))[1]["primary_registration"]
    assert reg["status"] is None and reg["raw_status"] == word


def test_a_date_that_cannot_be_is_null():
    reg = p.parse(raw(start_date="0203-10-20", end_date="2021-02-31"))[1]["primary_registration"]
    assert reg["start_date"] is None and reg["completion_date"] is None


@pytest.mark.parametrize("code, title, ids, registry", [
    ("NCT01234567", "T 1", ["NCT01234567"], ("nct", "NCT01234567")),
    ("NCT01234567 (ABC 2)", "T 1", ["NCT01234567 (ABC 2)", "NCT01234567"], ("nct", "NCT01234567")),
    ("AB.3 (EUDRACT 2020-000001-15)", "T 1", ["AB.3 (EUDRACT 2020-000001-15)", "2020-000001-15"], ("eudract", "2020-000001-15")),
    ("ISRCTN 12345678", "T 1", ["ISRCTN 12345678"], ("isrctn", "ISRCTN12345678")),
    ("AB-1", "A TRIAL (NCT01234567)", ["AB-1", "NCT01234567"], ("nct", "NCT01234567")),
    ("U1111-1234-5678", "T 1", ["U1111-1234-5678"], ("utn", "U1111-1234-5678"))])
def test_registry_numbers_inside_the_code_or_title(code, title, ids, registry):
    study, rec, slots = p.parse(raw(protocol_no=code, protocol_title=title))
    assert rec["secondary_ids"] == ids and p.side(study)["protocol"][0] == code
    assert registry in [(s["registry"], s["number"]) for s in slots["secondary_ids"]]


@pytest.mark.parametrize("code", ["N/A", "NA", "NOT PROVIDED", "TBA", "-", ""])
def test_a_placeholder_code_is_no_code(code):
    assert p.facts(raw(protocol_no=code))["secondary"] == []


def test_a_code_without_digits_is_kept_in_the_facts():
    assert p.facts(raw(protocol_no="EXAMPLE-HF"))["secondary"] == [{"id": "EXAMPLE-HF", "type": "protocol"}]


@pytest.mark.parametrize("text, names", [
    ("DRUG A/ DRUG B", ["DRUG A", "DRUG B"]), ("DRUG A (A1)/DRUG B (B1)", ["DRUG A (A1)", "DRUG B (B1)"]),
    ("DRUG A/DRUG B", ["DRUG A/DRUG B"]), ("DRUG A (A1 / A2)", ["DRUG A (A1 / A2)"]),
    ("TBD (DRUG A (A1))", ["DRUG A (A1)"]), ("DRUG A / ", ["DRUG A"]), ("UNSPECIFIED", []), (None, [])])
def test_drugs_in_one_text(text, names):
    assert p.drugs(text) == names


@pytest.mark.parametrize("name, person", [
    ("DR ANY BODY", True), ("DR. A. NY BODY", True), ("DR.ANY BODY", True), ("ANY BODY, MD", True),
    ("DR. ANY BODY, EXAMPLE UNIVERSITY", False), ("DR. EXAMPLE PHARMA GMBH", False), ("EXAMPLE THERAPEUTICS INC", False),
    ("DRUG COMPANY LTD", False), ("PROFESSIONAL GROUP", False)])
def test_a_person_as_sponsor(name, person):
    study, rec, slots = p.parse(raw({"manufacturer_name": name}))
    assert study["sponsors"][0]["person"] is person
    assert (rec["sponsors"][0]["institution"] is None) is person and (slots["lead_sponsor"]["class"] == "INDIV") is person


@pytest.mark.parametrize("groups, female, male, children, adults, older", [
    (["ADULT FEMALE", "ADULT MALE"], True, True, None, True, None),
    (["ADULT FEMALE"], True, False, None, True, None),
    (["ADULT MALE", "PEDIATRIC"], None, None, True, True, None),
    (["ADULT FEMALE", "ADULT MALE", "PEDIATRIC"], True, True, True, True, None),
    (["PEDIATRIC"], None, None, True, None, None)])   # a group left out is not a group refused
def test_study_population(groups, female, male, children, adults, older):
    e = p.parse(raw(studyPopulationList=[{"study_population_id": i, "study_population": g} for i, g in enumerate(groups)]))[1]["eligibility"]
    assert (e["accepts_female"], e["accepts_male"], e["accepts_children"], e["accepts_adults"], e["accepts_older_adults"]) == (
        female, male, children, adults, older)
    assert e["minimum_age_years"] is None and e["accepts_healthy_volunteers"] is None


def test_an_unknown_population_word_says_nothing():
    assert p.facts(raw(studyPopulationList=[{"study_population_id": 9, "study_population": "ELDERLY"}]))["eligibility"] is None


def test_observational_titles_get_no_study_type():
    assert p.facts(raw(protocol_title="AN OBSERVATIONAL STUDY"))["study_type"] is None
    assert p.parse(raw(protocol_title="AN OBSERVATIONAL STUDY"))[1]["study_designs"] == []


def test_text_repairs_only_what_is_certain():
    assert p.text("CROHN\x92S \r\n DRUG\x99 \x96 A\xa0B\x02") == "CROHN’S DRUG™ – AB".replace("AB", "A B")
    assert p.text('"A TITLE"') == "A TITLE" and p.text('"A" AND "B"') == '"A" AND "B"' and p.text("CROHN¿S") == "CROHN¿S"


def empty():
    d = json.loads(raw())
    return {**{k: None for k in d}, "submission_no": "999001", "protocol_title": "A TITLE", "medConditionList": [],
            "studyPopulationList": [], "drugProductList": []}


def test_a_record_with_nothing_else_renders():
    rec = p.parse(json.dumps(empty()))[1]
    assert rec["sponsors"] == rec["conditions"] == rec["interventions"] == rec["secondary_ids"] == []
    assert rec["eligibility"] is None and rec["primary_registration"]["raw_status"] is None


def test_a_record_without_a_title_fails_loud():
    with pytest.raises(ValueError, match="title"):
        p.parse(json.dumps({**empty(), "protocol_title": " "}))


def misfits(schema, v, path="$"):
    """Where a value breaks the contract's schema: wrong type, a missing or unknown key, a value outside an enum."""
    kinds = schema.get("type", [])
    kinds = [kinds] if isinstance(kinds, str) else kinds
    kind = {bool: "boolean", int: "integer", float: "number", str: "string", list: "array", dict: "object"}.get(type(v), "null")
    if kinds and kind not in kinds and not (kind == "integer" and "number" in kinds):
        return [f"{path}: {kind}, not {kinds}"]
    out = [f"{path}: {v!r} not in the enum"] if "enum" in schema and v not in schema["enum"] else []
    if kind == "object":
        props = schema.get("properties", {})
        out += [f"{path}: no {k}" for k in schema.get("required", []) if k not in v]
        for k, x in v.items():
            out += misfits(props[k], x, f"{path}.{k}") if k in props else (
                [f"{path}: unknown key {k}"] if schema.get("additionalProperties") is False else [])
    if kind == "array":
        out += [e for n, x in enumerate(v) for e in misfits(schema.get("items", {}), x, f"{path}[{n}]")]
    return out


def test_rendered_records_fit_the_contract_schema():
    schema = json.load(open(SCHEMA))
    assert misfits(schema, {"id": 1, "nope": 2})   # the check itself can fail
    for r in (raw(), raw({"manufacturer_name": "DR ANY BODY"}, protocol_no="NCT01234567 (A)"), json.dumps(empty())):
        wrong = misfits(schema, p.parse(r)[1])   # null dates: the database prints no registration date (contract v2.8)
        assert [e for e in wrong if not re.search(r"registration_(date|year): null", e)] == []
