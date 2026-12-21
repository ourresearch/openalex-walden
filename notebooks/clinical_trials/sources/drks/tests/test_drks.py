"""Offline tests for the DRKS harvester and parser, on made-up records (no real trial, person or address)."""
import copy
import io
import json
import os
import re
import sys
import zipfile

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..", "..", "..")
sys.path[:0] = [os.path.dirname(HERE), os.path.join(ROOT, "sources", "common"), os.path.join(ROOT, "trial_build", "lib")]
import harvest_drks as h  # noqa: E402
import parse_drks as p  # noqa: E402
import registry_trial as rt  # noqa: E402

EN, DE = {"locale": "en"}, {"locale": "de"}


def card(kind, org="University Hospital Musterstadt", other=None, **kw):
    return {"idContactIdType": {"type": kind}, "otherType": other, "contact": {
        "streetAndNo": "Musterweg 1", "city": "Musterstadt", "zip": "01234", "country": "DE",
        "email": "erika.mustermann@example.org", "fax": "+49 30 0000000", "phone": "+49 30 5550001", "title": "Prof. Dr.",
        "firstName": "Erika", "lastName": "Mustermann", "url": "https://example.org/em", "affiliation": org, **kw}}


BASE = {
    "drksId": "DRKS00099999", "trialStatus": "UPDATED", "registrationDrks": "2025-03-04", "registrationType": "PROSPECTIVE",
    "lastUpdate": "2026-01-02", "sponsored": True, "url": "https://clinicaltrials.gov/study/NCT00000001",
    "trialDescriptions": [
        {"idLocale": DE, "acronym": "MUSTER", "title": "Eine Musterstudie", "summary": "Text", "scientificSummary": None},
        {"idLocale": EN, "acronym": "MUSTER", "title": "A sample trial.",
         "summary": "Write to erika@example.org or call Tel: 030 1234567.", "scientificSummary": "More text"}],
    "observationalGroups": [{"idArm": {"arm": 1, "locale": "en"}, "comment": "Drug A, 5 mg"}],
    "trialContacts": [card("PRIMARY_SPONSOR"), card("SCIENTIFIC_QUERIES"), card("PUBLIC_QUERIES", firstName="Nobody"),
                      card("PRINCIPAL_COORDINATING_INVESTIGATOR"),
                      card("COLLABORATOR_OTHER_ADDRESS", other="OTHER_PRINCIPAL_COORDINATING_INVESTIGATOR", firstName="Max"),
                      card("COLLABORATOR_OTHER_ADDRESS", other="OTHER_PUBLIC_QUERIES", firstName="Nobody"),
                      card("SECONDARY_SPONSOR", org="Muster Pharma GmbH")],
    "materialSupports": [{"type": "INSTITUTIONAL", "contact": {"affiliation": "University Hospital Musterstadt"}},
                         {"type": "PUBLIC_FUNDING", "contact": {"affiliation": "Muster Research Council",
                                                                "email": "grants@example.org"}}],
    "studyCharacteristic": {
        "type": "INTERVENTIONAL", "allocation": "RANDOMIZED_CONTROLLED_TRIAL", "assignment": "PARALLEL",
        "blindingType": "BLINDED", "blindingWhoList": [{"idBlindingWho": {"blindingWho": w}} for w in (
            "PATIENT_SUBJECT", "DATA_ANALYST", "CAREGIVER")],
        "controlTypes": [{"idControlType": {"controlType": "PLACEBO"}}], "phase": "PHASE_II_III", "purpose": "TREATMENT",
        "timing": None, "duration": None, "characteristicDescriptions": [
            {"idLocale": EN, "primaryOutcome": "Pain", "secondaryOutcome": None, "typeOfHiddenAllocation": None,
             "typeOfSequenceGeneration": None}]},
    "trialResults": {
        "ipdSharingPlan": True, "plannedPublication": "2027", "firstPublication": "2025-12-01",
        "firstResultPublication": "2025-12-05",
        "trialResultsDescriptions": [{"idLocale": EN, "ipdSharingPlanDescription": "Ask erika@example.org",
                                      "briefSummaryOfResultsDescription": "It worked"}],
        "publications": [
            {"type": "RESULT", "link": "https://doi.org/10.1234/S0000(25)00001-X", "description": "A paper", "document": None},
            {"type": "ABSTRACT", "link": "https://pubmed.ncbi.nlm.nih.gov/12345/", "description": "Plan", "document":
                {"name": "plan.pdf", "file": {"base64Encoded": "QUJD"}}},
            {"type": "TRIALPROTOCOL", "link": None, "description": "Muster E (2025) J Muster doi:10.1234/abc.", "document": None},
            {"type": "OTHER", "link": None, "description": "Final report", "document": None}],
        "relatedDrksTrials": [{"drksId": "DRKS00000001", "description": "Pilot study"}]},
    "secondaryIds": {"otherPrimaryRegisterId": "NCT 00000001", "otherPrimaryRegisterName": "ClinicalTrials.gov",
                     "universalTrialNumber": "U1111-0000-0000", "eudraCtNumber": "2020-000000-11",
                     "eudamedNumber": "CIV-00-00-000000", "noOtherIdentificationNumbersAvailable": False},
    "otherSecondaryIds": [{"value": "18452029", "description": "ISRCTN Register"}, {"value": "AB-01", "description": "sponsor-id"},
                          {"value": "0000000", "description": "bfarm-nr"}, {"value": None, "description": None},
                          {"value": "clinicaltial.gov", "description": "NCT00000002"},
                          {"value": "MFG", "description": "sponsor-id - MU0000/1-1"}],
    "studiedHealthConditions": [
        {"type": "MAIN", "catalog": "ICD10", "code": "K00.0", "studiedHealthConditionDescriptions": [
            {"idLocale": DE, "comment": "Musterkrankheit"}, {"idLocale": EN, "comment": "Sample disease"}]},
        {"type": "OTHER", "catalog": "ICD10", "code": "K00.1", "studiedHealthConditionDescriptions": [
            {"idLocale": DE, "comment": "Nur deutsch"}, {"idLocale": EN, "comment": None}]},
        {"type": "OTHER", "catalog": "FREETEXT", "code": None, "studiedHealthConditionDescriptions": [
            {"idLocale": EN, "comment": "A long description of who is studied. " * 6}]},
        {"type": "OTHER", "catalog": None, "code": None, "studiedHealthConditionDescriptions": []}],
    "recruitment": {
        "institutes": [{"type": "UNI_MEDICAL_CENTER", "name": "Clinic for Samples, Musterstraße 12a, 01234 Musterstadt",
                        "city": "01234 Musterstadt, Deutschland"},
                       {"type": "PRACTICE", "name": None, "city": "deutschlandweit"}, {"type": "OTHER", "name": "Web", "city": "Online"}],
        "countries": [{"idCountry": {"code": "DE"}}], "centricType": "MULTICENTRIC", "gender": "FEMALE",
        "minimumAge": {"amount": 6, "unit": "MONTHS"}, "maximumAge": {"amount": None, "unit": "NO_MAX_AGE"},
        "totalParticipants": None, "plannedParticipants": 120, "status": "RECRUITING",
        "recruitmentDescriptions": [{"idLocale": EN, "reasonDescription": None, "exclusionCriteria": "x", "inclusionCriteria": "y"}],
        "scheduledStartDate": "2025-04-01", "scheduledCompletionDate": "2027-04-01", "actualStartDate": "2025-04-20",
        "actualCompletionDate": None, "healthyVolunteers": False},
    "ethicsCommittee": {"applicationDate": "2025-01-01", "number": "EK 00/25", "ethicVotes": [
        {"dateOfVote": "2025-02-01", "vote": "APPROVED", "type": "ETHICS_COMMITTEE", "contact": {
            "affiliation": "Ethics Committee Musterstadt", "lastName": "Chair", "phone": "+49 30 5550002"}}]},
}
EMPTY = {"drksId": "DRKS00099998", "trialDescriptions": [{"idLocale": DE, "title": "Nur ein Titel"}]}


OLD = dict(BASE, registrationDrks="2019-01-01", lastUpdate="2024-12-31")   # not covered by DRKS's licence


def rec(**kw):
    """BASE with changes: 'a/b' keys reach into it."""
    r = copy.deepcopy(BASE)
    for path, v in kw.items():
        *up, last = path.split("__")
        at = r
        for k in up:
            at = at[k]
        at[last] = v
    return r


def facts(r):
    return p.facts(h.row(r)["raw"])


def zipped(body, streamed=True, name="DRKS_all.json", extra=None):
    """The dump as DRKS sends it: one deflated file whose sizes follow it."""
    class Pipe(io.RawIOBase):   # can't seek, so zipfile writes a data descriptor
        def __init__(self):
            self.b = bytearray()

        def writable(self):
            return True

        def write(self, x):
            self.b += x
            return len(x)
    out = Pipe() if streamed else io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(name, body)
        if extra:
            z.writestr("more.json", extra)
    return bytes(out.b) if streamed else out.getvalue()


def pieces(b, n):
    return [b[i:i + n] for i in range(0, len(b), n)]


# --- the dump ------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("streamed", [True, False])
@pytest.mark.parametrize("n", [1, 7, 1000, 1 << 20])
def test_dump_is_read_whole_at_any_chunk_size(streamed, n):
    recs = [{"drksId": f"DRKS{i:08d}", "t": "ä€😀 \"}],{[" * i} for i in range(12)]
    body = json.dumps(recs, ensure_ascii=False).encode()
    assert list(h.records(h.unzip(pieces(zipped(body, streamed), n)))) == recs
    assert list(h.records([b" [ ]\n"])) == []


def test_the_dumps_small_text_files_are_known_and_changed_terms_stop_the_harvest():
    def dump(**files):
        out = io.BytesIO()
        with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
            z.writestr("DRKS_all_20261212.json", b"[]")
            for name, text in files.items():
                z.writestr(name + ".txt", text)
        return [out.getvalue()]
    assert b"".join(h.unzip(dump(JSON_specification="x", Please_open_this_file="y"))) == b"[]"
    with pytest.raises(RuntimeError, match="Terms_of_Use.txt changed"):
        list(h.unzip(dump(Terms_of_Use="other terms")))


def test_a_dump_that_breaks_off_or_is_damaged_fails():
    z = zipped(json.dumps([BASE] * 3).encode())
    for cut in (10, 40, len(z) // 3):
        with pytest.raises(h.DumpError):
            list(h.records(h.unzip([z[:cut]])))
    at = z.index(b"PK\x07\x08") + 4
    with pytest.raises(h.DumpError, match="checksum"):
        list(h.unzip([z[:at] + b"\0\0\0\0" + z[at + 4:]]))
    for body in (b'[{"a":1},{"b":', b'[{"a":1}', b"", b'{"a":1}', b'[{"a":1}] x', b"<html>"):
        with pytest.raises(h.DumpError):
            list(h.records([body]))
    with pytest.raises(RuntimeError, match="doesn't know"):
        list(h.unzip([zipped(b"[]", extra=b"[]")]))
    with pytest.raises(h.DumpError, match="no zip file"):
        list(h.unzip([b"<!DOCTYPE html>" + b" " * 60]))


class Reply:
    status_code = 200

    def __init__(self, body=b"", text="", url="", status=200):
        self.body, self.text, self.url, self.status_code = body, text, url, status

    def __enter__(self):
        return self

    def __exit__(self, *a):
        pass

    def raise_for_status(self):
        if self.status_code >= 400:
            raise h.requests.HTTPError(str(self.status_code))

    def iter_content(self, n):
        return iter(pieces(self.body, n))


def test_harvest_retries_a_broken_dump_and_yields_each_trial_once(monkeypatch):
    many = [dict(BASE, drksId=f"DRKS{i:08d}", url=os.urandom(300).hex(), registrationDrks="2025-06-01", lastUpdate="2025-06-01")
            for i in range(300)]
    many[7].update(registrationDrks="2024-06-01", lastUpdate="2024-06-01")   # not covered by the licence: its facts only
    monkeypatch.setattr(h, "registry_count", lambda log: 300)
    z = zipped(json.dumps(many).encode())
    replies = [Reply(status=503), Reply(z[:len(z) // 2]), Reply(z)]
    monkeypatch.setattr(h.requests, "get", lambda *a, **k: replies.pop(0))
    slept = []
    monkeypatch.setattr(h.time, "sleep", slept.append)
    rows = list(h.harvest(log=lambda s: None))
    assert [r["registration_number"] for r in rows] == [r["drksId"] for r in many]
    assert [i for i, r in enumerate(rows) if r["rights"] != "cc-by"] == [7] and rows[7]["rights"] == "drks-facts"
    assert not replies and min(slept) >= 10


def test_harvest_stops_at_a_refusal_or_an_unreadable_record(monkeypatch):
    monkeypatch.setattr(h.time, "sleep", lambda s: None)
    monkeypatch.setattr(h, "registry_count", lambda log: 300)
    short = zipped(json.dumps([dict(BASE, drksId="DRKS00000001")]).encode())
    monkeypatch.setattr(h.requests, "get", lambda *a, **k: Reply(short))
    with pytest.raises(RuntimeError, match="its search says 300"):
        list(h.harvest(log=lambda s: None))
    monkeypatch.setattr(h.requests, "get", lambda *a, **k: Reply(status=403))
    with pytest.raises(RuntimeError, match="refuses"):
        list(h.harvest(log=lambda s: None))
    monkeypatch.setattr(h.requests, "get", lambda *a, **k: Reply(zipped(b'[{"drksId":null}]')))
    with pytest.raises(ValueError, match="without a DRKS number"):
        list(h.harvest(log=lambda s: None))


def test_expected_reads_the_total_of_an_empty_search():
    page = ('<form id="searchForm" action="/search/en;jsessionid=1" method="post"><input type="hidden" name="searchForm" '
            'value="searchForm" /><button name="searchForm:j_1" type="submit"><input type="text" name="searchForm:q" value="" />'
            '<input type="checkbox" name="searchForm:c" /></form>')
    assert h.search_form(page) == ("/search/en;jsessionid=1", {"searchForm": "searchForm", "searchForm:q": "", "searchForm:j_1": ""})
    assert h.result_count("<b>23.141</b>\n <span>Search results</span>") == 23141
    for bad in ("<p>No results found.</p>", ""):
        with pytest.raises(RuntimeError):
            h.result_count(bad)
    with pytest.raises(RuntimeError):
        h.search_form("<html></html>")


# --- rights --------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("registered,updated,want", [
    ("2025-01-01", "2025-01-01", "cc-by"), ("2025-03-04", "2026-01-02", "cc-by"),
    ("2024-12-31", "2025-06-01", "cc-by"), ("2015-01-01", "2026-06-01", "cc-by"),   # updated since 2025 is enough
    ("2025-01-01", "2024-12-31", "cc-by"), (None, "2025-06-01", "cc-by"), ("2025-06-01", None, "cc-by"),
    ("2015-01-01", "2016-01-01", "drks-facts"), ("2024-12-31", "2024-12-31", "drks-facts"), (None, None, "drks-facts"),
    ("2025", "2024-06-01", "drks-facts")])   # a year alone is no date
def test_rights_need_registration_or_update_from_2025(registered, updated, want):
    r = rec(registrationDrks=registered, lastUpdate=updated)
    assert h.rights(r) == want
    assert p.covered(r) == (want == "cc-by")   # the parser's copy of the rule
    assert p.facts(h.row(r)["raw"])["license"] == ("cc-by" if want == "cc-by" else None)


def test_prose_stays_only_where_the_licence_covers_it():
    prose = ("Text", "More text", "Drug A, 5 mg", "Pain", "It worked", "Pilot study")
    ours = h.row(BASE)["raw"]
    assert all(x in ours for x in prose)
    older = h.row(OLD)["raw"]
    assert not any(x in older for x in prose)


def test_an_older_record_keeps_its_basic_facts_and_nobodys_name():
    raw, f, full = h.row(OLD)["raw"], facts(OLD), facts(BASE)
    for x in ("Mustermann", "Erika", "PRINCIPAL", "SCIENTIFIC", "Research Council", "plannedParticipants", "gender",
              "publications", "minimumAge", "allocation", "ethicVotes"):
        assert x not in raw, x
    assert set(f) == p.BASIC and f["license"] is None
    dates = {"registration_date", "first_posted_date", "last_updated_date", "license"}
    assert {k for k in p.BASIC if f[k] != full[k]} == dates   # what is kept reads exactly as in a covered record
    assert f["study_type"] and f["sites"] and f["title"] and f["conditions"] and f["countries"] and f["secondary"] and f["sponsors"] and f["phases"] and f["status"]
    study, record, slots = p.parse(h.row(OLD)["raw"])
    assert record["investigators"] == record["funders"] == [] and record["enrollment"] is None
    assert record["sites"] and record["masking"] is None
    assert record["eligibility"] is None and record["is_masked"] is None
    assert [x["display_name"] for x in record["study_designs"]] == ["Clinical Trial"]   # randomized or not isn't kept
    assert record["primary_registration"]["license"] is None and slots["officials"] == slots["references"] == []


@pytest.mark.parametrize("name,want", [
    ("University Hospital X, Direktor: Univ.-Prof. Dr. med. A. Muster, MBA", "University Hospital X, MBA"),
    ("Klinikum X / Tagesklinik (Dr. Erika Muster-Beispiel)", "Klinikum X, Tagesklinik"), ("Praxis Dr. Muster", ""),
    ("Klinik für Innere Medizin Prof. Dr. Muster", ""), ("Dr. Muster Pharma GmbH", "Dr. Muster Pharma GmbH"),
    ("Kliniken Dr. Muster gGmbH", "Kliniken Dr. Muster gGmbH"), ("Uni X, Dr. Muster-Institut", "Uni X, Dr. Muster-Institut"),
    ("Dresden (Mitte), Klinik", "Dresden (Mitte), Klinik")])
def test_an_older_record_names_no_person_beside_an_organization(name, want):
    assert h.nobody(name) == want
    institutes = [{"type": "OTHER", "name": name, "city": "Musterstadt"}]
    old, new = (facts(dict(r, recruitment=dict(BASE["recruitment"], institutes=institutes)))["sites"][0]["name"] for r in (OLD, BASE))
    assert (old or "") == want and new == name   # a record under the licence reads as printed


def test_an_older_record_sponsored_by_a_person_names_no_sponsor():
    r = dict(OLD, trialContacts=[card("PRIMARY_SPONSOR", org=None)])
    assert "Mustermann" not in h.row(r)["raw"] and facts(r)["sponsors"] == []


# --- cleaning ------------------------------------------------------------------------------------------------------

def test_contact_details_are_cut():
    before = copy.deepcopy(BASE)
    raw = h.row(BASE)["raw"]
    assert BASE == before   # clean() leaves its input alone
    for x in ("@", "example.org", "030 1234567", "5550001", "5550002", "Musterweg", "Musterstraße", '"zip"', "Nobody", "Chair",
              "base64", "QUJD", "ipdSharingPlanDescription"):
        assert x not in raw, x
    r = json.loads(raw)
    sponsor, queries = r["trialContacts"][0]["contact"], r["trialContacts"][1]["contact"]
    assert sponsor == {"city": "Musterstadt", "country": "DE", "affiliation": "University Hospital Musterstadt"}
    assert queries["lastName"] == "Mustermann" and queries["title"] == "Prof. Dr."
    assert [h.contact_type(c) for c in r["trialContacts"]] == [
        "PRIMARY_SPONSOR", "SCIENTIFIC_QUERIES", "PRINCIPAL_COORDINATING_INVESTIGATOR",
        "OTHER_PRINCIPAL_COORDINATING_INVESTIGATOR", "SECONDARY_SPONSOR"]


@pytest.mark.parametrize("text,place,want", [
    ("Write to a.b@uni-x.example now", False, "Write to now"), ("a.b(at)uni-x.example", False, ""), ("x [at] uni.example", False, ""),
    ("Call +49 (0) 30 123-4567 or wait", False, "Call or wait"), ("Fax: 030/1234567", False, ""),
    ("phone: 3 days, phone 12", False, "phone: 3 days, phone 12"), ("RM@H project, 46 (a)/2020", False, "RM@H project, 46 (a)/2020"),
    ("doi 10.1016/0271-5309(86)90008-x", False, "doi 10.1016/0271-5309(86)90008-x"), ("20 bis 30 Uhr", True, "20 bis 30 Uhr"),
    ("Clinic X, Kennedy-Ufer 2, 01234 Ort", True, "Clinic X, 01234 Ort"), ("Clinic Breslauer Str. 201 01234 Ort", True, "Clinic 01234 Ort"),
    ("dressing applied during 20 weeks", False, "dressing applied during 20 weeks"), ("Musterallee 35", True, ""),
    ("Clinic; Musterstraße 5; 01234 Ort", True, "Clinic; 01234 Ort")])
def test_scrub(text, place, want):
    assert h.scrub(text, place) == want


def test_an_unknown_field_is_dropped_and_counted():
    h.DROPPED_UNKNOWN.clear()
    r = rec(newField="secret", recruitment__newThing={"a": 1}, lastUpdate=BASE["lastUpdate"])
    r["trialContacts"].append(card("DATA_PROTECTION_OFFICER"))
    r["trialContacts"][0]["contact"]["mobile"] = "secret"
    r["recruitment"]["gender"] = {"now": "secret"}   # a plain value that became an object
    r["secondaryIds"] = "secret"                     # an object that became a plain value
    raw = h.row(r)["raw"]
    assert "secret" not in raw and "DATA_PROTECTION" not in raw
    assert dict(h.DROPPED_UNKNOWN) == {"/newField": 1, "/recruitment/newThing": 1, "/trialContacts/contact/mobile": 1,
                                       "/recruitment/gender": 1, "/secondaryIds": 1, "/trialContacts[DATA_PROTECTION_OFFICER]": 1}
    h.DROPPED_UNKNOWN.clear()
    h.row(BASE)
    assert not h.DROPPED_UNKNOWN


def test_a_person_named_as_sponsor_keeps_the_name():
    r = rec(trialContacts=[card("PRIMARY_SPONSOR", org=None)])
    assert facts(r)["sponsors"] == [{"name": "Erika Mustermann", "is_lead": True, "person": True, "country_code": "DE"}]
    assert p.parse(h.row(r)["raw"])[1]["sponsors"][0]["institution"] is None


# --- facts ---------------------------------------------------------------------------------------------------------

def test_facts():
    f = facts(BASE)
    assert f["title"] == "A sample trial." and f["acronym"] == "MUSTER" and f["study_type"] == "interventional"
    assert (f["randomized"], f["phases"], f["masking"], f["is_masked"]) == (True, [2, 3], 3, True)
    assert f["registration_date"] == f["first_posted_date"] == "2025-03-04" and f["last_updated_date"] == "2026-01-02"
    assert f["start"] == ["2025-04-20", False] and f["completion"] == ["2027-04-01", True]
    assert (f["enrollment"], f["enrollment_is_estimated"]) == (120, True) and f["results_posted_date"] == "2025-12-05"
    assert f["conditions"][:2] == ["Sample disease", "Nur deutsch"]
    assert f["sponsors"] == [
        {"name": "University Hospital Musterstadt", "is_lead": True, "person": False, "country_code": "DE"},
        {"name": "Muster Pharma GmbH", "is_lead": False, "person": False, "country_code": "DE"}]
    assert f["funders"] == ["Muster Research Council"]   # the institution's own budget is no funder
    assert [(x["name"], x["role"]) for x in f["investigators"]] == [
        ("Erika Mustermann", "principal-investigator"), ("Max Mustermann", "principal-investigator"),
        ("Erika Mustermann", "scientific-contact")]
    assert f["sites"] == [
        {"name": "Clinic for Samples, 01234 Musterstadt", "city": "Musterstadt", "country": "Germany", "country_code": "DE"},
        {"name": "Web", "city": None, "country": "Germany", "country_code": "DE"}]
    assert "national" not in f and p.unmapped(h.row(BASE)["raw"]) == []


def test_secondary_ids():
    assert [(s["id"], s["type"]) for s in facts(BASE)["secondary"]] == [
        ("NCT00000001", "ClinicalTrials.gov"), ("2020-000000-11", "EudraCT Number"), ("U1111-0000-0000", "UTN"),
        ("CIV-00-00-000000", "EUDAMED Number"), ("ISRCTN18452029", "ISRCTN Register"), ("AB-01", "protocol"),
        ("0000000", "bfarm-nr"), ("NCT00000002", "clinicaltial.gov"), ("MU0000/1-1", "MFG"),
        ("NCT00000001", "URL of the study"), ("EK 00/25", "Ethics committee number")]
    f = facts(BASE)
    assert rt.secondary_ids(f) == ["AB-01", "NCT00000001", "2020-000000-11", "U1111-0000-0000", "CIV-00-00-000000",
                                   "ISRCTN18452029", "0000000", "NCT00000002", "MU0000/1-1", "EK 00/25"]
    assert p.side(f)["cites"] == {"nct": ["NCT00000001", "NCT00000002"], "eudract": ["2020-000000-11"],
                                  "utn": ["U1111-0000-0000"], "isrctn": ["ISRCTN18452029"]}
    assert p.side(f)["protocol"] == ["AB-01"]


@pytest.mark.parametrize("value,issuer,want", [
    ("01234567", "ClinicalTrials.gov", [("NCT01234567", "ClinicalTrials.gov")]), ("n/a", None, []), ("-", "keine", []),
    ("NCT00000003 / NCT00000004", "ClinicalTrials.gov", [("NCT00000003", "ClinicalTrials.gov"), ("NCT00000004", "ClinicalTrials.gov")]),
    ("2022-500000-12-00", "EU-CTR", [("2022-500000-12-00", "EU-CTR")]), ("X-V1.1", "Uniklinik (Protokollnummer)", [("X-V1.1", "protocol")]),
    ("DRKS00000009", "Parent trial", [("DRKS00000009", "Parent trial")]), ("01AB0000", "Ministry", [("01AB0000", "Ministry")])])
def test_numbers(value, issuer, want):
    assert p.numbers(value, issuer) == want


@pytest.mark.parametrize("code,slug", [
    ("PENDING", "not-yet-recruiting"), ("RECRUITING", "recruiting"), ("INVITE_ONLY", "enrolling-by-invitation"),
    ("SUSPENDED", "suspended"), ("COMPLETE_FOLLOW_UP_CONTINUING", "active-not-recruiting"),
    ("COMPLETE_FOLLOW_UP_COMPLETE", "completed"), ("DISCONTINUED", "terminated"), ("WITHDRAWN", "withdrawn")])
def test_each_status(code, slug):
    f = facts(rec(recruitment__status=code))
    assert (f["status"], f["raw_status"]) == (slug, p.STATUS[code])


def test_unknown_words_are_null_and_reported():
    r = rec(recruitment__status="PAUSED", studyCharacteristic__phase="PHASE_V", studyCharacteristic__type="REGISTRY",
            studyCharacteristic__allocation="COIN", recruitment__gender="OTHER", recruitment__minimumAge={"amount": 1, "unit": "HOURS"})
    f = facts(r)
    assert (f["status"], f["raw_status"], f["phases"], f["study_type"], f["randomized"]) == (None, "PAUSED", [], None, None)
    assert f["eligibility"]["sex"] is None and f["eligibility"]["parsed"] is False
    assert set(p.unmapped(h.row(r)["raw"])) == {("status", "PAUSED"), ("phase", "PHASE_V"), ("study type", "REGISTRY"),
                                               ("allocation", "COIN"), ("sex", "OTHER"), ("age unit", "HOURS")}


@pytest.mark.parametrize("kind,roles,want", [
    ("OPEN", [], (0, False)), ("BLINDED", [], (None, True)), ("BLINDED", ["DATA_ANALYST"], (1, True)),
    ("BLINDED", sorted(p.MASKED_ROLES), (4, True)), (None, [], (None, None))])
def test_masking(kind, roles, want):
    r = rec(studyCharacteristic__blindingType=kind,
            studyCharacteristic__blindingWhoList=[{"idBlindingWho": {"blindingWho": w}} for w in roles])
    got = p.parse(h.row(r)["raw"])[1]
    assert (got["masking"], got["is_masked"]) == want


@pytest.mark.parametrize("lo,hi,want", [
    ({"amount": 18, "unit": "YEARS"}, {"amount": 64, "unit": "YEARS"}, (18, 64, "18 Years", "64 Years", False, True, False)),
    ({"amount": None, "unit": "NO_MIN_AGE"}, {"amount": 28, "unit": "DAYS"}, (None, 0.0767, "no minimum age", "28 Days", True, False, False)),
    ({"amount": 24, "unit": "WEEK_OF_PREGNANCY"}, {"amount": None, "unit": "NO_MAX_AGE"},
     (None, None, "24 Weeks of pregnancy", "no maximum age", None, None, None)),
    ({"amount": None, "unit": "YEARS"}, {"amount": None, "unit": None}, (None, None, None, None, None, None, None))])
def test_ages(lo, hi, want):
    e = p.parse(h.row(rec(recruitment__minimumAge=lo, recruitment__maximumAge=hi))["raw"])[1]["eligibility"]
    assert (e["minimum_age_years"], e["maximum_age_years"], e["raw_minimum_age"], e["raw_maximum_age"], e["accepts_children"],
            e["accepts_adults"], e["accepts_older_adults"]) == want


def test_dates_and_size_prefer_what_happened():
    f = facts(rec(recruitment__totalParticipants=0, recruitment__actualCompletionDate="2026-01-01", recruitment__actualStartDate=None))
    assert (f["enrollment"], f["enrollment_is_estimated"]) == (0, False)
    assert f["start"] == ["2025-04-01", True] and f["completion"] == ["2026-01-01", False]


@pytest.mark.parametrize("value,want", [
    ("Berlin", "Berlin"), ("34308 Bad Emstal", "Bad Emstal"), ("A- 5571 Mariapfarr", "Mariapfarr"), ("9053 - Teufen", "Teufen"),
    ("Innsbruck, Österreich", "Innsbruck"), ("Frankfurt (Oder)", "Frankfurt (Oder)"), ("Online", None), ("Deutschland", None),
    ("bundesweit", None), ("Klinikum Innenstadt", None), ("Saarland", None), ("Hamburg, Kiel", None), ("Ulm und Umgebung", None),
    ("Homburg/Saar", "Homburg/Saar"), ("Stralsund", "Stralsund"), ("A/B /C", None), ("Cancer Centre (UK)", None), ("via https://example.org", None), ("Dorf 2. 01234 Ort", None), ("", None), (None, None)])
def test_city(value, want):
    assert p.city(value) == want


def test_a_site_has_a_country_only_when_the_trial_recruits_in_one():
    f = facts(rec(recruitment__countries=[{"idCountry": {"code": c}} for c in ("DE", "AT")]))
    assert f["countries"] == ["DE", "AT"] and {s["country_code"] for s in f["sites"]} == {None}


def test_references():
    assert facts(BASE)["references"] == [
        {"pmid": None, "doi": "10.1234/s0000(25)00001-x", "type": "result"}, {"pmid": "12345", "doi": None, "type": "studyabstract"},
        {"pmid": None, "doi": "10.1234/abc", "type": "protocolarticle"}]
    two = {"link": None, "description": "10.1234/a and 10.1234/b"}
    assert p.link(two) == (None, None)   # which of the two is the entry's paper isn't said
    assert p.link({"link": "https://j.example/doi/full/10.1234/q.1/full?x=1", "description": ""}) == (None, "10.1234/q.1")


# --- the rendered record -------------------------------------------------------------------------------------------

def test_rendered_record():
    f, r, s = p.parse(h.row(BASE)["raw"])
    assert r["display_name"] == "A sample trial" and r["ids"] == {"openalex": "https://openalex.org/R_TBD", "drks": "DRKS00099999"}
    reg = r["primary_registration"]
    assert reg["id"] == "drks:DRKS00099999" and reg["license"] == "cc-by" and reg["display_name"] == "A sample trial."
    assert reg["landing_page_url"] == "https://drks.de/search/en/trial/DRKS00099999"
    assert [i["raw_author_name"] for i in r["investigators"]] == ["Erika Mustermann", "Max Mustermann"]   # one entry a person
    assert r["conditions"] == ["Sample disease", "Nur deutsch"]   # the long description is left out
    assert r["interventions"] == r["arms"] == r["primary_outcomes"] == []
    assert s["funders"] == [{"position": 0, "raw_funder_name": "Muster Research Council"}] and s["has_results"]
    assert p.render(f, {}) == r and p.slots(f) == s
    assert not re.search(r"Drug A|More text|It worked|@", json.dumps([f, r, s]))


def test_a_record_with_nothing_but_a_title_renders():
    row = h.row(EMPTY)
    assert row["registry_last_updated"] is None and row["rights"] == "drks-facts"
    f, r, s = p.parse(row["raw"])
    assert r["display_name"] == "Nur ein Titel" and r["status"] is None and r["eligibility"] is None and r["is_masked"] is None
    assert r["sponsors"] == r["sites"] == r["countries"] == r["secondary_ids"] == [] and r["enrollment"] is None
    assert s["lead_sponsor"] is None and not s["has_results"] and p.side(f)["cites"] == {}
    assert p.parse(h.row({"drksId": "DRKS00099997"})["raw"])[1:] == (None, None)   # no title: left out
