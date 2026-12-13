"""Offline tests for the ISRCTN harvester and parser (oxjob #3265), on a synthetic record."""
import datetime as dt
import json
import os
import re
import sys
import xml.etree.ElementTree as ET

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, os.path.join(HERE, "..", "..", "registry_pairs"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "ingest", "lib"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "trial_build", "lib"))
import contact_emails as ce  # noqa: E402
import isrctn_harvest as h  # noqa: E402
import parse_isrctn as p  # noqa: E402

RAW = """<fullTrial xmlns="http://www.67bricks.com/isrctn">
  <trial lastUpdated="2026-06-29T14:57:07.56784678Z" version="3" isPublished="true">
    <isrctn dateAssigned="2020-04-02T09:33:50.660Z">12345678</isrctn>
    <trialDescription><title>A trial.</title><plainEnglishSummary>Contact a.person@uni.ac.uk</plainEnglishSummary>
      <ethicsApproval>Committee, 0207 104 8079, x@nhs.net</ethicsApproval><scientificTitle>A trial, in full</scientificTitle><acronym>AT</acronym>
      <primaryOutcome>prose that must never be read</primaryOutcome></trialDescription>
    <externalRefs><doi>10.1186/ISRCTN12345678</doi><eudraCTNumber>2020-001113-21</eudraCTNumber>
      <clinicalTrialsGovNumber>nct04381936</clinicalTrialsGovNumber><irasNumber>281712</irasNumber>
      <secondaryNumbers><secondaryNumber numberType="ctis" canonicalSecondaryNumber="2020-001113-21">CTIS2020-001113-21</secondaryNumber>
        <secondaryNumber numberType="Grant Code">MR/X123</secondaryNumber></secondaryNumbers></externalRefs>
    <trialDesign><primaryStudyDesign>Interventional</primaryStudyDesign>
      <secondaryStudyDesign>Randomised controlled trial</secondaryStudyDesign>
      <overallEndDate>2028-09-30T00:00:00.000Z</overallEndDate></trialDesign>
    <participants><recruitmentCountries><country>England</country><country>Viet Nam</country></recruitmentCountries>
      <trialCentres><trialCentre id="c1"><name>Site A</name><address>C/O Pat, pat@nihr.ac.uk</address><city>Oxford</city><rtsId>RFR0H@2.16.840.1</rtsId><country>England</country></trialCentre>
        <trialCentre id="c2"><name></name><city>Hanoi</city><country>Viet Nam</country></trialCentre></trialCentres>
      <gender>Female</gender><lowerAgeLimit value="6" unit="months"/><healthyVolunteersAllowed>false</healthyVolunteersAllowed>
      <targetEnrolment>500</targetEnrolment><totalFinalEnrolment>0</totalFinalEnrolment>
      <recruitmentStart>2020-03-19T00:00:00.000Z</recruitmentStart><recruitmentEnd>2027-03-31T00:00:00.000Z</recruitmentEnd>
      <recruitmentStatusOverride/></participants>
    <conditions><condition><description>Pneumonia</description></condition></conditions>
    <interventions><intervention><interventionType>Drug</interventionType><phase>Phase II/III</phase>
      <drugNames>Dexamethasone</drugNames><description>prose</description></intervention></interventions>
    <outputs><output outputType="basicresults" dateCreated="2024-05-01T00:00:00.000Z"/>
      <output outputType="resultsarticle" dateCreated="2021-02-25T00:00:00.000Z"><externalLink url="https://pubmed.ncbi.nlm.nih.gov/32678530/"/></output></outputs>
    <parties><contactId>p1</contactId><contactId>p2</contactId><contactId>p3</contactId><sponsorId>s1</sponsorId><sponsorId>s2</sponsorId><funderId>f1</funderId></parties>
  </trial>
  <contact id="p1"><forename>Ada</forename><surname>Lovelace</surname><orcid>https://orcid.org/0000-0002-9822-1586</orcid>
    <contactTypes><contactType>Principal investigator</contactType><contactType>Scientific</contactType></contactTypes>
    <contactDetails><address>1 Road</address><city>Oxford</city><email>a@b.c</email><telephone>1</telephone></contactDetails><privacy>Public</privacy></contact>
  <contact id="p2"><forename>Pat</forename><surname>Public</surname><contactTypes><contactType>Public</contactType></contactTypes><privacy>Public</privacy></contact>
  <contact id="p3"><forename>Hidden</forename><surname>Person</surname><orcid>0000-0001-0000-0000</orcid>
    <contactTypes><contactType>Scientific</contactType></contactTypes><privacy>Protected</privacy></contact>
  <sponsor id="s1"><organisation>University of Oxford</organisation><sponsorType>University/education</sponsorType><rorId>https://ror.org/052gg0110</rorId></sponsor>
  <sponsor id="s2"><organisation>Some Company</organisation><sponsorType>Industry</sponsorType></sponsor>
  <funder id="f1"><name>Wellcome Trust</name><fundRef>http://dx.doi.org/10.13039/100004440</fundRef></funder>
</fullTrial>"""
TODAY = dt.date(2026, 12, 10)


def test_render_facts():
    r = p.render(RAW, today=TODAY)
    assert r["registration_number"] == "ISRCTN12345678"
    assert r["display_name"] == "A trial" and r["primary_registration"]["display_name"] == "A trial."
    assert r["doi"] == r["ids"]["doi"] == "https://doi.org/10.1186/isrctn12345678"
    assert list(r["ids"]) == ["openalex", "doi", "isrctn"]   # only numbers we hold (v2.1); cited ones stay as printed
    assert "nct04381936" in r["secondary_ids"] and "2020-001113-21" in r["secondary_ids"]   # as printed
    assert [d["id"].rsplit("/", 1)[1] for d in r["study_designs"]] == ["randomized-controlled-trial", "clinical-trial"]
    assert r["phases"] == [2, 3]
    assert r["status"]["id"].endswith("/recruiting") and r["primary_registration"]["raw_status"] == "Recruiting"
    assert (r["enrollment"], r["enrollment_is_estimated"]) == (500, True)   # a final count of 0 isn't reported yet
    assert r["countries"] == ["GB", "VN"] and r["sites"][1]["institution"] is None
    lead, *collaborators = r["sponsors"]
    assert lead["is_lead"] is None and lead["raw_institution_name"] == "University of Oxford"   # several: no lead stated
    assert lead["institution"]["type"] == "education" and lead["institution"]["ror"] is None
    assert [(c["institution"]["type"], c["is_lead"]) for c in collaborators] == [("company", None)]
    assert r["primary_registration"]["license"] == "cc-by" and r["has_content"] == {"markdown": False}
    assert r["content_urls"] is None and "registration_works" not in r
    inv = r["investigators"]
    assert len(inv) == 1 and inv[0]["raw_orcid"] == "https://orcid.org/0000-0002-9822-1586"
    assert [x["id"].rsplit("/", 1)[1] for x in inv[0]["contributor_roles"]] == ["principal-investigator", "scientific-contact"]
    e = r["eligibility"]
    assert (e["accepts_female"], e["accepts_male"], e["minimum_age_years"], e["accepts_children"]) == (True, False, 0.5, True)
    assert r["interventions"] == [{"display_name": "Dexamethasone", "type": {"id": "https://openalex.org/intervention-types/drug", "display_name": "Drug"}, "other_names": []}]
    assert r["primary_outcomes"] == [] and "prose" not in str(r)
    assert r["results_posted_date"] == "2024-05-01" and r["primary_registration"]["first_posted_date"] == "2020-04-02"


def test_status_by_day_and_override():
    assert p.status(None, "2020-03-19", "2027-03-31", "2028-09-30", None, dt.date(2020, 1, 1))[0] == "not-yet-recruiting"
    assert p.status(None, "2020-03-19", "2027-03-31", "2028-09-30", None, dt.date(2027, 6, 1))[0] == "active-not-recruiting"
    assert p.status(None, "2020-03-19", "2027-03-31", "2028-09-30", None, dt.date(2029, 1, 1)) == ("completed", "Completed")
    assert p.status("Stopped", "2020-03-19", None, None, 12, TODAY) == ("terminated", "Stopped")
    assert p.status("Stopped ", "2020-03-19", None, None, 12, TODAY)[0] == "terminated"
    assert p.status("Stopped", "2020-03-19", None, None, None, TODAY) == (None, "Stopped")
    assert p.status("Enrolling by Invitation", "2020-03-19", None, "2028-09-30", None, TODAY)[0] == "enrolling-by-invitation"
    assert p.status("Enrolling by Invitation", "2020-03-19", None, "2022-09-30", None, TODAY)[0] == "completed"


def test_completed_that_nobody_confirmed_is_null():
    """Contract v3: "Completed" is worked out from the planned end date. Last edited before it, and it over two calendar
    years past: no status at all. Every edge of the rule, and only for that word."""
    def served(end, updated, today=dt.date(2026, 12, 12), raw=RAW):
        raw = raw.replace("2028-09-30T00", end + "T00").replace('lastUpdated="2026-06-29', f'lastUpdated="{updated}')
        r = p.render(raw, today=today)
        slug = lambda x: x and x["id"].rsplit("/", 1)[1]  # noqa: E731
        assert slug(r["primary_registration"]["status"]) == slug(r["status"])
        return slug(r["status"]), slug(r["last_known_status"]), r["primary_registration"]["raw_status"]
    assert served("2024-12-11", "2024-12-10") == (None, None, "Completed")
    assert served("2024-12-12", "2024-12-10") == ("completed", "completed", "Completed")   # two years to the day: not yet
    assert served("2024-12-11", "2024-12-11") == ("completed", "completed", "Completed")   # edited on the day: confirmed
    assert served("2024-12-11", "2024-12-10", dt.date(2026, 12, 11))[0] == "completed"
    stopped = RAW.replace("<recruitmentStatusOverride/>", "<recruitmentStatusOverride>Suspended</recruitmentStatusOverride>")
    assert served("2020-12-11", "2020-12-10", raw=stopped) == (None, "suspended", "Suspended")   # the general rule


def test_one_person_entered_twice_is_one_investigator():
    """One entry per person (contract v2.5): the same letters or the same ORCID; two different ORCIDs are two people."""
    def people(second, orcid_, m=None):
        raw = RAW.replace("<forename>Hidden</forename><surname>Person</surname><orcid>0000-0001-0000-0000</orcid>",
                          f"{second}<orcid>{orcid_}</orcid>").replace("<privacy>Protected</privacy>", "<privacy>Public</privacy>")
        assert raw.count("Lovelace") >= 1
        return p.render(raw, m, today=TODAY)["investigators"]
    ada = "<forename>Ada</forename><surname>Lovelace</surname>"
    (one,) = people(ada, "")
    assert one["raw_orcid"] == "https://orcid.org/0000-0002-9822-1586" and one["raw_affiliation_strings"] == []
    assert [r["id"].rsplit("/", 1)[1] for r in one["contributor_roles"]] == ["principal-investigator", "scientific-contact"]
    assert len(people("<forename>A. K.</forename><surname>Lovelace</surname>", "0000-0002-9822-1586")) == 1
    assert len(people(ada, "0000-0001-0000-0000")) == 2
    assert len(people("<forename>Alan</forename><surname>Lovelace</surname>", "")) == 2   # a surname is not enough
    who = {"author": {"id": "https://openalex.org/A1", "display_name": "Ada Lovelace"}}
    assert len(people("<forename>Augusta</forename><surname>King</surname>", "", {"investigators": {"Ada Lovelace": who, "Augusta King": who}})) == 1


def test_a_status_word_isrctn_adds_is_reported_not_hidden():
    p.rc.take_new_words()
    r = p.render(RAW.replace("<recruitmentStatusOverride/>", "<recruitmentStatusOverride>Cancelled</recruitmentStatusOverride>"), today=TODAY)
    assert r["status"] is None and r["primary_registration"]["raw_status"] == "Cancelled"
    assert p.rc.take_new_words() == [("trial-statuses", "isrctn", "Cancelled")]


def test_drug_or_device_says_no_type():
    r = p.render(RAW.replace("<interventionType>Drug<", "<interventionType>Drug/Device<"), today=TODAY)
    assert [(i["display_name"], i["type"]) for i in r["interventions"]] == [("Dexamethasone", None)]
    assert p.extras(RAW.replace("<interventionType>Drug<", "<interventionType>Drug/Device<"))["interventions_as_printed"] == [
        ("combination-product", "Dexamethasone")]   # the pair cards stay as they were, with their cached verdicts


def test_links_and_ages():
    assert p._link("https://example.org/search?term=12345") == (None, None)
    assert p._link("https://www.ncbi.nlm.nih.gov/pubmed/?term=32678530") == ("32678530", None)
    assert p._link("https://doi.org/10.1002%2Fabc.123/full") == (None, "10.1002/abc.123")
    assert p.years("6", "Months") == 0.5 and p.years("1", "year") == 1


def test_extras_and_privacy():
    x = p.extras(RAW)
    assert x["references"][0]["pmid"] == "32678530" and x["grant_ids"] == [{"id": "MR/X123", "type": "Grant Code"}]
    assert x["sponsors"][0]["ror"] == "https://ror.org/052gg0110"
    assert x["funders"] == [{"name": "Wellcome Trust"}]   # names only: funders match by name or ROR (#2373)
    assert [c["name"] for c in x["contacts"]] == ["Ada Lovelace", "Pat Public"]
    stripped = ET.tostring(h.clean(ET.fromstring(RAW)), encoding="unicode")
    for gone in ("a@b.c", "1 Road", "Hidden", "0000-0001-0000-0000", "a.person@uni", "8079", "pat@nihr",
                 "prose that must never be read", ">p3<"):
        assert gone not in stripped, gone
    assert "Oxford" in stripped and "RFR0H@2.16.840.1" in stripped and "Lovelace" in stripped
    assert "10.13039" not in stripped and "Wellcome Trust" in stripped   # a funder keeps its name only
    assert p.slots(stripped)["funders"] == [{"position": 0, "raw_funder_name": "Wellcome Trust"}]


def test_harvest_row():
    trial = ET.fromstring(RAW)
    row = h.row(trial, "cc0", dt.datetime(2026, 12, 10), "run1")
    assert row["registration_number"] == "ISRCTN12345678" and row["rights"] == "cc0"
    assert row["registry_last_updated"] == dt.datetime(2026, 6, 29, 14, 57, 7, 567846)
    assert "a@b.c" not in row["raw"] and len(row["content_hash"]) == 64


def test_contact_emails_public_only_and_never_in_the_row():
    raw = RAW.replace("<email>a@b.c</email>", "<email>Ada.L@uni.example.org; ada2@uni.example.org</email>").replace(
        "<privacy>Protected</privacy>",
        "<contactDetails><email>hidden@uni.example.org</email></contactDetails><privacy>Protected</privacy>")
    full = ET.fromstring(raw)
    num, rows = ce.isrctn(full)
    assert num == "ISRCTN12345678"
    assert [(e["kind"], e["person_name"], e["email"], e["role"], e["city"]) for e in rows] == [
        ("contact", "Ada Lovelace", "ada.l@uni.example.org", "Principal investigator, Scientific", "Oxford"),
        ("contact", "Ada Lovelace", "ada2@uni.example.org", "Principal investigator, Scientific", "Oxford")]
    row = h.row(full, "cc0", dt.datetime(2026, 12, 10), "run1")
    assert "example.org" not in row["raw"] and "contact_emails" not in row
    assert p.render(row["raw"], today=TODAY)["investigators"][0]["raw_author_name"] == "Ada Lovelace"   # the join


def test_render_has_every_contract_field():
    schema = json.load(open(os.path.join(HERE, "..", "..", "..", "trial_build", "contract", "schema.json")))
    r = p.render(RAW, today=TODAY)
    assert set(r) == set(schema["properties"])
    assert set(r["primary_registration"]) == set(schema["properties"]["primary_registration"]["properties"])


def test_pair_card_names_phases_as_before():
    import pair_judge
    card = pair_judge.isrctn_card(RAW)
    assert "phases: Phase 2; Phase 3" in card   # the v1 names, so cached verdicts' cards don't change


def test_clean_attributes_and_unknown_fields():
    raw = RAW.replace('<externalLink url="https://pubmed.ncbi.nlm.nih.gov/32678530/"/>',
                      '<externalLink url="https://pubmed.ncbi.nlm.nih.gov/32678530/"/><newField>x@y.org 0207 104</newField>')
    raw = raw.replace('<output outputType="basicresults"', '<output outputType="basicresults" contact="mailto:a@b.org"')
    raw = raw.replace('</outputs>', '<output outputType="other"><externalLink url="https://x.org/1stClass@Number_report.pdf"/></output></outputs>')
    s = ET.tostring(h.clean(ET.fromstring(raw)), encoding="unicode")
    assert "a@b.org" not in s and "newField" not in s and "0207 104" not in s
    assert "1stClass@Number_report.pdf" in s
    assert h.DROPPED_UNKNOWN["/trial/outputs/output/externalLink/newField"] >= 1 or h.DROPPED_UNKNOWN["/trial/outputs/output/newField"] >= 1


def test_clean_cuts_emails_without_a_marker():
    raw = RAW.replace("<drugNames>Dexamethasone</drugNames>", "<drugNames>Dexamethasone [x.y@uni.example.org]</drugNames>")
    s = ET.tostring(h.clean(ET.fromstring(raw)), encoding="unicode")
    assert "example.org" not in s and "removed" not in s and "<drugNames>Dexamethasone</drugNames>" in s


def test_v21_isrctn_rules():
    def r_(old, new, today=TODAY):
        assert old in RAW, old
        return p.render(RAW.replace(old, new), today=today)
    # placeholder and prose names: null, the type kept
    for name in ("Not provided at time of registration", "-", "N/A", "x" * 151,
                 "The Health Research Authority has approved a deferral. Full details will be added later."):
        iv = r_("<drugNames>Dexamethasone</drugNames>", f"<drugNames>{name}</drugNames>")["interventions"]
        assert [(i["display_name"], i["type"]["display_name"]) for i in iv] == [(None, "Drug")], name
    # a neonate band: gestational weeks are not years, and the band's groups win
    e = r_('<lowerAgeLimit value="6" unit="months"/>', '<ageRange>Neonate</ageRange><lowerAgeLimit value="35.0" unit="weeks"/>')["eligibility"]
    assert (e["accepts_children"], e["accepts_adults"], e["accepts_older_adults"]) == (True, False, False)
    assert e["minimum_age_years"] is None and e["raw_minimum_age"] == "35.0 weeks"
    # results posted: the upload date, not the file's creation date
    got = r_('outputType="basicresults" dateCreated="2024-05-01T00:00:00.000Z"',
             'outputType="basicresults" dateCreated="2024-05-01T00:00:00.000Z" dateUploaded="2024-05-03T00:00:00.000Z"')
    assert got["primary_registration"]["results_posted_date"] == "2024-05-03"
    # one sponsor leads; a stale open status past its end date is null, ISRCTN's words kept
    late = dt.date(2031, 1, 1)
    st = r_("<overallEndDate>2028-09-30T00:00:00.000Z</overallEndDate>",
            "<overallEndDate>2028-09-30T00:00:00.000Z</overallEndDate><overallStatusOverride>Suspended</overallStatusOverride>",
            today=late)
    assert st["status"] is None and st["last_known_status"]["display_name"] == "Suspended"


def test_link_edges():
    assert p._link("https://notncbi.nlm.nih.gov/pubmed/?term=123") == (None, None)
    assert p._link("https://www.ncbi.nlm.nih.gov:443/pubmed/32678530") == ("32678530", None)
    assert p._link("https://doi.org/10.1016/S0140-6736(20)30183-5") == (None, "10.1016/s0140-6736(20)30183-5")
    assert p._link("(https://doi.org/10.1000/abc)") == (None, "10.1000/abc")


# A fake ISRCTN API over synthetic records: (number, dateApplied, lastEdited)
def _fake_api(records, grow=None, truncate=False):
    def parse(q):
        conds = re.findall(r"(\w+) (GE|LT) (\S+)", q)
        out = []
        for num, applied, edited in records:
            vals = {"dateApplied": applied, "lastEdited": edited}
            if all((vals[f] >= dt.datetime.fromisoformat(v)) if op == "GE" else (vals[f] < dt.datetime.fromisoformat(v))
                   for f, op, v in conds):
                out.append(num)
        return out

    calls = {"n": 0}

    def call(q, limit, **_):
        nums = parse(q)
        if grow and limit > 0 and calls["n"] == 0 and len(nums) > 0:   # one record appears after the count
            calls["n"] += 1
            records.append(grow)
            nums = parse(q)
        shown = nums[:limit] if not truncate else nums[:max(0, min(limit, len(nums)) - 1)]
        return len(nums), [ET.fromstring(RAW.replace("12345678", n)) for n in shown]
    return call


def _patch(monkeypatch, call):
    monkeypatch.setattr(h, "call", call)
    monkeypatch.setattr(h, "count", lambda q: call(q, 0)[0])


def test_harvest_full_rights_and_windows(monkeypatch):
    d = dt.datetime
    recs = [(f"{10000000 + i}", d(2010, 1, 1) + dt.timedelta(days=97 * i), d(2026, 1, 1)) for i in range(60)]
    recs += [(f"{20000000 + i}", d(2003, 9, 12), d(2026, 1, 1)) for i in range(7)]       # 7 records in one second
    recs += [("30000000", d(2018, 12, 31, 23, 59, 59), d(2026, 1, 1)), ("30000001", d(2019, 1, 1), d(2026, 1, 1))]
    _patch(monkeypatch, _fake_api(recs))
    rows = list(h.harvest("t", now=d(2026, 12, 10), limit=3, log=lambda *_: None))
    got = {r["registration_number"][6:]: r["rights"] for r in rows}
    assert len(rows) == len(got) == len(recs)
    for num, applied, _ in recs:
        assert got[num] == ("cc0" if applied >= d(2019, 1, 1) else "isrctn-permission"), num


def test_harvest_refetches_a_grown_window_and_fails_on_truncation(monkeypatch):
    d = dt.datetime
    recs = [(f"{10000000 + i}", d(2020, 1, 1) + dt.timedelta(days=i), d(2026, 1, 1)) for i in range(4)]
    _patch(monkeypatch, _fake_api(recs, grow=("40000000", d(2020, 1, 2, 12), d(2026, 1, 1))))
    rows = list(h.harvest("t", now=d(2026, 12, 10), limit=500, log=lambda *_: None))
    assert len(rows) == 5
    _patch(monkeypatch, _fake_api([r for r in recs], truncate=True))
    with pytest.raises(RuntimeError):
        list(h.harvest("t", now=d(2026, 12, 10), limit=500, log=lambda *_: None))


def test_round_two_edges():
    assert p._link("https://pubmed.ncbi.nlm.nih.gov/?term=10.1186/s13063-020-1") == (None, "10.1186/s13063-020-1")
    assert p._link("https://pubmed.ncbi.nlm.nih.gov/?term=32678530") == ("32678530", None)
    assert p._link("https://x.org/2020.10.1234/report") == (None, None)
    assert p.registry_ids([("CTIS2020-001113-21", "ctis")]) == {"ctis": "2020-001113-21-00"}
    assert p.registry_ids([("NCT04381936", "nct"), ("NCT00000001", "Other")], every=True) == {"nct": ["NCT04381936", "NCT00000001"]}
    cleaned = ET.tostring(h.clean(ET.fromstring(RAW)), encoding="unicode")
    assert p.render(cleaned, today=TODAY) == p.render(RAW, today=TODAY)
    assert p.extras(cleaned) == p.extras(RAW)


SLOT_KEYS = {"study_type", "lead_sponsor", "collaborators", "officials", "sites", "secondary_ids", "references",
             "has_results", "funders"}


def test_silver_interface():
    study, rec, sl = p.parse(RAW, today=TODAY)
    assert "p3@" not in study and rec == p.render(RAW, today=TODAY)
    assert set(sl) == SLOT_KEYS
    assert sl["lead_sponsor"]["raw_institution_name"] == "University of Oxford"
    for o in sl["officials"]:
        if o["record_index"] is not None:
            assert rec["investigators"][o["record_index"]]["raw_author_name"] == o["raw_author_name"]
    assert all(s["registry"] != "isrctn" or s["number"] for s in sl["secondary_ids"])
    assert p.PARSER_VERSION.startswith("isrctn-")


def test_render_with_matches():
    inst = {"id": "https://openalex.org/I40120149", "display_name": "University of Oxford", "ror": "https://ror.org/052gg0110",
            "country_code": "GB", "type": "education", "lineage": ["https://openalex.org/I40120149"]}
    other = {k: None for k in p.REG_KEYS}
    other.update(id="nct:NCT04381936", registration_number="NCT04381936", doi=None, display_name="Another title entirely",
                 registration_date="2020-05-11")
    m = {"id": "https://openalex.org/R1234567890", "sponsors": {"University of Oxford": inst},
         "ids": {"nct": "NCT04381936"}, "extra_registrations": [other],
         "results_works": ["https://openalex.org/W3", "https://openalex.org/W12"], "cited_by_count": 4}
    r = p.render(RAW, m, today=TODAY)
    assert r["id"] == r["ids"]["openalex"] == "https://openalex.org/R1234567890"
    assert r["sponsors"][0]["institution"]["id"] == inst["id"]
    assert r["institutions"] == [inst] and r["institutions_distinct_count"] == 1
    assert r["registrations"][1]["license"] is None   # a member's registration keeps its own (none given here)
    assert r["registrations_count"] == 2 and r["registrations"][1]["id"] == "nct:NCT04381936"
    assert r["alternate_titles"] == ["Another title entirely"]
    assert r["results_works"] == ["https://openalex.org/W3", "https://openalex.org/W12"] and r["results_works_count"] == 2
    assert r["ids"]["nct"] == "NCT04381936" and list(r["ids"])[:2] == ["openalex", "doi"]


def test_matches_by_match_key():
    r0 = p.render(RAW, today=TODAY)
    reg = r0["primary_registration"]["id"]
    site = r0["sites"][0]
    inst = {"id": "https://openalex.org/I1", "display_name": "X", "ror": None, "country_code": "GB", "type": None, "lineage": []}
    root, t, num, *_ = p._parse(RAW)
    c = p.all_of(t, "participants/trialCentres/trialCentre")[0]
    key = p.match_key(reg, "site", site["raw_institution_name"], (p.txt(c, "city") or "") + ", " + (p.txt(c, "country") or ""))
    r = p.render(RAW, {"sites": {key: inst}, "sponsors": {p.match_key(reg, "lead_sponsor", "University of Oxford"): inst}},
                 today=TODAY)
    assert r["sites"][0]["institution"]["id"] == "https://openalex.org/I1"
    assert r["sponsors"][0]["institution"]["id"] == "https://openalex.org/I1"
    wrong_kind = p.render(RAW, {"sponsors": {p.match_key(reg, "collaborator", "University of Oxford"): inst}}, today=TODAY)
    assert wrong_kind["sponsors"][0]["institution"]["id"] is None


def _with_design(design_xml, numbers_xml="", fixed=""):
    """RAW with its trialDesign and secondary numbers replaced."""
    raw = re.sub(r"<trialDesign>.*?</trialDesign>", f"<trialDesign>{design_xml}</trialDesign>", RAW, flags=re.S)
    raw = re.sub(r"<externalRefs>.*?</externalRefs>",
                 f"<externalRefs>{fixed}<secondaryNumbers>{numbers_xml}</secondaryNumbers></externalRefs>", raw, flags=re.S)
    return raw


def test_secondary_ids_ordered():
    r = p.render(RAW, today=TODAY)
    assert r["secondary_ids"] == ["CTIS2020-001113-21", "MR/X123", "nct04381936", "2020-001113-21", "281712"]
    nums = ('<secondaryNumber numberType="iras" canonicalSecondaryNumber="IRAS281712">281712</secondaryNumber>'
            '<secondaryNumber numberType="Protocol serial number">Nil known</secondaryNumber>'
            '<secondaryNumber numberType="Protocol serial number">Grant Codes: 848002</secondaryNumber>'
            '<secondaryNumber numberType="Universal Trial Number">U1111-1234-5678</secondaryNumber>'
            '<secondaryNumber numberType="nihr" canonicalSecondaryNumber="NIHR158681">158681</secondaryNumber>'
            '<secondaryNumber numberType="Protocol serial number">ISRCTN12345678</secondaryNumber>'
            '<secondaryNumber numberType="Protocol serial number">AB-01</secondaryNumber>')
    r = p.render(_with_design("<primaryStudyDesign>Other</primaryStudyDesign>", nums, "<irasNumber>281712</irasNumber>"), today=TODAY)
    # the sponsor's protocol number first; placeholders, the trial's own number and repeats out
    assert r["secondary_ids"] == ["AB-01", "281712", "Grant Codes: 848002", "U1111-1234-5678", "158681"]
    assert r["masking"] is None   # an "Other" design that states nothing


def test_masking_2025_form():
    def rendered(masking, secondary="Not applicable", allocation="Randomized controlled trial"):
        return p.render(_with_design(
            "<primaryStudyDesign>Interventional</primaryStudyDesign>"
            f"<secondaryStudyDesign>{secondary}</secondaryStudyDesign><interventionalTrialDesign>"
            f"<allocation>{allocation}</allocation><masking>{masking}</masking></interventionalTrialDesign>"), today=TODAY)
    r = rendered("Open (masking not used)", "Double-blind")   # the form's answer wins
    assert r["masking"] == 0 and [x["id"].rsplit("/", 1)[1] for x in r["study_designs"]][0] == "randomized-controlled-trial"
    assert rendered("Blinded (masking used)")["masking"] is None   # blinded, but not how many
    assert rendered("Blinded (masking used)")["is_masked"] is True and r["is_masked"] is False   # v2.2
    assert rendered("Blinded (masking used)", "Randomised double-blind placebo-controlled trial")["masking"] == 2
    assert rendered("Blinded (masking used)", "Open-label")["masking"] is None   # the two disagree
    d = rendered("Blinded (masking used)", allocation="N/A: single arm study")
    assert [x["id"].rsplit("/", 1)[1] for x in d["study_designs"]] == ["clinical-trial"]


def test_masking_older_records():
    def rendered(secondary, design="Interventional"):
        return p.render(_with_design(f"<primaryStudyDesign>{design}</primaryStudyDesign>"
                                     f"<secondaryStudyDesign>{secondary}</secondaryStudyDesign>"), today=TODAY)
    r = rendered("Randomised cross over trial")
    assert r["masking"] is None and r["study_designs"][0]["id"].endswith("randomized-controlled-trial")
    assert rendered("Non randomised open label study")["masking"] == 0
    assert rendered("Randomised single-blind trial")["masking"] == 1
    assert rendered("Single-arm prospective assessor blinded trial")["masking"] == 1
    assert rendered("Randomised triple-blind trial")["masking"] == 3
    assert rendered("Part A double-blind; Part B open-label")["masking"] is None   # two levels: no one answer
    assert rendered("Open versus laparoscopic repair")["masking"] is None   # "open" surgery isn't open label
    assert rendered("Double-blind cohort", "Observational")["masking"] is None and rendered("x", "Observational")["conditions_mesh"] == []
