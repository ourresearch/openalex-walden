"""Tests for the ClinicalTrials.gov fetch helpers (oxjob #3257). Run: python3 -m pytest notebooks/clinical_trials/ingest/tests"""
import copy
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "lib"))
import contact_emails as ce  # noqa: E402
import ctgov_fetch as cf  # noqa: E402
import landing  # noqa: E402

STUDY = {
    "protocolSection": {
        "identificationModule": {"nctId": "NCT00000001", "briefTitle": "A trial"},
        "statusModule": {"lastUpdatePostDateStruct": {"date": "2026-12-09", "type": "ACTUAL"}},
        "contactsLocationsModule": {
            "centralContacts": [{"name": "Ann Contact", "role": "CONTACT", "email": "a@x.org", "phone": "1"}],
            "overallOfficials": [{"name": "Pat Lead", "role": "PRINCIPAL_INVESTIGATOR", "affiliation": "U"},
                                 {"name": "Desk", "role": "STUDY_DIRECTOR", "affiliation": "trials@pharma.example.com"}],
            "locations": [
                {"facility": "Site A", "city": "Lyon", "country": "France",
                 "contacts": [{"name": "Site Desk", "role": "CONTACT", "email": "d@x.org"},
                              {"name": "Dr Site PI", "role": "PRINCIPAL_INVESTIGATOR", "phone": "2", "email": "p@x.org"}]},
                {"facility": "Site B", "city": "Nice", "country": "France",
                 "contacts": [{"name": "Only Contact", "role": "CONTACT", "phone": "3"}]},
            ],
        },
    },
    "resultsSection": {"moreInfoModule": {"pointOfContact": {"title": "Director", "organization": "Co",
                                                             "email": "r@x.org", "phone": "4", "phoneExt": "5"}}},
}


def test_strip_contacts_keeps_investigators_drops_contact_details():
    s = cf.strip_contacts(copy.deepcopy(STUDY))
    raw = json.dumps(s)
    for leak in ("@x.org", "Ann Contact", "Site Desk", "Only Contact", '"phone"', "phoneExt"):
        assert leak not in raw, leak
    cl = s["protocolSection"]["contactsLocationsModule"]
    assert cl["locations"][0]["contacts"] == [{"name": "Dr Site PI", "role": "PRINCIPAL_INVESTIGATOR"}]
    assert "contacts" not in cl["locations"][1]
    assert cl["overallOfficials"][0]["name"] == "Pat Lead"
    assert s["resultsSection"]["moreInfoModule"]["pointOfContact"] == {"title": "Director", "organization": "Co"}


def test_bronze_row_shape_and_hash():
    at = datetime(2026, 12, 10, tzinfo=timezone.utc)
    r = cf.bronze_row(copy.deepcopy(STUDY), at, "nct-run", "s3://x/page-00001.parquet")
    assert [k for k, _ in landing.BRONZE_COLUMNS] == list(r)
    assert r["registry"] == "nct" and r["registration_number"] == "NCT00000001" and r["raw_format"] == "json"
    assert r["registry_last_updated"] == datetime(2026, 12, 9, tzinfo=timezone.utc)
    assert r["content_hash"] == landing.sha256(r["raw"])
    assert "pharma.example.com" not in r["raw"] and '"affiliation":null' in r["raw"]   # cut, not marked (v2.1)
    json.loads(r["raw"])
    again = cf.bronze_row(copy.deepcopy(STUDY), at, "other-run", "s3://y")
    assert again["content_hash"] == r["content_hash"]  # same content, same hash, whatever the run


def test_page_params():
    assert cf.page_params(1000) == {"format": "json", "pageSize": 1000}
    p = cf.page_params(1000, since="2026-12-07", token="t", count_total=True)
    assert p["filter.advanced"] == "AREA[LastUpdatePostDate]RANGE[2026-12-07,MAX]"
    assert p["pageToken"] == "t" and p["countTotal"] == "true"


def test_write_parquet_roundtrip(tmp_path):
    import pyarrow.parquet as pq
    at = datetime(2026, 12, 10, tzinfo=timezone.utc)
    rows = [cf.bronze_row(copy.deepcopy(STUDY), at, "run", "s3://x")]
    assert landing.write_parquet(rows, str(tmp_path / "p.parquet")) == 1
    t = pq.read_table(str(tmp_path / "p.parquet"))
    assert t.column_names == [k for k, _ in landing.BRONZE_COLUMNS]
    assert t.to_pylist()[0]["registration_number"] == "NCT00000001"


def test_email_redaction_never_breaks_an_escape():
    study = {"protocolSection": {"identificationModule": {"nctId": "NCT00000001"},
             "descriptionModule": {"briefSummary": "line one\nsomeone@example.org, caf\u00e9x@example.org \"q\"@x.org"}}}
    row = cf.bronze_row(study, landing.utcnow(), "nct-1", "page-00001.parquet")
    back = json.loads(row["raw"])  # must parse
    text = back["protocolSection"]["descriptionModule"]["briefSummary"]
    assert "@example.org" not in text and "removed" not in text and text.startswith("line one\n, caf\u00e9"), text


def test_email_in_a_list_drops_the_item_and_is_cut_from_text():
    study = {"protocolSection": {"identificationModule": {
        "nctId": "NCT00000001", "orgStudyIdInfo": {"id": "STUDY-7 (contact: a.b@uni.example.org)"},
        "nctIdAliases": ["NCT00000002"]},
        "conditionsModule": {"keywords": ["asthma", "x@uni.example.org"]}}}
    back = json.loads(cf.bronze_row(study, landing.utcnow(), "nct-1", "p")["raw"])["protocolSection"]
    assert back["identificationModule"]["orgStudyIdInfo"]["id"] == "STUDY-7"
    assert back["conditionsModule"]["keywords"] == ["asthma"]


def test_an_address_typed_into_a_contacts_name_is_cut():
    name = lambda n: ce._rows("contact", None, n, "a@x.org")[0]["person_name"]  # noqa: E731
    assert name("Ann Contact, b.c@uni.example.org") == "Ann Contact"
    assert name("b.c@uni.example.org") is None
    assert name("Desk @ Site A") == "Desk @ Site A"   # no address: as printed


def test_contact_emails_read_before_the_strip_and_never_landed():
    study = copy.deepcopy(STUDY)
    study["protocolSection"]["contactsLocationsModule"]["centralContacts"].append(
        {"name": "Two  Addresses", "role": "CONTACT", "email": "One@Uni.example.org; two@uni.example.org"})
    got = [(r["kind"], r["role"], r["person_name"], r["email"], r["facility"], r["city"]) for r in ce.ctgov(study)]
    assert got == [("central_contact", "CONTACT", "Ann Contact", "a@x.org", None, None),
                   ("central_contact", "CONTACT", "Two  Addresses", "one@uni.example.org", None, None),   # as printed
                   ("central_contact", "CONTACT", "Two  Addresses", "two@uni.example.org", None, None),
                   ("site_contact", "CONTACT", "Site Desk", "d@x.org", "Site A", "Lyon"),
                   ("site_contact", "PRINCIPAL_INVESTIGATOR", "Dr Site PI", "p@x.org", "Site A", "Lyon"),
                   ("results_contact", None, "Director", "r@x.org", "Co", None)]
    row = cf.bronze_row(study, datetime(2026, 12, 10, tzinfo=timezone.utc), "run1", "s3://x/page-00001.parquet")
    assert "@" not in row["raw"] and set(row) == {n for n, _ in landing.BRONZE_COLUMNS}
    assert ce.write(None, "", "nct", {"NCT00000001": got}, None, "run1") == {"records": 0, "addresses": 0}   # no table
