"""Offline tests for the HumRes harvester and parser (oxjob #3265), on made-up records."""
import copy
import datetime as dt
import json
import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
CT = os.path.join(HERE, "..", "..", "..")
for path in (os.path.dirname(HERE), os.path.join(CT, "sources", "common"), os.path.join(CT, "trial_build", "lib")):
    sys.path.insert(0, path)
import harvest_humres as h  # noqa: E402
import parse_humres as p  # noqa: E402

TODAY = dt.date(2026, 12, 12)


def text(auto, title, **kw):
    t = {"is_automatically_generated": auto, "lay_title": title, "lay_summary": "Prosa.", "disease": "Asthma",
         "intervention": "Atemtraining", "inclusion_criteria": "Alter ab 18", "exclusion_criteria": ""}
    t.update(kw)
    return t


RECORD = {
    "id": 70001, "id_full": "HumRes70001", "created_at": "2026-01-02T08:00:00.000Z",
    "updated_at": "2026-07-09T08:00:00.000Z", "recruitment_status": "ongoing",
    "basec_publication": {
        "id": 9001,
        "language": {"de": text(False, "Atemtraining bei Asthma", lay_summary="Fragen an ada.muster@example.org oder +41 44 000 11 22."),
                     "en": text(True, "Breathing training in asthma")},
        "attributes": {
            "publication_id": "x", "basec_id": "2026-09999", "snctp_id": "SNCTP000099999", "humres_id": "HUMRES00099999",
            "ethics_committee_name": "EC_ZH", "who_registry_name": "NCT", "who_id": "NCT09999999 ",
            "applicant_agreement": True, "approved_by_ethics_committee": True, "rare_disease": False,
            "ec_final_decision_date": "2026-01-01T23:00:00.000Z", "full_name": "Dr. med. Ada Muster",
            "phone": "044 000 11 22", "email": "ada.muster@example.org", "trial_title": "Breathing training in asthma:\r\na trial",
            "institution": "Klinik für Pneumologie\r\nMusterspital",
            "sponsor": "Dr. med. Ada Muster\r\nKlinik für Pneumologie\r\nMusterspital Zürich\r\nMusterstrasse 12, CH-8000 Zürich\r\n"
                       "Tel: +41 44 000 11 22\r\nada.muster@example.org\r\nwww.example.org",
            "other_study_site": "Olten (Praxis Muster), Hauptstrasse 3", "basec_id_full": "BASEC2026-09999"},
        "created_at": "2026-01-02T08:00:00.000Z", "updated_at": "2026-06-30T22:30:00.000Z",
        "keywords": ["RespiratoryDiseases", "Other"], "study_sites": ["Zuerich", "Genf", "other"],
        "vulnerable_persons": ["healthyVolunteers", "adolescents"],
        "files": [{"path": "1/DE/ada-muster.pdf", "name": "ada-muster.pdf", "language": "DE"}]},
    "ictrp_publication": None}


def record(top=None, basec=None, **attrs):
    r = copy.deepcopy(RECORD)
    r.update(top or {})
    r["basec_publication"].update(basec or {})
    r["basec_publication"]["attributes"].update(attrs)
    return r


def facts(r):
    return p.facts(h.row(r)["raw"])


def test_clean_cuts_personal_data_and_machine_translations():
    raw = h.row(RECORD)["raw"]
    for gone in ("example.org", "000 11 22", "Musterstrasse", "8000", "Hauptstrasse", "Breathing training in asthma\"",
                 "ada-muster", "full_name", "institution", "publication_id"):
        assert gone not in raw, gone
    kept = json.loads(raw)["basec_publication"]
    assert list(kept["language"]) == ["de"]
    assert kept["attributes"]["sponsor"] == "Dr. med. Ada Muster\nKlinik für Pneumologie\nMusterspital Zürich"
    assert kept["attributes"]["sponsor_is_contact_person"] is True
    assert kept["files"] == [{"language": "DE"}]


def test_clean_drops_and_counts_a_field_nobody_reviewed():
    h.DROPPED_UNKNOWN.clear()
    r = record({"new_top": 1}, {"new_part": {"a": 1}}, passport="X1234")
    raw = h.row(r)["raw"]
    assert "new_" not in raw and "passport" not in raw
    assert h.DROPPED_UNKNOWN == {"record.new_top": 1, "basec_publication.new_part": 1, "attributes.passport": 1}
    h.DROPPED_UNKNOWN.clear()


def test_the_ictrp_copy_never_passes_and_takes_the_unattributable_status_with_it():
    r = record({"ictrp_publication": {"attributes": {"trial_id": "NCT09999999", "phase": "Phase 2"}}})
    raw = h.row(r)["raw"]
    assert "Phase 2" not in raw and "ictrp_publication" not in raw and "recruitment_status" not in raw
    f = p.facts(raw)
    assert f["status"] is None and f["raw_status"] is None
    with pytest.raises(ValueError):
        h.clean({"id": 1, "id_full": "HumRes1", "ictrp_publication": {"attributes": {}}, "basec_publication": None})


def test_clean_twice_is_clean_once():
    once = h.clean(record({"ictrp_publication": {"attributes": {}}}))
    assert h.clean(copy.deepcopy(once)) == once


@pytest.mark.parametrize("s,want", [
    ("Rufen Sie 044 000 11 22 an", "Rufen Sie an"),
    ("Tel. 0041 44 000 11 22", ""),
    ("(E-Mail: a.b@example.org)", ""),
    ("NCT00123456 (2019-2021), EudraCT 2012-000793-30 2013, 10-20 mg, +/- 1 cm", None),
    ("SNCTP000099999 und 01.02.2019", None)])
def test_scrub(s, want):
    assert h.scrub(s) == (s if want is None else want)


def test_row_dates_and_numbers():
    r = h.row(RECORD)
    assert r["registration_number"] == "SNCTP000099999" and r["raw_format"] == "json" and r["rights"] == "humres-open-terms"
    assert r["registry_last_updated"] == dt.datetime(2026, 6, 30, 22, 30)
    assert h.row(record(snctp_id=None))["registration_number"] == "HumRes70001" == facts(record(snctp_id=None))["number"]


def test_swiss_day():
    assert p.swiss_day("2026-06-30T22:30:00.000Z") == "2026-07-01"      # summer, +2
    assert p.swiss_day("2026-01-01T22:30:00.000Z") == "2026-01-01"      # winter, +1
    assert p.swiss_day("2026-03-29T00:59:59.000Z") == "2026-03-29" and p.swiss_day(None) is None
    assert p.swiss_day("2026-10-24T22:30:00.000Z") == "2026-10-25" and p.swiss_day("2026-10-25T22:30:00.000Z") == "2026-10-25"


def test_facts_and_render():
    f, r, sl = p.parse(h.row(RECORD)["raw"])
    assert f["landing_page_url"].endswith("/study-detail/70001") and f["last_updated_date"] == "2026-07-01"
    assert r["display_name"] == "Atemtraining bei Asthma" and r["scientific_title"] == "Breathing training in asthma: a trial"
    assert r["secondary_ids"] == ["HumRes70001", "BASEC2026-09999", "NCT09999999"]
    assert [(x["registry"], x["number"]) for x in sl["secondary_ids"] if x["registry"]] == [("nct", "NCT09999999")]
    assert r["sponsors"][0]["raw_institution_name"] == "Musterspital Zürich" and r["sponsors"][0]["is_lead"] is True
    assert r["status"] is None and r["primary_registration"]["raw_status"] == "recruitment ongoing"   # Swiss, not trial-wide
    assert r["primary_registration"]["status"]["display_name"] == "Recruiting"
    assert [(s["city"], s["country_code"]) for s in r["sites"]] == [("Zurich", "CH"), ("Geneva", "CH")]
    assert r["countries"] == ["CH"] and r["conditions"] == ["Asthma", "Respiratory diseases (non cancer)"]
    assert [i["display_name"] for i in r["interventions"]] == ["Atemtraining"] and r["interventions"][0]["type"] is None
    e = r["eligibility"]
    assert e["accepts_children"] is True and e["accepts_healthy_volunteers"] is True and e["accepts_adults"] is None
    assert r["study_designs"] == [] and r["investigators"] == [] and r["registration_date"] is None and sl["has_results"] is True


@pytest.mark.parametrize("code,slug,words", [
    ("not_started", "not-yet-recruiting", "recruitment not started yet"), ("ongoing", "recruiting", "recruitment ongoing"),
    ("on_hold", "suspended", "recruitment temporarily on hold"), ("complete", None, "recruitment completed"),
    ("unknown", None, "Unknown"), ("paused", None, "paused")])
def test_status(code, slug, words):
    p.SEEN.clear()
    f = facts(record({"recruitment_status": code}))
    assert (f["status"], f["raw_status"]) == (slug, words)
    assert p.SEEN["status paused"] == (1 if code == "paused" else 0)


@pytest.mark.parametrize("who,name,want", [
    ("NCT00000000", "NCT", None), ("EUCTR2021-009999-20", "EUCTR", ("2021-009999-20", "EUCTR")),
    ("EudraCT2012-009999-30", None, ("2012-009999-30", "EudraCT")), ("NL9999", "NTR", ("NL9999", "NTR")),
    ("DRKS00099999", "n/a", ("DRKS00099999", None)), (None, "n/a", None)])
def test_other_registry_numbers(who, name, want):
    got = [(s["id"], s["type"]) for s in facts(record(who_id=who, who_registry_name=name))["secondary"]]
    assert got[2:] == ([want] if want else [])


@pytest.mark.parametrize("box,contact,want", [
    ("Muster Pharma AG", "B Beispiel", ("Muster Pharma AG", False)),
    ("Ada Muster", "Prof. Dr. Ada Muster", ("Ada Muster", True)),
    ("Prof. Dr. med. Carla Test", "B Beispiel", ("Prof. Dr. med. Carla Test", True)),
    ("Carla Test\r\nMuster AG", "Carla Test", ("Muster AG", False)),
    ("Same as above\r\nProf. Ada Muster", "Ada Muster", None),
    ("Muster AG\r\nBeispiel GmbH", "B Beispiel", None),
    ("Department of Medicine\r\nUniversity of Example\r\nSponsor Representative in Switzerland\r\nUniversity Hospital Test", "X Y",
     ("University of Example", False)),
    ("Institut für Muster, Universität Test\r\nUniv.-Prof. Dr. Ada Muster\r\nMusterplatz 1\r\n10000 Berlin\r\nGermany", "X Y",
     ("Institut für Muster, Universität Test", False)),
    (None, "X Y", None)])
def test_sponsor(box, contact, want):
    got = [(s["name"], s["person"]) for s in facts(record(sponsor=box, full_name=contact))["sponsors"]]
    assert got == ([want] if want else [])


@pytest.mark.parametrize("disease,want", [
    ("Übergewicht\r\nDiabetes\r\nDepression", ["Übergewicht", "Diabetes", "Depression"]), ("keine", []),
    ("Untersucht wird eine chronische Lungenkrankheit.", []), ("aucun\r\nétude d'une douleur", []),
    ("Nicht-kleinzelliges Lungenkarzinom.", ["Nicht-kleinzelliges Lungenkarzinom"]), ("Wort " * 40, []), (None, [])])
def test_conditions_are_names_never_prose(disease, want):
    f = facts(record(basec={"keywords": [], "language": {"de": text(False, "T", disease=disease, intervention="Tablette A\r\n10 mg")}}))
    assert f["conditions"] == want and f["interventions"] == []


def test_title_is_the_original_never_the_machine_translation():
    langs = {"de": text(True, "Übersetzt"), "fr": text(False, "Titre original"), "en": text(True, "Translated")}
    assert facts(record(basec={"language": langs}))["title"] == "Titre original"
    langs = {"de": text(False, "Deutsch"), "it": text(False, "Italiano"), "en": text(True, "Translated")}
    assert facts(record(basec={"language": langs}))["title"] == "Italiano"     # as HumRes's English page orders them
    assert facts(record(basec={"language": {"de": text(True, "Übersetzt")}}))["title"] == "Breathing training in asthma: a trial"


def test_a_record_with_almost_nothing():
    bare = {"id": 5, "id_full": "HumRes5", "recruitment_status": None, "ictrp_publication": None, "basec_publication": {
        "language": {"fr": {"is_automatically_generated": False, "lay_title": "Titre"}}, "attributes": {"snctp_id": "SNCTP000000005"}}}
    f, r, sl = p.parse(h.row(bare)["raw"])
    assert r["display_name"] == "Titre" and r["secondary_ids"] == ["HumRes5"] and r["eligibility"] is None
    assert r["sponsors"] == r["sites"] == r["conditions"] == r["interventions"] == [] and not sl["has_results"]
    assert p.side(f)["number"] == "SNCTP000000005" and p.render(f, {})["id"] == r["id"] and p.slots(f) == sl


def fake_site(records, drop=()):
    """A search that returns `records`, leaving the ids in `drop` out of the first pass."""
    calls = []

    def fetch(limit, offset, sort, order, log=print):
        calls.append((sort, order, offset))
        first = (sort, order) == h.PASSES[0]
        rows = [RECORD if first and r["id"] in drop else r for r in records]   # a miss comes with a repeat
        return len(records), {}, rows[offset:offset + 2]
    return fetch, calls


def test_harvest_is_complete_or_fails():
    recs = [record({"id": 70001 + i, "id_full": f"HumRes{70001 + i}"}, snctp_id=f"SNCTP{i:09d}") for i in range(5)]
    recs[0] = RECORD
    fetch, calls = fake_site(recs)
    assert len(list(h.harvest(log=lambda *_: None, fetch=fetch))) == 5 and len(calls) == 3
    fetch, calls = fake_site(recs, drop={70003})
    assert len({r["registration_number"] for r in h.harvest(log=lambda *_: None, fetch=fetch)}) == 5 and len(calls) == 6
    with pytest.raises(RuntimeError):
        list(h.harvest(log=lambda *_: None, fetch=lambda limit, offset, *a, **k: (5, {}, [RECORD, RECORD])))
    with pytest.raises(RuntimeError):
        list(h.harvest(log=lambda *_: None, fetch=lambda *a, **k: (5, {}, [])))


def test_one_row_per_number_the_newest_first():
    twin = record({"id": 60000, "id_full": "HumRes60000"})
    fetch, _ = fake_site([RECORD, twin])
    rows = list(h.harvest(log=lambda *_: None, fetch=fetch))
    assert len(rows) == 1 and '"HumRes70001"' in rows[0]["raw"]


def test_golden_shape_passes_the_contract_checks():
    rec = p.parse(h.row(RECORD)["raw"])[1]
    assert rec["ids"] == {"openalex": "https://openalex.org/R_TBD", "humres": "SNCTP000099999"}
    assert rec["registrations_count"] == 1 and rec["primary_registration"]["license"] == "other-oa"
    assert "@" not in json.dumps(rec)


@pytest.mark.parametrize("title", ["n/a", "N/A", "Demo-Test case for a form", "Sed ut perspiciatis unde omnis", "Lorem ipsum dolor"])
def test_a_record_typed_to_try_the_form_is_left_out(title):
    r = copy.deepcopy(RECORD)
    r["basec_publication"]["language"] = {"de": text(False, title)}
    assert p.parse(json.dumps(r))[1]["display_name"].startswith("Breathing training")   # the official title is a study's
    r["basec_publication"]["attributes"]["trial_title"] = None
    assert p.parse(json.dumps(r))[1] is None


def test_a_study_of_a_test_stays():
    r = copy.deepcopy(RECORD)
    r["basec_publication"]["language"] = {"de": text(False, "Test einer Atemhilfe")}
    assert p.parse(json.dumps(r))[1]["display_name"] == "Test einer Atemhilfe"
