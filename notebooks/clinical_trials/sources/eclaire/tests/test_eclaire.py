"""Offline tests for the ECLAIRE harvester and parser. Every record, name, number and address here is made up."""
import copy
import datetime as dt
import json
import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, os.path.join(HERE, "..", "..", "common"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "trial_build", "lib"))
import harvest_eclaire as h  # noqa: E402
import parse_eclaire as p  # noqa: E402
import registry_trial as rt  # noqa: E402

IG = "https://interop.esante.gouv.fr/ig/fhir/eclaire/StructureDefinition/"
TODAY = dt.date(2026, 12, 12)


def coded(code, display=None):
    return {"coding": [{"code": code, "display": display or code, "system": "x", "version": "1"}]}


def div(**over):
    """The API's "data received before FHIR modelling" list."""
    d = {"reglementation_code": "REG536", "precision_reglementation": "un essai clinique (CTIS)", "etat": "EN_COURS",
         "organisme_nom": "Example Pharma AG", "organisme_adresse": "1 Example Street", "organisme_code_postal": "00000",
         "organisme_pays": "Switzerland", "organisme_ville": "Basel", "contact_nom": "Doe", "contact_prenom": "Jo",
         "contact_telephone": "0100000000", "contact_courriel": "jo.doe@example.org",
         "sites": "Organisme: Example Hospital - Adresse: 2 Example Road - courriel: a.b@example.org",
         "numero_primaire": "2031-512345-11-00", "titre": "A phase 2/3 study\nof examplumab", "phase_recherche": "phase-II-III",
         "domaine_therapeutique": "Diseases [C] - Example [C00]", "pathologies_maladies_rares": "Example syndrome - rare disease",
         "informations_meddra": "10000000", "taille_etude": "40", "tranches_age": "65+ years,18-64 years", "sexe": "Male,Female",
         "groupes_sujet": "Données non disponible", "population_recrutement": "undefined",
         "date_debut_recrutement": "2026-03-02T00:00:00.000Z", "historique": "2026-03-01:À démarrer, 2026-03-05:En cours",
         "dates_avis_favorable_ms_mns": "x:2026-02-01", "pays_concernes": "BE,FR",
         "date_theorique_maximale_autorisation_cpp": "2026-01-01", "contact_public": "Nom: - Courriel: info@example.org Tel: 0",
         "criteres_eligibilite": "Titre: Age over 18, write to x.y@example.org or 01 00 00 00 00 - Type: INCLUSION",
         "criteres_jugement": "null", "objectifs": "null", "resume": "null", "statut_recrutement": "Recrutement ouvert",
         "date_fin_recrutement": "null"}
    d.update(over)
    return ('<div xmlns="http://www.w3.org/1999/xhtml"><h2>Données reçues avant modélisation FHIR</h2><ul>'
            + "".join(f"<li> {k}: {v} </li>" for k, v in d.items()) + "</ul></div>")


def study(number="2031-512345-11-00", reg="REG536", kind="study-ctis", phase="phase-II-III", extra=(), **source):
    return {"resourceType": "ResearchStudy", "id": number, "status": "active", "title": "Une étude de phase 2/3 de l'examplumab",
            "meta": {"lastUpdated": "2026-11-30T00:00:00.000Z", "profile": ["x"]},
            "category": [coded(reg), coded(kind)], "phase": coded(phase) if phase else {},
            "identifier": [{"use": "official", "value": number, "assigner": {"display": "x"}}] + list(extra),
            "condition": [{"id": "c", "text": "Syndrome exemple"}, dict(coded("10000000", "Terme MedDRA"), id="m")],
            "contact": [{"name": "Example Pharma AG", "telecom": [{"system": "email", "value": "jo.doe@example.org"}],
                         "extension": [{"url": IG + "eclaire-contact-name", "valueHumanName": {"family": "Doe", "given": ["Jo"]}},
                                       {"url": IG + "eclaire-contact-address",
                                        "valueAddress": {"city": "Basel", "line": ["1 Example Street"], "postalCode": "00000"}}]}],
            "extension": [{"url": IG + "eclaire-recruitment-status", "valueCodeableConcept": coded("recruiting")}],
            "enrollment": [{"reference": f"Group/{number}-enrollment-group"}], "site": [{"reference": f"Location/{number}-0-site"}],
            "text": {"div": div(numero_primaire=number, reglementation_code=reg, **source)}}


def band(low, high=None):
    r = {"low": {"value": low, "unit": "years"}}
    if high is not None:
        r["high"] = {"value": high, "unit": "years"}
    return {"code": coded("grp-age"), "valueRange": r}


GROUP = {"resourceType": "Group", "id": "2031-512345-11-00-enrollment-group", "quantity": 40, "characteristic": [
    {"code": coded("grp-gender"), "valueCodeableConcept": {"coding": [{"code": "male"}, {"code": "female"}]}},
    band(65), band(18, 64),
    {"code": coded("grp-other"), "description": "eligibility-criteria", "valueCodeableConcept": {"coding": [{"display": "Critère"}]}}]}
SITE = {"resourceType": "Location", "id": "2031-512345-11-00-0-site", "name": "Example Hospital",
        "address": {"city": "Lille", "country": "FR", "postalCode": "59000", "line": ["2 Example Road", "Ward 1"]},
        "telecom": [{"system": "email", "value": "a.b@example.org"}, {"system": "phone", "value": "0200000000"},
                    {"system": "other", "extension": [{"url": IG + "eclaire-site-contact-name", "valueHumanName": {"family": "Roe", "given": ["Al"]}}]}]}
RECORD = "https://eclaire-api.sante.gouv.fr/R4/ResearchStudy/"


def raw(s=None, group=GROUP, sites=(SITE,)):
    return h.row(s or study(), group, list(sites))["raw"]


def jarde(number="2031-A12345-11", kind="cat2-jarde", **source):
    over = dict(organisme_nom="Contract Research SA", organisme_pays="France", pays_concernes="undefined",
                pathologies_maladies_rares="null", date_debut_recrutement="null", statut_recrutement="Recrutement en attente",
                historique="null", titre="Une étude exemple", phase_recherche="N/A", precision_reglementation="Catégorie 2")
    over.update(source)
    return raw(study(number, "JARDE", kind, "n-a", **over), {"id": "g", "quantity": 12, "characteristic": []}, ())


def test_clean_cuts_contact_details():
    text = raw()
    for gone in ("@", "Example Street", "Example Road", "00000", "0100000000", "0200000000", "01 00 00 00 00", "MedDRA",
                 "Ward 1", "Critère", "Syndrome exemple de", "informations_meddra"):
        assert gone not in text, gone
    d = json.loads(text)
    assert d["source"]["criteres_eligibilite"].startswith("Titre: Age over 18")
    assert d["source"]["titre"] == "A phase 2/3 study\nof examplumab" and d["source"]["objectifs"] is None
    assert d["sites"][0]["telecom"][0]["extension"][0]["valueHumanName"]["family"] == "Roe"
    assert d["study"]["contact"][0]["extension"][0]["valueHumanName"]["family"] == "Doe"


def test_clean_drops_and_counts_what_it_does_not_know():
    h.DROPPED_UNKNOWN.clear()
    s = study(nouveau_champ="secret")
    s["newField"] = "secret"
    s["extension"].append({"url": IG + "eclaire-new", "valueString": "secret"})
    g = copy.deepcopy(GROUP)
    g["characteristic"].append({"code": coded("grp-new"), "valueString": "secret"})
    assert "secret" not in raw(s, g)
    assert dict(h.DROPPED_UNKNOWN) == {"source/nouveau_champ": 1, "study/newField": 1, "study/extension:eclaire-new": 1,
                                       "group/characteristic:grp-new": 1}
    h.DROPPED_UNKNOWN.clear()
    raw()
    assert not h.DROPPED_UNKNOWN


def test_row():
    r = h.row(study(), GROUP, [SITE])
    assert (r["registration_number"], r["raw_format"], r["registry_last_updated"], r["registry_version"], r["rights"]) == (
        "2031-512345-11-00", "json", dt.datetime(2026, 11, 30), None, "fr-open-data")
    with pytest.raises(ValueError):
        h.row(dict(study(), id="other"), None, [])
    with pytest.raises(ValueError):
        h.row(dict(study(), text={}), None, [])


def bundle(numbers, total):
    e = []
    for n in numbers:
        s = study(n)
        s["site"] = []
        e.append({"resource": s})
    return json.dumps({"resourceType": "Bundle", "total": total, "entry": e}).encode()


def test_harvest_reads_again_when_the_first_reading_falls_short(monkeypatch):
    asked = []

    def call(url, missing_ok=False, **_):
        asked.append(url)
        if "status=" in url:
            return bundle(["2031-512345-12-00"], 1) if "status=active" in url else None
        return bundle(["2031-512345-11-00"], 2) if "offset=0" in url else bundle(["2031-512345-11-00"], 2)
    monkeypatch.setattr(h, "call", call)
    monkeypatch.setattr(h, "COUNT", 1)
    got = [r["registration_number"] for r in h.harvest(log=lambda *_: None)]
    assert got == ["2031-512345-11-00", "2031-512345-12-00"]
    assert not any("status=suspended" in u or "sante.fr/external" in u for u in asked)


def test_harvest_fails_when_a_record_stays_missing(monkeypatch):
    monkeypatch.setattr(h, "call", lambda url, **_: None if "status=" in url else bundle(["2031-512345-11-00"], 2))
    monkeypatch.setattr(h, "COUNT", 1)
    with pytest.raises(RuntimeError, match="1 studies read of 2"):
        list(h.harvest(log=lambda *_: None))


def test_harvest_fails_on_an_empty_page(monkeypatch):
    monkeypatch.setattr(h, "call", lambda url, **_: bundle([], 5))
    with pytest.raises(RuntimeError, match="empty page"):
        list(h.harvest(log=lambda *_: None))


def test_ctis_trial():
    f, r, s = p.parse(raw())
    reg = r["primary_registration"]
    assert r["display_name"] == "A phase 2/3 study of examplumab" and r["registration_number"] == "2031-512345-11-00"
    assert r["ids"] == {"openalex": "https://openalex.org/R_TBD", "eclaire": "2031-512345-11-00"}
    assert reg["landing_page_url"] == RECORD + "2031-512345-11-00" and reg["license"] == "other-oa"
    assert (reg["status"]["display_name"], reg["raw_status"]) == ("Recruiting", "En cours, Recrutement ouvert")
    assert (reg["start_date"], reg["start_date_is_estimated"], reg["last_updated_date"]) == ("2026-03-02", None, "2026-11-30")
    assert (reg["registration_date"], reg["completion_date"]) == (None, None)
    assert (reg["enrollment"], reg["enrollment_is_estimated"]) == (40, True)
    # the French part only: nothing trial-wide
    assert r["status"] is None and r["start_date"] is None and r["enrollment"] is None
    assert r["countries"] == ["BE", "FR"] and r["phases"] == [2, 3] and r["conditions"] == ["Example syndrome"]
    assert [(x["raw_institution_name"], x["is_lead"]) for x in r["sponsors"]] == [("Example Pharma AG", True)]
    assert [(x["raw_institution_name"], x["city"], x["country_code"]) for x in r["sites"]] == [("Example Hospital", "Lille", "FR")]
    assert s["sites"][0]["zip"] == "59000" and r["investigators"] == [] and s["officials"] == []
    e = r["eligibility"]
    assert (e["accepts_children"], e["accepts_adults"], e["accepts_older_adults"]) == (False, True, True)
    assert (e["accepts_female"], e["accepts_male"], e["accepts_healthy_volunteers"], e["minimum_age_years"]) == (True, True, None, None)
    assert p.unmapped(raw()) == []


def test_study_under_french_law():
    f = p.facts(jarde())
    assert f["landing_page_url"] == "https://eclaire-api.sante.gouv.fr/R4/ResearchStudy/2031-A12345-11"
    assert f["sponsors"] == []                 # the filing organisation, often a contract research company
    assert f["countries"] == ["FR"] and f["start"] == [None, None] and f["phases"] == [] and f["conditions"] == []
    assert f["eligibility"] is None            # no age printed is not "all ages"
    assert f["enrollment"] == 12 and f["national"] is True
    assert (f["status"], f["raw_status"]) == (None, "En cours, Recrutement en attente")


@pytest.mark.parametrize("kind,words,want", [
    ("cat1-jarde", "Catégorie 1", "interventional"), ("cat2-jarde", "Catégorie 2", "interventional"),
    ("cat3-jarde", "Catégorie 3", "observational"), ("cat3-questionnaire-jarde", "Catégorie 3 questionnaire", "observational"),
    ("IC-Cas-4-2", "IC-Cas 4.2", None), ("EP-Cas-1", "EP-Cas 1", None)])
def test_study_type(kind, words, want):
    r = jarde(kind=kind, precision_reglementation=words)
    assert p.facts(r)["study_type"] == want
    assert (("study_type", words) in p.unmapped(r)) == (want is None)


@pytest.mark.parametrize("reg,state,recruiting,history,want,words", [
    ("REG536", "A_DEMARRER", "Recrutement en attente", None, "not-yet-recruiting", "À démarrer"),
    ("REG536", "A_DEMARRER", "Recrutement fermé", None, None, "À démarrer"),
    ("REG536", "EN_COURS", "Recrutement ouvert", None, "recruiting", "En cours"),
    ("REG536", "EN_COURS", "Recrutement fermé", None, "active-not-recruiting", "En cours"),
    ("REG536", "EN_COURS", "Recrutement en attente", None, None, "En cours"),
    ("JARDE", "EN_COURS", "Recrutement en attente", None, None, "En cours"),
    ("JARDE", "SUSPENDUE", "Recrutement en attente", None, "suspended", "Suspendue"),
    ("JARDE", "TERMINEE", "Recrutement en attente", None, "completed", "Terminée"),
    ("REG536", "TERMINEE_ANTICIPEE", "Recrutement fermé", None, "terminated", "Terminée (Fin anticipée)"),
    ("JARDE", "ARCHIVEE", "Recrutement en attente", "2030-01-02:Terminée, 2030-02-01:Archivée", "completed", "Terminée, Archivée"),
    ("JARDE", "ARCHIVEE", "Recrutement en attente", "2030-01-02:Terminée (Fin anticipée), 2030-02-01:Archivée", "terminated", "Terminée (Fin anticipée), Archivée"),
    ("JARDE", "ARCHIVEE", "Recrutement en attente", "2030-02-01:Archivée", None, "Archivée"),
    ("JARDE", "PROROGEE", "Recrutement en attente", None, None, "Prorogée"),
    ("JARDE", "EXPIREE", "Recrutement en attente", None, None, "Expirée"),
    ("JARDE", "ABANDONNEE", "Recrutement en attente", None, None, "Abandonnée"),
    ("JARDE", "NOUVEL_ETAT", "Recrutement en attente", None, None, "NOUVEL_ETAT")])
def test_status(reg, state, recruiting, history, want, words):
    r = jarde(kind="cat1-jarde") if reg == "JARDE" else raw()
    d = json.loads(r)
    d["source"].update(etat=state, statut_recrutement=recruiting, historique=history)
    words += ", " + recruiting
    f = p.facts(json.dumps(d))
    assert (f["status"], f["raw_status"]) == (want, words)
    assert (("status", words) in p.unmapped(json.dumps(d))) == (want is None)


def test_numbers():
    ids = [{"system": "https://clinicaltrials.gov", "value": "NCT99999999"}, {"system": "https://www.isrctn.com", "value": "ISRCTN00000000"},
           {"system": "https://www.who.int/tools/clinical-trials-registry-platform", "value": "U1111-0000-0000"},
           {"system": "https://my-identifier.fr", "value": "31EX001"}]
    f = p.facts(raw(study(extra=ids)))
    assert [(x["id"], x["type"]) for x in f["secondary"]] == [
        ("2031-512345-11-00", "CTIS"), ("NCT99999999", "NCT"), ("ISRCTN00000000", "ISRCTN"), ("U1111-0000-0000", "UTN"),
        ("31EX001", "Numéro libre")]
    cites = rt.side(f)["cites"]
    assert cites["nct"] == ["NCT99999999"] and cites["isrctn"] == ["ISRCTN00000000"] and cites["utn"] == ["U1111-0000-0000"]
    kind = lambda n: (p.facts(jarde(n))["secondary"] or [{}])[0].get("type")  # noqa: E731
    assert [kind(n) for n in ("2031-A12345-11", "2015-001234-11", "0000-000123-11")] == ["ID-RCB", "EudraCT", None]


def test_ages_sex_and_healthy_volunteers():
    def e(chars):
        return p.facts(raw(group={"id": "g", "characteristic": chars}))["eligibility"]
    said = lambda *words: {"code": coded("grp-category"), "valueCodeableConcept": {"coding": [{"display": w} for w in words]}}  # noqa: E731
    assert e([band(0, 17)])["groups"] == {"children": True, "adults": False, "older_adults": False}
    assert e([said("Volontaire sain")])["healthy"] is True and e([said("Patient")])["healthy"] is False
    assert e([said("Patient", "Volontaire sain")])["healthy"] is True
    female = {"code": coded("grp-gender"), "valueCodeableConcept": {"coding": [{"code": "female"}]}}
    assert (e([female])["sex"], e([female])["groups"]) == ("female", {})
    r = rt.eligibility(e([female]))
    assert r["accepts_children"] is None and r["accepts_adults"] is None and r["accepts_male"] is False
    odd = raw(group={"id": "g", "characteristic": [band(3, 9)]})
    assert p.facts(odd)["eligibility"] is None and ("age", "(3, 9)") in p.unmapped(odd)


def test_unknown_words_are_counted():
    r = raw(study(phase="jarde-early", phase_recherche="Jardé phase précoce", pays_concernes="FR,Narnia", organisme_pays="Narnia"))
    assert p.facts(r)["phases"] == [] and p.facts(r)["sponsors"][0]["country_code"] is None
    assert p.unmapped(r) == [("phase", "Jardé phase précoce"), ("country", "Narnia"), ("country", "Narnia")]


def test_conditions():
    assert p._conditions("A syndrome - rare disease, B disease - rare disease") == ["A syndrome", "B disease"]
    assert p._conditions("Non-rare disease of X, Y") == ["Non-rare disease of X, Y"] and p._conditions(None) == []


def test_record_with_almost_nothing():
    empty = {"study": {"id": "2031-A00000-11", "title": "Titre seul"}, "source": {"titre": None}, "group": None, "sites": []}
    f, r, s = p.parse(json.dumps(empty))
    assert r["display_name"] == "Titre seul" and r["primary_registration"]["status"] is None
    assert r["primary_registration"]["raw_status"] is None and r["study_designs"] == [] and r["eligibility"] is None
    assert r["primary_registration"]["enrollment"] is None and r["sponsors"] == [] and s["lead_sponsor"] is None


def test_interface():
    f, r, s = p.parse(raw())
    assert p.render(f, None) == r and p.slots(f) == s and set(f) <= rt.FACT_KEYS
    assert p.side(f)["title"] == "A phase 2/3 study of examplumab"


def test_words_decode_entities_however_often_they_were_encoded():
    words = p.rt.words
    assert words("Merck Sharp &amp;amp;amp; Dohme  LLC") == "Merck Sharp & Dohme LLC"
    assert words("Sécurité de l&rsquo;embolisation &#8203;&lt; 3&nbsp;mois") == "Sécurité de l’embolisation < 3 mois"
    assert words("R&D unit, A&copy B, &madeup; x") == "R&D unit, A&copy B, &madeup; x"
    assert words(None) == ""
