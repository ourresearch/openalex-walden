"""Parse one ECLAIRE study (the JSON of harvest_eclaire.clean) into the shared registry facts.

ECLAIRE lists the clinical studies run in France: research on people under the Jardé law (three quarters of it), device
investigations ("DM"), in vitro diagnostic studies ("DM-DIV") and the medicine trials of the EU's CTIS that include
France. What it gives and the rules applied:
- Number: ECLAIRE has none of its own. A study is filed, and shown on Santé.fr, under its CTIS number, its EudraCT
  number, or its French number (ID-RCB, "2020-A01234-56"). That number is `number`; it is also given in `secondary`
  with its kind, because it is another register's number that this one prints.
- `national`: the status, recruitment dates, sites and size are those of the French part ("seules les informations
  relatives à la France sont récupérées", documentation § 2.4.13), so they stay on the registration.
- Title: in the language the applicant filed it. ECLAIRE's main `title` is always French, by machine translation when
  the original isn't; it is used only when the original is missing. The same holds for conditions.
- Status: the state ("etat"), never the recruitment status alone. ECLAIRE works the recruitment status out from the two
  recruitment dates, and "Recrutement en attente" (on Santé.fr "Recrutement à venir") is what it prints when there is no
  date: on 99% of the finished Jardé studies, so it says nothing. "Terminée" is completed, because an early end has a
  word of its own; it is loose all the same (checked on 12 Dec 2026, two in five of the trials that ClinicalTrials.gov
  calls terminated are plain "Terminée" here). An archived study takes the status its history says it ended with. No
  status for: ongoing without recruitment dates, to start yet with recruitment dates past or open, archived with no
  end in the history, extended, expired, abandoned. `raw_status` keeps every word.
- Dates: `start` is the start of recruitment in France. ECLAIRE prints no registration or completion date: the dates in
  its history are when the file changed state, and are not used.
- Sponsor: CTIS trials only. For the others ECLAIRE calls "lead sponsor" the organisation of the person who filed
  ("déposant", documentation § 2.4.4), often a contract research company, so none is given. Site and filing contacts
  have no role as investigators, so none is given either.
- Enrolment is the planned number of participants (documentation § 3.2.4).
- Ages come as bands (0-17, 18-64, 65+), never as limits: the groups are filled and the limits stay null.
- Countries: France, which the register's own scope states ("recense les essais cliniques en France"), and for CTIS
  trials the member states concerned.
- Not served: the therapeutic area (a specialty, or a MeSH branch), MedDRA terms, criteria, outcomes, summaries.
`unmapped(raw)` lists the registry's words that became null.
"""
import json
import re
import urllib.parse

import registry_trial as rt

PARSER_VERSION = "eclaire-2"   # bump when a change moves any parsed value
SOURCE_ID = "https://openalex.org/S7407161261"
SOURCE_NAME = "ECLAIRE"
LICENSE = "other-oa"   # open data by its terms, with no licence named
RECORD_URL = "https://eclaire-api.sante.gouv.fr/R4/ResearchStudy/"

STATE = {"A_DEMARRER": "À démarrer", "PROROGEE": "Prorogée", "EN_COURS": "En cours", "SUSPENDUE": "Suspendue",
         "TERMINEE": "Terminée", "TERMINEE_ANTICIPEE": "Terminée (Fin anticipée)", "ARCHIVEE": "Archivée",
         "EXPIREE": "Expirée", "ABANDONNEE": "Abandonnée"}   # the words ECLAIRE's history uses
STATUS = {"A_DEMARRER": "not-yet-recruiting", "SUSPENDUE": "suspended", "TERMINEE": "completed",
          "TERMINEE_ANTICIPEE": "terminated"}
ONGOING = {"Recrutement ouvert": "recruiting", "Recrutement fermé": "active-not-recruiting"}
ENDED = {"Terminée": "completed", "Terminée (Fin anticipée)": "terminated"}
STUDY_TYPE = {"cat1-jarde": "interventional", "cat2-jarde": "interventional", "cat3-jarde": "observational",
              "cat3-questionnaire-jarde": "observational"}
CTIS = "REG536"
PHASES = {"n-a": [], "phase-1": [1], "phase-1-phase-2": [1, 2], "phase-2": [2], "phase-2-phase-3": [2, 3], "phase-3": [3],
          "phase-4": [4], "phase-I-first-admin": [1], "phase-I-bioequivalence": [1], "phase-I-other": [1],
          "phase-I-II-first-admin": [1, 2], "phase-I-II-first-bioequivalence": [1, 2], "phase-I-II-bioequivalence": [1, 2],
          "phase-I-II-other": [1, 2], "phase-II": [2], "phase-II-III": [2, 3], "phase-III": [3], "phase-III-IV": [3, 4],
          "phase-IV": [4]}
AGES = {(0, 17): "children", (18, 64): "adults", (65, None): "older_adults"}
ID_TYPE = {"https://clinicaltrials.gov": "NCT", "https://www.isrctn.com": "ISRCTN",
           "https://www.who.int/tools/clinical-trials-registry-platform": "UTN", "https://my-identifier.fr": "Numéro libre"}
CTIS_NUMBER = re.compile(r"\d{4}-5\d{5}-\d{2}-\d{2}")
EUDRACT_NUMBER = re.compile(r"20(?:0[4-9]|1\d|2[0-5])-\d{6}-\d{2}")   # EudraCT ran from 2004 to 2025
IDRCB_NUMBER = re.compile(r"\d{4}-A\d{5}-\d{2}")
COUNTRY_NAME = {"FR": "France"}


def _ext(node, name):
    return [x for x in (node or {}).get("extension") or [] if (x.get("url") or "").rsplit("/", 1)[-1] == name]


def _codes(concepts, key="code"):
    return [c.get(key) for x in concepts or [] for c in x.get("coding") or [] if c.get(key)]


def _text(s):
    return rt.words(s) or None


def _status(source, seen):
    """(status slug or None, the registry's words)."""
    state, recruiting = source.get("etat"), source.get("statut_recrutement")
    if not state:
        return None, None
    words = [STATE.get(state, state)]
    slug = STATUS.get(state)
    if state == "EN_COURS":
        slug = ONGOING.get(recruiting)
    elif state == "A_DEMARRER" and recruiting in ONGOING:
        slug = None
    elif state == "ARCHIVEE":
        past = [w for w in re.findall(r"\d{4}-\d{2}-\d{2}:([^,]+)", source.get("historique") or "") if w.strip() in ENDED]
        if past:
            words.insert(0, past[-1].strip())
            slug = ENDED[words[0]]
    if recruiting:
        words.append(recruiting)
    if slug is None:
        seen.append(("status", ", ".join(words)))
    return slug, ", ".join(words)


def _eligibility(group, seen):
    sexes, bands, people = set(), set(), set()
    for c in (group or {}).get("characteristic") or []:
        kind = (_codes([c.get("code")]) or [None])[0]
        value = [c.get("valueCodeableConcept") or {}]
        if kind == "grp-gender":
            sexes |= set(_codes(value))
        elif kind == "grp-age":
            r = c.get("valueRange") or {}
            band = tuple((r.get(k) or {}).get("value") for k in ("low", "high"))
            (bands.add(AGES[band]) if band in AGES else seen.append(("age", str(band))))
        elif kind == "grp-category":
            people |= set(_codes(value, "display"))
    for s in sorted(sexes - {"male", "female"}):
        seen.append(("sex", s))
    sex = {("female", "male"): "all", ("female",): "female", ("male",): "male"}.get(tuple(sorted(sexes)))
    healthy = None
    if people and people <= {"Patient", "Volontaire sain"}:
        healthy = "Volontaire sain" in people
    elif people:
        seen.append(("participants", ", ".join(sorted(people))))
    if sex is None and not bands and healthy is None:
        return None
    return {"sex": sex, "healthy": healthy,   # no band given = groups unknown, not "everyone"
            "groups": {b: b in bands for b in AGES.values()} if bands else {}}


def _conditions(text):
    """The conditions as filed; ECLAIRE adds " - rare disease" after one the applicant marked rare."""
    return [p for p in (_text(x) for x in re.split(r"\s+-\s+rare disease(?:\s*,\s*|\s*$)", text or "")) if p]


def _secondary(study, number, ctis):
    rows = []
    kind = ("CTIS" if ctis and CTIS_NUMBER.fullmatch(number) else "ID-RCB" if IDRCB_NUMBER.fullmatch(number)
            else "EudraCT" if EUDRACT_NUMBER.fullmatch(number) else None)
    if kind:
        rows.append({"id": number, "type": kind})
    for i in study.get("identifier") or []:
        if i.get("use") == "official" and i.get("value") == number:
            continue
        if _text(i.get("value")):
            rows.append({"id": _text(i["value"]), "type": ID_TYPE.get(i.get("system"), i.get("system"))})
    return rows


def _read(raw):
    """(facts, [(field, the registry's words that became null)])."""
    d = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
    study, source, seen = d["study"], d["source"], []
    number, kind = study["id"], source.get("reglementation_code")
    ctis = kind == CTIS
    status, raw_status = _status(source, seen)
    category = [c for c in _codes(study.get("category")) if c != kind]
    study_type = "interventional" if ctis else next((STUDY_TYPE[c] for c in category if c in STUDY_TYPE), None)
    if study_type is None:
        seen.append(("study_type", source.get("precision_reglementation") or kind))
    phase = (_codes([study.get("phase") or {}]) or [None])[0]
    if phase and phase not in PHASES:
        seen.append(("phase", source.get("phase_recherche") or phase))
    countries = {"FR"}
    for c in re.split(r"\s*,\s*", source.get("pays_concernes") or ""):
        if re.fullmatch(r"[A-Z]{2}", c):
            countries.add("GR" if c == "EL" else c)
        elif c:
            seen.append(("country", c))
    sponsors = []
    if ctis and _text(source.get("organisme_nom")):
        code = rt.country_code(source.get("organisme_pays"))
        if source.get("organisme_pays") and not code:
            seen.append(("country", source["organisme_pays"]))
        sponsors = [{"name": _text(source["organisme_nom"]), "is_lead": True, "country_code": code}]
    sites = []
    for s in d.get("sites") or []:
        a = s.get("address") or {}
        cc = a.get("country") if re.fullmatch(r"[A-Z]{2}", a.get("country") or "") else None
        sites.append({"name": _text(s.get("name")), "city": _text(a.get("city")), "zip": _text(a.get("postalCode")),
                      "country": COUNTRY_NAME.get(cc), "country_code": cc})
    size = (d.get("group") or {}).get("quantity")
    start = (source.get("date_debut_recrutement") or "")[:10] or None
    facts = {
        "registry": "eclaire", "number": number, "source_id": SOURCE_ID, "source_name": SOURCE_NAME, "license": LICENSE,
        "landing_page_url": RECORD_URL + urllib.parse.quote(number),
        "title": _text(source.get("titre")) or _text(study.get("title")),
        "secondary": _secondary(study, number, ctis),
        "study_type": study_type, "phases": PHASES.get(phase, []),
        "status": status, "raw_status": raw_status,
        "last_updated_date": ((study.get("meta") or {}).get("lastUpdated") or "")[:10] or None,
        "start": [start, None],
        "enrollment": size or None, "enrollment_is_estimated": True if size else None,   # 0 = not given
        "national": True,
        "sponsors": sponsors, "sites": sites, "countries": sorted(countries),
        "conditions": _conditions(source.get("pathologies_maladies_rares")),
        "eligibility": _eligibility(d.get("group"), seen),
    }
    return facts, seen


def facts(raw):
    return _read(raw)[0]


def unmapped(raw):
    """[(field, words)]: what the registry states that has no value in the contract. For the run's counts."""
    return _read(raw)[1]


def parse(raw):
    return rt.parsed(facts(raw))


def render(study, m):
    return rt.render(study, m)


def slots(study):
    return rt.slots(study)


def side(study):
    return rt.side(study)
