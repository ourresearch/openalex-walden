"""Parse one HumRes record (harvest_humres.clean's JSON) into the clinical-trials facts dict (oxjob #3265).

HumRes is Switzerland's public portal for authorised clinical trials (Federal Office of Public Health; the former
SNCTP). Only its BASEC part is read: what researchers entered in the Swiss ethics committees' submission portal. The
other part, WHO ICTRP's copy of the same trial, never gets past the fetch. Stdlib only: it runs in a Spark UDF.

What HumRes gives and the rules applied:
- Number: the SNCTP number, the one papers print. The record's other two numbers (HumRes..., BASEC...) and the number
  of its primary registry are secondary ids. A number of zeros (NCT00000000) is a placeholder, not a number, and is
  left out: every record that carries it would look like one trial. "EUCTR2021-000803-20" is the EU number
  2021-000803-20 with ICTRP's prefix: the number is the id, the registry's name its type.
- National: a record describes a trial's Swiss authorisation (Swiss ethics committee, Swiss sites, recruitment in
  Switzerland), so `national` is True and the trial-wide status, dates and size stay null.
- Title: the researchers' lay title in the language they wrote it. HumRes also prints machine translations; by its
  terms only the original texts are authoritative, and the fetch drops the rest. `scientific_title` is the official
  title the ethics committee approved, often in English.
- Status: HumRes's recruitment status, kept by the fetch only for records with no ICTRP copy. "recruitment completed"
  doesn't say whether the trial itself is over, so it stays in `raw_status` with no mapped status.
- Not in the BASEC part, so never set: study type (HumRes prints it from ICTRP only, and a few of its trials are
  observational there), phase, randomization, masking, enrolment, start and end dates, registration date. The date an
  ethics committee authorised the trial is none of these and is not used.
- Conditions: HumRes's disease categories in its own English words, after the free-text disease when that is a short
  name. Interventions: the free text only when it is one short name; HumRes gives no type.
- Sponsor: one free-text box that may hold an organization, a person, or an address block with both. One line is taken
  as printed; from a block, its only organization (a hospital, university or company before its department). When
  that isn't clear the sponsor is null (`SEEN["sponsor unclear"]`).
- The contact person is an administrative contact, not an investigator, so there are no investigators.
"""
import collections
import datetime as dt
import json
import re

import registry_trial as rt

PARSER_VERSION = "humres-2"
SOURCE_ID = "https://openalex.org/S7407161258"
SOURCE_NAME = "HumRes (Human Research Switzerland)"
LICENSE = "other-oa"     # reuse without consent by HumRes's own terms, not by a standard licence
PAGE = "https://www.humanforschung-schweiz.ch/en/trial-search/study-detail/"

# A title typed to try the form out, not a study's: without another title the record is left out (3 of 6,158).
FILLER = re.compile(r"n/?a|.*\btest case\b.*|(lorem ipsum|sed ut perspiciatis)\b.*", re.I)

STATUS = {   # code -> (our slug, HumRes's words); None: no word of ours means the same
    "not_started": ("not-yet-recruiting", "recruitment not started yet"),
    "ongoing": ("recruiting", "recruitment ongoing"),
    "on_hold": ("suspended", "recruitment temporarily on hold"),
    "complete": (None, "recruitment completed"),
    "unknown": (None, "Unknown"),
}
CITY = {"Aarau": "Aarau", "Basel": "Basel", "Bellinzona": "Bellinzona", "Bern": "Bern", "Chur": "Chur",
        "Freiburg": "Freiburg", "Genf": "Geneva", "Lausanne": "Lausanne", "Lugano": "Lugano", "Luzern": "Luzern",
        "Neuenburg": "Neuchatel", "Sion": "Sion", "StGallen": "St. Gallen", "Winterthur": "Winterthur",
        "Zuerich": "Zurich"}
CATEGORY = {   # HumRes's disease categories, in its own English words; None: not a disease
    "ArterialAndVenousDiseases": "Arterial and venous diseases including deep venous thrombosis and lung embolism",
    "BasicResearch": None, "Other": None, "Surgery": None,
    "BrainDiseasesNonCancer": "Brain diseases (non cancer)", "Cancer": "Cancer", "CancerBladder": "Bladder Cancer",
    "CancerBreast": "Breast Cancer", "CancerColonAndRectal": "Colon and Rectal Cancer",
    "CancerEndometrial": "Endometrial Cancer", "CancerHeadAndNeck": "Head and Neck Cancer",
    "CancerKidney": "Kidney Cancer", "CancerLeukemia": "Leukemia", "CancerLung": "Lung Cancer",
    "CancerLymphoma": "Lymphoma", "CancerMelanoma": "Melanoma", "CancerNonHodgkinLymphoma": "Non-Hodgkin Lymphoma",
    "CancerOther": "Other Cancer", "CancerPancreatic": "Pancreatic Cancer", "CancerProstate": "Prostate Cancer",
    "CancerThyroid": "Thyroid Cancer", "CardiovascularAndHeartDiseases": "Cardiovascular and Heart diseases",
    "CoronaryHeartDisease": "Coronary Heart disease", "DementiaAndAlzheimerDisease": "Dementia and Alzheimer disease",
    "DigestiveSystemsDiseases": "Digestive Systems diseases (non cancer)",
    "EarNoseAndThroatDiseases": "Ear, Nose, and Throat diseases (non cancer)",
    "EndocrinologicalDiseases": "Endocrinological diseases (non cancer)", "EyeDiseases": "Eye diseases",
    "GeneticDisorders": "Genetic disorders", "HematologicDiseases": "Hematologic diseases (non cancer)",
    "HodgkinLymphoma": "Hodgkin Lymphoma", "InfectionsAndInfestations": "Infections and Infestations",
    "Injury": "Injury", "MentalAndBehaviouralDiseases": "Mental and Behavioural diseases",
    "MusculoskeletalDiseases": "Musculoskeletal diseases (non cancer)", "NeonatalDiseases": "Neonatal diseases",
    "NervousSystemDiseases": "Nervous System diseases",
    "NutritionalAndMetabolicDiseases": "Nutritional and Metabolic diseases",
    "OccupationalDiseases": "Occupational diseases", "PeriodontalDiseases": "Periodontal diseases",
    "PregnancyAndChildbirth": "Pregnancy and Childbirth",
    "RespiratoryDiseases": "Respiratory diseases (non cancer)",
    "SkinAndConnectiveTissuesDiseases": "Skin and Connective Tissues diseases (non cancer)",
    "UrologicalAndGenitalDiseases": "Urological and Genital diseases (non cancer)",
}
GROUPS = {"children", "adolescents", "healthyVolunteers"}   # 0-13 years, 14-17 years, healthy volunteers
LANGUAGES = ("en", "fr", "it", "de")     # several originals: the one HumRes's English page, our landing page, shows
SEEN = collections.Counter()             # words and cases with no mapping, for the run's report

NAME_CHARS = 100
NOTHING = re.compile(r"^\W*(?:keine?|aucune?|nessun[oa]?|none|néant|n\s*/?\s*a|no|nein|non|siehe|voir|vedi|see|idem|"
                     r"same as|(?:nicht|not|non) (?:zutreffend|applicable|available|verfügbar|anwendbar))\b(?!-)", re.I)
SENTENCE = re.compile(   # a finite verb or a full stop inside: the registrant's prose, not a name
    r"[.!?]\s+[A-ZÄÖÜÉ]|\b(?:wird|werden|wurden?|ist|sind|hat|haben|kann|können|soll|sollen|untersucht|untersuchen|erhält|"
    r"erhalten|möchten|wollen|erfolgt|besteht|dient|handelt|vergleicht|prüft|leidet|leiden|"
    r"est|sont|sera|seront|ont|reçoit|reçoivent|recevront|consiste|étudie|étudions|évalue|évaluer|vise|"
    r"è|sono|sarà|saranno|viene|vengono|verrà|verranno|studia|hanno|riceverà|riceveranno|"
    r"is|are|will|was|were|has|have|receives?|investigates?|aims)\b", re.I)
ORG = re.compile(
    r"universit|hochschul|\bETH\b|\bEPF|college|school|académi|academ|hospital|hôpita|hopita|ospedal|spital|\bCHUV\b|\bHUG\b|"
    r"\bEOC\b|\bUSZ\b|\bUSB\b|klini[ck]|clini(?:c|que|ca)\b|institu|istituto|istituti|zentrum|cent(?:er|re)\b|centro|"
    r"stiftung|fondation|fondazione|foundation|gesellschaft|society|société|verein|association|\bgroup\b|\bgruppe\b|"
    r"department|departement|département|dipartimento|abteilung|division|service\b|faculty|fakultät|faculté|laborator|"
    r"council|\bSAKK\b|\bEORTC\b|\bIBCSG\b|\b(?:AG|GmbH|SA|S\.A\.|Sàrl|SAS|Ltd|Limited|Inc|LLC|LP|B\.?V|N\.?V|plc|KG|KGaA|"
    r"S\.?p\.?A|S\.?r\.?l|A/S|AB|Corp|Corporation|Company|Co)\b|pharma|therapeutics|biotech|medical\b|medicines|research",
    re.I)
PART = re.compile(   # a part of an organization: its parent is the sponsor when the block names one
    r"^\W*(?:(?:head|chef\w*|leiter\w*|direktor\w*|director|professor\w*),?\s+(?:of\s+)?)?(?:\w+[- ])?"
    r"(?:dep(?:artment|t)|departement|département|dipartimento|abteilung|division|klinik|clinic|clinique|clinica|service|servizio|"
    r"faculty|fakultät|faculté|institut|institute|istituto|unit|unité|section|sektion|universitätsklinik|clinical trial)\b", re.I)
PERSON = re.compile(r"\b(?:prof|dr|pd|m\.?d|ph\.?d|mba|mph|msc|herr|frau|med)\b\.?", re.I)
ROLE_LINE = re.compile(r"^\W*(?:head|chef|leiter|director|direktor|professor|chair|sponsor|chief)\b[^,]*(?:,|$)", re.I)
OTHER_PARTY = re.compile(r"\b(?:representative|vertret|représentant|rappresentante|\bCRO\b|delegated|contact|kontakt)", re.I)
COUNTRY_LINE = re.compile(r"^\W*(?:schweiz|suisse|svizzera|switzerland|deutschland|allemagne|germania|österreich|autriche|"
                          r"france|frankreich|italia|italien|italie|usa?|uk|ch|de)\W*$", re.I)


def swiss_day(ts):
    """The Swiss calendar day of a UTC stamp ('2026-12-11T15:35:07.000Z'), as HumRes prints it, or None."""
    if not ts:
        return None
    t = dt.datetime.strptime(ts[:19], "%Y-%m-%dT%H:%M:%S")

    def switch(month):   # summer time runs from the last Sunday of March to that of October, 01:00 UTC
        last = dt.datetime(t.year, month, 31, 1)
        return last - dt.timedelta(days=(last.weekday() + 1) % 7)
    return (t + dt.timedelta(hours=2 if switch(3) <= t < switch(10) else 1)).date().isoformat()


def one_line(s):
    return re.sub(r"\s+", " ", s or "").strip(" ,;:•*")


def short_name(s):
    """A short name as printed, without a closing full stop; None for prose, 'none' and 'see above'."""
    s = re.sub(r"(?<=\w\w)\.$", "", one_line(s))
    if not s or len(s) > NAME_CHARS or NOTHING.match(s) or SENTENCE.search(s):
        return None
    return s


def original(basec):
    """The researchers' own text: the first language not flagged as machine translated."""
    langs = {k: v for k, v in (basec.get("language") or {}).items() if v}
    for k in LANGUAGES:
        if k in langs and langs[k].get("is_automatically_generated") is False:
            return langs[k]
    return {}


def secondary(source, attrs, num):
    rows = [(source.get("id_full"), "HumRes"), (attrs.get("snctp_id"), "SNCTP"), (attrs.get("basec_id_full"), "BASEC")]
    who = one_line(attrs.get("who_id")).replace(" ", "")
    kind = one_line(attrs.get("who_registry_name"))
    kind = kind if kind and kind.casefold() not in ("n/a", "na", "none") else None
    if who and not re.search(r"[1-9]", who):
        SEEN["placeholder number"] += 1
        who = ""
    mt = re.match(r"^(EUCTR|EudraCT)[:\s]*(?=\d{4}-\d{6}-\d{2})", who, re.I)
    if mt:
        who, kind = who[mt.end():], kind or mt.group(1)
    rows.append((who, kind))
    return [{"id": v, "type": t} for v, t in rows if v and v != num]


def sponsor(attrs):
    """[one sponsor] or []: see the module docstring."""
    lines = []
    for line in (attrs.get("sponsor") or "").split("\n"):
        line = one_line(line)
        if OTHER_PARTY.search(line) and not ORG.search(line):
            break       # what follows is the sponsor's representative or a contact, not the sponsor
        if re.match(r"(?:same as|siehe|voir|vedi|see) ", line, re.I):
            SEEN["sponsor unclear"] += 1     # it points at another box of the form
            return []
        if line and not COUNTRY_LINE.match(line) and not NOTHING.match(line):
            lines.append(line)
    if not lines:
        return []
    orgs = [x for x in lines if ORG.search(x)]
    if len(lines) == 1:
        person = not orgs and bool(attrs.get("sponsor_is_contact_person") or PERSON.search(lines[0]))
        pick = lines[0]
    elif orgs:
        person = False
        whole = [x for x in orgs if not PART.match(x)]
        pick = (whole if whole else orgs)[0] if len(whole or orgs) == 1 else None
    else:
        people = [x for x in lines if PERSON.search(x) and not ROLE_LINE.match(x)]
        person, pick = True, people[0] if len(people) == 1 else None
    if not pick or len(pick) > rt.PROSE_CHARS:
        SEEN["sponsor unclear"] += 1
        return []
    return [{"name": pick, "is_lead": True, "person": person}]


def facts(raw):
    source = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
    basec = source["basec_publication"]
    attrs = basec.get("attributes") or {}
    num = (attrs.get("snctp_id") or source.get("id_full") or "").strip()
    text = original(basec)
    lay, official = (None if FILLER.fullmatch(t or "") else t
                     for t in (one_line(text.get("lay_title")), one_line(attrs.get("trial_title"))))

    code = source.get("recruitment_status")
    if code and code not in STATUS:
        SEEN[f"status {code}"] += 1
    slug, words = STATUS.get(code, (None, code))

    sites = []
    for s in basec.get("study_sites") or []:
        if s in CITY:
            sites.append({"city": CITY[s], "country": "Switzerland", "country_code": "CH"})
        else:
            SEEN[f"site {s}"] += 1

    # several short lines are a list of diseases; anything else is one name or prose
    disease = text.get("disease") or ""
    lines = [x for x in map(one_line, re.split(r"[\r\n]+", disease)) if x]
    names = [short_name(x) for x in lines]
    conditions = names if lines and all(names) and all(len(x) <= 60 for x in lines) else [short_name(disease)]
    for k in basec.get("keywords") or []:
        if k not in CATEGORY:
            SEEN[f"category {k}"] += 1
        conditions.append(CATEGORY.get(k))

    act = (text.get("intervention") or "").strip()
    act = short_name(act) if not re.search(r"[\r\n]", act) else None

    people = set(basec.get("vulnerable_persons") or [])
    for p in people - GROUPS:
        SEEN[f"participants {p}"] += 1
    eligibility = None
    if people & GROUPS:     # what HumRes flags is stated; what it doesn't flag is unknown, not excluded
        eligibility = {"groups": {"children": True if people & {"children", "adolescents"} else None},
                       "healthy": True if "healthyVolunteers" in people else None}

    return {
        "registry": "humres", "number": num, "landing_page_url": PAGE + str(source["id"]),
        "source_id": SOURCE_ID, "source_name": SOURCE_NAME, "license": LICENSE,
        "title": lay or official, "scientific_title": official or None,
        "secondary": secondary(source, attrs, num),
        "status": slug, "raw_status": words,
        "last_updated_date": swiss_day(basec.get("updated_at")),
        "national": True,
        "sponsors": sponsor(attrs),
        "sites": sites, "countries": ["CH"],
        "conditions": [c for c in conditions if c],
        "interventions": [{"name": act}] if act else [],
        "eligibility": eligibility,
        "has_results": bool(basec.get("files")),      # a results summary the sponsor uploaded; HumRes gives no date
    }


def parse(raw):
    return rt.parsed(facts(raw))


def render(study, m):
    return rt.render(study, m)


def slots(study):
    return rt.slots(study)


def side(study):
    return rt.side(study)
