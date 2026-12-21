"""Parse one German Clinical Trials Register (DRKS) record (the bronze `raw` JSON, cleaned by harvest_drks) into facts
for registry_trial. Stdlib only: it runs inside a Spark UDF.

facts(raw) -> dict (registry_trial's docstring defines it); unmapped(raw) -> [(field, DRKS's word)] for values this
parser doesn't know, which stay null.

How DRKS says each thing, and what the facts get (DRKS's JSON holds codes; its pages print the words in quotes):
- Languages: every text has a German and an English version. The English one is used where DRKS prints it, else the
  German; nothing is translated. The German title has no place in `facts`.
- Status: DRKS's eight recruitment states (STATUS: the labels) map one to one in the contract's mapping; `raw_status` is the English label on the page.
- Study type: INTERVENTIONAL / NON_INTERVENTIONAL. Randomized: the allocation, when stated.
- Phase: "N/A", or none entered, is no phase.
- Masking: DRKS names the masked roles out of five (patient, investigator/therapist, caregiver, assessor, data
  analyst): `masking` is how many it names, at most 4, and is not ClinicalTrials.gov's count of the same people.
  "Blinding: Yes" with no role named is `is_masked` with no number.
- Dates and size: the actual date or final sample size when given (not estimated), else the planned one (estimated).
  DRKS publishes a record on its registration date ("the registration date corresponds to the time of publication",
  its FAQ), so first_posted_date is that date. No primary completion date.
- Results: "DRKS entry published for the first time with results".
- Conditions: the ICD-10 or Orphanet label without its code, and free text short enough to be a name.
- Interventions: none. DRKS describes the arms in free text and names no intervention and no type.
- Sponsors: the primary sponsor leads, secondary sponsors don't. DRKS gives no type of organization.
- Funders: the named sources of support, except "Institutional budget, no external funding (budget of sponsor/PI)",
  which names the sponsor's own house.
- Investigators: principal investigators and contacts for scientific queries; contacts for public queries never.
- Sites: name and city apart. A site's country is set only when the trial recruits in exactly one country.
- The record describes the whole trial, not its German part: `national` is never set.
- Ages in weeks of pregnancy are not ages after birth: the years and age groups stay null.
- A record the CC BY licence doesn't cover (registered and last updated before 2025) gives its basic facts only (BASIC);
  everything else is absent, which means "not stated here", never "no".
- Secondary IDs: every number in DRKS's ID fields and the ethics committee's number, each typed with DRKS's word for
  who issued it. A registry number is recognised wherever it stands in an ID field ("clinicaltrials.gov - NCT...",
  "18452029 - ISRCTN Register"). Related DRKS studies are other studies, so their numbers are left out.
"""
import json
import re
import urllib.parse

import registry_trial as rt

PARSER_VERSION = "drks-3"   # bump when a change moves any parsed value
SOURCE_ID = "https://openalex.org/S7407161257"
SOURCE_NAME = "German Clinical Trials Register (DRKS)"
PAGE = "https://drks.de/search/en/trial/"
CC_BY_FROM = "2025-01-01"

STATUS = {   # code: the label DRKS prints (the contract's mapping reads the label)
    "PENDING": "Recruiting planned",
    "RECRUITING": "Recruiting ongoing",
    "INVITE_ONLY": "Enrolling by invitation",
    "SUSPENDED": "Recruiting suspended on temporary hold",
    "COMPLETE_FOLLOW_UP_CONTINUING": "Recruiting complete, study continuing",
    "COMPLETE_FOLLOW_UP_COMPLETE": "Recruiting complete, study complete",
    "DISCONTINUED": "Recruiting stopped (after recruiting started)",
    "WITHDRAWN": "Recruiting withdrawn (before recruiting started)",
}
STUDY_TYPE = {"INTERVENTIONAL": "interventional", "NON_INTERVENTIONAL": "observational"}
ALLOCATION = {"RANDOMIZED_CONTROLLED_TRIAL": True, "NON_RANDOMIZED_CONTROLLED_TRIAL": False, "SINGLE_ARM_STUDY": False}
PHASE = {"N_A": [], "PHASE_0": [0], "PHASE_I": [1], "PHASE_I_II": [1, 2], "PHASE_II": [2], "PHASE_II_III": [2, 3],
         "PHASE_III": [3], "PHASE_IV": [4]}
BLINDING = {"OPEN": False, "BLINDED": True}
MASKED_ROLES = {"PATIENT_SUBJECT", "INVESTIGATOR_THERAPIST", "CAREGIVER", "ASSESSOR", "DATA_ANALYST"}
SEX = {"ALL": "all", "FEMALE": "female", "MALE": "male"}
AGE_UNIT = {"YEARS": ("year", "Years"), "MONTHS": ("month", "Months"), "WEEKS": ("week", "Weeks"),
            "DAYS": ("day", "Days"), "WEEK_OF_PREGNANCY": (None, "Weeks of pregnancy")}
NO_LIMIT = {"NO_MIN_AGE": "no minimum age", "NO_MAX_AGE": "no maximum age"}
ROLE = {"PRINCIPAL_COORDINATING_INVESTIGATOR": "principal-investigator",
        "OTHER_PRINCIPAL_COORDINATING_INVESTIGATOR": "principal-investigator",
        "SCIENTIFIC_QUERIES": "scientific-contact", "OTHER_SCIENTIFIC_QUERIES": "scientific-contact"}
SPONSOR = {"PRIMARY_SPONSOR": True, "SECONDARY_SPONSOR": False, "OTHER_SECONDARY_SPONSOR": False}
FUNDER_TYPES = {"COMMERCIAL": True, "PUBLIC_FUNDING": True, "PRIVATE_SPONSORSHIP": True, "INSTITUTIONAL": False}
# DRKS's document type -> a reference type the link lane knows; a "study abstract" is the plan's summary, not a
# results abstract, and "other study documents" say nothing of their content, so those keep words of their own.
REFERENCE = {"RESULT": "result", "BASICREPORTING": "result", "TRIALPROTOCOL": "protocolarticle",
             "LITERATURE": "background", "ABSTRACT": "studyabstract", "OTHER": "otherdocument"}
PLACEHOLDER = re.compile(r"(?i)\W*|\W*(?:n\.?\s?/?\s?a\.?|none|keine?[rs]?|nicht zutreffend|not applicable|no entry|"
                         r"entfällt|null|tba|tbd|unknown|unbekannt|x+)\W*")
PROTOCOL = re.compile(r"\bsponsor[\s-]*(?:id|code|no|nr|number|protocol)|proto[ck]ol|prüfplan", re.I)
ISSUED_FOR_SPONSOR = re.compile(r"^\s*sponsor-id\s*(?:-\s*)?", re.I)
# Registries' numbers inside a longer ID field.
NUMBER = re.compile(r"NCT[\s:-]?\d{8}(?!\d)|ISRCTN[\s:-]?\d{8}(?!\d)|DRKS\d{8}(?!\d)|ACTRN\d{14}|ChiCTR[-\w]+|"
                    r"(?<![\d-])20\d{2}-\d{6}-\d{2}(?:-\d{2})?(?![\d-])|(?<!\w)U\d{4}-\d{4}-\d{4}(?!\d)|CTRI/\d{4}/\d+/\d+|"
                    r"NL-OMON\d+|SNCTP\d+|jRCT\w+|UMIN\d{9}", re.I)
NCT_LINK = re.compile(r"clinicaltrials\.gov/\S*?(NCT\d{8})(?!\d)", re.I)
NOT_A_CITY = re.compile(r"(?i)\bonline|https?://|www\.|\btelefon|\bvirtu[ae]l|(?:deutschland|bundes|landes|welt|europa)weit|"
                        r"\b(?:nation|world)\s?wide|^(?:inter)?national$|^(?:deutschland|germany|österreich|austria|"
                        r"schweiz|switzerland)$|"
                        # a clinic, a region or several places typed into the city field
                        r"klini(?:k|c\b)|hospital|spital\b|universit|zentrum|cent(?:re|er)\b|praxis|\bhelios\b|mutterhaus|"
                        r",|\b(?:und|and)\b|/.*/|\bregion|bundesl|^(?:baden-württemberg|bayern|brandenburg|hessen|"
                        r"mecklenburg-vorpommern|niedersachsen|nordrhein-westfalen|nrw|rheinland-pfalz|saarland|"
                        r"sachsen(?:-anhalt)?|schleswig-holstein|thüringen)$")

# All that is served of a record the licence doesn't cover: the contract's basic facts (SCHEMA.md section 7), and the study
# type and sites, which DRKS's answer of 21 Dec 2026 names as facts too (#3255).
BASIC = {"registry", "number", "landing_page_url", "source_id", "source_name", "license", "title", "acronym", "secondary",
         "status", "raw_status", "phases", "registration_date", "first_posted_date", "last_updated_date", "start",
         "completion", "conditions", "sponsors", "countries", "study_type", "sites"}
COUNTRY_NAME = {code: name for name, code in reversed(rt.COUNTRY.items())}   # DRKS gives ISO codes; the first name wins


def covered(rec):
    """Whether DRKS's CC BY licence covers the record: registered or last updated from 2025 on."""
    return any(re.fullmatch(r"\d{4}-\d{2}-\d{2}", rec.get(k) or "") and rec[k] >= CC_BY_FROM
               for k in ("registrationDrks", "lastUpdate"))


def text(v):
    """One line of the registry's words, or None for a blank or a placeholder."""
    v = rt.words(v)
    return None if not v or PLACEHOLDER.fullmatch(v) else v


def in_english(items, key):
    """`key` of the English version among [{idLocale: {locale}, key: ...}], else of the German one."""
    by = {(i.get("idLocale") or {}).get("locale"): text(i.get(key)) for i in items or []}
    return by.get("en") or by.get("de")


def lookup(table, code, field, missing):
    """table[code]; a code this parser doesn't know is null and noted."""
    if code is None:
        return None
    if code not in table:
        missing.append((field, str(code)))
    return table.get(code)


def age(a, missing):
    """(years or None, DRKS's words, whether it parsed) from {amount, unit}."""
    amount, unit = (a or {}).get("amount"), (a or {}).get("unit")
    if unit in NO_LIMIT:
        return None, NO_LIMIT[unit], True
    if unit is None and amount is None:
        return None, None, False
    known = lookup(AGE_UNIT, unit, "age unit", missing)
    if known is None or amount is None or amount < 0:
        return None, None, False
    return (rt.to_years(amount, known[0]) if known[0] else None), f"{amount} {known[1]}", bool(known[0])


def city(v):
    """A city as printed without its postcode and country; None for "online", a region, a clinic or several places."""
    v = re.sub(r"^\W*(?:[A-Z]{1,2}\s?-\s*)?\d{4,5}\s*-?\s*", "", text(v) or "")
    v = re.sub(r"(?i)[\s,/(-]+(?:deutschland|germany|österreich|austria|schweiz|switzerland)\)?$", "", v).strip(" ,;")
    return v if text(v) and len(v) <= 60 and not NOT_A_CITY.search(v) and not re.search(r"\d", v) else None


def person(c):
    """A contact's name, first name first; its academic title is a field of its own and is left out."""
    return text(" ".join(x for x in (text(c.get("firstName")), text(c.get("lastName"))) if x))


def organization(c):
    """A contact's organization; a value with no word in it (a postcode typed into the field) is none."""
    v = text((c or {}).get("affiliation"))
    return v if v and re.search(r"[^\W\d_]{2}", v) else None


def numbers(value, issuer):
    """[(number, type)] from one ID field and DRKS's word for who issued it."""
    value, issuer = text(value), text(issuer)
    both = f"{value or ''} {issuer or ''}"
    found = list(dict.fromkeys(re.sub(r"[\s:]", "", m.group(0)) for m in NUMBER.finditer(both)))
    if found:
        rest = [x for x in (issuer, value) if x and not NUMBER.search(x)]
        return [(n, rest[0] if rest else None) for n in found]
    if re.fullmatch(r"\d{8}", value or ""):   # a registry's number without its letters
        for name, prefix in ((r"isrctn", "ISRCTN"), (r"clinical\s?trials?\.?\s?gov", "NCT")):
            if re.search(name, issuer or "", re.I):
                return [(prefix + value, issuer)]
    protocol = bool(PROTOCOL.search(issuer or ""))
    if value and not re.search(r"\d", value) and re.search(r"\d", issuer or ""):
        return [(ISSUED_FOR_SPONSOR.sub("", issuer), value)]   # the two typed into each other's box: "DFG - LE2739/4-1"
    return [(value, "protocol" if protocol else issuer)] if value else []


def secondary(rec):
    s, out = rec.get("secondaryIds") or {}, []
    out += numbers(s.get("otherPrimaryRegisterId"), s.get("otherPrimaryRegisterName"))
    for key, name in (("eudraCtNumber", "EudraCT Number"), ("universalTrialNumber", "UTN"),
                      ("eudamedNumber", "EUDAMED Number")):
        out += [(n, name) for n, _ in numbers(s.get(key), name)]
    for x in rec.get("otherSecondaryIds") or []:
        out += numbers(x.get("value"), x.get("description"))
    for m in NCT_LINK.finditer(rec.get("url") or ""):   # the "URL of the study" is its ClinicalTrials.gov page
        out.append((m.group(1).upper(), "URL of the study"))
    ethics = text((rec.get("ethicsCommittee") or {}).get("number"))
    if ethics:
        out.append((ethics, "Ethics committee number"))
    return [{"id": n, "type": t} for n, t in out if n]


def link(p):
    """(pmid, doi) a publication entry names in its link, else the one DOI in its citation."""
    u = urllib.parse.unquote(p.get("link") or "")
    pm = re.search(r"(?:pubmed\.ncbi\.nlm\.nih\.gov/|ncbi\.nlm\.nih\.gov/pubmed/)(\d{1,9})(?:\D|$)", u)
    found = re.findall(r"(?<![0-9.])10\.\d{4,9}/[^\s?#\"<>]+", u)[:1]
    if not found and not pm:
        cited = {d.rstrip("/.,;") for d in re.findall(r"(?<![0-9.])10\.\d{4,9}/[^\s?#\"<>]+", p.get("description") or "")}
        found = list(cited) if len(cited) == 1 else []
    doi = found[0].rstrip("/.,;") if found else None
    while doi and doi.endswith(")") and doi.count(")") > doi.count("("):   # the citation's ")", not the DOI's own
        doi = doi[:-1].rstrip("/.,;")
    if doi:
        doi = re.sub(r"/(?:full|abstract|pdf|epdf|fulltext|html)$", "", doi, flags=re.I).lower()
    return (pm.group(1) if pm else None), doi


def _facts(raw):
    rec, missing = json.loads(raw), []
    design, rct, res = (rec.get(k) or {} for k in ("studyCharacteristic", "recruitment", "trialResults"))
    titles, number = rec.get("trialDescriptions"), rec["drksId"]
    study_type = lookup(STUDY_TYPE, design.get("type"), "study type", missing)
    raw_status = lookup(STATUS, rct.get("status"), "status", missing) or rct.get("status")

    is_masked = lookup(BLINDING, design.get("blindingType"), "blinding", missing)
    roles = {(w.get("idBlindingWho") or {}).get("blindingWho") for w in design.get("blindingWhoList") or []} - {None}
    missing += [("masked role", r) for r in sorted(roles - MASKED_ROLES)]
    masking = 0 if is_masked is False else (min(len(roles), 4) or None) if is_masked else None

    def when(kind):
        actual, planned = rct.get(f"actual{kind}Date"), rct.get(f"scheduled{kind}Date")
        return [actual, False] if actual else [planned, True] if planned else [None, None]
    final, target = rct.get("totalParticipants"), rct.get("plannedParticipants")

    codes = [(c.get("idCountry") or {}).get("code") for c in rct.get("countries") or []]
    codes = [c for c in dict.fromkeys(codes) if c]
    only = codes[0] if len(codes) == 1 else None
    sites = [{"name": text(i.get("name")), "city": city(i.get("city")), "country": COUNTRY_NAME.get(only), "country_code": only}
             for i in rct.get("institutes") or []]

    sponsors, people = [], []
    for c in rec.get("trialContacts") or []:
        kind, who = c.get("otherType") or (c.get("idContactIdType") or {}).get("type"), c.get("contact") or {}
        org = organization(who)
        if kind in SPONSOR:
            sponsors.append({"name": org or person(who), "is_lead": SPONSOR[kind], "person": not org,
                             "country_code": who.get("country")})
        elif kind in ROLE:
            people.append({"name": person(who), "role": ROLE[kind], "affiliation": org})
        else:
            missing.append(("contact type", str(kind)))
    people.sort(key=lambda p: p["role"] != "principal-investigator")   # stable: DRKS's order within a role
    funders = [organization(m.get("contact")) for m in rec.get("materialSupports") or []
               if lookup(FUNDER_TYPES, m.get("type"), "funder type", missing)]

    refs = []
    for p in res.get("publications") or []:
        pmid, doi = link(p)
        if pmid or doi:
            refs.append({"pmid": pmid, "doi": doi, "type": lookup(REFERENCE, p.get("type"), "reference type", missing)})

    (lo, raw_lo, ok_lo), (hi, raw_hi, ok_hi) = (age(rct.get(k), missing) for k in ("minimumAge", "maximumAge"))
    f = {
        "registry": "drks", "number": number, "landing_page_url": PAGE + number,
        "title": in_english(titles, "title"), "acronym": in_english(titles, "acronym"),
        "source_id": SOURCE_ID, "source_name": SOURCE_NAME, "license": "cc-by" if covered(rec) else None,
        "secondary": secondary(rec), "study_type": study_type,
        "randomized": lookup(ALLOCATION, design.get("allocation"), "allocation", missing),
        "phases": lookup(PHASE, design.get("phase"), "phase", missing) or [],
        "masking": masking, "is_masked": is_masked, "status": rt.word_id("trial-statuses", "drks", raw_status), "raw_status": raw_status,
        "registration_date": rec.get("registrationDrks"), "first_posted_date": rec.get("registrationDrks"),
        "last_updated_date": rec.get("lastUpdate"), "results_posted_date": res.get("firstResultPublication"),
        "start": when("Start"), "completion": when("Completion"),
        "enrollment": target if final is None else final,
        "enrollment_is_estimated": None if final is None and target is None else final is None,
        "investigators": [p for p in people if p["name"]], "sponsors": [s for s in sponsors if s["name"]],
        "funders": [x for x in dict.fromkeys(funders) if x], "sites": [s for s in sites if s["name"] or s["city"]],
        "countries": codes,
        "conditions": [c for c in (in_english(h.get("studiedHealthConditionDescriptions"), "comment")
                                   for h in rec.get("studiedHealthConditions") or []) if c],
        "references": refs, "has_results": bool(res.get("firstResultPublication")),
        "eligibility": {"sex": lookup(SEX, rct.get("gender"), "sex", missing), "raw_min": raw_lo, "raw_max": raw_hi,
                        "min_years": lo, "max_years": hi, "parsed": ok_lo and ok_hi,
                        "healthy": rct.get("healthyVolunteers")} if rct else None,
    }
    return f if covered(rec) else {k: v for k, v in f.items() if k in BASIC}, missing


def facts(raw):
    return _facts(raw)[0]


def unmapped(raw):
    """[(field, DRKS's word)] this parser doesn't know: those values are null."""
    return _facts(raw)[1]


def parse(raw):
    return rt.parsed(facts(raw))


def render(study, m):
    return rt.render(study, m)


def slots(study):
    return rt.slots(study)


def side(study):
    return rt.side(study)
