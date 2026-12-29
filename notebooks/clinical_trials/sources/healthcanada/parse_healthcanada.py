"""Parse one Health Canada clinical trials database record into the shared trial facts (oxjob #3265).

Input: the JSON harvest_healthcanada.py stores. Output: `registry_trial`'s facts, record and slots. Stdlib only.

What the registry says, and what is done with it:
- Number: the control number Health Canada gives each trial application. Its public page's address also holds words
  built from the conditions, which can't be rebuilt reliably, so the link is the portal's own search for the number:
  it lists the trial with its title, dates, protocol code and sponsor.
- It describes the Canadian part only (`national`): the sponsor of the Canadian application, and the start, end and
  status it reports to Health Canada. These stay on the registration.
- Status: the API's guide (https://health-products.canada.ca/api/documentation/cta-documentation-en.html) defines its
  words by what Health Canada has been told. PENDING: it is waiting to hear that the trial started. ONGOING: it has a
  proposed start date. CLOSED (the guide says ENDED): it has heard that the trial ended, finished or not. None means
  the same as a trial status, so `status` is null and the word stays in `raw_status`.
- Dates are to the day; whether a start is planned or real isn't said, so `is_estimated` is null. The date of the No
  Objection Letter is when the trial was authorised, not when it was registered, so it fills no date here.
- Study type: the database holds authorised clinical trials of drugs, so interventional, unless the title calls the
  study observational: then null. Phase, randomization and masking have no field of their own: null, never read from
  the title's words.
- Protocol code: the sponsor's own, kept exactly; it is what finds the trial in another registry. Other registries'
  numbers printed inside it or in the title are listed too.
- Study population is only ADULT MALE, ADULT FEMALE and PEDIATRIC, for the Canadian part. A listed group is accepted; an
  age group left out is null, not refused (two of ten children-only records checked against ClinicalTrials.gov took
  adults elsewhere). The sex of children, and whether adults include people over 65, are not said and stay null.
- Drug products: one text can list several drugs, separated by a slash with a space beside it or after a bracket. A
  bare slash also joins the parts of one product, so it doesn't split. The API calls medicines and biologicals alike
  "drug", so an intervention has no type.
- Everything is printed in capitals and stays so. Windows characters that lost their encoding are restored; a "¿",
  which Health Canada prints where a character was lost for good, stays.
"""
import json
import re

import registry_trial as rt

PARSER_VERSION = "healthcanada-1"
SOURCE_ID = "https://openalex.org/S7407161263"
SOURCE_NAME = "Health Canada Clinical Trials Database"
LICENSE = "other-oa"   # Open Government Licence - Canada: open with attribution, no value of its own in the list
PAGE = "https://clinical-trials-search.canada.ca/en/search?search_api_fulltext="

PLACEHOLDER = re.compile(r"(?i)\W*|n\.?/?a\.?|none|unspecified|unknown|not (?:provided|available|applicable|specified)|tb[acd]")
NUMBER = re.compile(r"\b(NCT\s?\d{8}|ISRCTN\s?\d{8}|ACTRN\s?\d{14}|U\d{4}-\d{4}-\d{4}|\d{4}-\d{6}-\d{2}(?:-\d{2})?)\b")
OBSERVATIONAL = re.compile(r"(?i)\bobservation(?:al|nel)")
TITLED = re.compile(r"(?i)^(?:dr|prof|professor)\b\.?\s*\S")
CREDENTIAL = re.compile(r"(?i)[,\s](?:m\.?d\.?|ph\.?\s?d\.?|frcpc?|frcsc?)\.?$")
ORGANIZATION = re.compile(r"(?i)\b(?:universit|health|hospital|h[oô]pital|cent(?:re|er)\b|institut|cancer|agency|network|"
                          r"clini[cq]|medicine\b|research|foundation|laborator|pharma|bio|therapeutic|"
                          r"(?:gmbh|inc|ltd|limited|llc|corp|corporation|company|ag|bv|sa)\b)")


def text(v):
    """One line of text; Windows-1252 bytes that came through as control characters become what they were."""
    v = re.sub(r"[\x80-\x9f]", lambda m: m.group(0).encode("latin-1").decode("cp1252", "ignore"), v or "")
    v = re.sub(r"\s+", " ", re.sub(r"[\x00-\x08\x0e-\x1f\x7f]", "", v)).strip()
    if len(v) > 2 and v[0] == v[-1] == '"' and '"' not in v[1:-1]:
        v = v[1:-1].strip()   # a whole value in quotation marks: an export's, not the title's
    return v or None


def named(v):
    v = text(v)
    return None if not v or PLACEHOLDER.fullmatch(v) else v


def drugs(v):
    """The drugs one product text lists. A slash inside brackets never splits."""
    v = named(v)
    if not v:
        return []
    tbd = re.fullmatch(r"(?i)tbd \((.+)\)", v)   # brand name to be decided: the drug is in the brackets
    v = tbd.group(1) if tbd else v
    out, depth, start = [], 0, 0
    for i, ch in enumerate(v):
        if ch in "([":
            depth += 1
        elif ch in ")]":
            depth = max(depth - 1, 0)
        elif ch == "/" and depth == 0 and (v[i - 1:i] in (" ", ")", "]") or v[i + 1:i + 2] == " "):
            out.append(v[start:i])
            start = i + 1
    return [x for x in (named(x.strip(" ,;")) for x in out + [v[start:]]) if x]


def is_person(name):
    """A sponsor who is one person, by their title or degree; a person named with their hospital stays an organization."""
    return bool((TITLED.search(name) or CREDENTIAL.search(name)) and not ORGANIZATION.search(name))


def eligibility(populations):
    if not populations:
        return None
    male, female, child = (x in populations for x in ("ADULT MALE", "ADULT FEMALE", "PEDIATRIC"))
    if set(populations) - {"ADULT MALE", "ADULT FEMALE", "PEDIATRIC"}:
        return None   # a group this parser doesn't know could change every answer
    sex = "all" if male and female else None if child else "male" if male else "female"
    return {"sex": sex, "groups": {"children": child or None, "adults": male or female or None, "older_adults": None}}


def secondary(protocol, title):
    out = [{"id": protocol, "type": "protocol"}] if protocol else []
    for n in NUMBER.findall(protocol or "") + NUMBER.findall(title or ""):
        n = n.replace(" ", "")
        if n not in [x["id"].replace(" ", "") for x in out]:
            out.append({"id": n, "type": None})
    return out


def facts(raw):
    d = json.loads(raw) if isinstance(raw, str) else raw
    title, number = text(d.get("protocol_title")), d["submission_no"]
    products = d.get("drugProductList") or []
    words = text(d.get("status"))
    sponsors = dict.fromkeys(x for x in (named(p.get("manufacturer_name")) for p in products) if x)
    return {
        "registry": "healthcanada", "number": number, "landing_page_url": PAGE + number,
        "source_id": SOURCE_ID, "source_name": SOURCE_NAME, "license": LICENSE,
        "title": title, "scientific_title": title,   # the portal calls its one title the official protocol title
        "secondary": secondary(named(d.get("protocol_no")), title),
        "study_type": None if OBSERVATIONAL.search(title or "") else "interventional",
        "status": rt.word_id("trial-statuses", "healthcanada", words), "raw_status": words,
        "start": [d.get("start_date"), None], "completion": [d.get("end_date"), None],
        "national": True, "countries": ["CA"],
        "sponsors": [{"name": s, "is_lead": None, "person": is_person(s)} for s in sponsors],
        "conditions": [c for c in (named(x.get("med_condition")) for x in d.get("medConditionList") or []) if c],
        "interventions": [{"name": n, "type": None, "other_names": []}
                          for n in dict.fromkeys(n for p in products for n in drugs(p.get("brand_name")))],
        "eligibility": eligibility([x.get("study_population") for x in d.get("studyPopulationList") or []]),
    }


def parse(raw):
    return rt.parsed(facts(raw))


def render(study, m):
    return rt.render(study, m)


def slots(study):
    return rt.slots(study)


def side(study):
    return rt.side(study)
