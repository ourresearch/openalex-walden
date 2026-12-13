"""ClinicalTrials.gov parsing for the clinical-trials build (oxjob #3257). Stdlib only, so it runs in a Spark UDF.

The renderer is #3244's reference, `render_ctgov.py`, vendored verbatim beside this file at the commit in
`../contract/PINNED_COMMIT` (the commit whose golden files it reproduces), so a schema change is a copy, never a
re-port. This module adds what the build needs around it:
  project(study)   the allowlist: a copy of the study holding only the paths the build reads. Prose (summaries,
                   descriptions, eligibility text, reasons for stopping, results) never passes it, whatever new field
                   the registry adds (#3255 release design: payloads are projected, never filtered after).
  clean(study)     phone numbers and removed emails out of officials' names and affiliations, before rendering.
  slots(study)     the facts the matching (#3260) and link (#3259) lanes read from silver, with printed positions.
  parse(raw)       bronze raw JSON -> (projected study, record or None, slots).
  matches(...)     match rows keyed by printed position -> the renderer's name-keyed `m`.
"""
import json
import os
import re

import render_ctgov as rc


def _pinned_commit():
    """The contract commit: beside this file on Spark workers (silver bundles it), else in ../contract/."""
    here = os.path.dirname(os.path.abspath(__file__))
    for path in (os.path.join(here, "PINNED_COMMIT"), os.path.join(here, "..", "contract", "PINNED_COMMIT")):
        if os.path.exists(path):
            return open(path).read().strip()
    raise FileNotFoundError("PINNED_COMMIT")


PARSER_VERSION = "ctgov-1@" + _pinned_commit()
COUNTRY = rc.COUNTRY


def render(d, m):
    """The contract's renderer, then the email scrub (v2.1) applied to the marker earlier fetches left in bronze."""
    return _unmark(rc.render(d, m))


def _unmark(x):
    """A list item holding "[email removed]" is dropped, other text has it cut, as render_ctgov.scrub_emails does to
    an address. # shortcut: only bronze landed before 11 Dec carries the marker; drop this once a full fetch has
    re-landed every record (the fetch now cuts addresses itself, ingest/lib/ctgov_fetch.redact_emails)."""
    if isinstance(x, dict):
        return {k: _unmark(v) for k, v in x.items()}
    if isinstance(x, list):
        return [_unmark(v) for v in x if not (isinstance(v, str) and EMAIL_REMOVED in v)]
    if isinstance(x, str) and EMAIL_REMOVED in x:
        t = rc.scrub_emails(re.sub(r"\[\s*\[email removed\]\s*\]", EMAIL_REMOVED, x).replace(EMAIL_REMOVED, "x@email.removed"))
        return t
    return x
registry_number_patterns = rc.SECONDARY_ID

# ---------------------------------------------------------------------------------------------------------------
# The allowlist. True keeps a value whole; a dict keeps those keys of an object, or of each object in a list.
# Every path the renderer, slots() and the content hash read is here, and nothing else.
PROJECTION = {
    "protocolSection": {
        "identificationModule": {"nctId": True, "briefTitle": True, "officialTitle": True, "acronym": True,
                                 "orgStudyIdInfo": {"id": True},
                                 "secondaryIdInfos": {"id": True, "type": True, "domain": True, "link": True},
                                 "nctIdAliases": True},
        "statusModule": {"overallStatus": True, "lastKnownStatus": True, "studyFirstSubmitDate": True,
                         "startDateStruct": True, "primaryCompletionDateStruct": True, "completionDateStruct": True,
                         "resultsFirstPostDateStruct": True, "statusVerifiedDate": True, "studyFirstPostDateStruct": True,
                         "lastUpdatePostDateStruct": True},
        "sponsorCollaboratorsModule": {"leadSponsor": {"name": True, "class": True},
                                       "collaborators": {"name": True, "class": True},
                                       "responsibleParty": {"type": True, "investigatorFullName": True,
                                                            "investigatorAffiliation": True}},
        "designModule": {"studyType": True, "phases": True,
                         # allocation (study_designs) and masking only: the other design words are no field
                         # (contract v2: no word lists), and the descriptions are prose
                         "designInfo": {"allocation": True, "maskingInfo": {"masking": True}},
                         "enrollmentInfo": {"count": True, "type": True}},
        "conditionsModule": {"conditions": True},
        "armsInterventionsModule": {"interventions": {"type": True, "name": True, "otherNames": True},
                                    "armGroups": {"label": True, "interventionNames": True}},
        "outcomesModule": {k: {"measure": True, "timeFrame": True}
                           for k in ("primaryOutcomes", "secondaryOutcomes", "otherOutcomes")},
        "eligibilityModule": {"sex": True, "minimumAge": True, "maximumAge": True, "healthyVolunteers": True,
                              "stdAges": True},
        "contactsLocationsModule": {"overallOfficials": {"name": True, "role": True, "affiliation": True},
                                    "locations": {"facility": True, "city": True, "state": True, "zip": True,
                                                  "country": True, "geoPoint": True, "status": True}},
        "referencesModule": {"references": {"pmid": True, "type": True, "citation": True}},
    },
    "derivedSection": {"conditionBrowseModule": {"meshes": {"id": True, "term": True}},
                       "interventionBrowseModule": {"meshes": {"id": True, "term": True}}},
}


def _project(value, spec):
    if spec is True:
        return value
    if isinstance(value, list):
        return [_project(v, spec) for v in value]
    if not isinstance(value, dict):
        return None  # a scalar where the allowlist expects an object: drop it rather than pass it through
    out = {}
    for k, sub in spec.items():
        if k in value:
            out[k] = _project(value[k], sub)
    return out


def project(study):
    return _project(study, PROJECTION)


# ---------------------------------------------------------------------------------------------------------------




# A phone number printed beside a name or affiliation ("Alexey Medvedchikov, +431801057896", "+1 877 822 9493 (UCB)",
# "1-877-285-4559"): an international number, or a North American 3-3-4 one, with an optional "tel:" before it. A ZIP+4
# ("27599-7155") is neither.
PHONE = re.compile(r"[,;:\s]*(?:(?:tel|phone|ph)\.?\s*:?\s*)?(?:\+\d[\d\s().-]{7,}\d|\b1?[\s.-]?\(?\d{3}\)?[\s.-]\d{3}[\s.-]\d{4}\b)", re.I)
EMAIL_REMOVED = "[email removed]"  # what the fetch put where an email was (ingest/lib/ctgov_fetch.py)


def clean_text(raw):
    """A name or affiliation without phone numbers or removed emails; None when nothing is left."""
    if raw is None:
        return None
    s = PHONE.sub("", raw.replace(EMAIL_REMOVED, "")).strip(" ,;:-")
    return s or None


def clean(study):
    """Officials' names and affiliations without phones or removed emails. Mutates and returns the study."""
    cl = study.get("protocolSection", {}).get("contactsLocationsModule") or {}
    for o in cl.get("overallOfficials") or []:
        if o.get("name"):
            o["name"] = clean_text(o["name"]) or o["name"]
        if "affiliation" in o:
            aff = clean_text(o.get("affiliation"))
            if aff:
                o["affiliation"] = aff
            else:
                o.pop("affiliation")
    return study


ALIAS_TYPE = "NCT_ALIAS"   # a secondary_ids slot row for an nctIdAliases entry (not a ClinicalTrials.gov type)


def registry_number(info):
    """(registry key, number) when a secondary id is another registry's number, else (None, None). The same rule
    as the renderer's ids_from_secondary, one id at a time."""
    got = rc.ids_from_secondary([info])
    return next(iter(got.items())) if got else (None, None)


def _named(s):
    return bool(s.get("name")) and not rc.REDACTED.match(s["name"].strip())


def responsible_investigator(spon, official_names):
    """The responsibleParty the renderer adds as principal investigator, or None: the same test as render_ctgov's
    (a named PRINCIPAL_INVESTIGATOR or SPONSOR_INVESTIGATOR no kept official already names)."""
    rp = spon.get("responsibleParty") or {}
    name = rp.get("investigatorFullName") or ""
    if (rp.get("type") in ("PRINCIPAL_INVESTIGATOR", "SPONSOR_INVESTIGATOR") and rc.is_person_official(name)
            and rc.name_key(name) not in {rc.name_key(n) for n in official_names}):
        return rp
    return None


DOI = re.compile(r"\b(10\.\d{4,9}/[^\s\"<>]+)", re.I)


def doi_in(text):
    mt = DOI.search(text or "")
    return mt.group(1).rstrip(".,;)]").lower() if mt else None


def slots(d):
    """Silver's typed facts for the matching (#3260) and link (#3259) lanes, positions as the registry prints them."""
    p = d["protocolSection"]
    ident, status, spon = p["identificationModule"], p["statusModule"], p["sponsorCollaboratorsModule"]
    design = p.get("designModule", {})
    cl = p.get("contactsLocationsModule", {})
    lead = spon.get("leadSponsor") or {}
    collabs = spon.get("collaborators", [])
    sponsor_names = {s["name"].lower() for s in [lead] + collabs if s.get("name") and s.get("class") != "INDIV"}
    kept_c = [i for i, c in enumerate(collabs) if _named(c)]
    officials = cl.get("overallOfficials", [])
    kept_o = [i for i, o in enumerate(officials) if rc.is_person_official(o.get("name", ""), sponsor_names)]
    rp = responsible_investigator(spon, [officials[i].get("name", "") for i in kept_o])
    secondary = []
    for info in ident.get("secondaryIdInfos") or []:
        k, n = registry_number(info)
        secondary.append({"id": info.get("id"), "type": info.get("type"), "domain": info.get("domain"),
                          "link": info.get("link"), "registry": k, "number": n})
    for a in ident.get("nctIdAliases") or []:  # an old NCT the registry merged into this one: trial_lookup kind 'alias'
        secondary.append({"id": a, "type": ALIAS_TYPE, "domain": None, "link": None, "registry": "nct", "number": a.upper()})
    refs = [{"pmid": (r.get("pmid") or None), "doi": doi_in(r.get("citation")), "type": r.get("type"),
             "citation": r.get("citation")}
            for r in (p.get("referencesModule") or {}).get("references", [])]
    sites = []
    for i, loc in enumerate(cl.get("locations", [])):
        gp = loc.get("geoPoint") or {}
        sites.append({"position": i, "raw_institution_name": loc.get("facility"), "city": loc.get("city"),
                      "state": loc.get("state"), "zip": loc.get("zip"), "country": loc.get("country"),
                      "country_code": COUNTRY.get(loc.get("country")), "lat": gp.get("lat"), "lon": gp.get("lon"),
                      "recruitment_status": loc.get("status")})
    return {
        "study_type": design.get("studyType"),
        "lead_sponsor": ({"raw_institution_name": lead.get("name"), "class": lead.get("class")}
                         if _named(lead) else None),
        "collaborators": [{"position": i, "raw_institution_name": c.get("name"), "class": c.get("class"),
                           "record_index": kept_c.index(i) if i in kept_c else None} for i, c in enumerate(collabs)],
        "officials": [{"position": i, "raw_author_name": o.get("name"), "role": o.get("role"),
                       "affiliation": clean_text(o.get("affiliation")),
                       "record_index": kept_o.index(i) if i in kept_o else None}
                      for i, o in enumerate(officials)]
                     # the responsible-party investigator the record adds after the officials (contract v2.1). Its
                     # record_index is its place when listed on its own: gold folds it into the official who is the
                     # same person (v2.3: by name or matched author), and this slot stays, so matching keeps its rows
                     + ([{"position": len(officials), "raw_author_name": rp["investigatorFullName"], "role": rp["type"],
                          "affiliation": clean_text(rp.get("investigatorAffiliation")), "record_index": len(kept_o)}]
                        if rp else []),
        "sites": sites,
        "secondary_ids": secondary,
        "references": refs,
        "has_results": bool(status.get("resultsFirstPostDateStruct")),
        "funders": [],  # ClinicalTrials.gov names no funder ids; ISRCTN's slots fill this (#3265)
    }


def parse(raw_text, m=None):
    """One bronze row's raw JSON to (projected study, record or None, slots). The record is the registration alone
    unless matches m are given."""
    study = clean(project(json.loads(raw_text)))
    return study, render(study, m or {}), slots(study)


def matches(sites=None, investigators=None, sponsors=None, **rest):
    """Position-keyed match rows to the renderer's name-keyed m. sites / investigators: {position: (printed name,
    match)}; sponsors: {printed name: institution}. A printed name shown at two positions with different matches
    keeps neither (the renderer keys by name).
    # shortcut: the reference renderer keys matches by printed name; ask #3244 for position keys if this bites."""
    def by_name(rows):
        out, clash = {}, set()
        for _, (name, mt) in sorted((rows or {}).items()):
            if name in out and out[name] != mt:
                clash.add(name)
            out.setdefault(name, mt)
        return {k: v for k, v in out.items() if k not in clash}
    m = dict(rest)
    if sites:
        m["sites"] = by_name(sites)
    if investigators:
        m["investigators"] = by_name(investigators)
    if sponsors:
        m["sponsors"] = sponsors
    return m
