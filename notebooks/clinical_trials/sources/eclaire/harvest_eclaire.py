"""Harvest ECLAIRE, France's public list of clinical studies, from its open FHIR API, one row per study.

ECLAIRE is run by the French health ministry and shown to the public on Santé.fr. Its API
(https://eclaire-api.sante.gouv.fr, documentation at /documentation?filename=doc_technique.pdf) publishes what the
ministry's research system holds: "Jardé" studies, device investigations, in vitro diagnostic studies, and the French
part of the medicine trials filed in the EU's CTIS.

Rights: Santé.fr's terms (https://www.sante.fr/conditions-generales-dutilisation, article 4.2) say the API's data are
open data, "libre de droit", re-usable under the French code on relations between the public and the administration,
which asks re-users to name the source and the date of the last update. The API names no licence; every study page on
Santé.fr says its texts are under the Licence Ouverte (etalab-2.0), which asks the same two things.

Reading: pages of 20 in `lastUpdated` order with the linked sites and participant groups, one request at a time, as the
documentation asks of a batch. The order has many ties (dates are days), so a record could slip between two pages: a
run that ends short of the API's own total reads the list again by status, and fails if any record is still missing.
There is no useful incremental run: `lastUpdated` comes from the study's status history and its authorisations, and
doesn't move when a site or a recruitment date is edited.

Public pages: Santé.fr shows each study too, but its terms (articles 5.1 and 8) forbid collecting anything from the site
itself, its list of page addresses included, and an address can't be computed from a study (it ends in a slug of the title
as first published). So nothing is read from Santé.fr, and a registration links to its open API record.

What is stored, as JSON: {"study", "source", "group", "sites"}. `source` is the block the API prints as "data
received before FHIR modelling", the only place with the title in its original language, the state and the history.
`clean()` keeps the fields listed below and nothing else: no email, phone or street address of anyone, no machine
translation of a text whose original is there, no MedDRA term (a licensed vocabulary). A field the API adds later is
dropped until someone reads it and lists it; `DROPPED_UNKNOWN` counts them.
"""
import collections
import datetime as dt
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request

HOST = "https://eclaire-api.sante.gouv.fr"
API = HOST + "/R4/ResearchStudy"
STATISTICS = HOST + "/api/statistics"
UA = "openalex-clinical-trials/1.0 (+https://openalex.org)"
COUNT = 20            # what the documentation asks of a batch (50 is the most the API gives)
PAUSE = 1.0
RIGHTS = "fr-open-data"
STATUSES = ("completed", "approved", "active", "temporarily-closed-to-accrual", "administratively-completed", "withdrawn")
DROPPED_UNKNOWN = collections.Counter()
MISSING_SITES = collections.Counter()   # a site the study points to and the API doesn't hold

EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)*\.[A-Za-z]{2,}")
PHONE = re.compile(r"(?<![\d.,])(?:(?:\+|00)\s?33[\s.]?(?:\(0\))?[\s.]?|0)[1-9](?:[\s.-]?\d{2}){4}(?!\d)")   # French numbers

# The `source` block, by the API's own keys.
SOURCE_KEEP = {"reglementation_code", "precision_reglementation", "etat", "organisme_nom", "organisme_ville", "organisme_pays",
               "numero_primaire", "titre", "phase_recherche", "domaine_therapeutique", "pathologies_maladies_rares",
               "taille_etude", "tranches_age", "sexe", "groupes_sujet", "population_recrutement", "date_debut_recrutement",
               "date_fin_recrutement", "statut_recrutement", "historique", "dates_avis_favorable_ms_mns", "pays_concernes",
               "date_theorique_maximale_autorisation_cpp", "criteres_eligibilite", "criteres_jugement", "objectifs", "resume"}
SOURCE_DROP = {"organisme_adresse", "organisme_code_postal", "contact_nom", "contact_prenom", "contact_telephone",
               "contact_courriel", "contact_public", "sites", "informations_meddra"}
PROSE = {"criteres_eligibilite", "criteres_jugement", "objectifs", "resume"}
GROUP_CODES = {"grp-gender", "grp-age", "grp-category", "grp-studypop"}   # grp-other: criteria, kept in their original language

# FHIR paths; an extension is named by the last part of its url. Keys that only repeat the standard are noise.
NOISE = {"resourceType", "system", "version", "use", "type", "assigner", "profile", "reference", "party", "extension:party"}
_CODING = ("", "/coding", "/coding/code", "/coding/display")
_NAME = ("", "/valueHumanName", "/valueHumanName/family", "/valueHumanName/given", "/valueHumanName/prefix")
KEEP = {
    "study": {"/id", "/status", "/title", "/meta", "/meta/lastUpdated", "/identifier", "/identifier/system",
              "/identifier/value", "/identifier/use", "/contact", "/contact/name", "/condition", "/condition/text",
              "/extension:eclaire-therapeutic-area", "/extension:eclaire-therapeutic-area/valueString",
              "/extension:eclaire-recruitment-period", "/extension:eclaire-recruitment-period/valuePeriod",
              "/extension:eclaire-recruitment-period/valuePeriod/start", "/extension:eclaire-recruitment-period/valuePeriod/end",
              "/extension:extension-ResearchStudy.associatedParty",
              "/extension:extension-ResearchStudy.associatedParty/extension:name",
              "/extension:extension-ResearchStudy.associatedParty/extension:name/valueString",
              "/extension:extension-ResearchStudy.associatedParty/extension:role",
              "/extension:eclaire-recruitment-status", "/contact/extension:eclaire-contact-type",
              "/contact/extension:eclaire-contact-address", "/contact/extension:eclaire-contact-address/valueAddress",
              "/contact/extension:eclaire-contact-address/valueAddress/city",
              "/contact/extension:eclaire-contact-address/valueAddress/country"}
             | {p + s for p in ("/category", "/phase", "/location",
                                "/extension:eclaire-recruitment-status/valueCodeableConcept",
                                "/contact/extension:eclaire-contact-type/valueCodeableConcept",
                                "/extension:extension-ResearchStudy.associatedParty/extension:role/valueCodeableConcept")
                for s in _CODING}
             | {"/contact/extension:eclaire-contact-name" + s for s in _NAME},
    "group": {"/id", "/quantity", "/actual", "/characteristic", "/characteristic/description", "/characteristic/exclude",
              "/characteristic/valueRange", "/characteristic/valueRange/low", "/characteristic/valueRange/low/value",
              "/characteristic/valueRange/low/unit", "/characteristic/valueRange/high",
              "/characteristic/valueRange/high/value", "/characteristic/valueRange/high/unit"}
             | {p + s for p in ("/characteristic/code", "/characteristic/valueCodeableConcept") for s in _CODING},
    "site": {"/id", "/name", "/address", "/address/city", "/address/postalCode", "/address/country", "/telecom"}
            | {"/telecom/extension:eclaire-site-contact-name" + s for s in _NAME},
}
DROP = {   # read and left out on purpose: contact details, repeats, machine translations, MedDRA
    "study": {"/text", "/enrollment", "/site", "/description", "/primaryPurposeType", "/phase/text", "/condition/id",
              "/condition/coding", "/contact/telecom",
              "/extension:researchstudy-definitions.html#ResearchStudy.descriptionSummary",
              "/contact/extension:eclaire-contact-address/valueAddress/line",
              "/contact/extension:eclaire-contact-address/valueAddress/postalCode"},
    "group": {"/text"},
    "site": {"/text", "/identifier", "/address/line", "/telecom/value"},
}


def call(url, tries=5, pause=PAUSE, missing_ok=False):
    """The body of one GET. Retries with backoff; a 404 is None when `missing_ok`, else a failure like any other."""
    err = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=180) as r:
                body = r.read()
            time.sleep(pause)
            return body
        except urllib.error.HTTPError as e:
            err = e
            if e.code == 404 and missing_ok:
                time.sleep(pause)
                return None
            if e.code in (401, 403):   # refused: stop, never insist
                break
        except Exception as e:  # noqa: BLE001 (timeout, reset, cut-off body)
            err = e
        time.sleep(pause * 10 * (i + 1))
    raise RuntimeError(f"ECLAIRE: {url} failed: {err}")


def expected(log=print):
    """How many studies the registry says it holds (its statistics are refreshed every morning)."""
    n = json.loads(call(STATISTICS)).get("Total_etudes")
    log(f"ECLAIRE says it holds {n} studies")
    return int(n) if n is not None else None


def source_block(div):
    """{key: text} of the `text.div` list "data received before FHIR modelling"; "null" and "undefined" are None."""
    body = (div or "").partition("<ul>")[2].rpartition("</ul>")[0]
    parts = re.split(r"<li> (\w+): ", body)
    out = {}
    for k, v in zip(parts[1::2], parts[2::2]):
        v = re.sub(r"\s*</li>\s*$", "", v).strip()
        out[k] = None if v in ("", "null", "undefined") else v
    return out


def scrub(s, phones=False):
    """Email addresses (and, in prose, French phone numbers) cut out of a text."""
    t = EMAIL.sub("", s)
    if phones:
        t = PHONE.sub("", t)
    return s if t == s else re.sub(r"[ \t]{2,}", " ", re.sub(r"\(\s*\)|\[\s*\]", "", t)).strip(" ,;:-")


def _allow(o, kind, path=""):
    """A copy of a FHIR value with only the paths in KEEP[kind]; other unknown ones are counted."""
    if isinstance(o, list):
        out = [_allow(x, kind, path) for x in o]
        return [x for x in out if x not in ({}, [], None)]
    if not isinstance(o, dict):
        return scrub(o) if isinstance(o, str) else o
    out = {}
    for k, v in o.items():
        if k == "extension" and isinstance(v, list):
            kept = []
            for x in v:
                name = "extension:" + str(x.get("url")).rsplit("/", 1)[-1]
                p = f"{path}/{name}"
                if p in KEEP[kind]:
                    kept.append({"url": x.get("url"), **_allow({a: b for a, b in x.items() if a != "url"}, kind, p)})
                elif p not in DROP[kind] and name not in NOISE:
                    DROPPED_UNKNOWN[f"{kind}{p}"] += 1
            if kept:
                out[k] = kept
            continue
        p = f"{path}/{k}"
        if p in KEEP[kind]:
            got = _allow(v, kind, p)
            if got not in ({}, [], None):
                out[k] = got
        elif p not in DROP[kind] and k not in NOISE:
            DROPPED_UNKNOWN[f"{kind}{p}"] += 1
    return out


def clean(study, group, sites):
    """The stored record of one study and its linked resources, everything outside the lists above left out."""
    source = {}
    for k, v in source_block((study.get("text") or {}).get("div")).items():
        if k in SOURCE_KEEP:
            source[k] = scrub(v, phones=k in PROSE) if v else None
        elif k not in SOURCE_DROP:
            DROPPED_UNKNOWN["source/" + k] += 1
    if not source:
        raise ValueError(f"{study.get('id')}: no source block")
    g = None
    if group:
        chars = []
        for c in group.get("characteristic") or []:
            code = (((c.get("code") or {}).get("coding") or [{}])[0]).get("code")
            if code in GROUP_CODES:
                chars.append(c)
            elif code != "grp-other":
                DROPPED_UNKNOWN[f"group/characteristic:{code}"] += 1
        g = _allow(dict(group, characteristic=chars), "group")
    return {"study": _allow(study, "study"), "source": source, "group": g,
            "sites": [_allow(s, "site") for s in sites]}


def parse_ts(s):
    """'2026-08-05T00:00:00.000Z' -> naive UTC datetime, or None."""
    return dt.datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S") if s else None


def row(study, group, sites):
    number = study.get("id") or ""
    official = [i.get("value") for i in study.get("identifier") or [] if i.get("use") == "official"]
    if not number.strip() or number != number.strip() or (official and number not in official):
        raise ValueError(f"study {number!r} with official numbers {official}")
    return {"registration_number": number, "raw_format": "json",
            "raw": json.dumps(clean(study, group, sites), ensure_ascii=False, sort_keys=True),
            "registry_last_updated": parse_ts((study.get("meta") or {}).get("lastUpdated")),
            "registry_version": None, "rights": RIGHTS}


def _site(ref):
    """One site by its own address, for a page that came without it."""
    body = call(f"{HOST}/R4/{urllib.parse.quote(ref)}", missing_ok=True)
    if body is None:
        MISSING_SITES[ref.rsplit("/", 1)[-1]] += 1
    return json.loads(body) if body else None


def read_page(bundle):
    """The rows of one page of results."""
    res = {f"{r.get('resourceType')}/{r.get('id')}": r for r in (e["resource"] for e in bundle.get("entry") or [])}
    for r in [r for k, r in res.items() if k.startswith("ResearchStudy/")]:
        groups = [g["reference"] for g in r.get("enrollment") or [] if g.get("reference")]
        refs = [s["reference"] for s in r.get("site") or [] if s.get("reference")]
        sites = [res[x] if x in res else _site(x) for x in refs]
        yield row(r, res.get(groups[0]) if groups else None, [s for s in sites if s])


def listing(query, log=print):
    """Every page of one search, as parsed bundles."""
    offset, total = 0, None
    while total is None or offset < total:
        q = dict(query, _count=COUNT, _include="location,group", _getpagesoffset=offset)
        body = call(API + "?" + urllib.parse.urlencode(q), missing_ok=offset == 0)
        if body is None:   # the API answers 404 to a search with no result
            return
        b = json.loads(body)
        if b.get("resourceType") != "Bundle" or "total" not in b:
            raise RuntimeError(f"ECLAIRE: unexpected answer at {q}: {body[:200]!r}")
        total = b["total"]
        n = sum((e.get("resource") or {}).get("resourceType") == "ResearchStudy" for e in b.get("entry") or [])
        if n == 0 and offset < total:
            raise RuntimeError(f"ECLAIRE: empty page at {offset} of {total}")
        yield total, b
        if offset % 2000 == 0:
            log(f"  {query}: {offset} of {total}")
        offset += COUNT


def harvest(log=print):
    """Yield one row per study."""
    seen, total = set(), None
    for query in [{"_sort": "meta.lastUpdated"}] + [{"status": s, "_sort": "meta.lastUpdated"} for s in STATUSES]:
        if total is not None and len(seen) >= total:
            break
        if total is not None:
            log(f"  {len(seen)} of {total} after the first reading: reading again, {query}")
        for n, bundle in listing(query, log):
            total = n if "status" not in query else total
            for r in read_page(bundle):
                if r["registration_number"] not in seen:
                    seen.add(r["registration_number"])
                    yield r
    if not total or len(seen) < total:
        raise RuntimeError(f"ECLAIRE: {len(seen)} studies read of {total}")
    log(f"ECLAIRE: {len(seen)} studies; {sum(MISSING_SITES.values())} sites not held; new fields dropped: {dict(DROPPED_UNKNOWN)}")
