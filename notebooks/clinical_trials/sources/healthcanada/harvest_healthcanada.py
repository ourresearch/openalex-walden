"""Harvest Health Canada's clinical trials database from its open API (oxjob #3265).

Records are drug trials Health Canada has authorised since 1 April 2013 (phases I to III, in patients). The API
(https://health-products.canada.ca/api/clinical-trial/) returns a whole list per request, so a full run is three
requests: the protocols, the drug products (which carry the sponsor) and the status words. Its first page names the
licence of the data: Open Government Licence - Canada
(https://open.canada.ca/en/open-government-licence-canada), which asks for the credit line "Contains information
licensed under the Open Government Licence - Canada" and, where possible, a link to the licence.

Health Canada's public website for the same trials is the Canadian Clinical Trial Search Portal
(https://clinical-trials-search.canada.ca). It adds facts taken from other registries: a ClinicalTrials.gov link,
status, phase, Canadian sites, contacts. This module never reads it: its pages don't carry the open licence, and canada.ca's
general terms keep commercial redistribution to those with written permission.

The record number is the control number (the API's `submission_no`), the six digits Health Canada gives each trial
application and prints on the trial's public page. The API states no update date and no version, so a change shows only
as a changed record.

What is stored is an allowlist of reviewed fields (KEEP_*). Email addresses and labelled phone numbers typed into any
text are cut. A field nobody has reviewed is dropped and counted in DROPPED_UNKNOWN; a reviewed field that disappears
stops the run, because every record would silently lose that value.
"""
import collections
import json
import re
import time

import requests

API = "https://health-products.canada.ca/api/clinical-trial/"
UA = "openalex-clinical-trials/1.0 (+https://openalex.org)"
RIGHTS = "ogl-canada"
PAUSE = 2.0            # seconds after each request
TIMEOUT = (30, 600)    # the protocol list took 64 s to start on 12 Dec 2026
TRIES = 5
MAX_NO_PRODUCT = 0.01  # every protocol had a drug product on 12 Dec 2026; many without means the lists are out of step

KEEP_PROTOCOL = ("protocol_id", "protocol_no", "submission_no", "status_id", "start_date", "end_date", "nol_date",
                 "protocol_title")
KEEP_LISTS = {"medConditionList": ("med_condition_id", "med_condition"),
              "studyPopulationList": ("study_population_id", "study_population")}
KEEP_PRODUCT = ("brand_id", "brand_name", "manufacturer_id", "manufacturer_name")
JOIN_KEYS = ("protocol_id", "submission_no")   # a product's copy of its protocol's own numbers: read, not stored
DROPPED_UNKNOWN = collections.Counter()

EMAIL = re.compile(r"[\w.+-]+\s?(?:@|\(at\)|\[at\])\s?[\w-]+(?:\.[\w-]+)*\.[A-Za-z]{2,}", re.I)
# only a labelled number: protocol codes such as 201-555-0100 look like phone numbers
PHONE = re.compile(r"\b(?:tel(?:ephone)?|phone|fax|mobile|cell)\b\.?\s*(?:no\.?|number)?\s*:?\s*\+?[\d(][\d\s().-]{6,}\d", re.I)


def call(name):
    """One whole list from the API, as Python objects. Anything but a JSON list is a failure, retried with backoff."""
    err = None
    for i in range(TRIES):
        try:
            r = requests.get(API + name + "/", params={"lang": "en", "type": "json"}, headers={"User-Agent": UA},
                             timeout=TIMEOUT)
            time.sleep(PAUSE)
            r.raise_for_status()
            rows = json.loads(r.content.decode("utf-8"))
            if not isinstance(rows, list) or not rows:
                raise ValueError(f"not a filled list: {r.content[:80]!r}")
            return rows
        except (requests.RequestException, ValueError) as e:
            err = e
            time.sleep(10 * 2 ** i)
    raise RuntimeError(f"Health Canada API failed after {TRIES} tries on {name}: {err}")


def scrub(v):
    if not isinstance(v, str):
        return v
    t = PHONE.sub("", EMAIL.sub("", v))
    return v if t == v else re.sub(r"\(\s*\)|\[\s*\]", "", re.sub(r"[ \t]{2,}", " ", t)).strip(" ,;:-")


def _keep(row, keep, where, known=()):
    for k in row:
        if k not in keep and k not in known:
            DROPPED_UNKNOWN[f"{where}/{k}"] += 1
    missing = [k for k in keep if k not in row]
    if missing:
        raise ValueError(f"{where} without {missing}: the API's fields changed")
    return {k: scrub(row[k]) for k in keep}


def clean(protocol, products, status):
    """The stored record: reviewed fields only, lists in id order so an unchanged trial always gives the same text."""
    out = _keep(protocol, KEEP_PROTOCOL, "protocol", known=tuple(KEEP_LISTS))
    out["status"] = status
    for name, keep in KEEP_LISTS.items():
        if name not in protocol:
            raise ValueError(f"protocol without {name}: the API's fields changed")
        out[name] = sorted((_keep(x, keep, name) for x in protocol[name] or []), key=lambda x: x[keep[0]])
    out["drugProductList"] = sorted((_keep(x, KEEP_PRODUCT, "drugproduct", known=JOIN_KEYS) for x in products),
                                    key=lambda x: x["brand_id"])
    return out


def row(protocol, products, status):
    number = protocol.get("submission_no")
    if not isinstance(number, str) or not re.fullmatch(r"\d{5,8}", number):
        raise ValueError(f"protocol {protocol.get('protocol_id')} has no control number: {number!r}")
    return {"registration_number": number, "raw_format": "json",
            "raw": json.dumps(clean(protocol, products, status), ensure_ascii=False),
            "registry_last_updated": None, "registry_version": None, "rights": RIGHTS}


def expected(log=print):
    """The API gives no count. Its drug-product list names every trial's control number too, so the numbers in that
    list are an independent count of the protocol list (9,860 in both on 12 Dec 2026)."""
    return len({x["submission_no"] for x in call("drugproduct")})


def harvest(log=print):
    """Yield one row per trial, oldest protocol first."""
    words = {x["status_id"]: x["status"] for x in call("status")}
    products = collections.defaultdict(list)
    for x in call("drugproduct"):
        products[x["protocol_id"]].append(x)
    protocols = sorted(call("protocol"), key=lambda p: p["protocol_id"])
    bare = sum(p["protocol_id"] not in products for p in protocols)
    log(f"healthcanada: {len(protocols)} protocols, {bare} without a drug product")
    if bare > MAX_NO_PRODUCT * len(protocols):
        raise RuntimeError(f"{bare} of {len(protocols)} protocols have no drug product: the API's lists are out of step")
    seen = set()
    for p in protocols:
        if p["status_id"] not in words:
            raise RuntimeError(f"protocol {p['protocol_id']}: status {p['status_id']} isn't in the API's status list")
        r = row(p, products.get(p["protocol_id"], []), words[p["status_id"]])
        if r["registration_number"] in seen:
            raise RuntimeError(f"control number {r['registration_number']} is on two protocols")
        seen.add(r["registration_number"])
        yield r
    if DROPPED_UNKNOWN:
        log(f"healthcanada: fields nobody has reviewed, dropped: {dict(DROPPED_UNKNOWN)}")
