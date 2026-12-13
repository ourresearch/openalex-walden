"""ClinicalTrials.gov API v2 paging, pure parts (oxjob #3257). FetchCtgov.py drives them; tests/ checks them.

Politeness: one request at a time, at least PAUSE seconds apart (the API's guidance is about 50 requests a minute
per IP), a generic User-Agent with no personal details, gzip on the wire, backoff on 429 and 5xx.
"""
import gzip
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

from landing import sha256

API = "https://clinicaltrials.gov/api/v2"
USER_AGENT = "openalex-clinical-trials-ingest/1.0 (+https://openalex.org)"
PAUSE = 1.5
INVESTIGATOR_ROLES = {"PRINCIPAL_INVESTIGATOR", "SUB_INVESTIGATOR", "STUDY_CHAIR", "STUDY_DIRECTOR"}
# Emails also turn up in free text, names, affiliations, facility names and study codes (10 Dec sample: 12 of 1,000
# studies after the contact fields were dropped). Scrubbed on the parsed record, never the JSON text: a match there can
# start inside an escape (the n of \\n, the hex of \\u00e9) and leave an invalid one behind.
EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+")
EMAIL_LEFTOVER = re.compile(r"\[\s*\]|\(\s*(?:(?:e-?mail|contact)\s*:?\s*)?\)|\b(?:e-?mail|contact)\s*:?\s*$", re.I)


def redact_emails(x):
    """Every email address out of every string, as the contract's renderer does on output (render_ctgov.scrub_emails,
    contract v2.1): a list item holding one is dropped, other text has it cut out (with an emptied "(email: )" or a
    trailing "Contact:"), and a string left empty becomes null."""
    if isinstance(x, dict):
        return {k: redact_emails(v) for k, v in x.items()}
    if isinstance(x, list):
        return [redact_emails(v) for v in x if not (isinstance(v, str) and EMAIL.search(v))]
    if isinstance(x, str) and EMAIL.search(x):
        t = EMAIL_LEFTOVER.sub("", EMAIL.sub("", x))
        return re.sub(r"[ \t]{2,}", " ", t).strip(" ,;:-") or None
    return x


def get(path, params=None, tries=8, timeout=180):
    url = f"{API}/{path}" + ("?" + urllib.parse.urlencode(params) if params else "")
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json",
                                               "Accept-Encoding": "gzip"})
    for i in range(tries):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                body = r.read()
                if r.headers.get("Content-Encoding") == "gzip":
                    body = gzip.decompress(body)
            return json.loads(body)
        except urllib.error.HTTPError as e:
            if e.code not in (429, 500, 502, 503, 504) or i == tries - 1:
                raise
            wait = int(e.headers.get("Retry-After") or 0) or 10 * (i + 1)
            print(f"  HTTP {e.code} on {path}; retry {i + 1} in {wait}s")
            time.sleep(wait)
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            if i == tries - 1:
                raise
            print(f"  {type(e).__name__} on {path}: {e}; retry {i + 1}")
            time.sleep(10 * (i + 1))


def page_params(page_size, since=None, token=None, count_total=False):
    p = {"format": "json", "pageSize": page_size}
    if since:
        p["filter.advanced"] = f"AREA[LastUpdatePostDate]RANGE[{since},MAX]"
    if token:
        p["pageToken"] = token
    if count_total:
        p["countTotal"] = "true"
    return p


def strip_contacts(study):
    """Drop what SCHEMA.md § 7 says is never stored past ingest: contacts' emails and phones, and public or
    administrative contacts. Site investigators keep their name and role only. Mutates and returns the study."""
    cl = (study.get("protocolSection") or {}).get("contactsLocationsModule")
    if cl:
        cl.pop("centralContacts", None)
        for loc in cl.get("locations") or []:
            kept = [{"name": c.get("name"), "role": c.get("role")} for c in loc.get("contacts") or []
                    if c.get("role") in INVESTIGATOR_ROLES and c.get("name")]
            if kept:
                loc["contacts"] = kept
            else:
                loc.pop("contacts", None)
    poc = ((study.get("resultsSection") or {}).get("moreInfoModule") or {}).get("pointOfContact")
    if poc:
        for k in ("email", "phone", "phoneExt"):
            poc.pop(k, None)
    return study


def last_updated(study):
    d = (((study.get("protocolSection") or {}).get("statusModule") or {}).get("lastUpdatePostDateStruct") or {}).get("date")
    if not d:
        return None
    parts = d.split("-") + ["01"] * (3 - len(d.split("-")))
    return datetime(int(parts[0]), int(parts[1]), int(parts[2]), tzinfo=timezone.utc)


def bronze_row(study, fetched_at, run, source_object):
    study = strip_contacts(study)
    nct = study["protocolSection"]["identificationModule"]["nctId"]
    raw = json.dumps(redact_emails(study), ensure_ascii=False, separators=(",", ":"))
    return {"registry": "nct", "registration_number": nct, "raw_format": "json", "raw": raw,
            "registry_last_updated": last_updated(study), "registry_version": None, "rights": None,
            "fetched_at": fetched_at, "content_hash": sha256(raw), "source_object": source_object,
            "fetch_run_id": run}
