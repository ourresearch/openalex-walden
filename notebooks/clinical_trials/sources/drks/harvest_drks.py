"""Harvest the German Clinical Trials Register (DRKS) from its own full JSON dump, one row per trial.

Route: DRKS publishes every record, refreshed hourly, as one zipped JSON array at DUMP (documented in its "DRKS Public
Study Search" manual, section F.3, "Download of all study records"; the record's JSON schema is at
https://drks.de/search/download/jsonschema). The file is made as it is sent (no length header, no ranges), about
90 MB zipped and 360 MB of JSON, so it is inflated and split into records as it arrives and is never held or written
whole. Three checks say the dump was complete: the zip entry's own checksum and length, the closing bracket of the array,
and the number of records read against the total DRKS's own search prints.

Robots: https://drks.de/robots.txt bars /download at the root, not /search/en/download, and asks 10 s between requests.

Rights (DRKS's terms, https://www.bfarm.de/EN/BfArM/Tasks/German-Clinical-Trials-Register/Search-studies/_node.html#terms-of-use,
and its answer to us, both 21 Dec 2026, oxjob #3243):
- Studies "registered on or after 1 January 2025 or last updated on or after 1 January 2025 are subject to the terms of the
  CC BY 4.0 Open Data licence": `rights()` gives them 'cc-by'.
- Older content "may be subject to the copyright of the respective rights holders", but "insofar as you reproduce only purely
  factual information from the database, no copyright concerns appear to arise ... the DRKS identifier, title, status,
  conditions, study type, recruitment status, recruitment sites, start date, etc.": 'drks-facts'. Of those records `clean()`
  keeps the basic facts alone (BASIC): no person's name (`nobody()`), no prose, nothing else.
DRKS also asks whoever passes its data on to name BfArM and the date the data was obtained (ingest/credits.csv), and to
download everything at most once a week.

What is kept is an allowlist (`clean()`), applied to each record in memory before it is yielded:
- contacts for public queries are cut whole, and every other contact keeps only its organization, city and country, plus
  the name for investigators and scientific contacts (a sponsor's or a funder's contact person is cut);
- email addresses, phone numbers and, in names of places, street addresses are cut from the text that stays;
- uploaded files and the data-sharing statement (it is mostly "write to ...") are cut;
- the registrant's prose (PROSE), and everything beyond the basic facts (BASIC), is kept only in a 'cc-by' record;
- a field DRKS adds later is dropped and counted in DROPPED_UNKNOWN until someone reads it and adds it here.
"""
import codecs
import collections
import datetime as dt
import itertools
import json
import re
import struct
import time
import zlib

import requests

DUMP = "https://drks.de/search/en/download/all-json"
SEARCH = "https://drks.de/search/en"
UA = "openalex-clinical-trials/1.0 (+https://openalex.org)"
PAUSE = 10.0             # seconds between requests: DRKS's robots.txt asks for 10
TIMEOUT = (30, 300)      # connect, and the longest silence while reading
TRIES = 5
MAX_RECORD = 50_000_000  # characters; the longest of 759 records was 56,000, and a longer one means broken JSON
CC_BY_FROM = "2025-01-01"
DROPPED_UNKNOWN = collections.Counter()   # path -> how often a field not listed below was dropped

_CONTACT = ("affiliation", "city", "country")
# Objects and lists that are read into; a list adds nothing to the path.
CONTAINERS = frozenset((
    "/trialDescriptions", "/trialDescriptions/idLocale", "/observationalGroups", "/observationalGroups/idArm",
    "/trialContacts", "/trialContacts/idContactIdType", "/trialContacts/contact", "/materialSupports",
    "/materialSupports/contact", "/studyCharacteristic", "/studyCharacteristic/blindingWhoList",
    "/studyCharacteristic/blindingWhoList/idBlindingWho", "/studyCharacteristic/controlTypes",
    "/studyCharacteristic/controlTypes/idControlType", "/studyCharacteristic/characteristicDescriptions",
    "/studyCharacteristic/characteristicDescriptions/idLocale", "/trialResults", "/trialResults/publications",
    "/trialResults/relatedDrksTrials", "/trialResults/trialResultsDescriptions",
    "/trialResults/trialResultsDescriptions/idLocale", "/secondaryIds", "/otherSecondaryIds",
    "/studiedHealthConditions", "/studiedHealthConditions/studiedHealthConditionDescriptions",
    "/studiedHealthConditions/studiedHealthConditionDescriptions/idLocale", "/recruitment", "/recruitment/institutes",
    "/recruitment/countries", "/recruitment/countries/idCountry", "/recruitment/minimumAge", "/recruitment/maximumAge",
    "/recruitment/recruitmentDescriptions", "/recruitment/recruitmentDescriptions/idLocale", "/ethicsCommittee",
    "/ethicsCommittee/ethicVotes", "/ethicsCommittee/ethicVotes/contact",
))
KEEP = frozenset((
    "/drksId", "/trialStatus", "/registrationDrks", "/registrationType", "/lastUpdate", "/sponsored", "/url",
    "/trialDescriptions/idLocale/locale", "/trialDescriptions/acronym", "/trialDescriptions/title",
    "/observationalGroups/idArm/arm", "/observationalGroups/idArm/locale",
    "/trialContacts/idContactIdType/type", "/trialContacts/otherType",
    *("/trialContacts/contact/" + k for k in _CONTACT + ("title", "firstName", "lastName")),
    "/materialSupports/type", *("/materialSupports/contact/" + k for k in _CONTACT),
    *("/studyCharacteristic/" + k for k in ("type", "allocation", "assignment", "blindingType", "phase", "purpose",
                                            "timing", "duration")),
    "/studyCharacteristic/blindingWhoList/idBlindingWho/blindingWho",
    "/studyCharacteristic/controlTypes/idControlType/controlType",
    "/studyCharacteristic/characteristicDescriptions/idLocale/locale",
    "/trialResults/ipdSharingPlan", "/trialResults/firstPublication", "/trialResults/firstResultPublication",
    "/trialResults/publications/type", "/trialResults/publications/link", "/trialResults/publications/description",
    "/trialResults/relatedDrksTrials/drksId", "/trialResults/trialResultsDescriptions/idLocale/locale",
    *("/secondaryIds/" + k for k in ("otherPrimaryRegisterId", "otherPrimaryRegisterName", "universalTrialNumber",
                                     "eudraCtNumber", "eudamedNumber", "noOtherIdentificationNumbersAvailable")),
    "/otherSecondaryIds/value", "/otherSecondaryIds/description",
    "/studiedHealthConditions/type", "/studiedHealthConditions/catalog", "/studiedHealthConditions/code",
    "/studiedHealthConditions/studiedHealthConditionDescriptions/idLocale/locale",
    "/studiedHealthConditions/studiedHealthConditionDescriptions/comment",
    *("/recruitment/" + k for k in ("centricType", "gender", "totalParticipants", "plannedParticipants", "status",
                                    "scheduledStartDate", "scheduledCompletionDate", "actualStartDate",
                                    "actualCompletionDate", "healthyVolunteers")),
    *("/recruitment/institutes/" + k for k in ("type", "name", "city")), "/recruitment/countries/idCountry/code",
    *(f"/recruitment/{a}/{k}" for a in ("minimumAge", "maximumAge") for k in ("amount", "unit")),
    "/recruitment/recruitmentDescriptions/idLocale/locale",
    "/ethicsCommittee/applicationDate", "/ethicsCommittee/number", "/ethicsCommittee/ethicVotes/dateOfVote",
    "/ethicsCommittee/ethicVotes/vote", "/ethicsCommittee/ethicVotes/type",
    *("/ethicsCommittee/ethicVotes/contact/" + k for k in _CONTACT),
))
# The registrant's prose: kept only in a record that DRKS's CC BY licence covers.
PROSE = frozenset((
    "/trialDescriptions/summary", "/trialDescriptions/scientificSummary", "/observationalGroups/comment",
    *("/studyCharacteristic/characteristicDescriptions/" + k for k in (
        "primaryOutcome", "secondaryOutcome", "typeOfHiddenAllocation", "typeOfSequenceGeneration")),
    *("/recruitment/recruitmentDescriptions/" + k for k in (
        "reasonDescription", "exclusionCriteria", "inclusionCriteria")),
    "/trialResults/plannedPublication", "/trialResults/relatedDrksTrials/description",
    "/trialResults/trialResultsDescriptions/briefSummaryOfResultsDescription",
))
ALLOWED = KEEP | PROSE | CONTAINERS
# All that is kept of a record DRKS's licence doesn't cover: the contract's basic facts (SCHEMA.md section 7): numbers,
# title, dates, status, phase, conditions, sponsors and countries; and the study type and sites, which DRKS's answer names.
_BASIC = (
    "/drksId", "/trialStatus", "/registrationDrks", "/lastUpdate", "/url",
    "/trialDescriptions/idLocale/locale", "/trialDescriptions/acronym", "/trialDescriptions/title",
    "/trialContacts/idContactIdType/type", "/trialContacts/otherType", "/trialContacts/contact/affiliation",
    "/trialContacts/contact/country", "/studyCharacteristic/phase", "/studyCharacteristic/type",
    "/recruitment/institutes/type", "/recruitment/institutes/name", "/recruitment/institutes/city",
    *(k for k in KEEP if k.startswith(("/secondaryIds/", "/otherSecondaryIds/", "/studiedHealthConditions/"))),
    "/ethicsCommittee/number",
    *("/recruitment/" + k for k in ("status", "scheduledStartDate", "scheduledCompletionDate", "actualStartDate",
                                    "actualCompletionDate")),
    "/recruitment/countries/idCountry/code",
)
BASIC = frozenset(_BASIC) | {c for c in CONTAINERS if any(k.startswith(c + "/") for k in _BASIC)}
# Read and cut on purpose, so not counted as unknown.
CUT = frozenset((
    *(c + k for c in ("/trialContacts/contact/", "/materialSupports/contact/", "/ethicsCommittee/ethicVotes/contact/")
      for k in ("email", "phone", "fax", "streetAndNo", "zip", "url")),
    *(c + k for c in ("/materialSupports/contact/", "/ethicsCommittee/ethicVotes/contact/")
      for k in ("title", "firstName", "lastName")),
    "/trialResults/publications/document", "/trialResults/trialResultsDescriptions/ipdSharingPlanDescription",
))
# Place and organization names, where registrants also type the street address.
PLACES = frozenset((
    *(c + k for c in ("/trialContacts/contact/", "/materialSupports/contact/", "/ethicsCommittee/ethicVotes/contact/")
      for k in ("affiliation", "city")), "/recruitment/institutes/name", "/recruitment/institutes/city",
))
SPONSOR_CONTACTS = {"PRIMARY_SPONSOR", "SECONDARY_SPONSOR", "OTHER_SECONDARY_SPONSOR"}
PERSON_CONTACTS = {"PRINCIPAL_COORDINATING_INVESTIGATOR", "OTHER_PRINCIPAL_COORDINATING_INVESTIGATOR",
                   "SCIENTIFIC_QUERIES", "OTHER_SCIENTIFIC_QUERIES"}
PUBLIC_CONTACTS = {"PUBLIC_QUERIES", "OTHER_PUBLIC_QUERIES"}

EMAIL = re.compile(r"[\w.+-]+\s?(?:@|\(at\)|\[at\]|\{at\})\s?[\w-]+(?:\.[\w-]+)*\.[A-Za-z]{2,}", re.I)
PHONE = re.compile(r"(?:\b(?:Tel(?:efon|ephone)?|Phone|Fax|Mobile?)\b\.?\s*(?:No\.?|Nr\.?)?\s*:?\s*)?\+\d{2}[\s()/.-]*\d(?:[\s()/.-]*\d){6,}"
                   r"|\b(?:Tel(?:efon|ephone)?|Phone|Fax|Mobile?)\b\.?\s*(?:No\.?|Nr\.?)?\s*:?\s*\(?\d(?:[\s()/.-]*\d){5,}", re.I)
_ROAD = r"(?:stra(?:ß|ss)e|str\.|platz|weg|allee|gasse|ring|damm|ufer)\s*\d"
STREET = re.compile(rf"(?:\b[\w.-]+\s+(?={_ROAD}))?[\w.-]*{_ROAD}+\s?[a-z]?\b,?\s*", re.I)   # "Breslauer Str. 201, "


class DumpError(Exception):
    """The dump broke off or failed its own checks: read it again."""


def rights(rec):
    """'cc-by' when DRKS's licence covers the record, else 'drks-facts' (see the module docstring).
    parse_drks.covered() applies the same rule to choose the served licence; a test holds the two together."""
    ok = any(re.fullmatch(r"\d{4}-\d{2}-\d{2}", rec.get(k) or "") and rec[k] >= CC_BY_FROM
             for k in ("registrationDrks", "lastUpdate"))
    return "cc-by" if ok else "drks-facts"


def scrub(s, place=False):
    """Text without email addresses, phone numbers and (in a place or organization name) the street address."""
    t = PHONE.sub("", EMAIL.sub("", s))
    if place:
        t = STREET.sub("", t)
    if t == s:
        return s
    t = re.sub(r"\[\s*\]|\(\s*(?:e-?mail\s*:?\s*)?\)|\b(?:e-?mail|contact|kontakt)\s*:?\s*$", "", t, flags=re.I)
    t = re.sub(r"([,;])(?:\s*[,;])+", r"\1", t)   # "Clinic, <street>, Town" leaves one comma
    return re.sub(r"[ \t]{2,}", " ", t).strip(" ,;:-")


TITLED = re.compile(r"\b(?:dr|prof|professor(?:in)?|pd)\b(?P<after>.*)", re.I | re.S)
ORGANIZATION = re.compile(r"gmbh|\bkg\b|\bag\b|institut|klinik|spital|stiftung|pharma", re.I)


def nobody(s):
    """An organization's name without the person typed beside it ("Clinic X, Direktor: Prof. Dr. A. Muster" -> "Clinic
    X"); one that bears a person's name ("Dr. Muster Pharma GmbH", "Dr. Muster-Klinik") stays."""
    named = lambda part: (m := TITLED.search(part)) and not ORGANIZATION.search(m["after"])  # noqa: E731
    parts = re.split(r"\s*[,;/()]\s*", s)
    return ", ".join(p for p in parts if p and not named(p)) if any(map(named, parts)) else s


def contact_type(c):
    """A contact's type: DRKS puts further contacts under COLLABORATOR_OTHER_ADDRESS with the type beside it."""
    return c.get("otherType") or (c.get("idContactIdType") or {}).get("type")


def clean(rec):
    """The record as stored: only the fields listed above, contact details cut. Returns a new dict."""
    facts_only = rights(rec) != "cc-by"
    contacts = []
    for c in rec.get("trialContacts") or []:
        kind, who = contact_type(c), c.get("contact") or {}
        if kind in PUBLIC_CONTACTS:
            continue
        if kind in SPONSOR_CONTACTS:
            if facts_only or (who.get("affiliation") or "").strip():   # else the person is the sponsor
                who = {k: v for k, v in who.items() if k not in ("title", "firstName", "lastName")}
        elif kind not in PERSON_CONTACTS:
            DROPPED_UNKNOWN[f"/trialContacts[{kind}]"] += 1
            continue
        elif facts_only:   # an investigator
            continue
        contacts.append(dict(c, contact=who))
    return _allow(dict(rec, trialContacts=contacts), "", BASIC if facts_only else ALLOWED)


def _allow(v, path, keep):
    if isinstance(v, list):
        return [_allow(x, path, keep) for x in v]
    if isinstance(v, str):
        v = scrub(v, path in PLACES)
        return nobody(v) if keep is BASIC and path in PLACES else v
    if not isinstance(v, dict):
        return v
    out = {}
    for k, x in v.items():
        p = f"{path}/{k}"
        if p in CUT or (p in ALLOWED and p not in keep):
            continue
        nested = isinstance(x, (dict, list))
        if p not in ALLOWED or nested != (p in CONTAINERS) and x is not None:
            DROPPED_UNKNOWN[p] += 1
            continue
        out[k] = _allow(x, p, keep)
    return out


def row(rec):
    num = rec.get("drksId") or ""
    if not re.fullmatch(r"DRKS\d{8}", num):
        raise ValueError(f"a record without a DRKS number: {num!r}")
    upd = rec.get("lastUpdate")
    return {"registration_number": num, "raw_format": "json",
            "raw": json.dumps(clean(rec), ensure_ascii=False, separators=(",", ":")),
            "registry_last_updated": dt.datetime.strptime(upd, "%Y-%m-%d") if upd else None,
            "registry_version": None,   # the dump gives none
            "rights": rights(rec)}


def unzip(chunks):
    """Bytes of the one file in a zip that arrives as a stream; DumpError unless its checksum and length match."""
    chunks, head = iter(chunks), b""
    while len(head) < 30 or len(head) < 30 + sum(struct.unpack("<HH", head[26:30])):
        piece = next(chunks, None)
        if piece is None or len(head + piece) >= 4 and not (head + piece).startswith(b"PK\x03\x04"):
            raise DumpError(f"no zip file: {(head + (piece or b''))[:40]!r}")   # an empty answer, or an error page
        head += piece
    flags, method = struct.unpack("<HH", head[6:10])
    if method != 8 or flags & 1:
        raise RuntimeError(f"a zip this reader doesn't know: method {method}, flags {flags}")
    data, d, crc, size = head[30 + sum(struct.unpack("<HH", head[26:30])):], zlib.decompressobj(-15), 0, 0
    while True:
        try:
            out = d.decompress(data)
        except zlib.error as e:
            raise DumpError(f"the zip is damaged: {e}") from None
        crc, size = zlib.crc32(out, crc), size + len(out)
        if out:
            yield out
        if d.eof:
            break
        data = next(chunks, None)
        if data is None:
            raise DumpError("the dump ended inside the zip")
    tail = d.unused_data + b"".join(chunks)
    if not flags & 8:
        want = struct.unpack("<I", head[14:18])[0], struct.unpack("<I", head[22:26])[0]
    else:   # a data descriptor follows the file, with or without its signature
        tail = tail[4:] if tail[:4] == b"PK\x07\x08" else tail
        want = struct.unpack("<I", tail[:4])[0], struct.unpack("<I", tail[8:12])[0]
    if (crc, size & 0xFFFFFFFF) != want:
        raise DumpError(f"the zip's checksum or length is wrong: {(crc, size)} for {want}")
    for name, crc in listed(tail)[1:]:
        if name not in OTHER_FILES:
            raise RuntimeError(f"the dump holds a file this reader doesn't know: {name!r}. Read it before harvesting")
        if OTHER_FILES[name] not in (None, crc):
            raise RuntimeError(f"the dump's {name} changed: read it before harvesting")


# the small text files beside the records -> the checksum of the one that must not change unread
OTHER_FILES = {"JSON_specification.txt": None, "Terms_of_Use.txt": 0x2d149bd7, "Please_open_this_file.txt": None}


def listed(tail):
    """[(name, checksum)] of a zip's own list of its files, which ends it."""
    out, i = [], tail.find(b"PK\x01\x02")
    while i >= 0 and tail[i:i + 4] == b"PK\x01\x02":
        n, extra, comment = struct.unpack("<HHH", tail[i + 28:i + 34])
        out.append((tail[i + 46:i + 46 + n].decode("utf-8", "replace"), struct.unpack("<I", tail[i + 16:i + 20])[0]))
        i += 46 + n + extra + comment
    return out


def records(chunks):
    """The objects of one JSON array that arrives as bytes, each decoded as soon as it is complete."""
    dec, text = json.JSONDecoder(), codecs.getincrementaldecoder("utf-8-sig")()
    buf, state, wait = "", "before", 0
    for piece in itertools.chain(chunks, (None,)):
        buf += text.decode(piece or b"")
        if piece is not None and len(buf) < wait:
            continue
        pos = 0
        while True:
            while pos < len(buf) and buf[pos] in " \r\n\t,":
                pos += 1
            if pos == len(buf):
                break
            if state == "before" and buf[pos] == "[":
                state, pos = "in", pos + 1
            elif state == "in" and buf[pos] == "]":
                state, pos = "after", pos + 1
            elif state == "in" and buf[pos] == "{":
                try:
                    rec, pos = dec.raw_decode(buf, pos)
                except ValueError:   # not all here yet
                    break
                yield rec
            else:
                raise DumpError(f"not a JSON array of records: {buf[pos:pos + 20]!r}")
        buf = buf[pos:]
        wait = 2 * len(buf)   # a long record is tried again only when its text has doubled
        if len(buf) > MAX_RECORD:
            raise RuntimeError(f"a record longer than {MAX_RECORD} characters, or broken JSON")
    if state != "after":
        raise DumpError("the dump ended inside the array")


def harvest(log=print):
    """Yield one cleaned row per trial. A dump that breaks off is read again; trials already read are skipped. Raises
    when the dump holds over 1% fewer trials than DRKS says it has."""
    total = registry_count(log)
    time.sleep(PAUSE)
    seen, n_cc, t0 = set(), 0, time.time()
    for i in range(TRIES):
        try:
            with requests.get(DUMP, headers={"User-Agent": UA}, stream=True, timeout=TIMEOUT) as r:
                if r.status_code in (401, 403, 451):
                    raise RuntimeError(f"DRKS refuses the dump: HTTP {r.status_code}")
                r.raise_for_status()
                for rec in records(unzip(r.iter_content(1 << 16))):
                    if rec.get("drksId") in seen:
                        continue
                    out = row(rec)
                    seen.add(out["registration_number"])
                    n_cc += out["rights"] == "cc-by"
                    yield out
                    if len(seen) % 2000 == 0:
                        log(f"DRKS: {len(seen)} records, {n_cc} under CC BY, {len(seen) / (time.time() - t0):.0f}/s")
            log(f"DRKS: {len(seen)} records in all, {n_cc} under CC BY; unknown fields dropped: {dict(DROPPED_UNKNOWN)}")
            if len(seen) < total * 0.99:
                raise RuntimeError(f"DRKS's dump holds {len(seen)} trials, its search says {total}")
            return
        except (requests.RequestException, DumpError) as e:
            log(f"DRKS: try {i + 1} failed after {len(seen)} records: {e}")
            if i + 1 < TRIES:
                time.sleep(max(PAUSE, 30 * 2 ** i))
    raise RuntimeError(f"DRKS's dump could not be read whole in {TRIES} tries")


def expected(log=print):
    """None: DRKS doesn't count the records its licence covers. harvest() checks the whole dump itself."""
    return None


def registry_count(log=print):
    """How many trials DRKS says it holds: the total its own search page prints for an empty search."""
    for i in range(TRIES):
        try:
            with requests.Session() as s:
                s.headers["User-Agent"] = UA
                page = s.get(SEARCH, timeout=TIMEOUT)
                page.raise_for_status()
                action, data = search_form(page.text)
                time.sleep(PAUSE)
                got = s.post(requests.compat.urljoin(SEARCH, action), data=data, timeout=TIMEOUT)
                got.raise_for_status()
            return result_count(got.text)
        except requests.RequestException as e:
            log(f"DRKS: count, try {i + 1}: {e}")
            time.sleep(max(PAUSE, 30 * 2 ** i))
    raise RuntimeError("DRKS's search page could not be read")


def search_form(page):
    """(address, fields) that send DRKS's study search empty."""
    form = re.search(r'<form id="searchForm".*?</form>', page, re.S)
    button = form and re.search(r'<button name="(searchForm:[^"]+)"', form.group(0))
    if not button:
        raise RuntimeError("DRKS's search form has changed")
    attr = lambda tag, k: (re.search(rf'\b{k}="([^"]*)"', tag) or [None, None])[1]  # noqa: E731
    data = {attr(t, "name"): attr(t, "value") or "" for t in re.findall(r"<input\b[^>]*>", form.group(0))
            if attr(t, "name") and attr(t, "type") in ("text", "hidden")}
    return attr(re.search(r"<form[^>]*>", form.group(0)).group(0), "action"), {**data, button.group(1): ""}


def result_count(page):
    m = re.search(r"(\d[\d.,]*)\s+Search results?\b", re.sub(r"<[^>]+>|\s+", " ", page))
    if not m:
        raise RuntimeError("DRKS's search page prints no total")
    return int(re.sub(r"\D", "", m.group(1)))
