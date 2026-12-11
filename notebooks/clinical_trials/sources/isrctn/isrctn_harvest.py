"""Harvest ISRCTN trial records from its public API, one bronze row per record (oxjob #3265).

Stdlib only, so it runs the same on a laptop and in the FetchIsrctn notebook. The API
(https://www.isrctn.com/api/query/format/default?q=...&limit=N) has no paging: a query returns its first `limit`
records and a `totalCount`. So records are collected in windows of the `dateApplied` (or, incremental, `lastEdited`)
range, each window halved until it holds at most `limit` records. ISRCTN asks for a single-threaded client that
splits big queries by date range; this client sends one request at a time with a pause between them.

Rights per record, from ISRCTN's terms (https://www.isrctn.com/page/terms): the metadata of records applied on or
after 1 January 2019 is CC0; earlier records are covered by ISRCTN's permission for this use. The apply date is not in
the XML, only queryable, so every window is cut at 2019-01-01 and a record's rights come from its window.

What is stored is ISRCTN's record minus what OpenAlex never serves (`clean()`), removed as each record is read so it
never reaches S3 or bronze (clinical-trials schema § 7):
- contacts the trialist asked ISRCTN to keep private (privacy "Protected"), whole;
- every other contact's details except city, state and country (no email, phone or postal address);
- every funder detail except its name: funders are matched by name or ROR only (#2373), so ISRCTN's registry id
  for a funder is not kept;
- the sections ISRCTN licenses CC BY (plain English summary, study objectives, intervention text, outcome measures,
  publication plan, IPD statement, basic results, additional files) and two unused free-text fields that carry
  contact details (the ethics approval note, trial centres' postal addresses);
- any email address left in the remaining text or attributes;
- any element ISRCTN adds later that isn't in KNOWN (fail closed: a new field stays out until someone reads it and
  adds it; `DROPPED_UNKNOWN` counts them for the run's manifest).
Public contacts' email addresses are read first (`contact_emails`) and ride beside the row, never in it: FetchIsrctn
puts them only in an internal table for author matching (notebooks/clinical_trials/ingest/lib/contact_emails.py).
"""
import collections
import datetime as dt
import hashlib
import re
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

API = "https://www.isrctn.com/api/query/format/default"
NS = "http://www.67bricks.com/isrctn"
N = "{%s}" % NS
UA = "openalex-clinical-trials/1.0 (+https://openalex.org)"
LIMIT = 500                  # records per request; a 500-record answer is ~10 MB and takes ~5 s
PAUSE = 1.0                  # seconds between requests
CC0_FROM = dt.datetime(2019, 1, 1)
EPOCH = dt.datetime(1990, 1, 1)   # no record was applied before this (count checked 10 Dec 2026: 0)
KEEP_CONTACT = ("city", "state", "country")    # of a contactDetails element
KEEP_FUNDER = ("name",)                        # of a funder element
# shortcut: a field ISRCTN adds to a funder later is dropped unseen (not counted in DROPPED_UNKNOWN); if it ever
# gives a funder a ROR, add it to KEEP_FUNDER and KNOWN.
DROP = ["trialDescription/plainEnglishSummary", "trialDescription/studyHypothesis", "trialDescription/primaryOutcome",
        "trialDescription/primaryOutcomes", "trialDescription/secondaryOutcome", "trialDescription/secondaryOutcomes",
        "trialDescription/ethicsApproval", "interventions/intervention/description", "results/publicationDetails",
        "results/ipdSharingStatement", "results/basicReport", "attachedFiles",
        "participants/trialCentres/trialCentre/address", "participants/trialCentres/trialCentre/zip"]
KNOWN = frozenset((   # every element path in the cleaned full harvest of 10 Dec 2026
    '/contact', '/contact/contactDetails', '/contact/contactDetails/city', '/contact/contactDetails/country',
    '/contact/contactDetails/state', '/contact/contactTypes', '/contact/contactTypes/contactType',
    '/contact/forename', '/contact/orcid', '/contact/privacy', '/contact/surname', '/contact/title', '/funder',
    '/funder/name', '/sponsor', '/sponsor/commercialStatus', '/sponsor/organisation',
    '/sponsor/rorId', '/sponsor/sponsorType', '/trial', '/trial/conditions', '/trial/conditions/condition',
    '/trial/conditions/condition/description', '/trial/conditions/condition/diseaseClass1',
    '/trial/conditions/condition/diseaseClass2', '/trial/externalRefs',
    '/trial/externalRefs/clinicalTrialsGovNumber', '/trial/externalRefs/doi', '/trial/externalRefs/eudraCTNumber',
    '/trial/externalRefs/irasNumber', '/trial/externalRefs/protocolSerialNumber',
    '/trial/externalRefs/secondaryNumbers', '/trial/externalRefs/secondaryNumbers/secondaryNumber',
    '/trial/interventions', '/trial/interventions/intervention', '/trial/interventions/intervention/drugNames',
    '/trial/interventions/intervention/interventionType', '/trial/interventions/intervention/phase', '/trial/isrctn',
    '/trial/miscellaneous', '/trial/miscellaneous/ipdSharingPlan', '/trial/outputs', '/trial/outputs/output',
    '/trial/outputs/output/description', '/trial/outputs/output/externalLink', '/trial/outputs/output/localFile',
    '/trial/outputs/output/productionNotes', '/trial/participants', '/trial/participants/ageRange',
    '/trial/participants/exclusion', '/trial/participants/gender', '/trial/participants/healthyVolunteersAllowed',
    '/trial/participants/inclusion', '/trial/participants/lowerAgeLimit', '/trial/participants/participantTypes',
    '/trial/participants/participantTypes/participantType', '/trial/participants/recruitmentCountries',
    '/trial/participants/recruitmentCountries/country', '/trial/participants/recruitmentEnd',
    '/trial/participants/recruitmentStart', '/trial/participants/recruitmentStartStatusOverride',
    '/trial/participants/recruitmentStatusOverride', '/trial/participants/targetEnrolment',
    '/trial/participants/totalFinalEnrolment', '/trial/participants/trialCentres',
    '/trial/participants/trialCentres/trialCentre', '/trial/participants/trialCentres/trialCentre/city',
    '/trial/participants/trialCentres/trialCentre/country', '/trial/participants/trialCentres/trialCentre/name',
    '/trial/participants/trialCentres/trialCentre/rtsId', '/trial/participants/trialCentres/trialCentre/state',
    '/trial/participants/upperAgeLimit', '/trial/parties', '/trial/parties/contactId', '/trial/parties/funderId',
    '/trial/parties/sponsorId', '/trial/results', '/trial/results/dataPolicies',
    '/trial/results/dataPolicies/dataPolicy', '/trial/results/plainEnglishReport', '/trial/results/publicationStage',
    '/trial/trialDescription', '/trial/trialDescription/acknowledgment', '/trial/trialDescription/acronym',
    '/trial/trialDescription/ethicsApprovalRequired', '/trial/trialDescription/ethicsCommittees',
    '/trial/trialDescription/ethicsCommittees/ethicsCommittee',
    '/trial/trialDescription/ethicsCommittees/ethicsCommittee/committeeName',
    '/trial/trialDescription/ethicsCommittees/ethicsCommittee/committeeReference',
    '/trial/trialDescription/ethicsCommittees/ethicsCommittee/contactDetails',
    '/trial/trialDescription/ethicsCommittees/ethicsCommittee/contactDetails/city',
    '/trial/trialDescription/ethicsCommittees/ethicsCommittee/contactDetails/country',
    '/trial/trialDescription/ethicsCommittees/ethicsCommittee/contactDetails/state',
    '/trial/trialDescription/scientificTitle', '/trial/trialDescription/title', '/trial/trialDesign',
    '/trial/trialDesign/interventionalTrialDesign', '/trial/trialDesign/interventionalTrialDesign/allocation',
    '/trial/trialDesign/interventionalTrialDesign/assignment',
    '/trial/trialDesign/interventionalTrialDesign/control', '/trial/trialDesign/interventionalTrialDesign/masking',
    '/trial/trialDesign/interventionalTrialDesign/purposes',
    '/trial/trialDesign/interventionalTrialDesign/purposes/purpose', '/trial/trialDesign/overallEndDate',
    '/trial/trialDesign/overallStatusOverride', '/trial/trialDesign/primaryStudyDesign',
    '/trial/trialDesign/reasonAbandoned', '/trial/trialDesign/secondaryStudyDesign',
    '/trial/trialDesign/studyDesign', '/trial/trialDesign/trialTypes', '/trial/trialDesign/trialTypes/trialType',
))
FILE_EXT = {"pdf", "doc", "docx", "htm", "html", "xml", "jpg", "png", "aspx", "php", "xls", "xlsx", "ppt", "pptx"}
DROPPED_UNKNOWN = collections.Counter()
EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)*\.[A-Za-z]{2,}")   # a TLD of letters: NIHR site OIDs (x@2.16...) stay

ET.register_namespace("", NS)


def _stamp(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S")


def call(q, limit, tries=6, pause=PAUSE):
    """One API request: (totalCount, [fullTrial elements]). Retries with backoff; any non-200 is a failure."""
    url = API + "?" + urllib.parse.urlencode({"q": q, "limit": limit})
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=300) as r:
                body = r.read()
            time.sleep(pause)
            root = ET.fromstring(body)
            if root.tag != N + "allTrials":
                raise RuntimeError(f"unexpected root {root.tag}")
            return int(root.get("totalCount")), list(root)
        except Exception as e:  # 429, 5xx, timeouts, a cut-off body: back off and retry
            print(f"  retry {i + 1} for {q!r}: {e}")
            time.sleep(10 * (i + 1))
    raise RuntimeError(f"ISRCTN API failed after {tries} tries: {q!r}")


def count(q):
    return call(q, 0)[0]


def windows(field, lo, hi, extra="", limit=LIMIT, log=print):
    """Yield (lo, hi, n) windows of `field` in [lo, hi) holding at most `limit` records each (n = their count)."""
    stack = [(lo, hi)]
    while stack:
        a, b = stack.pop()
        q = f"{field} GE {_stamp(a)} AND {field} LT {_stamp(b)}" + extra
        n = count(q)
        if n == 0:
            continue
        if n <= limit or (b - a) <= dt.timedelta(seconds=1):
            if n > limit:
                log(f"  window {a}..{b} holds {n} records in one second: fetching them in one request")
            yield a, b, n
            continue
        mid = (a + (b - a) / 2).replace(microsecond=0)
        mid = max(mid, a + dt.timedelta(seconds=1))
        stack.append((mid, b))
        stack.append((a, mid))


def clean(full):
    """Remove, in place, what the module docstring lists from one fullTrial element."""
    trial = full.find(N + "trial")
    private = [c for c in full.findall(N + "contact") if (c.findtext(N + "privacy") or "").strip() != "Public"]
    ids = {c.get("id") for c in private}
    for c in private:
        full.remove(c)
    parties = trial.find(N + "parties") if trial is not None else None
    for ref in (parties.findall(N + "contactId") if parties is not None else []):
        if (ref.text or "").strip() in ids:
            parties.remove(ref)
    for cd in full.iter(N + "contactDetails"):
        for el in [e for e in cd if e.tag not in {N + k for k in KEEP_CONTACT}]:
            cd.remove(el)
    for f in full.findall(N + "funder"):
        for el in [e for e in f if e.tag not in {N + k for k in KEEP_FUNDER}]:
            f.remove(el)
    if trial is not None:
        for path in DROP:
            *up, last = path.split("/")
            for parent in trial.findall("/".join(N + s for s in up)) if up else [trial]:
                for el in parent.findall(N + last):
                    parent.remove(el)
    _drop_unknown(full, "")
    for el in full.iter():
        if el.text and "@" in el.text:
            el.text = _scrub(el.text)
        if el.tail and "@" in el.tail:
            el.tail = _scrub(el.tail)
        for k, v in el.attrib.items():
            if v.lower().startswith("mailto:"):
                el.set(k, "[email removed]")
            elif "@" in v or "%40" in v:
                el.set(k, _scrub(urllib.parse.unquote(v)) if EMAIL.search(urllib.parse.unquote(v)) else v)
    return full


def _scrub(s):
    """Email addresses replaced; a file name that only looks like one (report@x.pdf) stays."""
    return EMAIL.sub(lambda m: m.group(0) if m.group(0).rsplit(".", 1)[-1].lower() in FILE_EXT else "[email removed]", s)


def _drop_unknown(el, path):
    for ch in list(el):
        p = path + "/" + ch.tag.replace(N, "")
        if p not in KNOWN:
            el.remove(ch)
            DROPPED_UNKNOWN[p] += 1
        else:
            _drop_unknown(ch, p)


def contact_emails(full):
    """Public contacts' addresses, one dict per (person, address) in contact_emails.FIELDS' shape, the person's name
    as parse_isrctn prints it. Contacts the trialist asked ISRCTN to keep private are never read."""
    out, seen = [], set()
    for c in full.findall(N + "contact"):
        if (c.findtext(N + "privacy") or "").strip() != "Public":
            continue
        cd = c.find(N + "contactDetails")
        name = " ".join(x.strip() for x in (c.findtext(N + "forename"), c.findtext(N + "surname")) if x and x.strip())
        types = ", ".join(x.text.strip() for x in c.iter(N + "contactType") if x.text and x.text.strip()) or None
        for e in EMAIL.findall((cd.findtext(N + "email") if cd is not None else None) or ""):
            r = dict(kind="contact", role=types, person_name=name or None, facility=None,
                     city=(cd.findtext(N + "city") or "").strip() or None,
                     country=(cd.findtext(N + "country") or "").strip() or None, email=e.lower())
            if tuple(r.values()) not in seen:
                seen.add(tuple(r.values()))
                out.append(r)
    return out


def row(trial, rights, fetched_at, run_id):
    """The bronze row for one fullTrial element (source_object is set by the writer), with the record's public
    contacts' addresses under "contact_emails": the writer takes them out before anything is written."""
    t = trial.find(N + "trial")
    num = (t.findtext(N + "isrctn") or "").strip()
    if not num.isdigit():
        raise ValueError(f"record without an ISRCTN number: {t.attrib}")
    emails = contact_emails(trial)
    clean(trial)
    raw = ET.tostring(trial, encoding="unicode")
    lu = t.get("lastUpdated")
    return {
        "registry": "isrctn",
        "registration_number": "ISRCTN" + num,
        "raw_format": "xml",
        "raw": raw,
        "registry_last_updated": parse_ts(lu) if lu else None,
        "registry_version": t.get("version"),
        "rights": rights,
        "fetched_at": fetched_at,
        "content_hash": hashlib.sha256(raw.encode("utf-8")).hexdigest(),
        "source_object": None,
        "fetch_run_id": run_id,
        "contact_emails": emails,
    }


def parse_ts(s):
    """'2026-06-29T14:57:07.56784678Z' -> naive UTC datetime (microseconds kept, extra digits dropped)."""
    s = s.rstrip("Z")
    if "." in s:
        head, frac = s.split(".", 1)
        s = head + "." + (frac + "000000")[:6]
        return dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%f")
    return dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S")


def harvest(run_id, since=None, now=None, limit=LIMIT, log=print):
    """Yield bronze rows: every record (since=None) or those last edited on or after `since` (a date).

    Full runs window `dateApplied`; incremental runs window `lastEdited` and split each by the 2019 apply date so
    every record gets its rights. A record seen twice in one run (edited while the run was going) is yielded once.
    """
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    end = (now + dt.timedelta(days=2)).replace(hour=0, minute=0, second=0, microsecond=0)
    seen, t0, n_done = set(), time.time(), 0
    if since is None:
        plan = [("dateApplied", EPOCH, CC0_FROM, "", "isrctn-permission"),
                ("dateApplied", CC0_FROM, end, "", "cc0")]
    else:
        s = dt.datetime.combine(since, dt.time())
        plan = [("lastEdited", s, end, f" AND dateApplied LT {_stamp(CC0_FROM)}", "isrctn-permission"),
                ("lastEdited", s, end, f" AND dateApplied GE {_stamp(CC0_FROM)}", "cc0")]
    for field, lo, hi, extra, rights in plan:
        for a, b, n in windows(field, lo, hi, extra, limit, log):
            q = f"{field} GE {_stamp(a)} AND {field} LT {_stamp(b)}" + extra
            total, trials = call(q, max(n, limit))
            if len(trials) < total <= 5 * limit:   # records added to the window since it was counted
                total, trials = call(q, total)
            if len(trials) != total:
                raise RuntimeError(f"window {q!r}: {len(trials)} records returned of {total}")
            fetched_at = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
            for tr in trials:
                r = row(tr, rights, fetched_at, run_id)
                if r["registration_number"] in seen:
                    continue
                seen.add(r["registration_number"])
                n_done += 1
                yield r
            rate = n_done / max(time.time() - t0, 1)
            log(f"{rights} {field} {a:%Y-%m-%d %H:%M:%S}..{b:%Y-%m-%d %H:%M:%S}: {len(trials)} records | "
                f"{n_done} so far | {rate:.0f}/s")
