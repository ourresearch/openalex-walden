"""Harvest HumRes, Switzerland's portal for human research, one row per registration (oxjob #3265).

Source: the JSON search that https://www.humanforschung-schweiz.ch calls from its own public study search. No key, no
session. Terms (https://www.humanforschung-schweiz.ch/en/legal-notice/, version of 27 October 2026, read 12 Dec 2026):
"The use of data from the study registry ('Study Search') does not require consent. This data may also be retrieved
automatically." robots.txt allows everything.

Two kinds of data sit in one HumRes record:
- `basec_publication`: what researchers entered in BASEC, the Swiss ethics committees' submission portal. This is the
  part HumRes itself originates (it prints it with "(BASEC)"), and the only part taken here.
- `ictrp_publication`: a copy of the trial's record in another registry, imported from WHO's ICTRP ("(ICTRP)" on the
  page). WHO's terms don't allow its reuse, so `clean()` drops it whole, and a record with nothing else is never asked
  for (the search filter `basec_publication`). HumRes prints the recruitment status as "(BASEC/ICTRP)" without saying
  which: it is kept only for a record with no ICTRP copy, where it can't come from one.

`clean()` is an allowlist (KEEP): a field not listed there is dropped, and counted in DROPPED_UNKNOWN unless it is one
of the reviewed fields in CUT. It removes the contact person (name, phone, email, institution: an administrative
contact, not an investigator), machine translations (HumRes: only the researchers' original texts are authoritative),
email addresses and phone numbers inside any text, and postal addresses inside the sponsor and other-site texts.
It adds two facts about what it cut: `has_ictrp_copy`, and `sponsor_is_contact_person` when the sponsor's name is the
contact person's (so a sponsor-investigator is known to be a person).
"""
import collections
import datetime as dt
import json
import re
import time
import urllib.parse
import urllib.request

SITE = "https://www.humanforschung-schweiz.ch"
API = SITE + "/en/?type=1738164853"          # the page type the site's own search script calls
P = "tx_studysearch_studysearchapi"
UA = "openalex-clinical-trials/1.0 (+https://openalex.org)"
RIGHTS = "humres-open-terms"
LIMIT = 100          # records per request: about 3 MB; the site's own export asks for 10,000
PAUSE = 1.5          # seconds between requests
# The search has no unique sort key, so one pass can miss a record that ties with others at a page edge. A second and
# third pass in another order run only when the first didn't reach the total. The newest version of a number is first.
PASSES = (("updated_at", "desc"), ("basec_publication.attributes.ec_final_decision_date", "desc"), ("updated_at", "asc"))

TEXTS = ("lay_title", "lay_summary", "disease", "intervention", "inclusion_criteria", "exclusion_criteria")
KEEP = {
    "": {"id", "id_full", "recruitment_status", "basec_publication", "has_ictrp_copy"},
    "basec_publication": {"language", "attributes", "updated_at", "keywords", "study_sites", "vulnerable_persons", "files"},
    "attributes": {"basec_id", "basec_id_full", "snctp_id", "humres_id", "who_registry_name", "who_id", "trial_title",
                   "sponsor", "other_study_site", "ethics_committee_name", "ec_final_decision_date",
                   "approved_by_ethics_committee", "applicant_agreement", "rare_disease", "sponsor_is_contact_person"},
    "language": {"is_automatically_generated", *TEXTS},
    "files": {"language"},                    # a results summary exists; its file name may name a person
}
CUT = {  # reviewed and left out on purpose
    "": {"created_at", "updated_at", "ictrp_publication"},   # both dates move with the ICTRP import too
    "basec_publication": {"id", "created_at"},
    "attributes": {"publication_id", "full_name", "phone", "email", "institution"},
    "language": set(),
    "files": {"path", "name"},
}
LANGUAGES = ("de", "fr", "it", "en")
DROPPED_UNKNOWN = collections.Counter()      # fields HumRes added since KEEP and CUT were reviewed
NOTES = collections.Counter()                # what a run saw: duplicates, records without an SNCTP number

EMAIL = re.compile(r"[\w.+-]+\s?(?:@|\(at\)|\[at\])\s?[\w-]+(?:\.[\w-]+)*\.[A-Za-z]{2,}")
URL = re.compile(r"\b(?:https?://|www\.)\S+", re.I)
_LABEL = r"(?:\b(?:tel(?:efon\w*|ephone|éphone|\.)?|phone|fax|mobile?|natel|handy)\s*[.:]*\s*)?"
PHONE = re.compile(
    _LABEL + r"(?:(?<![\w+-])\+|(?<![\w-])00)\d[\d\s().'/–-]{7,}\d"                     # +41 44 255 33 39, 0041 ...
    r"|" + _LABEL + r"(?<![\w-])0\d{2}[\s./-]?\d{3}[\s./-]?\d{2}[\s./-]?\d{2}(?![\d-])"    # 044 255 33 39
    r"|\b(?:tel(?:efon\w*|ephone|éphone|\.)?|phone|fax|natel|handy)\s*[.:]*\s*\(?\d[\d\s().'/–-]{5,}\d", re.I)
CONTACT_LINE = re.compile(r"^\s*(?:t|f|m|p|tel\w*|phone|fax|mobile?|natel|e-?mail|mail|web|www)\s*[.:]", re.I)
PERSON_TITLE = re.compile(r"\b(?:univ|prof(?:essor\w*)?|dr|pd|med|phil|sc|nat|habil|em|msc|mba|mph|phd|ph\.?d|m\.?d|mr|mrs|"
                          r"herr|frau|dipl|lic)\b\.?", re.I)
LEGAL_FORM = re.compile(r"\b(?:AG|GmbH|SA|Sàrl|S\.?A\.?S|Ltd|Limited|Inc|LLC|B\.?V|N\.?V|plc|KG|SE|Corp\w*|Company|"
                        r"Pharma\w*|Therapeutics|Biotech\w*|Medical)\b", re.I)
STREET = re.compile(r"(?:stra(?:ss|ß)e|\bstr\.?|gasse|weg|platz|allee|graben|\b(?:rue|route|avenue|av|chemin|ch|boulevard|via|"
                    r"viale|piazza|place|quai|street|road|drive|lane|blvd|ave)\b\.?).*\d|"
                    r"\d.*\b(?:rue|route|avenue|chemin|boulevard|street|road|drive|lane|blvd|ave)\b|"
                    r"\bpostfach\b|\bp\.?\s?o\.?\s?box\b|\bcase postale\b|\bcasella postale\b", re.I)
POSTCODE = re.compile(r"^\W*(?:[A-Z]{1,2}[- ]?)?\d{4,5}\s+[^\W\d]")      # 8091 Zurich, CH 8091 Zurich, D-10117 Berlin


def scrub(s):
    """Email addresses and phone numbers cut out of a text."""
    t = EMAIL.sub("", s)
    t = PHONE.sub("", t)
    if t == s:
        return s
    t = re.sub(r"\(\s*(?:(?:e-?mail|contact)\s*:?\s*)?[,;]?\s*\)|\b(?:e-?mail|mail|contact)\s*:\s*(?=$|[\r\n])", "", t, flags=re.I)
    return re.sub(r"[ \t]{2,}", " ", t).strip(" ,;:-")


def without_address(s):
    """A free-text organization or site block without phone, email, web and postal-address parts; line breaks stay."""
    out = []
    for line in re.split(r"[\r\n]+", s or ""):
        if CONTACT_LINE.match(line):
            continue
        line = URL.sub("", scrub(line))
        parts = []
        for seg in re.split(r"\s*[,;|]\s*", line):
            seg = seg.strip()
            if not seg or STREET.search(seg) or POSTCODE.match(seg):
                continue
            if re.search(r"\d{3,}", seg) and not LEGAL_FORM.search(seg):
                continue   # a number we can't name in an address block: left out
            parts.append(seg)
        if parts:
            out.append(", ".join(parts))
    return "\n".join(out)


def name_words(s):
    """A person's name as a set of words, titles and initials aside."""
    return {w.casefold() for w in re.findall(r"[^\W\d_]{2,}", PERSON_TITLE.sub(" ", s or ""))}


def _allow(d, where):
    """The allowlisted keys of one object; an unreviewed key is dropped and counted."""
    for k in d:
        if k not in KEEP[where] and k not in CUT[where]:
            DROPPED_UNKNOWN[f"{where or 'record'}.{k}"] += 1
    return {k: v for k, v in d.items() if k in KEEP[where]}


def clean(source):
    """One HumRes record reduced to the BASEC part's reviewed fields, as the module docstring says."""
    out = _allow(source, "")
    has_copy = bool(source.get("ictrp_publication") or source.get("has_ictrp_copy"))
    out["has_ictrp_copy"] = has_copy
    if has_copy:
        out.pop("recruitment_status", None)
    b = source.get("basec_publication")
    if not b:
        raise ValueError(f"HumRes {source.get('id')}: no BASEC part; nothing here is HumRes's own")
    basec = _allow(b, "basec_publication")

    raw_attrs = b.get("attributes") or {}
    attrs = _allow(raw_attrs, "attributes")
    contact, sponsor = raw_attrs.get("full_name"), raw_attrs.get("sponsor")
    for k, v in attrs.items():
        if isinstance(v, str):
            attrs[k] = without_address(v) if k in ("sponsor", "other_study_site") else scrub(v) if k == "trial_title" else v
    if contact:
        want = name_words(contact)
        lines = [name_words(x) for x in re.split(r"[\r\n]+", sponsor or "")]
        attrs["sponsor_is_contact_person"] = any(len(w) >= 2 and (w <= want or want <= w) for w in lines)
    basec["attributes"] = attrs

    texts = {k: _allow(v, "language") for k, v in (b.get("language") or {}).items() if v}
    for k in [k for k in texts if k not in LANGUAGES]:
        DROPPED_UNKNOWN[f"language.{k}"] += 1
        del texts[k]
    original = {k: v for k, v in texts.items() if v.get("is_automatically_generated") is False}
    basec["language"] = {k: {f: scrub(x) if isinstance(x, str) else x for f, x in v.items()}
                         for k, v in (original or texts).items()}
    basec["files"] = [_allow(f, "files") for f in b.get("files") or []]
    out["basec_publication"] = basec
    return out


def number(source):
    """The registration number: the SNCTP number (what papers print), else HumRes's own record number."""
    n = ((source.get("basec_publication") or {}).get("attributes") or {}).get("snctp_id")
    n = (n or "").strip()
    if n:
        return n
    NOTES["no SNCTP number"] += 1
    n = (source.get("id_full") or "").strip()
    if not n:
        raise ValueError(f"record without a number: {sorted(source)}")
    return n


def parse_ts(s):
    """'2026-12-11T15:35:07.000Z' -> naive UTC datetime, or None."""
    return dt.datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S") if s else None


def row(source):
    out = clean(source)
    return {
        "registration_number": number(source),
        "raw_format": "json",
        "raw": json.dumps(out, ensure_ascii=False, sort_keys=True),
        "registry_last_updated": parse_ts(out["basec_publication"].get("updated_at")),
        "registry_version": None,
        "rights": RIGHTS,
    }


def call(limit, offset, sort="updated_at", order="desc", tries=5, log=print):
    """One search request for records with a BASEC part: (total, aggregations, [record])."""
    q = {f"{P}[language]": "en", f"{P}[limit]": limit, f"{P}[offset]": offset, f"{P}[sort]": sort, f"{P}[order]": order,
         f"{P}[filter][type][]": "basec_publication"}
    url = API + "&" + urllib.parse.urlencode(q)
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=180) as r:
                j = json.loads(r.read())
            time.sleep(PAUSE)
            return int(j["total"]), j.get("aggregations") or {}, [h["_source"] for h in j["hits"]]
        except Exception as e:  # 429, 5xx, timeouts, a cut-off or non-JSON body: back off and retry
            log(f"  retry {i + 1} at offset {offset}: {e}")
            time.sleep(10 * (i + 1))
    raise RuntimeError(f"HumRes search failed after {tries} tries at offset {offset}")


def expected(log=print):
    """How many records HumRes says have a BASEC part (6,158 on 12 Dec 2026)."""
    total, aggs, _ = call(1, 0, log=log)
    kinds = {k: v["doc_count"] for k, v in ((aggs.get("study_types") or {}).get("buckets") or {}).items()}
    log(f"HumRes: {total} records with a BASEC part, {kinds.get('ictrp_publication')} of them also copied from ICTRP")
    return total


def harvest(log=print, fetch=call):
    """Yield one cleaned row per registration number, newest first; raise if HumRes's own count isn't reached."""
    ids, numbers, total = set(), {}, None
    for sort, order in PASSES:
        offset = 0
        while total is None or offset < total:
            total, _, records = fetch(LIMIT, offset, sort, order, log=log)
            if not records and offset < total:
                raise RuntimeError(f"HumRes: an empty page at offset {offset} of {total}")
            offset += len(records)
            for s in records:
                if s["id"] in ids:
                    continue
                ids.add(s["id"])
                r = row(s)
                n = r["registration_number"]
                if n in numbers:   # two HumRes records carry one number: the newest, seen first, stands
                    NOTES["duplicate number"] += 1
                    log(f"  {n}: HumRes{s['id']} repeats HumRes{numbers[n]}; skipped")
                    continue
                numbers[n] = s["id"]
                yield r
            log(f"{sort} {order}: {min(offset, total)} of {total} read, {len(ids)} distinct")
        if len(ids) >= total:
            break
    if len(ids) < total:
        raise RuntimeError(f"HumRes: {len(ids)} distinct records of {total} after {len(PASSES)} passes")
    if DROPPED_UNKNOWN:
        log(f"fields HumRes added since the allowlist was reviewed, dropped: {dict(DROPPED_UNKNOWN)}")
