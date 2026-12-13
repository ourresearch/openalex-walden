#!/Users/jasonpriem/.venvs/desk/bin/python3
"""Render a ClinicalTrials.gov API v2 record in the clinical-trials schema (oxjob #3244; contract v3 from #3257).

Usage: render_ctgov.py RAW.json [MATCHES.json] > OUT.json

MATCHES.json (optional) holds what matching would add, keyed by field:
  {"id": "https://openalex.org/R...", "sponsors": {"<raw name>": {institution object}},
   "funders": [...], "awards": [...], "sites": {"<raw facility>": {institution object}},
   "investigators": {"<raw name>": {author object, "institutions": [...]}},
   "results_works": [...], "protocol_works": [...],
   "referenced_works": [...], "cited_by_count": N, "extra_registrations": [...], "ids": {...}}
The contract's word lists are data, read from its own files (below): a changed list or mapping is a new copy of those
files, never an edit here. Other registries' parsers use this module's helpers, so a trial reads the same whoever leads it.
"""
import json
import os
import re
import sys
import unicodedata

# Phase as a number (contract v2, Jason 11 Dec 2026): Early Phase 1 is ClinicalTrials.gov's name for what other
# registries call Phase 0; "Not Applicable" is no phase (an empty list).
PHASE = {"EARLY_PHASE1": 0, "PHASE1": 1, "PHASE2": 2, "PHASE3": 3, "PHASE4": 4}
# Masking as a number: how many of participant, care provider, investigator and outcomes assessor are masked.
MASKING = {"NONE": 0, "SINGLE": 1, "DOUBLE": 2, "TRIPLE": 3, "QUADRUPLE": 4}


def _contract_file(name):
    """A data file of the contract: beside this module (Spark workers get one flat folder), in ../contract (walden and
    #3244's work folder), or in mappings/ beside this module (#3244's draft folder)."""
    here = os.path.dirname(os.path.abspath(__file__))
    for folder in ("", "mappings", "../contract", "../contract/mappings", "../work"):
        path = os.path.join(here, folder, name)
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                return json.load(f)
    raise FileNotFoundError(name)


# Each registry's own words -> our value's id, or None for a word we know and leave without a value (contract v3,
# mappings/): {vocabulary: {registry as in `ids`: {word: id}}}. The display names are vocabularies.json's.
def _words(vocabulary, key):
    regs = _contract_file(vocabulary + ".json")["registries"]
    return {{"clinicaltrials_gov": "nct"}.get(reg, reg): {w: row[key] for w, row in r["raw_values"].items()}
            for reg, r in regs.items()}


WORDS = {"trial-statuses": _words("trial-statuses", "id"), "intervention-types": _words("intervention-types", "type")}
NAMES = {v: {r["id"].rsplit("/", 1)[1]: r["display_name"] for r in rows} for v, rows in _contract_file("vocabularies.json").items() if v in WORDS}
NEW_WORDS = []   # (vocabulary, registry, word) met since take_new_words(): words no mapping row names


def word_id(vocabulary, registry, word):
    """Our value's id for a registry's word, matched with the spaces around it trimmed and its case kept. A word the
    mapping doesn't have gives None and is noted: the build serves null, keeps the registry's words and raises one
    alert (trial_build/CheckRegistryWords), and the load never stops on it."""
    if word is None:
        return None
    table, word = WORDS[vocabulary].get(registry, {}), word.strip()
    if word and word not in table:
        NEW_WORDS.append((vocabulary, registry, word))
    return table.get(word)


def take_new_words():
    out, NEW_WORDS[:] = list(NEW_WORDS), []
    return out


def value(vocabulary, slug):
    """A vocabulary value as records carry it, or None."""
    return vocab(vocabulary, slug, NAMES[vocabulary][slug]) if slug else None


OPEN_STATUSES = {"not-yet-recruiting", "recruiting", "enrolling-by-invitation", "active-not-recruiting", "suspended"}


def two_years_before(today):
    """The same day two calendar years earlier, as 'YYYY-MM-DD' (29 February: the 28th)."""
    leap = today.month == 2 and today.day == 29
    return today.replace(year=today.year - 2, day=28 if leap else today.day).isoformat()


def is_stale(slug, completion_date, last_updated_date, today):
    """ClinicalTrials.gov's own rule for "Unknown", applied to every other registry (SCHEMA § 11, contract v2.2): an
    open status on a trial past its end date that nobody has updated for two years says nothing. ClinicalTrials.gov
    applies it itself, so its records never come here."""
    return bool(slug in OPEN_STATUSES and completion_date and completion_date < today.isoformat()
                and last_updated_date and last_updated_date < two_years_before(today))


CLASS_TYPE = {"INDUSTRY": "company", "NIH": "government", "FED": "government", "OTHER_GOV": "government"}
ROLE = {"PRINCIPAL_INVESTIGATOR": "principal-investigator", "STUDY_CHAIR": "study-chair",
        "STUDY_DIRECTOR": "study-director", "SUB_INVESTIGATOR": "sub-investigator"}
# New values for the existing /contributor-roles vocabulary (works' authorships use it; editor and translator
# were added the same way).
ROLE_NAME = {"principal-investigator": "Principal investigator", "study-chair": "Study chair",
             "study-director": "Study director", "sub-investigator": "Sub-investigator",
             "scientific-contact": "Scientific contact"}
COUNTRY = {"United States": "US", "United Kingdom": "GB", "Germany": "DE", "France": "FR", "Canada": "CA",
           "Argentina": "AR", "Australia": "AU", "Austria": "AT", "Belgium": "BE", "Brazil": "BR", "Colombia": "CO",
           "Croatia": "HR", "Czechia": "CZ", "Czech Republic": "CZ", "Denmark": "DK", "Estonia": "EE",
           "Georgia": "GE", "Greece": "GR", "Hong Kong": "HK", "Hungary": "HU", "India": "IN", "Indonesia": "ID",
           "Israel": "IL", "Italy": "IT", "Japan": "JP", "Malaysia": "MY", "Mexico": "MX", "Netherlands": "NL",
           "New Zealand": "NZ", "Norway": "NO", "Peru": "PE", "Philippines": "PH", "Poland": "PL",
           "Portugal": "PT", "Romania": "RO", "Russia": "RU", "Russian Federation": "RU", "Singapore": "SG",
           "South Africa": "ZA", "South Korea": "KR", "Korea, Republic of": "KR", "Spain": "ES",
           "Sri Lanka": "LK", "Taiwan": "TW", "Thailand": "TH", "Ukraine": "UA", "China": "CN",
           "Switzerland": "CH", "Sweden": "SE", "Finland": "FI", "Ireland": "IE", "Nepal": "NP", "Vietnam": "VN",
           "Indonesia ": "ID", "Ghana": "GH", "Kenya": "KE", "Uganda": "UG", "Malawi": "MW", "Pakistan": "PK",
           "Egypt": "EG", "Saudi Arabia": "SA", "Turkey": "TR", "Türkiye": "TR", "Chile": "CL", "Puerto Rico": "PR"}
# Every country name OpenAlex knows, plus ClinicalTrials.gov's ISO spellings (work/country_names.json).
# Countries that no longer exist and can't be split into today's: the site keeps country_code null.
NO_COUNTRY = {"Serbia and Montenegro", "Former Serbia and Montenegro", "Yugoslavia", "Netherlands Antilles",
              "Czechoslovakia", "USSR", "Soviet Union"}
COUNTRY.update(json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "country_names.json"))))


def vocab(kind, slug, name):
    return {"id": f"https://openalex.org/{kind}/{slug}", "display_name": name}


def date3(struct):
    """(date, precision, is_estimated) from a ClinicalTrials.gov dateStruct or plain string."""
    if not struct:
        return None, None, None
    if isinstance(struct, str):
        raw, typ = struct, None
    else:
        raw, typ = struct.get("date"), struct.get("type")
    if not raw:
        return None, None, None
    parts = raw.split("-")
    precision = {1: "year", 2: "month", 3: "day"}[len(parts)]
    padded = "-".join(parts + ["01"] * (3 - len(parts)))
    est = None if typ is None else (typ == "ESTIMATED")
    return padded, precision, est


def years(raw):
    if not raw or raw.upper() == "N/A":
        return None
    m = re.match(r"([\d.]+)\s*(Year|Month|Week|Day|Hour|Minute)", raw)
    if not m:
        return None
    n, unit = float(m.group(1)), m.group(2)
    div = {"Year": 1, "Month": 12, "Week": 52.1775, "Day": 365.25, "Hour": 8766, "Minute": 525960}[unit]
    v = n / div
    return int(v) if v == int(v) else round(v, 4)


DEGREES = re.compile(r"[,\s]+((M\.?D\.?|Ph\.?D\.?|M\.?P\.?H\.?|M\.?S\.?|Dr\.?PH|MBBS|FRCPC?|RN)[,\s]*)+$", re.I)


# Words that mark an official's name as an organization, a role or a contact desk rather than a person
# ("Boehringer Ingelheim Study Coordinator", "Medical Director", "Clinical Trials Call Center"). A person's own
# name never contains one of these as a whole word once titles and degrees are stripped. shortcut: a word list;
# #3257 measures what it drops over all records and adds words that slip through.
NOT_A_PERSON = re.compile(
    r"\b(study|studies|coordinator|director|clinical|trials?|medical|monitor|team|department|call|cent(?:er|re)|"
    r"research|pharm(?!d\b|acist|acolog|acy|acies)[a-z]*|inc|llc|ltd|gmbh|ag|s\.?a|a/s|corp(?:oration)?|company|group|information|"
    r"disclosure|transparency|sciences?|responsible|manager|support|office|sponsor|program(?:me)?|unit|"
    r"hospital|university|institute|foundation|laboratories|biotech|therapeutics|operations|development|"
    r"affairs|contact|helpline|registry|investigator|chair|division|vaccines|diagnostics|president|vice|"
    r"advis[eo]r|analyst|project|planning|college|clinic|process(?:es)?|systems?|coordination|"
    # company names that appear as officials without being the sponsor's exact name (#3257's check over all of
    # silver). Surnames that are also company names (Roche, Janssen, Lilly, Otsuka, Takeda, Merck, Bayer) are left
    # out on purpose: real investigators carry them.
    r"novartis|astrazeneca|boehringer|biogen|idec|alcon|sanofi|glaxosmithkline|gsk|pfizer|amgen|"
    r"genentech|astellas|daiichi|eisai|allergan|abbvie|bristol-myers|squibb|medtronic)\b", re.I)
# What may follow a person's name after a comma: degrees and roles ("HALIT EKICI, MEDICAL DOCTOR", "Joseph Bubalo,
# PharmD, BCPS, BCOP", "Heng Mei, Ph.D&M.D", "Irene Cantarero Carmona, Study chair").
ROLE_WORD = re.compile(
    r"(?:medical|doctor|study|chair|chairman|chairperson|director|clinical|principal|investigator|co-?investigator|"
    r"coordinator|professor|prof|head|chief|physician|consultant|surgeon|lead|scientific|senior|associate|"
    r"assistant|assis|asst|assoc|of|and|the|occupational|therapy|therapist|nurse|pharmacist|dr|md|phd|pharmd|pharm|mph|msc|ms|bsc|"
    r"mbbs|mbchb|rn|frcp|frcs|facc|do|dds|dmd)\.?", re.I)
DEGREE_TOKEN = re.compile(r"(?:[A-Z][A-Z.&]{1,9}|Ph\.?D\.?|Pharm\.?D\.?|M\.?Sc\.?|B\.?Sc\.?|MBChB|MBBCh|DrPH|Dr\.|"
                          r"Prof\.?|M\.?D\.?|[A-Z]\.)")
# Titles anywhere in a name ("Professor Thomas Zeller", "A/Professor Victoria Atkinson", "Professor Dr. med. Sebastian
# Stintzing"), set aside before the test. Words that are roles only as a name's first word ("Brand Lead"); later in
# a name they are surnames ("Jennie Brand Miller", "Arthur Leader").
TITLES = re.compile(r"(?<![^\W\d_])(?:(?:A/|Assoc(?:iate)?\.?\s+|Assist(?:ant)?\.?\s+|Emeritus\s+)?Prof(?:essor)?|"
                    r"Dr(?:\.?\s+med)?|Doctor|(?-i:Mr|Mrs|Ms)|Sir|Dame|Priv\.?-?\s?Doz|apl\.?\s+Prof(?:essor)?|"
                    r"(?-i:PD)(?=\s+[^\W\d_]{2,}\s+\S))(?![^\W\d_])\.?", re.I)
FIRST_WORD_ROLE = re.compile(r"^(?:brand|leader|lead)\b", re.I)
CJK_NAME = re.compile(r"[\u3040-\u30ff\u3400-\u9fff\uac00-\ud7af·・ ]{2,}")


# After a comma, these mark the whole name as a company ("Janssen Korea, Ltd., Korea Clinical Trial",
# "Revolution Medicines, Inc."): then the whole name is tested, not just the part before the comma.
COMPANY_TAIL = re.compile(r"\b(?:inc|ltd|llc|gmbh|g\.m\.b\.h|s\.?p\.?a|n\.?v|plc|corp(?:oration)?|limited|"
                          r"clinical trials?|r&d|development)\b", re.I)


def _is_credential(seg):
    toks = [t for t in re.split(r"[\s/&;,()-]+", seg.strip(" .")) if t]
    return bool(toks) and all(ROLE_WORD.fullmatch(t) or DEGREE_TOKEN.fullmatch(t) for t in toks)


def _looks_like_person(bare):
    if not bare or re.search(r"[\d@&]", bare) or NOT_A_PERSON.search(bare) or FIRST_WORD_ROLE.match(bare):
        return False  # "R&D Cassiopea", "Head of R&D"
    if CJK_NAME.fullmatch(bare):
        return True  # a Chinese, Japanese or Korean name, often written without spaces
    if re.fullmatch(r"(?!(?:Mc|Mac|De|Di|Da|Du|Le|La|Van|Von|O)[A-Z])[A-Z][a-z]+[A-Z][a-z]+", bare):
        return True  # a romanised Chinese name written as one word ("SongRanran", #3265)
    words = re.findall(r"[^\W\d_]{2,}", bare)  # words of two letters or more
    initials = re.findall(r"(?<![^\W\d_])[^\W\d_](?![^\W\d_])", bare)  # single letters, with or without a dot
    return len(words) >= 2 or (len(words) == 1 and len(initials) >= 1)  # "Kuritzkes D" is a person


def is_person_official(name, sponsor_names=()):
    """Keep an official in `investigators` only if the name is a person's (SCHEMA § 11): not empty, not
    [Redacted], not an organization sponsor's name. Only the part before the first comma is tested (what follows is
    degrees, roles or an employer), except that "Surname, Given names" is read whole. The tested part must have
    no digits, @ or &, no word from NOT_A_PERSON, and two words or a surname with an initial. Measured by #3257
    over all 541,038 ClinicalTrials.gov official rows (10 Dec 2026). An email address, or the "[email removed]" that
    walden's fetch leaves in its place, is cut first: alone it names nobody (41 trials served a null name until v2.5)."""
    name = EMAIL.sub(" ", (name or "").replace("[email removed]", " "))
    if not name.strip() or REDACTED.match(name.strip()) or name.lower() in sponsor_names:
        return False
    bare = person_name(name)
    bare = re.sub(r"\s+", " ", TITLES.sub(" ", bare)).strip(" ,.;/-")  # titles anywhere: "Yuquan Zhang Professor"
    if "," in bare:
        head, tail = bare.split(",", 1)
        head, first = head.strip(), tail.split(",")[0].strip()
        if COMPANY_TAIL.search(tail):
            pass  # a company's name: test it whole
        elif (len(re.findall(r"[^\W\d_]{2,}", head)) == 1 and first and not _is_credential(first)
                and not NOT_A_PERSON.search(first)):
            bare = f"{head} {first}"  # "Worthington-Kirsch, Robert L."
        else:
            bare = head
    return _looks_like_person(bare)


def match_key(registration_id, kind, raw_name, context=""):
    """The join key between a parsed record and the matchers' output (contract/match_keys.md): the registration
    (`nct:NCT01131676`), what is matched (investigator, lead_sponsor, collaborator, site), the name as printed and
    its context (an investigator's affiliation; a site's city and country), each normalized. Position and role are
    left out, so a registry that reorders officials or changes a role keeps its matches; a changed name or
    affiliation makes a new key, which the matcher matches afresh."""
    import hashlib
    import unicodedata

    def norm(x):
        return re.sub(r"\s+", " ", unicodedata.normalize("NFKC", x or "")).strip(" ,.;").casefold()
    raw = "\x1f".join([norm(registration_id), kind, norm(raw_name), norm(context)])
    return hashlib.sha1(raw.encode()).hexdigest()


def name_key(raw):
    """A loose key for one person across a registry's lists: first initial + surname, credentials dropped."""
    words = re.findall(r"[^\W\d_]+", unicodedata.normalize("NFKC", (raw or "").split(",")[0]).casefold())
    return (words[0][0], words[-1]) if len(words) >= 2 else tuple(words)



NOT_DECOMPOSED = str.maketrans({"ı": "i", "ø": "o", "ł": "l", "đ": "d", "ß": "ss", "æ": "ae", "œ": "oe"})
WRITTEN_OUT = str.maketrans({"ö": "oe", "ü": "ue", "ä": "ae"})


def name_readings(raw):
    """The word lists a printed name can be read as, with titles, degrees, case and accents folded: the part before
    the first comma, or the whole name when what follows isn't a degree ("Chen, Yueh Chung"); a hyphen as a space or
    as nothing; umlauts as plain letters or written out ("Döhner", "Doehner")."""
    head, *tail = DEGREES.sub("", TITLES.sub(" ", raw or "")).split(",")
    texts = [head]
    if any(t.strip() and not _is_credential(t) for t in tail):
        texts.append(" ".join([head] + [t for t in tail if t.strip() and not _is_credential(t)]))
    out = []
    for text in texts:
        text = re.sub(r"(?<=\w)['’`´](?=\w)", "", unicodedata.normalize("NFC", DEGREES.sub("", text.strip())).casefold())
        for t in (re.sub(r"(?<=\w)[-_](?=\w)", sep, text) for sep in (" ", "")):
            for v in (t, t.translate(WRITTEN_OUT)):
                v = unicodedata.normalize("NFKD", v.translate(NOT_DECOMPOSED))
                words = re.findall(r"[^\W\d_]+", "".join(c for c in v if not unicodedata.combining(c)))
                if words and words not in out:
                    out.append(words)
    return out


def _named_in(a, b):
    """Every word of `a` (two or more) is in `b`, each word used once; an initial stands for its word, and at least
    one word agrees in full."""
    left, rest = list(b), []
    for w in a:
        if len(w) > 1 and w in left:
            left.remove(w)
        else:
            rest.append(w)
    if len(a) < 2 or len(rest) == len(a):
        return False
    for w in rest:
        hit = next((x for x in left if x == w or (1 in (len(w), len(x)) and w[0] == x[0])), None)
        if hit is None:
            return False
        left.remove(hit)
    return True


def same_name(p, q):
    """Two printed names with the same letters, titles aside, in either name order ("ShenFeng", "Feng Shen, MD")."""
    turns = lambda w: {"".join(w), "".join(w[1:] + w[:1]), "".join(w[-1:] + w[:-1])}  # noqa: E731
    return any("".join(a) in turns(b) or "".join(b) in turns(a) for a in name_readings(p) for b in name_readings(q))


def same_person(p, q):
    """same_name, or the same first initial and surname (name_key), or every word of one name in the other ("Sandra L
    Giron", "Sandra Lorena Girón Vargas"). Only for a trial's responsible party against its officials, who are usually
    one person. Two officials who share an initial and a surname ("Li Wang", "Lei Wang"; "Suniti Solomon", "Sunil S
    Solomon") may be two people, so officials are compared with each other by same_name. Never across trials."""
    return name_key(p) == name_key(q) or same_name(p, q) or any(
        _named_in(a, b) or _named_in(b, a) for a in name_readings(p) for b in name_readings(q))


def add_investigator(people, new, same):
    """One person is one entry (contract v2.3, v2.4): when `new` is someone already listed (`same` says so for the
    printed names, or both matched one author), the first entry stands and gains the other's roles, affiliations and
    institutions; otherwise `new` is added. Two printed ORCIDs decide alone: equal is one person, different is two."""
    aid, orcid = new["author"].get("id"), new.get("raw_orcid")

    def one_person(i):
        if orcid and i.get("raw_orcid"):
            return orcid == i["raw_orcid"]
        return (aid and i["author"].get("id") == aid) or same(new["raw_author_name"], i["raw_author_name"])
    old = next((i for i in people if one_person(i)), None)
    if old is None:
        people.append(new)
        return
    if aid and not old["author"].get("id"):
        old["author"] = new["author"]
    old["raw_orcid"] = old.get("raw_orcid") or orcid
    old["contributor_roles"] = old["contributor_roles"] + [r for r in new["contributor_roles"]
                                                           if r not in old["contributor_roles"]]
    had = {a.casefold().strip(" .,") for a in old["raw_affiliation_strings"]}
    for a in new["affiliations"]:  # an affiliation printed twice is listed once
        if a["raw_affiliation_string"].casefold().strip(" .,") not in had:
            old["raw_affiliation_strings"] = old["raw_affiliation_strings"] + [a["raw_affiliation_string"]]
            old["affiliations"] = old["affiliations"] + [a]
    ids = {i.get("id") for i in old["institutions"]}
    old["institutions"] = sorted(old["institutions"] + [i for i in new["institutions"] if i.get("id") not in ids],
                                 key=lambda i: i.get("id") or "")  # the contract's order: by id
    old["countries"] = sorted({i["country_code"] for i in old["institutions"] if i.get("country_code")})


EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")


def scrub_emails(x):
    """Contact details never leave the internal tables (SCHEMA § 7): an email-shaped value is dropped from a list of
    strings and cut out of any other text, on every served field (v2.1, Astra #1)."""
    if isinstance(x, dict):
        return {k: scrub_emails(v) for k, v in x.items()}
    if isinstance(x, list):
        return [scrub_emails(v) for v in x if not (isinstance(v, str) and EMAIL.search(v))]
    if isinstance(x, str) and EMAIL.search(x):
        t = EMAIL.sub("", x)
        t = re.sub(r"\(\s*(?:e-?mail\s*:?\s*)?\)|\b(?:e-?mail|contact)\s*:?\s*$", "", t, flags=re.I)
        return re.sub(r"\s{2,}", " ", t).strip(" ,;:-") or None
    return x


def person_name(raw):
    """A registry official's name without degrees or stray commas ("Glenn Jaffe,, MD" -> "Glenn Jaffe")."""
    name = DEGREES.sub("", raw).strip(" ,")
    # titles out of the shown name too ("Professor Dr. med. Ulrich Pecks", "A/Prof Steven Tong"; #3265);
    # raw_author_name keeps the registry's text
    name = re.sub(r"\s{2,}", " ", TITLES.sub(" ", name)).strip(" ,;/-").lstrip(". ") or name
    head, _, tail = name.partition(",")
    return head.strip() if tail and _is_credential(tail) else name  # "Ahmed M Sayed, Assis. prof."


def unmatched_institution(name, cls=None, country=None):
    return {"id": None, "display_name": name, "ror": None, "country_code": country,
            "type": CLASS_TYPE.get(cls), "lineage": []}


# Other registries' numbers, found by pattern in ClinicalTrials.gov's secondary IDs (their type labels are unreliable:
# SCHEMA.md § 11). Keys are the registries' short names, as in `ids`.
SECONDARY_ID = [
    ("ctis", re.compile(r"^(?:CTIS)?(\d{4}-5\d{5}-\d{2}(?:-\d{2})?)$")),
    ("ctis_transitioned", re.compile(r"^(?:CTIS)?(\d{4}-\d{6}-\d{2}-\d{2})$")),
    ("eudract", re.compile(r"^(?:EudraCT[ :#-]*(?:No\.?|Number)?[ :]*)?(\d{4}-\d{6}-\d{2})$", re.I)),
    ("isrctn", re.compile(r"^(ISRCTN\d{8})$", re.I)),
    ("chictr", re.compile(r"^(ChiCTR[-\w]+)$", re.I)),
    ("anzctr", re.compile(r"^(ACTRN\d{14})$", re.I)),
    ("drks", re.compile(r"^(DRKS\d{8})$", re.I)),
    ("ctri", re.compile(r"^(CTRI/\d{4}/\d+/\d+)$", re.I)),
    ("jrct", re.compile(r"^(jRCT\w+)$")),
    ("umin", re.compile(r"^(UMIN\d{9})$", re.I)),
    ("irct", re.compile(r"^(IRCT\w+)$")),
    ("ntr", re.compile(r"^(NTR\d+|NL\d{4,5})$")),
    ("omon", re.compile(r"^(NL-OMON\d+)$", re.I)),
    ("slctr", re.compile(r"^(SLCTR/\d{4}/\d+)$", re.I)),
    ("repec", re.compile(r"^(PER-\d{3}-\d{2})$", re.I)),
    ("lbctr", re.compile(r"^(LBCTR\d+)$", re.I)),
    ("itmctr", re.compile(r"^(ITMCTR\d+)$", re.I)),
    ("rpcec", re.compile(r"^(RPCEC\d+)$", re.I)),
    ("japic", re.compile(r"^(JapicCTI-\d+)$", re.I)),
    ("jma", re.compile(r"^(JMA-II[AB]\d+)$", re.I)),
    ("chinadrugtrials", re.compile(r"^(CTR\d{8})$")),
    ("pactr", re.compile(r"^(PACTR\d+)$", re.I)),
    ("rebec", re.compile(r"^(RBR-\w+)$")),
    ("cris", re.compile(r"^(KCT\d{7})$")),
    ("tctr", re.compile(r"^(TCTR\d+)$")),
    ("utn", re.compile(r"^(U\d{4}-\d{4}-\d{4})$")),
]


def secondary_ids(ident, nct):
    """Every identifier the registry lists besides its own number, as printed (SCHEMA § 3.1): the sponsor's
    protocol number first, then the registry's secondary IDs in its order. Registry numbers also appear,
    normalised, in `ids`; grant numbers also feed `awards` when they match."""
    out, seen = [], {nct.upper()}
    for i in ([(ident.get("orgStudyIdInfo") or {}).get("id")] + [x.get("id") for x in ident.get("secondaryIdInfos") or []]
              + list(ident.get("nctIdAliases") or [])):  # an old NCT the registry merged in: searchable, and the
        # API's ID lookup redirects it to this trial the way a merged work's ID redirects (contract v2.1)
        i = (i or "").strip()
        if i and i.upper() not in seen:
            seen.add(i.upper())
            out.append(i)
    return out


def ids_from_secondary(infos):
    """Other registries' numbers ClinicalTrials.gov cites for the study: one per registry, the first one wins."""
    out = {}
    for info in infos or []:
        raw = (info.get("id") or "").strip().replace(" ", "")
        for key, rx in SECONDARY_ID:
            mt = rx.match(raw)
            if mt:
                k = "ctis" if key == "ctis_transitioned" else key
                v = mt.group(1).upper() if k in ("isrctn", "anzctr", "drks", "umin") else mt.group(1)
                if key == "eudract" and info.get("type") == "CTIS":
                    k = "ctis"
                if k == "ctis" and v.count("-") == 2:
                    v += "-00"  # the full EU CT number, as CTIS and papers print it
                out.setdefault(k, v)
                break
    return out


REDACTED = re.compile(r"^\[?redacted\]?$", re.I)


def registry_source(sid, name):
    """A registry as the dehydrated source a work's location carries (same keys as works)."""
    return {"id": sid, "display_name": name, "issn_l": None, "issn": None, "is_oa": True, "is_in_doaj": False,
            "is_core": False, "is_suspected_hijacked": False, "listed_in": [], "host_organization": None,
            "host_organization_name": None, "host_organization_lineage": [], "host_organization_lineage_names": [],
            "type": "repository"}


# ClinicalTrials.gov is already source S4306506416 (typed "journal" today; the build retypes it repository).
CTGOV_SOURCE = registry_source("https://openalex.org/S4306506416", "ClinicalTrials.gov")

REG_KEYS = ["id", "source", "registration_number", "landing_page_url", "doi", "license", "display_name", "status",
            "raw_status",
            "registration_date", "first_posted_date", "start_date", "start_date_precision", "start_date_is_estimated",
            "primary_completion_date", "primary_completion_date_precision", "primary_completion_date_is_estimated",
            "completion_date", "completion_date_precision", "completion_date_is_estimated", "enrollment",
            "enrollment_is_estimated", "results_posted_date", "last_updated_date"]


def registration(**kw):
    """One registry record, every key present, in one order."""
    extra = set(kw) - set(REG_KEYS)
    if extra:
        raise ValueError(f"unknown registration keys: {extra}")
    return {k: kw.get(k) for k in REG_KEYS}


def norm_title(t):
    """Letters and digits of any script, lower case (a Chinese-only title must not normalise to "")."""
    return re.sub(r"[\W_]+", "", unicodedata.normalize("NFKC", t or "").casefold())


def same_title(a, b):
    """Equal, or one a long prefix of the other (a registry that cut the title short); never empty."""
    if not a or not b:
        return False
    short, long_ = sorted((a, b), key=len)
    return short == long_ or (len(short) >= 30 and long_.startswith(short))


def clean_title(t):
    """A trial's shown title: trimmed, one closing full stop dropped (ClinicalTrials.gov brief titles often end in
    one; a title isn't a sentence). An ellipsis stays. Registrations keep the registry's own text."""
    if not t:
        return t
    t = t.strip()
    return t[:-1].rstrip() if t.endswith(".") and not t.endswith("..") else t


def investigator(name, role_slug, affiliation, mm, raw_orcid=None):
    """One investigator in the shape of a work's authorship (oxjob #3244: rhyme with Works)."""
    author = mm.get("author") or {"id": None, "display_name": person_name(name), "type": None, "orcid": None,
                                  "observed_orcids": []}
    insts = mm.get("institutions", [])
    raw_aff = [affiliation] if affiliation else []
    return {"author": author,
            "institutions": insts,
            "countries": sorted({i["country_code"] for i in insts if i.get("country_code")}),
            "contributor_roles": [vocab("contributor-roles", role_slug, ROLE_NAME[role_slug])] if role_slug else [],
            "raw_author_name": name,
            "raw_affiliation_strings": raw_aff,
            "raw_orcid": raw_orcid,
            "affiliations": [{"raw_affiliation_string": a,
                              "institution_ids": [i["id"] for i in insts if i.get("id")]} for a in raw_aff]}


def render(d, m):
    """The trial record for one ClinicalTrials.gov study, or None for a record the entity leaves out."""
    p = d["protocolSection"]
    ident, status, spon = p["identificationModule"], p["statusModule"], p["sponsorCollaboratorsModule"]
    design = p.get("designModule", {})
    cond = p.get("conditionsModule", {})
    ai = p.get("armsInterventionsModule", {})
    outm = p.get("outcomesModule", {})
    elig = p.get("eligibilityModule", {})
    cl = p.get("contactsLocationsModule", {})
    derived = d.get("derivedSection", {})
    nct = ident["nctId"]
    reg_id = f"nct:{nct}"

    def matched(table, kind, raw, context=""):
        """A matcher's answer for one slot: by match_key (contract/match_keys.md), which tells apart a generic name
        repeated across cities ("Research Site", "University Hospital"); else by printed name (hand-made inputs)."""
        t = m.get(table) or {}
        k = match_key(reg_id, kind, raw, context)
        return t[k] if k in t else t.get(raw)
    st = design.get("studyType")
    if st == "EXPANDED_ACCESS":
        return None  # not a study (SCHEMA § 11 Scope); papers naming it keep a clinical_trials entry with id null

    sd = []
    if st == "INTERVENTIONAL":
        if (design.get("designInfo") or {}).get("allocation") == "RANDOMIZED":
            sd.append(vocab("study-designs", "randomized-controlled-trial", "Randomized Controlled Trial"))
        sd.append(vocab("study-designs", "clinical-trial", "Clinical Trial"))
    elif st == "OBSERVATIONAL":
        sd.append(vocab("study-designs", "observational-study", "Observational Study"))

    phases = sorted({PHASE[x] for x in design.get("phases", []) if x in PHASE})

    raw_status = status.get("overallStatus")
    stslug = word_id("trial-statuses", "nct", raw_status)  # UNKNOWN and WITHHELD map to null, never a literal "unknown"
    st_obj = value("trial-statuses", stslug)
    lk = word_id("trial-statuses", "nct", status.get("lastKnownStatus")) if raw_status == "UNKNOWN" else stslug
    last_known = value("trial-statuses", lk)

    reg_date = status.get("studyFirstSubmitDate")
    sd_, sp_, se_ = date3(status.get("startDateStruct"))
    pd_, pp_, pe_ = date3(status.get("primaryCompletionDateStruct"))
    cd_, cp_, ce_ = date3(status.get("completionDateStruct"))
    rp_, _, _ = date3(status.get("resultsFirstPostDateStruct"))
    sv_, svp_, _ = date3(status.get("statusVerifiedDate"))
    lu_, _, _ = date3(status.get("lastUpdatePostDateStruct"))
    enr = design.get("enrollmentInfo") or {}
    enr_est = None if enr.get("type") is None else enr.get("type") == "ESTIMATED"

    def org(s, kind):
        if s.get("class") == "INDIV":  # a person as sponsor (sponsor-investigator): not an institution
            return {"institution": None, "raw_institution_name": s["name"]}
        inst = matched("sponsors", kind, s["name"]) or unmatched_institution(s["name"], s.get("class"))
        return {"institution": inst, "raw_institution_name": s["name"]}
    named = lambda s: s.get("name") and not REDACTED.match(s["name"].strip())  # noqa: E731 (WITHHELD records)
    lead = spon.get("leadSponsor") or {}
    # One list, the lead first and labelled (contract v2), as authorships mark the corresponding author.
    sponsors = ([dict(org(lead, "lead_sponsor"), is_lead=True)] if named(lead) else []) + \
        [dict(org(c, "collaborator"), is_lead=False) for c in spon.get("collaborators", []) if named(c)]

    sponsor_names = {s["name"].lower() for s in [lead] + spon.get("collaborators", [])
                     if s.get("name") and s.get("class") != "INDIV"}  # a person sponsor may also be the PI
    investigators = []
    for o in cl.get("overallOfficials", []):
        name = o.get("name", "")
        if not is_person_official(name, sponsor_names):
            continue  # an organization or a role named as an official: no person to credit
        add_investigator(investigators, investigator(
            name, ROLE.get(o.get("role")), o.get("affiliation"),
            matched("investigators", "investigator", name, o.get("affiliation") or "") or {}), same_name)

    rp = spon.get("responsibleParty") or {}
    rp_name = rp.get("investigatorFullName") or ""
    if rp.get("type") in ("PRINCIPAL_INVESTIGATOR", "SPONSOR_INVESTIGATOR") and is_person_official(rp_name):
        # the registry's named responsible investigator (v2.1, Astra #12)
        add_investigator(investigators, investigator(
            rp_name, "principal-investigator", rp.get("investigatorAffiliation"),
            matched("investigators", "investigator", rp_name, rp.get("investigatorAffiliation") or "") or {}), same_person)

    sites = []
    for loc in cl.get("locations", []):
        cc = COUNTRY.get(loc.get("country"))
        fac = loc.get("facility")
        ctx = (loc.get("city") or "") + ", " + (loc.get("country") or "")
        inst = (matched("sites", "site", fac, ctx) or unmatched_institution(fac, None, cc)) if fac else None
        sites.append({"institution": inst, "raw_institution_name": loc.get("facility"), "city": loc.get("city"),
                      "country_code": cc})
    countries = sorted({s["country_code"] for s in sites if s["country_code"]} | set(m.get("extra_countries", [])))
    unmapped = sorted({loc["country"] for loc in cl.get("locations", [])  # a site may give no country
                       if loc.get("country") and loc["country"] not in COUNTRY and loc["country"] not in NO_COUNTRY})

    mesh, conditions_mesh = [], []
    for mod in ("conditionBrowseModule", "interventionBrowseModule"):
        for x in (derived.get(mod) or {}).get("meshes", []):
            t = {"descriptor_ui": x["id"], "descriptor_name": x["term"], "qualifier_ui": None,
                 "qualifier_name": None, "is_major_topic": None}
            mesh.append(t)
            if mod == "conditionBrowseModule":
                conditions_mesh.append(dict(t))

    interventions, seen = [], set()
    for i in ai.get("interventions", []):
        key = (i.get("type"), i.get("name"))
        if key in seen:
            continue
        seen.add(key)
        interventions.append({"display_name": i.get("name"),
                              "type": value("intervention-types", word_id("intervention-types", "nct", i.get("type"))),
                              "other_names": i.get("otherNames", [])})
    arms = [{"label": a.get("label"),
             "intervention_names": [re.sub(r"^[A-Za-z ]+: ", "", n) for n in a.get("interventionNames", [])]}
            for a in ai.get("armGroups", [])]
    outs = {k: [{"measure": o.get("measure"), "time_frame": o.get("timeFrame")} for o in outm.get(k, [])]
            for k in ("primaryOutcomes", "secondaryOutcomes", "otherOutcomes")}

    eligibility = None  # the registry gives no eligibility (WITHHELD records): unknown, never "no limit"
    if elig:
        sex = elig.get("sex")
        rmin, rmax = elig.get("minimumAge"), elig.get("maximumAge")
        amin, amax = years(rmin), years(rmax)
        stated = lambda r: r is not None and r.strip().upper() != "N/A"  # noqa: E731
        parsed = not ((stated(rmin) and amin is None) or (stated(rmax) and amax is None))
        lo, hi = (amin or 0), (amax if amax is not None else 999)

        def group(a, b):  # does [lo, hi] reach into the age group [a, b)?
            return (lo < b and hi >= a) if parsed else None
        eligibility = {"accepts_female": None if sex is None else sex in ("ALL", "FEMALE"),
                       "accepts_male": None if sex is None else sex in ("ALL", "MALE"),
                       # booleans, not a list of named groups: EU and ISRCTN records state age only as groups
                       "accepts_children": group(0, 18), "accepts_adults": group(18, 65),
                       "accepts_older_adults": group(65, 999),
                       "accepts_healthy_volunteers": elig.get("healthyVolunteers"),
                       "minimum_age_years": amin, "maximum_age_years": amax,
                       "raw_minimum_age": rmin, "raw_maximum_age": rmax}

    fp_, _, _ = date3(status.get("studyFirstPostDateStruct"))
    reg = registration(
        id=f"nct:{nct}", source=CTGOV_SOURCE, registration_number=nct,
        landing_page_url=f"https://clinicaltrials.gov/study/{nct}", doi=None,
        license=None,  # ClinicalTrials.gov states no licence for its records' text (SCHEMA § 7)
        display_name=ident.get("briefTitle"), status=st_obj, raw_status=raw_status,
        registration_date=reg_date, first_posted_date=fp_,
        start_date=sd_, start_date_precision=sp_, start_date_is_estimated=se_,
        primary_completion_date=pd_, primary_completion_date_precision=pp_, primary_completion_date_is_estimated=pe_,
        completion_date=cd_, completion_date_precision=cp_, completion_date_is_estimated=ce_,
        enrollment=enr.get("count"), enrollment_is_estimated=enr_est,
        results_posted_date=rp_, last_updated_date=lu_)
    regs = [reg] + [registration(**r) for r in m.get("extra_registrations", [])]
    ids = {"openalex": m.get("id", "https://openalex.org/R_TBD"), "nct": nct}
    # Only numbers of registrations we hold: a number a record merely cites is a claim, not a verified alias
    # (contract v2.1, Astra #3); it stays in secondary_ids as printed. ids_from_secondary still feeds grouping.
    ids.update(m.get("ids", {}))
    all_reg_dates = sorted(r["registration_date"] for r in regs if r.get("registration_date"))
    all_results = sorted(r["results_posted_date"] for r in regs if r.get("results_posted_date"))
    first_reg = all_reg_dates[0] if all_reg_dates else None
    first_results = all_results[0] if all_results else None
    # The trial's DOI: the primary registration's, else the earliest registration's that has one (as `ids`).
    regs = [reg] + sorted(regs[1:], key=lambda r: (r.get("registration_date") or "9999", r["id"]))
    for r in regs[1:]:
        ids.setdefault(r["id"].split(":", 1)[0], r["registration_number"])
    by_date = regs[1:]
    doi = next((r["doi"] for r in [reg] + by_date if r.get("doi")), None)
    if doi:  # works order: openalex, then doi
        ids = {"openalex": ids["openalex"], "doi": doi, **{k: v for k, v in ids.items() if k != "openalex"}}
    # Other registrations' titles, when they differ from the two titles shown.
    shown = {norm_title(ident.get("briefTitle")), norm_title(ident.get("officialTitle"))}
    alt = list(m.get("alternate_titles", []))
    for r in regs[1:]:
        t = r.get("display_name")
        nt = norm_title(t)
        if t and nt and not any(same_title(nt, x) for x in shown | {norm_title(a) for a in alt}):
            alt.append(t)

    institutions = {}  # every sponsor's, investigator's and site's institution, once (no roles: contract v2)
    def add_inst(inst):
        if inst and inst.get("id"):
            institutions.setdefault(inst["id"], dict(inst))
    for x in sponsors:
        add_inst(x["institution"])
    for inv in investigators:
        for i in inv["institutions"]:
            add_inst(i)
    for s in sites:  # last, so a list view that caps institutions at 100 drops only site-only ones
        add_inst(s["institution"])

    by_id = lambda xs: sorted(set(xs), key=lambda w: int(w.rsplit("/", 1)[1][1:]))  # noqa: E731 (hash-stable)
    rw, pw, refw = (by_id(m.get(k, [])) for k in ("results_works", "protocol_works", "referenced_works"))
    y = lambda d_: int(d_[:4]) if d_ else None
    out = {
        "id": ids["openalex"],
        "doi": doi,
        "registration_number": nct,
        "display_name": clean_title(ident.get("briefTitle")),
        "scientific_title": clean_title(ident.get("officialTitle")),
        "acronym": ident.get("acronym") or m.get("acronym"),
        "alternate_titles": alt,
        "registration_year": y(first_reg),
        "registration_date": first_reg,
        "ids": ids,
        "secondary_ids": secondary_ids(ident, nct),
        "primary_registration": reg,
        "study_designs": sd,
        "phases": phases,
        "masking": (mk := MASKING.get(((design.get("designInfo") or {}).get("maskingInfo") or {}).get("masking"))),
        "is_masked": None if mk is None else mk > 0,
        "status": st_obj,
        "last_known_status": last_known,
        "status_verified_date": sv_, "status_verified_date_precision": svp_,
        "start_year": y(sd_), "start_date": sd_, "start_date_precision": sp_, "start_date_is_estimated": se_,
        "primary_completion_year": y(pd_), "primary_completion_date": pd_,
        "primary_completion_date_precision": pp_, "primary_completion_date_is_estimated": pe_,
        "completion_year": y(cd_), "completion_date": cd_, "completion_date_precision": cp_,
        "completion_date_is_estimated": ce_,
        "results_posted_year": y(first_results), "results_posted_date": first_results,
        "enrollment": enr.get("count"),
        "enrollment_is_estimated": enr_est,
        "investigators_count": len(investigators),
        "investigators": investigators,
        "sponsors": sponsors,
        "sites_count": len(sites),
        "sites": sites,
        "institutions": list(institutions.values()),
        "countries": countries,
        "countries_distinct_count": len(countries),
        "institutions_distinct_count": len(institutions),
        "conditions": cond.get("conditions", []),
        "conditions_mesh": conditions_mesh,
        "interventions": interventions,
        "arms": arms,
        "primary_outcomes_count": len(outs["primaryOutcomes"]),
        "primary_outcomes": outs["primaryOutcomes"],
        "secondary_outcomes_count": len(outs["secondaryOutcomes"]),
        "secondary_outcomes": outs["secondaryOutcomes"],
        "other_outcomes_count": len(outs["otherOutcomes"]),
        "other_outcomes": outs["otherOutcomes"],
        "eligibility": eligibility,
        "cited_by_count": m.get("cited_by_count", 0),
        "primary_topic": None, "topics": [], "keywords": [],
        "mesh": mesh,
        "registrations_count": len(regs),
        "registrations": regs,
        "sustainable_development_goals": [],
        "awards": sorted(m.get("awards", []), key=lambda a: a["id"]),
        "funders": sorted(m.get("funders", []), key=lambda f: f["id"]),
        "results_works_count": len(rw), "results_works": rw,
        "protocol_works_count": len(pw), "protocol_works": pw,
        "referenced_works_count": len(refw), "referenced_works": refw,
        "counts_by_year": m.get("counts_by_year", []),
        # The registry record's full text, as a separate document with its registration's licence (SCHEMA § 7):
        # fills when content.openalex.org serves trials.
        "has_content": {"markdown": False},
        "content_urls": None,
        "updated_date": "2027-01-15T03:00:00",
        "created_date": "2027-01-15",
    }
    if unmapped:
        sys.stderr.write(f"{nct}: unmapped countries: {unmapped}\n")
    return scrub_emails(out)


if __name__ == "__main__":
    raw = json.load(open(sys.argv[1]))
    matches = json.load(open(sys.argv[2])) if len(sys.argv) > 2 else {}
    json.dump(render(raw, matches), sys.stdout, indent=2, ensure_ascii=False)
    sys.stdout.write("\n")
