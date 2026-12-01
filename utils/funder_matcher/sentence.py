"""The sentence picker's pieces (oxjob #2373, matcher-max fix-sentence; measured in fix-sentence/SENTENCE.md).

For paper text only: a mention with a row in funder_mention_context (the claim's sentence, and the keep-list string found inside
its printed name) whose name, or that list string, two or more funders own. Such a mention is answered from its sentence,
cached on a bounded key: (name key, signature), where the signature is what in the sentence tells the owners apart. The answer
is one row of funder_name_answers with context_key 's:' + signature, so every mention with the same name and the same signature
reads it, and no per-mention key exists.

signature(): the owners' countries the sentence names ("ARRS ... Slovenia" -> SI), kept only when they are some but not all of
the owners' countries; and the owners whose own longer names the sentence spells out ("National Institutes of Health (NIH)",
compared without connector words), kept only when they are some but not all of the owners. Nothing left: no key, and the
mention reads its name-level answer exactly as before. Then the authors' countries among the owners' countries, because the
picker sees them. Sorted, so the same sentence gives the same key whatever order the words come in.
"""
import functools
import hashlib
import re

from . import keys as K

PREFIX = "s:"

# country names and adjectives as funding sentences write them -> ISO 3166-1 alpha-2 (the catalogue's country_code). Case is
# ignored, except that "US" counts only in capitals ("US NIH"), never the pronoun "us", nor "US$" (a currency, not a funder's
# country)
_CC = {
    "US": "united states|u\\.s\\.a?\\.?|usa|america|american|(?-i:US)(?!\\$)", "GB": "united kingdom|u\\.k\\.|uk|britain|british|england|english|scotland|scottish|wales|welsh",
    "CN": "china|chinese|p\\.r\\. china|prc", "TW": "taiwan|taiwanese|r\\.o\\.c\\.", "JP": "japan|japanese", "KR": "korea|korean",
    "IN": "india|indian", "BD": "bangladesh|bangladeshi", "PK": "pakistan|pakistani", "NO": "norway|norwegian", "SE": "sweden|swedish",
    "DK": "denmark|danish", "FI": "finland|finnish", "IS": "iceland|icelandic", "IE": "ireland|irish", "FR": "france|french",
    "DE": "germany|german", "IT": "italy|italian", "ES": "spain|spanish", "PT": "portugal|portuguese", "NL": "netherlands|dutch",
    "BE": "belgium|belgian", "CH": "switzerland|swiss", "AT": "austria|austrian", "PL": "poland|polish", "CZ": "czech republic|czechia|czech",
    "SK": "slovakia|slovak", "SI": "slovenia|slovenian", "HR": "croatia|croatian", "RS": "serbia|serbian", "HU": "hungary|hungarian",
    "RO": "romania|romanian", "BG": "bulgaria|bulgarian", "GR": "greece|greek", "TR": "turkey|türkiye|turkish", "RU": "russia|russian",
    "UA": "ukraine|ukrainian", "IL": "israel|israeli", "SA": "saudi arabia|saudi", "AE": "united arab emirates|uae|emirati",
    "EG": "egypt|egyptian", "ZA": "south africa|south african", "NG": "nigeria|nigerian", "KE": "kenya|kenyan", "ET": "ethiopia|ethiopian",
    "ZM": "zambia|zambian", "AU": "australia|australian", "NZ": "new zealand", "CA": "canada|canadian", "MX": "mexico|mexican",
    "BR": "brazil|brazilian|brasil", "AR": "argentina|argentine|argentinian", "CL": "chile|chilean", "CO": "colombia|colombian",
    "PE": "peru|peruvian", "PY": "paraguay|paraguayan", "UY": "uruguay|uruguayan", "EC": "ecuador|ecuadorian", "TH": "thailand|thai",
    "VN": "vietnam|viet nam|vietnamese", "MY": "malaysia|malaysian", "SG": "singapore|singaporean", "ID": "indonesia|indonesian",
    "PH": "philippines|filipino|philippine", "IR": "iran|iranian", "IQ": "iraq|iraqi", "DZ": "algeria|algerian", "TN": "tunisia|tunisian",
    "MA": "morocco|moroccan", "LY": "libya|libyan", "QA": "qatar|qatari", "LK": "sri lanka|sri lankan", "NP": "nepal|nepalese",
    "EE": "estonia|estonian", "LV": "latvia|latvian", "LT": "lithuania|lithuanian", "LU": "luxembourg", "CY": "cyprus|cypriot",
    "HK": "hong kong", "MO": "macau|macao", "BN": "brunei", "MU": "mauritius", "SL": "sierra leone", "GH": "ghana|ghanaian",
    "TZ": "tanzania|tanzanian", "UG": "uganda|ugandan", "BY": "belarus|belarusian", "GE": "georgia", "AM": "armenia|armenian",
    "AZ": "azerbaijan", "KZ": "kazakhstan", "JO": "jordan|jordanian", "LB": "lebanon|lebanese", "OM": "oman", "KW": "kuwait",
}
_CC_RE = {c: re.compile(r"(?<![A-Za-z])(" + p + r")(?![A-Za-z])", re.I) for c, p in _CC.items()}


def countries_in(text):
    return sorted(c for c, r in _CC_RE.items() if r.search(text or ""))


def owners(ix, name, also=None):
    """The funders that own the printed name, or the keep-list string found inside it, by their strictest key (Index.owners)."""
    own = set(ix.owners(name or "")[1])
    if also:
        own |= set(ix.owners(also)[1])
    return sorted(int(f) for f in own)


@functools.lru_cache(maxsize=None)
def _long_name(n):
    """A catalogue name long enough to spell a body out (two words or more, 8+ characters, two or more words left once the
    connector words are dropped): its connector-free key, else None. Cached: a night asks the same owners' names thousands of
    times."""
    if len(n.split()) < 2 or len(n) < 8:
        return None
    ck = K.connector_free(n)
    return ck if len(ck.split()) >= 2 else None


def _spans(ix, f, text_c, skip):
    """Where the sentence spells out one of f's own names: compared connector-free and word for word (Portugal's "Ministério da
    Educação e Ciência" is in "Ministério da Educação e da Ciência"). A name that is part of the printed name or its list string
    says nothing the name does not (Iowa's alias "Health & Human Services" inside "Department of Health and Human Services").
    -> [(start, end)] in text_c."""
    out = []
    for n in ix.names_of.get(f, ()):
        ck = _long_name(n)
        if not ck or any(f" {ck} " in s for s in skip):
            continue
        pat, i = f" {ck} ", text_c.find(f" {ck} ")
        while i >= 0:
            out.append((i, i + len(pat)))
            i = text_c.find(pat, i + 1)
    return out


def _spelled_owners(ix, own, text_c, skip):
    """The owners the sentence spells out, the longest name winning: an owner whose every match lies inside a longer match of
    another owner's name is not spelled out (Brazil's "Ministério da Educação" inside Portugal's "... e da Ciência")."""
    spans = {f: sp for f in own for sp in [_spans(ix, f, text_c, skip)] if sp}

    def inside(x, f):
        return any(o != f and a <= x[0] and x[1] <= b and b - a > x[1] - x[0] for o, ss in spans.items() for a, b in ss)
    return [f for f in own if f in spans and not all(inside(x, f) for x in spans[f])]


def signature(ix, name, sentence, also=None, authors=None):
    """-> the bounded context key, or None. 's:<A>|<B>|<C>':
    A  the owners' countries the sentence names, when that is some but not all of the owners' countries;
    B  the owners whose own longer names the sentence spells out, when that is some but not all of the owners;
    C  the authors' countries among the owners' countries (the picker's prompt shows them, so its answer may depend on them).
    A and B decide whether the mention has a key at all (C alone never makes one: that would be the name-level answer under
    another key). Deterministic and order-free (each part sorted and de-duplicated)."""
    own = owners(ix, name, also)
    if len(own) < 2 or not (sentence or "").strip():
        return None
    occ = sorted({ix.country(f) for f in own} - {None})
    cc = [c for c in countries_in(sentence) if c in occ]
    if len(cc) == len(occ):                  # names every owner's country (or none of them): tells nothing apart
        cc = []
    text_c = " " + K.connector_free(sentence) + " "
    skip = [" " + k + " " for k in (K.connector_free(name), K.connector_free(also)) if k]
    body = _spelled_owners(ix, own, text_c, skip)
    if len(body) == len(own):
        body = []
    if not cc and not body:
        return None
    ac = sorted(set(authors or ()) & set(occ))
    return PREFIX + ",".join(cc) + "|" + ",".join(str(f) for f in body) + "|" + ",".join(ac)


def is_sentence_key(context_key):
    return (context_key or "").startswith(PREFIX)


# ---------------------------------------------------------------------------------------------------------------------------
# the picker: fix-sentence's prompt, as measured (sb_lib.PICK_HEAD, version 3eac7a32), unchanged
# ---------------------------------------------------------------------------------------------------------------------------
PICK_HEAD = """A paper's funding text names an organisation, and several organisations in our funder catalogue share that name or acronym. Decide which record the paper means.
- Read the funding text: a country, city or language, the name spelled out next to the acronym, a programme or grant-number format, and the other funders listed all tell same-named bodies apart. Use your general knowledge of real organisations, their names, acronyms and countries. The authors' countries help, but authors often hold grants from funders in other countries.
- If the paper means a programme, institute or unit of one candidate that has no record of its own here, pick that candidate.
- If none of the candidates is the organisation the paper means, answer "none". If the words are not an organisation's name in this text, answer "not_a_funder". If the text does not let you tell, answer "unsure".
Reply with JSON only: {"status": "match" | "none" | "not_a_funder" | "unsure", "ids": ["F..."], "why": "at most 12 words"}
"""
PICK_VERSION = hashlib.sha256(PICK_HEAD.encode()).hexdigest()[:8]
MAX_SENTENCE = 1400


def pick_cands(ix, own, countries, cap=12):
    """The owners, those in the authors' countries first, then the biggest (as decide.candidates ranks owners)."""
    cc = set(countries or ())
    return sorted(own, key=lambda f: (ix.country(f) not in cc, -int((ix.f.get(f) or {}).get("works_count") or 0), f))[:cap]


def pick_prompt(ix, name, countries, title, sentence, cands):
    lines = "\n".join(ix.card(i + 1, f) for i, f in enumerate(cands))
    s = " ".join((sentence or "").split())[:MAX_SENTENCE]
    return (PICK_HEAD + f"\nPaper title: {title or '(unknown)'}\nAuthors' countries: {', '.join(countries) if countries else 'unknown'}"
            f"\nName as printed: \"{name}\"\nFunding text where the name appears:\n<<<{s}>>>\nCandidates:\n{lines}")
