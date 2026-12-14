"""The one normal form of a written funder name (oxjob #2373, the shared funder name matcher).

Every reader (Crossref, DataCite, Europe PMC, PDF and landing-page text, funders' own lists) and the funder catalogue pass a
name through funder_name_key before comparing, so "Austrian Science Fund (FWF)" with its brackets as HTML character references,
"AUSTRIAN SCIENCE FUND (FWF)" and "Austrian Science Fund (FWF)" are one key. Pure Python with no dependencies: the same text is
the body of the Unity Catalog function openalex.funders.funder_name_key (FunderResolverFunctions publishes it) and is imported
by the tests. So it holds no semicolon, not even in a comment: the SQL warehouse's statement splitter cuts a dollar-quoted
function body at one (30 Nov 2026).

What it does, in order:
  1. HTML character references are decoded, up to three times (an escaped "&amp" before "#x28" is a double escape), and
     markup tags dropped.
  2. Unicode is folded: compatibility forms (full-width letters, ligatures), accents, and the letters NFKD leaves alone.
  3. Lower case. "&" becomes "and", dotted initials join ("U.S." -> "us"), apostrophes are dropped ("People's" -> "peoples").
  4. Every other run of punctuation or space becomes one space, and the word "the" is dropped.
It never drops a bracketed acronym or a programme: those are rules of the resolver, not of the key.
"""
import html
import re
import unicodedata

_FOLD = str.maketrans({'ø': 'o', 'Ø': 'O', 'ł': 'l', 'Ł': 'L', 'đ': 'd', 'Đ': 'D', 'ð': 'd', 'Ð': 'D', 'ß': 'ss', 'æ': 'ae', 'Æ': 'AE',
                       'œ': 'oe', 'Œ': 'OE', 'ı': 'i', 'þ': 'th', 'Þ': 'TH', 'ħ': 'h', 'Ħ': 'H', 'ŧ': 't', 'Ŧ': 'T'})
_TAG = re.compile(r'</?[A-Za-z][A-Za-z0-9:-]{0,15}(?:\s[^<>]{0,60})?/?>')
_INITIALS = re.compile(r'(?<![a-z0-9])((?:[a-z]\.\s?){2,})')
_APOSTROPHE = re.compile("['‘’ʼ`´]")
_NOT_WORD = re.compile(r'[\W_]+', re.UNICODE)
_THE = re.compile(r'(?:^| )the(?= |$)')


def funder_name_key(name):
    if name is None:
        return None
    s = name
    for _ in range(3):
        t = html.unescape(s)
        if t == s:
            break
        s = t
    s = _TAG.sub(' ', s)
    s = unicodedata.normalize('NFKD', s.translate(_FOLD))
    s = ''.join(c for c in s if not unicodedata.combining(c)).translate(_FOLD).lower()
    s = s.replace('&', ' and ')
    s = _INITIALS.sub(lambda m: re.sub(r'[.\s]', '', m.group(1)) + ' ', s)
    s = _APOSTROPHE.sub('', s)
    s = _NOT_WORD.sub(' ', s).strip()
    s = _THE.sub('', s).strip()
    return re.sub(' +', ' ', s)


_PIPE = re.compile('[|∣¦｜]')


def funder_leaf_key(name):
    """The key of the last part of a piped name ("HHS | NIH | National Cancer Institute", "NWO ∣ Exacte en
    Natuurwetenschappen"): the most specific body. None when the name has no pipe, or nothing after the last one."""
    if name is None or not _PIPE.search(name):
        return None
    return funder_name_key(_PIPE.split(name)[-1]) or None


# ---- registry-identity (9 Dec 2026, oxjob #2373, Kyle 17 Nov: "never use crossref funder id"). Depositors append the funder's
# Crossref registry DOI to its name ("MCIN/AEI/" and the agency's DOI, "(Funder ID" and a DOI, see the tests), or print the
# DOI alone). Every stage notebook stores a mention's name through funder_printed_name, so no rule, name-table row or matcher ask
# ever sees the id, and the funder is chosen by the words alone. A name without a registry DOI comes back exactly as it was.
_SLASH = r'\s*(?:\\?/|%2[fF])\s*'
_URL = (r'(?:(?:https?:(?:\\?/){2})?(?:(?:dx|www)\.)?doi\.org(?:\\?/|%2[fF])'
        r'|(?:https?:(?:\\?/){2})?id\.crossref\.org\\?/fundingdata\\?/funder\\?/|doi\s*:\s*)')
_LABEL = r'(?:(?:cross|fund)\s*ref\s+)?(?:funder\s*(?:registry\s*)?id|doi)\s*:?\s*'
_REGISTRY_ID = r'(?<![0-9.])(?:' + _URL + r')?10\.13039' + _SLASH + r'[0-9]{6,}(?:[?#][^\s()\[\]]*)?'
_HAS_REGISTRY_ID = re.compile(r'(?<![0-9.])10\.13039' + _SLASH + r'[0-9]{6,}')
_ID_IN_BRACKETS = re.compile(r'(?i)\s*[(\[]\s*(?:' + _LABEL + r')?' + _REGISTRY_ID + r'\s*[)\]]')
_ID_IN_TEXT = re.compile(r'(?i)[\s,:–—-]*(?:\\?/)*\s*(?:' + _LABEL + r')?' + _REGISTRY_ID + r'(?:\s*\\?/)*')
_ENDS = re.compile(r'^[\s/\\,:.–—-]+|[\s/\\,:.–—-]+$')


def funder_printed_name(name):
    """The name as printed, with any Crossref registry DOI in it taken out: "MCIN/AEI/" and the agency's registry DOI ->
    "MCIN/AEI", the same followed by "/FEDER" -> "MCIN/AEI FEDER", "Agencia Estatal de Investigación (Funder ID" and its DOI
    ")" -> "Agencia Estatal de Investigación" (the printed names in tests/test_funder_name_key.py). Empty when nothing but the
    DOI was printed (no name, as every reader already treats an empty one). HTML-escaped text is read decoded, and only a
    name that held a DOI comes back changed. Forms cut (outside review, 9 Dec): bare, after doi.org or the registry's own
    fundingdata address, with or without a scheme, JSON-escaped or percent-encoded slashes, a query after it, in round or
    square brackets, after a funder-id label ("Funder ID", "FunderID", "Funder Registry ID", a registry's name before
    one) or "DOI". An id glued to a digit
    or a dot before it is not one, and stays."""
    if name is None:
        return None
    s = name
    for _ in range(3):
        t = html.unescape(s)
        if t == s:
            break
        s = t
    if not _HAS_REGISTRY_ID.search(s):
        return name
    s = _ID_IN_TEXT.sub(' ', _ID_IN_BRACKETS.sub(' ', s))
    s = re.sub(r'\(\s*\)|\[\s*\]', ' ', s)
    s = re.sub(r'\s+\)', ')', re.sub(r'\(\s+', '(', s))
    return _ENDS.sub('', re.sub(r'\s+', ' ', s))


# ---- v0.1 (name-matcher-mm, 21 Nov 2026): a looser key, used only by funder_resolver_loose.sql for names the resolver leaves
# unanswered. Built from the gold set v1's error classes (spelling, plural, word order and language variants), measured on the
# holdout gold set v1b.
_LOOSE_STOP = frozenset('and of for the de la le les des du der die das den und di del della da do dos das e et y en in on to a an '
                        'fur pour para per zur zum van von voor'.split())
_COUNTRY_ADJ = {
    'american': 'america', 'australian': 'australia', 'austrian': 'austria', 'belgian': 'belgium', 'brazilian': 'brazil',
    'british': 'britain', 'canadian': 'canada', 'chilean': 'chile', 'chinese': 'china', 'colombian': 'colombia', 'czech': 'czechia',
    'danish': 'denmark', 'dutch': 'netherlands', 'egyptian': 'egypt', 'estonian': 'estonia', 'european': 'europe', 'finnish': 'finland',
    'french': 'france', 'german': 'germany', 'greek': 'greece', 'hungarian': 'hungary', 'indian': 'india', 'indonesian': 'indonesia',
    'iranian': 'iran', 'irish': 'ireland', 'israeli': 'israel', 'italian': 'italy', 'japanese': 'japan', 'korean': 'korea',
    'malaysian': 'malaysia', 'mexican': 'mexico', 'norwegian': 'norway', 'pakistani': 'pakistan', 'polish': 'poland',
    'portuguese': 'portugal', 'romanian': 'romania', 'russian': 'russia', 'scottish': 'scotland', 'singaporean': 'singapore',
    'slovak': 'slovakia', 'slovenian': 'slovenia', 'spanish': 'spain', 'swedish': 'sweden', 'swiss': 'switzerland',
    'taiwanese': 'taiwan', 'thai': 'thailand', 'turkish': 'turkey', 'ukrainian': 'ukraine', 'vietnamese': 'vietnam', 'welsh': 'wales',
    'youth': 'young'}   # programme names alternate "Youth" and "Young" ("Distinguished Youth/Young Scholars")


def _singular(w):
    if len(w) > 4 and w.endswith('ies'):
        return w[:-3] + 'y'
    if len(w) > 4 and w.endswith('s') and not w.endswith(('ss', 'us', 'is', 'os')):
        return w[:-1]
    return w


def funder_loose_key(name):
    """funder_name_key, then: connector words dropped ("and", "of", "de", ...), plurals made singular ("Sciences" ->
    "science", "Societies" -> "society"), a country adjective written as the country ("Canadian" -> "canada"). So
    "Natural Science and Engineering Research Council of Canada" and "Natural Sciences and Engineering Research Council of
    Canada" share a key, as do "Canadian Foundation for Innovation" and "Canada Foundation for Innovation"."""
    k = funder_name_key(name)
    if not k:
        return k
    toks = [_COUNTRY_ADJ.get(t, t) for t in k.split() if t not in _LOOSE_STOP]
    return ' '.join(_singular(t) for t in toks)


# ---- round 5 (name-matcher, 23 Nov 2026): a key for text whose accented letters were lost or garbled, used only by
# funder_resolver_loose.sql's encoding rule. Round 4 (OPEN-CLASSES.md): 1.1% of the Crossref-ID gold list was such text.
def funder_repair(name):
    """UTF-8 text that was read as Latin-1 and written back ("FundaÃ§Ã£o" -> "Fundação"), unchanged when that round trip fails."""
    if name is None:
        return None
    try:
        return name.encode('latin-1').decode('utf-8')
    except (UnicodeEncodeError, UnicodeDecodeError):
        return name


def funder_skeleton_key(name):
    """Lower-case ASCII letters only, after the repair above, every other character dropped. "Funda??o de Amparo ? Pesquisa"
    and "Fundação de Amparo à Pesquisa" share it, because both lose the same letters."""
    if name is None:
        return None
    return re.sub(r'[^a-z]', '', funder_repair(name).lower())
