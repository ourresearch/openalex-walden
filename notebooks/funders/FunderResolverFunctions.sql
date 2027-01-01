-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### The funder matcher's SQL functions (oxjob #2373, prototype)
-- MAGIC
-- MAGIC Written by `scripts/build_funder_resolver_notebook.py` from `notebooks/funders/resolver/`. The first task of the job:
-- MAGIC the stage notebooks key names with these, and the number steps check formats with the last.

-- COMMAND ----------

CREATE OR REPLACE FUNCTION openalex.funders.funder_name_key(name STRING) RETURNS STRING LANGUAGE PYTHON AS $$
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

return funder_name_key(name)
$$

-- COMMAND ----------

CREATE OR REPLACE FUNCTION openalex.funders.funder_leaf_key(name STRING) RETURNS STRING LANGUAGE PYTHON AS $$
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

return funder_leaf_key(name)
$$

-- COMMAND ----------

CREATE OR REPLACE FUNCTION openalex.funders.funder_printed_name(name STRING) RETURNS STRING LANGUAGE PYTHON AS $$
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

return funder_printed_name(name)
$$

-- COMMAND ----------

CREATE OR REPLACE FUNCTION openalex.awards.award_fits_format(funder_id BIGINT, award_id STRING) RETURNS BOOLEAN RETURN
(SELECT (CASE
  WHEN funder_id = 4320321001 THEN (COALESCE(NULLIF(regexp_extract(_n, '(?<![A-Z0-9])(U\\d{7})(?!\\d)', 1), ''), NULLIF(regexp_extract(_n, '(?<!\\d)(\\d{8})(?!\\d)', 1), ''), NULLIF(regexp_extract(regexp_replace(_n,' ',''), '(?<!\\d)(\\d{8})(?!\\d)', 1), '')))
  WHEN funder_id = 4320332161 THEN (CASE WHEN NULLIF(regexp_extract(_n, '([A-Z]{2}) ?-?(\\d{5,6})(?!\\d)', 1), '') IS NOT NULL THEN CONCAT(regexp_extract(_n,'([A-Z]{2}) ?-?(\\d{5,6})(?!\\d)',1), LPAD(regexp_extract(_n,'([A-Z]{2}) ?-?(\\d{5,6})(?!\\d)',2),6,'0')) END)
  WHEN funder_id = 4320306076 THEN (COALESCE(NULLIF(regexp_extract(_n, '(?<!\\d)(\\d{7})(?!\\d)', 1), ''), CASE WHEN _n rlike '^[A-Z]{2,5}[ -]?\\d{2}[ -]\\d{5}$' THEN CONCAT(regexp_extract(_n,'(\\d{2})[ -]\\d{5}$',1), regexp_extract(_n,'(\\d{5})$',1)) END))
  WHEN funder_id = 4320334764 THEN (COALESCE(NULLIF(regexp_extract(_n, '^(?:KAKENHI|JP|NO\\.?|GRANT)?[ -]*(\\d{2}[A-Z]\\d{5}|\\d{8})$', 1), ''), NULLIF(regexp_extract(regexp_replace(_n,' ',''), '^(?:KAKENHI|JP|NO\\.?|GRANT)?(\\d{2}[A-Z]\\d{5}|\\d{8})$', 1), '')))
  WHEN funder_id = 4320320879 THEN (NULLIF(regexp_extract(_n, '(?<!\\d)(\\d{9})(?!\\d)', 1), ''))
  WHEN funder_id = 4320320997 THEN (CASE WHEN NULLIF(regexp_extract(_n, '(?<!\\d)(\\d{2,4})/(\\d{4,5})-(\\d)(?!\\d)', 1), '') IS NOT NULL THEN CONCAT(RIGHT(regexp_extract(_n,'(?<!\\d)(\\d{2,4})/(\\d{4,5})-(\\d)(?!\\d)',1),2),'/',LPAD(regexp_extract(_n,'(?<!\\d)(\\d{2,4})/(\\d{4,5})-(\\d)(?!\\d)',2),5,'0'),'-',regexp_extract(_n,'(?<!\\d)(\\d{2,4})/(\\d{4,5})-(\\d)(?!\\d)',3)) END)
  WHEN funder_id = 4320320300 THEN (COALESCE(NULLIF(regexp_extract(_n, '(?<!\\d)(101\\d{6})(?!\\d)', 1), ''), NULLIF(regexp_extract(_n, '(?<!\\d)(\\d{6})(?!\\d)', 1), '')))
  WHEN funder_id = 4320334593 THEN (CASE WHEN regexp_replace(_n,' ','') rlike '[A-Z]{3,7}/?-?\\d{4}-?\\d{4,6}$' THEN CONCAT(regexp_extract(regexp_replace(_n,' ',''),'(\\d{4})-?\\d{4,6}$',1),'-',CAST(CAST(regexp_extract(regexp_replace(_n,' ',''),'(\\d{4,6})$',1) AS BIGINT) AS STRING)) WHEN _n rlike '^\\d{5,6}[ -]\\d{4}$' THEN CONCAT(regexp_extract(_n,'(\\d{4})$',1),'-',CAST(CAST(regexp_extract(_n,'^(\\d{5,6})',1) AS BIGINT) AS STRING)) END)
  WHEN funder_id = 4320320883 THEN (CASE WHEN NULLIF(regexp_extract(regexp_replace(_n,' ',''),'(?:ANR-?)?(\\d{2})-([A-Z0-9]{2,6})-(\\d{4})',1),'') IS NOT NULL THEN CONCAT(regexp_extract(regexp_replace(_n,' ',''),'(?:ANR-?)?(\\d{2})-([A-Z0-9]{2,6})-(\\d{4})',1),'-',regexp_extract(regexp_replace(_n,' ',''),'(?:ANR-?)?(\\d{2})-([A-Z0-9]{2,6})-(\\d{4})',2),'-',regexp_extract(regexp_replace(_n,' ',''),'(?:ANR-?)?(\\d{2})-([A-Z0-9]{2,6})-(\\d{4})',3)) END)
  WHEN funder_id = 4320320924 THEN (CAST(CAST(CASE WHEN _n rlike '^\\d{12}$' THEN SUBSTR(_n,7) ELSE NULLIF(regexp_extract(_n, '(\\d{5,6})$', 1), '') END AS BIGINT) AS STRING))
  WHEN funder_id = 4320311904 THEN (LPAD(NULLIF(regexp_extract(_n, '^(\\d{5,6})(?:[/_ ][A-Z](?:[/_ ]\\d{2})?([/_ ][A-Z])?)?$', 1), ''),6,'0'))
  WHEN funder_id = 4320334506 THEN (CAST(CAST(NULLIF(regexp_extract(regexp_replace(regexp_replace(_n,'^[#]+ ?',''),'^(950[- ]|[A-Z]{2}[0-9](?=[0-9]{6}([-_][0-9]+)?$)|[A-Z]{3,4}([0-9]?[- #:]+)?|[A-Z]{2}[0-9]?[- #:]+)',''),'^(\\d{4,6})([-_]\\d+)?$',1),'') AS BIGINT) AS STRING))
  WHEN funder_id = 4320321091 THEN (NULLIF(regexp_extract(regexp_replace(_n,' ',''),'((8888\\d|99999)\\.\\d{6}/\\d{4}-\\d{2})', 1), ''))
  WHEN funder_id = 4320322511 THEN (NULLIF(regexp_extract(regexp_replace(_n,' ',''),'(20\\d{2}/\\d{2}/[A-Z]{1,2}/[A-Z]{2,3}\\d{1,2}/\\d{5})', 1), ''))
  WHEN funder_id = 4320306084 THEN (COALESCE(regexp_replace(NULLIF(regexp_extract(regexp_replace(_n,'10[.]13039/\\d+$',''), '((SC|EE|FE|AR|NE|NA|EM|OE|IA|PI|BI|CF|ET|SF|HS|DP|EW)[ -]*(?:\\d{7}(?!\\d)|000[4-9]\\d{3}(?=\\d(?!\\d)))|(FG|FC|AC|AI|GO|PS|EV|ER|AA)[ -]*\\d{2}[ -]*\\d{2}[ -]*[A-Z]{1,2}[ -]*(?:\\d(?: ?\\d){4}(?! ?\\d)|\\d{4,6}(?!\\d)))', 1), ''),'[ -]',''), NULLIF(regexp_extract(regexp_replace(regexp_replace(regexp_replace(_n,'10[.]13039/\\d+$',''),'[ -]',''),'^DE(?=[A-Z]{2}[0-9])',''), '((SC|EE|FE|AR|NE|NA|EM|OE|IA|PI|BI|CF|ET|SF|HS|DP|EW)\\d{7}(?!\\d)|(FG|FC|AC|AI|GO|PS|EV|ER|AA)\\d{4}[A-Z]{1,2}\\d{4,6}(?!\\d))', 1), '')))
  WHEN funder_id = 4320324174 THEN (NULLIF(regexp_extract(regexp_replace(_n,'[ -]',''), '(ZR(19|20)\\d{2}[A-Z]{1,3}\\d{2,4}|\\d{4}ZR[A-Z][0-9A-Z]{5})', 1), ''))
  WHEN funder_id = 4320321181 THEN (COALESCE(NULLIF(regexp_extract(regexp_replace(_n,' ',''),'^(?:10\\.55776/|HTTPS?://(?:DX\\.)?DOI\\.ORG/10\\.55776/)?(F(?!10)\\d{2}|S\\d{2,3})(?!00)\\d{2}(?:-[A-Z]\\d{1,3})?$', 1), ''), NULLIF(regexp_extract(regexp_replace(_n,' ',''),'^(?:10\\.55776/|HTTPS?://(?:DX\\.)?DOI\\.ORG/10\\.55776/)?([A-Z]{1,3}\\d{3,7})(?:-[A-Z]\\d{1,3})?$', 1), '')))
  WHEN funder_id = 4320334923 THEN (CASE WHEN regexp_replace(_n,' ','') rlike '^[A-Z]{2,4}\\d{2}(CIII)?[/-]\\d{1,5}$' THEN CONCAT(regexp_extract(regexp_replace(_n,' ',''),'^([A-Z]{2,4}\\d{2}(CIII)?)[/-]',1),'/',LPAD(regexp_extract(regexp_replace(_n,' ',''),'[/-](\\d{1,5})$',1),5,'0')) END)
  WHEN funder_id = 4320335598 THEN (NULLIF(regexp_extract(regexp_replace(_n,' ',''),'((PID|PGC|RYC|RTI|CEX|TED|SEV|BES|FPU|FJC|IJC|CNS|EUR|EQC|PLEC|PDC)\\d{4}-\\d{5,6})', 1), ''))
  WHEN funder_id = 4320322581 THEN (CASE WHEN regexp_replace(_n,'^(VR|DNR|GRANT)[ .:#-]*','') rlike '^(19|20)\\d{2}[- ]\\d{4,5}$' THEN CONCAT(regexp_extract(regexp_replace(_n,'^(VR|DNR|GRANT)[ .:#-]*',''),'^((19|20)\\d{2})',1),'-',LPAD(regexp_extract(regexp_replace(_n,'^(VR|DNR|GRANT)[ .:#-]*',''),'[- ](\\d{4,5})$',1),5,'0')) END)
  WHEN funder_id = 4320311405 THEN (NULLIF(regexp_extract(_n,'^(?:JP)?(\\d{2}[A-Z]{2}\\d{7})(?:H\\d{4})?$',1),''))
  WHEN funder_id = 4320306085 THEN (NULLIF(regexp_extract(regexp_replace(_n,'[ -]',''),'([A-Z][A-Z0-9]{4}\\d{6}|(?<!\\d)\\d{2}[A-Z][A-Z0-9]\\d{4,5}(?!\\d))', 1), ''))
  WHEN funder_id = 4320334705 THEN (COALESCE(NULLIF(regexp_extract(_n,'(?<![A-Z0-9])(?:APP|GNT) ?-?(\\d{6,7})(?!\\d)',1),''), NULLIF(regexp_extract(regexp_replace(_n,' ',''),'^(?:ID|NHMRC)?[.:#-]*(\\d{6,7})$',1),'')))
  WHEN funder_id = 4320321006 THEN (COALESCE(NULLIF(regexp_extract(regexp_replace(regexp_replace(_n,'^((EXPRO|GA ?[CČ]R|GACR|CSF|GRANT|NO)[ .:#-]+)+',''),' ',''),'^(?:G[A-Z])?(\\d{2}-\\d{5}[A-Z])$',1),''), NULLIF(regexp_extract(regexp_replace(regexp_replace(_n,'^((EXPRO|GA ?[CČ]R|GACR|CSF|GRANT|NO)[ .:#-]+)+',''),' ',''),'^(?:G[A-Z])?(P?\\d{3}/\\d{2}/[A-Z]?\\d{3,4})$',1),''), CASE WHEN regexp_extract(regexp_replace(_n,' ',''),'^(?:G[A-Z])?(P?\\d{3})-(\\d{2})-([A-Z]?\\d{3,4})$',1) != '' THEN CONCAT(regexp_extract(regexp_replace(_n,' ',''),'^(?:G[A-Z])?(P?\\d{3})-(\\d{2})-([A-Z]?\\d{3,4})$',1),'/',regexp_extract(regexp_replace(_n,' ',''),'^(?:G[A-Z])?(P?\\d{3})-(\\d{2})-([A-Z]?\\d{3,4})$',2),'/',regexp_extract(regexp_replace(_n,' ',''),'^(?:G[A-Z])?(P?\\d{3})-(\\d{2})-([A-Z]?\\d{3,4})$',3)) END, NULLIF(regexp_extract(regexp_replace(_n,' ',''),'(?<![0-9A-Z-])(\\d{2}-\\d{5}[A-Z])(?![0-9A-Z])',1),'')))
  WHEN funder_id = 4320322843 THEN (COALESCE(NULLIF(regexp_extract(regexp_replace(regexp_replace(_n,'^(NO|GRANT)[ .:#-]*',''),' ',''),'^((?:19|20)\\d{2}JJ\\d{4,5})$',1),''), CASE WHEN regexp_replace(regexp_replace(_n,'^(NO|GRANT)[ .:#-]*',''),' ','') rlike '^\\d{2}JJ\\d{4,5}$' THEN CONCAT('20',regexp_replace(regexp_replace(_n,'^(NO|GRANT)[ .:#-]*',''),' ','')) END))
  WHEN funder_id = 4320338464 THEN (COALESCE(NULLIF(regexp_extract(regexp_replace(regexp_replace(_n,'^(NO|GRANT)[ .:#-]*',''),' ',''),'^(L[A-Z]{0,4}\\d{2}[A-Z]\\d{6})$',1),''), CASE WHEN regexp_replace(regexp_replace(_n,'^(NO|GRANT)[ .:#-]*',''),' ','') rlike '^[A-Z]{1,4}\\d{2}[A-Z]\\d{6}$' AND NOT regexp_replace(regexp_replace(_n,'^(NO|GRANT)[ .:#-]*',''),' ','') rlike '^L' THEN CONCAT('L',regexp_replace(regexp_replace(_n,'^(NO|GRANT)[ .:#-]*',''),' ','')) END))
  WHEN funder_id = 4320334626 THEN (regexp_replace(NULLIF(regexp_extract(_n,'(?<![A-Z0-9])(MR/ ?[A-Z0-9]{6,7}(/[0-9]{1,2})?)(?![A-Z0-9])',1),''),'[ /]',''))
  WHEN funder_id = 4320334629 THEN (regexp_replace(NULLIF(regexp_extract(_n,'(?<![A-Z0-9])(BBS?/ ?[A-Z0-9/]{6,14}?(/[0-9]{1,2})?)(?![A-Z0-9])',1),''),'[ /]',''))
  WHEN funder_id = 4320334631 THEN (regexp_replace(NULLIF(regexp_extract(_n,'(?<![A-Z0-9])(NE/ ?[A-Z0-9]{6,7}(/[0-9]{1,2})?)(?![A-Z0-9])',1),''),'[ /]',''))
  WHEN funder_id = 4320334632 THEN (regexp_replace(NULLIF(regexp_extract(_n,'(?<![A-Z0-9])((ST|PP)/ ?[A-Z0-9/]{6,9}?(/[0-9]{1,2})?)(?![A-Z0-9])',1),''),'[ /]',''))
  WHEN funder_id = 4320334630 THEN (regexp_replace(NULLIF(regexp_extract(_n,'(?<![A-Z0-9])(ES/ ?[A-Z0-9]{6,7}(/[0-9]{1,2})?)(?![A-Z0-9])',1),''),'[ /]',''))
  WHEN funder_id = 4320334609 THEN (regexp_replace(NULLIF(regexp_extract(_n,'(?<![A-Z0-9])(AH/ ?[A-Z0-9]{6,7}(/[0-9]{1,2})?)(?![A-Z0-9])',1),''),'[ /]',''))
  WHEN funder_id = 4320335087 THEN (NULLIF(regexp_extract(regexp_replace(_n,' ',''),'^(?:PROJECT|GRANT|APP|NO)?[.:#-]*(\\d{5,8}|KTP\\d{6})$',1),''))
  WHEN funder_id = 4320319990 THEN (COALESCE(NULLIF(regexp_extract(regexp_replace(regexp_replace(_n,'NIHR[- ]',''),' ',''),'^(?:[A-Z]{2,6})?(\\d{2}/\\d{2,4}/\\d{2,4})$',1),''), NULLIF(regexp_extract(regexp_replace(_n,'NIHR[- ]',''),'(?<![A-Z0-9-])([A-Z]{1,5}(?:-[A-Z0-9]{1,4}){0,3}-(?:19|20)\\d{2}-[0-9]{2,6}(?:-[A-Z0-9]{1,6}){0,2})(?![A-Z0-9-])',1),'')))
  WHEN funder_id = 4320306078 THEN (COALESCE(CASE WHEN NOT regexp_replace(_n,'[-_ ]','') rlike '^(GRANT|AWARD|CONTRACT|PROJECT|DODWID|H2020|HORIZON)' AND NOT regexp_replace(_n,'[-_ ]','') rlike '^[A-Z]{2}[0-9]{9}$' AND NOT regexp_replace(_n,'[-_ ]','') rlike '^[0-9]?[A-Z][0-9]{2}[A-Z]{2}[0-9]{5,6}$' THEN NULLIF(regexp_extract(regexp_replace(_n,'[-_ ]',''),'^([A-Z][A-Z0-9]{5}[0-9]{2}[A-Z0-9]{3,11})$',1),'') END, NULLIF(regexp_extract(regexp_replace(_n,'[- ]',''),'(?<![A-Z0-9])((?:W81XWH|W911NF|N00014|FA[0-9]{4}|HR0011|HDTRA[0-9]|DAMD[0-9]{2}|HT[0-9]{4})[0-9]{2}[A-Z0-9]{3,9})(?![A-Z0-9])',1),'')))
  WHEN funder_id = 4320338273 THEN (COALESCE(NULLIF(regexp_extract(regexp_replace(_n,'[- ]',''),'(?<![A-Z0-9])((?:W81XWH|DAMD[0-9]{2}|HT[0-9]{4}|CDMRPL)[0-9]{2}[A-Z0-9]{3,11})(?![A-Z0-9])',1),''), NULLIF(regexp_extract(regexp_replace(_n,'[-_ ]',''),'^((?:W911[A-Z0-9]{2})[0-9]{2}[A-Z0-9]{3,11})$',1),'')))
  WHEN funder_id = 4320338281 THEN (NULLIF(regexp_extract(regexp_replace(_n,'[-_ ]',''),'^(W911NF[0-9]{2}[A-Z0-9]{3,9})$',1),''))
  WHEN funder_id = 4320337345 THEN (NULLIF(regexp_extract(regexp_replace(_n,'[-_ ]',''),'^(N[0-9]{5}[0-9]{2}[A-Z0-9]{3,9})$',1),''))
  WHEN funder_id = 4320338279 THEN (NULLIF(regexp_extract(regexp_replace(_n,'[-_ ]',''),'^((?:FA[0-9]{4}|F49620)[0-9]{2}[A-Z0-9]{3,9})$',1),''))
  WHEN funder_id = 4320332180 THEN (NULLIF(regexp_extract(regexp_replace(_n,'[-_ ]',''),'^((?:HR0011|D[0-9]{2}A[CP]|N66001|W31P4Q|FA86[0-9]{2}|FA87[0-9]{2})[0-9A-Z]{5,12})$',1),''))
  WHEN funder_id = 4320332186 THEN (NULLIF(regexp_extract(regexp_replace(_n,'[-_ ]',''),'^(HDTRA[0-9][0-9]{2}[A-Z0-9]{3,9})$',1),''))
  WHEN funder_id = 4320338280 THEN (NULLIF(regexp_extract(regexp_replace(_n,'[-_ ]',''),'^((?:W81XWH|DAMD[0-9]{2}|HT[0-9]{4})[0-9]{2}[A-Z0-9]{3,9})$',1),''))
  WHEN funder_id = 4320338415 THEN (NULLIF(regexp_extract(regexp_replace(_n,'[-_ ]',''),'^((?:W81XWH|DAMD[0-9]{2}|HT[0-9]{4})[0-9]{2}[A-Z0-9]{3,9})$',1),''))
  WHEN funder_id = 4320338478 THEN (NULLIF(regexp_extract(regexp_replace(_n,'[-_ ]',''),'^((?:W81XWH|DAMD[0-9]{2}|HT[0-9]{4})[0-9]{2}[A-Z0-9]{3,9})$',1),''))
END) IS NOT NULL FROM (SELECT regexp_replace(regexp_replace(regexp_replace(regexp_replace(UPPER(TRIM(award_id)), '\\\\U2[0-9A-F]{3}', '-'), '[\\u2010-\\u2015\\u2212\\uFE58\\uFE63\\uFF0D\\uF000-\\uF8FF]', '-'), '[\\u00A0\\u1680\\u2000-\\u200B\\u202F\\u205F\\u3000]', ' '), '  +', ' ') AS _n))

-- COMMAND ----------

SELECT assert_true(openalex.funders.funder_name_key('The National Natural Science Foundation of China') = 'national natural science foundation of china', 'funder_name_key')

-- COMMAND ----------

SELECT assert_true(openalex.funders.funder_printed_name('MCIN/AEI/10.13039/501100011033') = 'MCIN/AEI', 'funder_printed_name')

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.funders.funder_mentions (mention_id STRING, source STRING, record_id STRING, work_id BIGINT,
 funder_name STRING, name_key STRING, leaf_key STRING, deposit_ror STRING, forward BOOLEAN) USING delta PARTITIONED BY (source)

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS openalex.funders.funder_mention_numbers (mention_id STRING, source STRING, award_id STRING) USING delta PARTITIONED BY (source)
