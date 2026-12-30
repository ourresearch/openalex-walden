"""The library catalogue's statement of responsibility leaves a work's served title (oxjob #3359).

A library catalogue (ISBD) prints a book as "Title : subtitle / statement of responsibility", and repositories, MAG and some
publishers pass that whole line on as the title: "The stars / by Edgar Morin", "Guide to the sky /". 432,657 visible works and
1,460,075 more in the expansion pack were served that way on 12 Dec 2026.

`statement(title, authors, work_type)` returns the exact end of the title to drop (with its slash) and why, or (None, why not).
It drops a slash left dangling at the end, and a "/ ..." tail that names a credited author or opens with by, par, von, oleh
... A tail that could be title is kept: a translation ("Título / Title"), a second work, a volume or part, a phrase
("and/or", "n-6 / n-3"), a book review's citation. The rule is measured in oxjob #3359 (work/rule.py is this file's twin): on
100 fresh titles it cut, two blind judges read 100 right; 60 of 60 bilingual titles unchanged.

A second source fills the same column with plain SQL (iucn_assessors_sql): an IUCN Red List account ("Lutra lutra: Loy, A., Kranz,
A. & ..."). IUCN deposits the assessors inside the title at Crossref, and prints the species name alone as the title of its own page.
The accounts are the DOIs 10.2305/iucn.*.rlts.*, 255,059 works. IUCN's books and journals, with real colons, have other DOIs.

How it is served (the pattern of abstract_number.py, ruling D7): nothing is removed from `title`, so every merge key, match
key, topic and model input reads the title as deposited. CreateWorksEnriched stores the dropped end in the build column
`title_author_statement`, before the content hash, which reads it when set; the publishers serve
abstract_number.display_title_sql(), which drops it. A curated title is never cut.
Revert: STRIP_SWITCH_ON = False, regenerate the cells (write_enriched_cells), push: the next night serves whole titles again.
"""
import difflib
import re
import unicodedata

_MAP = str.maketrans({"ł": "l", "ø": "o", "đ": "d", "ð": "d", "þ": "th", "ß": "ss", "æ": "ae", "œ": "oe", "ı": "i",
                      "ħ": "h", "ё": "е", "ي": "ی", "ى": "ی", "ك": "ک", "ª": "a", "º": "o"})
# a word: letters with their combining marks (Thai, Arabic, Indic vowel signs; NFD accents) and zero-width joiners
_MARKS = (
    "\u0300-\u036f\u0483-\u0487\u0591-\u05bd\u05bf\u05c1-\u05c2\u05c4-\u05c5\u05c7\u0610-\u061a\u064b-\u065f"
    "\u0670\u06d6-\u06dc\u06df-\u06e4\u06e7-\u06e8\u06ea-\u06ed\u0711\u0730-\u074a\u07a6-\u07b0\u07eb-\u07f3"
    "\u07fd\u0816-\u0819\u081b-\u0823\u0825-\u0827\u0829-\u082d\u0859-\u085b\u0897-\u089f\u08ca-\u08e1"
    "\u08e3-\u0903\u093a-\u093c\u093e-\u094f\u0951-\u0957\u0962-\u0963\u0981-\u0983\u09bc\u09be-\u09c4"
    "\u09c7-\u09c8\u09cb-\u09cd\u09d7\u09e2-\u09e3\u09fe\u0a01-\u0a03\u0a3c\u0a3e-\u0a42\u0a47-\u0a48"
    "\u0a4b-\u0a4d\u0a51\u0a70-\u0a71\u0a75\u0a81-\u0a83\u0abc\u0abe-\u0ac5\u0ac7-\u0ac9\u0acb-\u0acd"
    "\u0ae2-\u0ae3\u0afa-\u0aff\u0b01-\u0b03\u0b3c\u0b3e-\u0b44\u0b47-\u0b48\u0b4b-\u0b4d\u0b55-\u0b57"
    "\u0b62-\u0b63\u0b82\u0bbe-\u0bc2\u0bc6-\u0bc8\u0bca-\u0bcd\u0bd7\u0c00-\u0c04\u0c3c\u0c3e-\u0c44"
    "\u0c46-\u0c48\u0c4a-\u0c4d\u0c55-\u0c56\u0c62-\u0c63\u0c81-\u0c83\u0cbc\u0cbe-\u0cc4\u0cc6-\u0cc8"
    "\u0cca-\u0ccd\u0cd5-\u0cd6\u0ce2-\u0ce3\u0cf3\u0d00-\u0d03\u0d3b-\u0d3c\u0d3e-\u0d44\u0d46-\u0d48"
    "\u0d4a-\u0d4d\u0d57\u0d62-\u0d63\u0d81-\u0d83\u0dca\u0dcf-\u0dd4\u0dd6\u0dd8-\u0ddf\u0df2-\u0df3\u0e31"
    "\u0e34-\u0e3a\u0e47-\u0e4e\u0eb1\u0eb4-\u0ebc\u0ec8-\u0ece\u0f18-\u0f19\u0f35\u0f37\u0f39\u0f3e-\u0f3f"
    "\u0f71-\u0f84\u0f86-\u0f87\u0f8d-\u0f97\u0f99-\u0fbc\u0fc6\u102b-\u103e\u1056-\u1059\u105e-\u1060"
    "\u1062-\u1064\u1067-\u106d\u1071-\u1074\u1082-\u108d\u108f\u109a-\u109d\u135d-\u135f\u1712-\u1715"
    "\u1732-\u1734\u1752-\u1753\u1772-\u1773\u17b4-\u17d3\u17dd\u180b-\u180d\u180f\u1885-\u1886\u18a9"
    "\u1920-\u192b\u1930-\u193b\u1a17-\u1a1b\u1a55-\u1a5e\u1a60-\u1a7c\u1a7f\u1ab0-\u1abd\u1abf-\u1ace"
    "\u1b00-\u1b04\u1b34-\u1b44\u1b6b-\u1b73\u1b80-\u1b82\u1ba1-\u1bad\u1be6-\u1bf3\u1c24-\u1c37\u1cd0-\u1cd2"
    "\u1cd4-\u1ce8\u1ced\u1cf4\u1cf7-\u1cf9\u1dc0-\u1dff\u200c-\u200d\u20d0-\u20dc\u20e1\u20e5-\u20f0"
    "\u2cef-\u2cf1\u2d7f\u2de0-\u2dff\u302a-\u302f\u3099-\u309a\ua66f\ua674-\ua67d\ua69e-\ua69f\ua6f0-\ua6f1"
    "\ua802\ua806\ua80b\ua823-\ua827\ua82c\ua880-\ua881\ua8b4-\ua8c5\ua8e0-\ua8f1\ua8ff\ua926-\ua92d"
    "\ua947-\ua953\ua980-\ua983\ua9b3-\ua9c0\ua9e5\uaa29-\uaa36\uaa43\uaa4c-\uaa4d\uaa7b-\uaa7d\uaab0"
    "\uaab2-\uaab4\uaab7-\uaab8\uaabe-\uaabf\uaac1\uaaeb-\uaaef\uaaf5-\uaaf6\uabe3-\uabea\uabec-\uabed\ufb1e"
    "\ufe00-\ufe0f\ufe20-\ufe2f"
)
_WORD = re.compile(r"[^\W\d_](?:[^\W\d_]|[" + _MARKS + "])*")
_CJK = re.compile(r"[぀-ヿ㐀-鿿가-힯豈-﫿]")


def _fold(s):
    s = s.lower().translate(_MAP)
    return "".join(c for c in unicodedata.normalize("NFKD", s)
                   if unicodedata.category(c) not in ("Mn", "Cf")).translate(_MAP)


# words that open a statement of responsibility ("by", "edited by", "par", "herausgegeben von", "oleh" ...)
_OPEN_WORDS = (
    r"by|edited by|ed\. by|eds?\.|edited|compiled(?: and \w+)? by|compiled|translated(?: \w+){0,3} by|written(?: and \w+)? by|prepared"
    r"(?: \w+){0,2} by|selected(?: and \w+)? by|arranged by|illustrated by|illustrations? by|photographs? by|text by|"
    r"words by|music by|drawn by|collected(?: and \w+)? by|presented by|introduced by|introduction by|foreword by|"
    r"directed by|organized by|issued by|published by|sponsored by|submitted by|authored by|author|editors?|"
    r"par|éd\. par|ed\. par|publié(?:e|s|es)? par|édité(?:e|s|es)? par|traduit(?:e|s|es)?(?: \S+){0,3} par|texte(?:s)? de|"
    r"présenté(?:e|s|es)? par|rédigé(?:e|s|es)? par|recueilli(?:e|s|es)? par|écrit(?:e|s|es)? par|dir(?:igé|\.)?(?:e|s|es)? (?:par|de)|sous la (?:dir\.|direction) de|"
    r"por|editado por|coord(?:inado|\.)?(?:a|es)? por|traducido por|traduzido por|org(?:anizado|\.)? por|"
    r"von|hrsg\. von|herausgegeben von|bearb\. von|bearbeitet von|hrsg\.|herausgeber|vorgelegt von|verfasst von|übers\. von|"
    r"di|a cura di|door|samengesteld door|av|af|utgiven av|oleh|disusun oleh|ditulis oleh|penulis|penyusun|penerjemah|"
    r"editor penulis|pengarang|disunting oleh|diterjemahkan oleh|"
    r"υπό|υπο|από τον|โดย|به قلم|به کوشش|نوشته|نویسنده|تالیف|تألیف|ترجمه|مترجم|تأليف|تاليف|إعداد|اعداد|ترجمة|تحقيق|مرتبہ|مصنف|لیکوال|"
    r"przez|oprac\.|opracowa[łl]a?|pod red(?:akcją|\.)(?: nauk(?:ową|\.))?|red\.|zprac\.|napsal|sest\.|под(?: общ(?:ей|\.))?(?: науч(?:ной|\.))? ред(?:акцией|\.)?(?: (?:проф|акад|доц|д\.\s?\S{1,4}\.\s?н)\.)*|ред\.|сост\.|автор|авт\.|"
    r"уклад\.|за ред\.|упоряд\.|toim\.|szerk\.|írta|hazırlayan|yazan|çev\.|derleyen|autor(?:a|es)?|aut\."
)
_OPENER = re.compile(r"(?:" + _OPEN_WORDS + r")(?=[\s:.]|$)[\s:.]*", re.I)
_HONOR = {"mr", "mrs", "ms", "miss", "dr", "drs", "dra", "prof", "professor", "profa", "sir", "rev", "reverend", "the", "m", "mme", "mlle",
          "fr", "pere", "abbe", "ir", "hj", "haji", "kh", "don", "dona", "lord", "lady", "st", "saint", "col", "capt",
          "captain", "major", "gen", "general", "lieut", "lt", "hon", "bp", "bishop", "brother", "sister", "les", "le",
          "la", "el", "los", "l", "der", "die", "das", "ing", "mgr", "phdr", "mudr", "judr", "doc", "dott", "conte",
          "comte", "marquis", "baron", "graf", "freiherr", "citoyen", "sr", "sra", "docteur", "doctor", "president", "late", "his", "her", "cit", "marechal", "general", "commandant", "capitaine", "lieutenant", "colonel", "amiral", "cardinal",
          "prince", "princesse", "duc", "duchesse", "vicomte", "comtesse", "marquise", "baronne", "chevalier", "chanoine", "professeur",
          "professore", "frere", "soeur", "madame", "monsieur", "mademoiselle", "mm", "me", "maitre", "syekh", "sheikh", "shaykh", "kyai",
          "ustadz", "datuk", "dato", "tan", "puan", "encik", "raden", "dn", "lic", "licdo", "licenciado", "fray", "padre", "p", "pe", "ks", "fra",
          "herr", "frau", "herrn", "magister", "dipl", "cav", "avv", "signor", "pere", "abate", "earl", "dame", "rabbi", "swami", "pandit",
          "shri", "sri", "feu", "jhr", "jhr", "erzbischof", "bischof", "ilmo", "excmo", "conde", "marques", "duque", "baronesa", "sultan", "madya", "hjh", "assoc", "associate", "consistorialrath", "pastor", "archdeacon", "canon", "mgr", "vicar", "king", "queen"}
_PART = {"de", "du", "des", "van", "von", "der", "den", "del", "della", "di", "da", "dos", "das", "do", "e", "y", "la", "le", "el", "al",
         "bin", "binti", "ibn", "ten", "ter", "zu", "zur", "af", "av", "d", "l", "dit", "of", "the", "and", "et", "und", "i", "a", "b", "bt", "bte", "bint", "binte"}
_CONN = {"and", "et", "und", "y", "e", "i", "и", "й", "та", "і", "dan", "og", "och", "en", "ja", "ve", "with", "with the", "avec",
         "con", "mit", "med", "met", "por", "par", "by", "von", "oleh", "bajo", "sous", "under", "unter", "pod", "с",
         "jr", "sr", "ed", "eds", "editor", "editors", "hrsg", "coord", "coords", "dir", "author", "translator",
         "in", "for", "from", "at", "to", "an", "als", "assisted", "illustrated", "edited", "introduction", "traduit",
         "traduction", "trad", "texte", "ens", "ill", "illustrations", "directed", "supervised", "supervisor", "dr", "prof", "phd",
         "adviser", "advisor", "penerjemah", "editor", "editör", "bajo", "dirigida", "dirigido", "o", "ou", "or", "a", "na", "pada"}
_REVIEW = re.compile(r"^\W*reviews?(?: of\b| by\b|:)|\[review|\breviewed (?:by|work)|\b(?:book reviews?|recenz\w+|rezens?ion\w*|rezension|compte[s]?[ -]rendus?|reseñas?|rese[nñ]a|"
                     r"resenha|рецензи\w+|рец\.|рецензія|recensi[oóe]\w*|recensie|besprechung|boekbespreking|buchbesprechung\w*|anmeldelse|書評|书评|서평)", re.I)
_PAGES = re.compile(r"\b\d{2,4} ?(?:p|pp|s|S|с|стр|seiten|pages|págs?|pgs|str|h|hlm|hal|blz|bl)\b\.?|[£$€]\s?\d|\bISBN\b", re.I)
_VOLUME = re.compile(r"(?:\b(?:vol|v|tome|t|bd|band|part|pt|tomo|том|ч|т|вып|teil|heft|no|nr|№|fasc|livre|volume|volumen|parte|partie|"
                     r"jilid|jil|deel|dl|díl|d|sv|köt|zv|cz|sešit|ser|series|book|bk|num|núm|n|n:r|årgång|image|chapter|ch|kapitel|issue|année|jahrgang|jg|edición|edition|bulan|tahun)\b\.? ?(?:[0-9]+|[ivx]{2,})\b)|"
                     r"\b\d+ ?(?:\.|st|nd|rd|th|e|me|ère|er|ème)\s?(?:theil|teil|band|bd|vol|volume|tome|part|partie|abth\w*|abt|heft|bdchn|bändchen|kötet|díl|том|ч|série|livraison|fascicule)\b|"
                     r"\b(?:tomo|parte|tome|volume|livre|libro) (?:prim|seg|terc|quart|quint|prem|second|trois|quatr|cinqu)\w*|\b(?:primera|segunda|tercera|quarta|cuarta|first|second|third|fourth|première|seconde|deuxième|troisième|"
                     r"erster|zweiter|dritter|vierter|erste|zweite|dritte|vierte) (?:parte|part|volume|partie|band|theil|teil|abth\w*|série|series)\b|"
                     r"\btomus \w+|;\s*\[?atlas\b|\b(?:1[5-9]|20)\d\d ?[/–-] ?\d\d(?:\d\d)?\W*$|\bvolumes \d|\b(?:vol|tome|bd|band|part|tomo|том|teil|heft|parte|partie|jilid|deel|volume)\b\.? ?[ivxlc]+\b", re.I)
_SEP = re.compile(r"(?<!/)(?:\s+/(?:\s+/)*(?!/)\s*|/(?!/)\s+)")
_DANGLE = re.compile(r"[\s:;=,]*\s/[\s/]*$")
_TRIM = re.compile(r"(?:[\s:;=,]|\s\$[abc])+$")
_LEAD = re.compile(r"^[\s\[\(.,:;…*'\"“«<–—-]+")
_SENT = re.compile(r"(?<=[^\W\d_]{3})[.]\s+(?=[^\W\d_a-z])|(?<=[\])])[.]\s+(?=[^\W\d_a-z])|[.]\s*[–—-]+\s+")


_GALLICA_ROLE = re.compile(r"\b(?:Auteur|Autrice) (?:du texte|ou responsable intellectuel)\b", re.I)


class _Author:
    __slots__ = ("toks", "full", "init", "cjk", "acro", "single")

    def __init__(self, name):
        f = _fold(_GALLICA_ROLE.sub(" ", re.sub(r"\d{3}-\d\d|\d{4}-?", " ", name)))
        self.toks = _WORD.findall(f)
        self.full = {t for t in self.toks if len(t) > 1 and t not in _PART} or set(self.toks)
        self.init = {t[0] for t in self.toks}
        self.single = {t for t in self.toks if len(t) == 1}
        self.acro = "".join(t[0] for t in self.toks if t not in _PART and t not in ("pour", "for", "per", "para", "fur"))
        self.cjk = None
        if _CJK.search(f):
            parts = [t for t in self.toks if _CJK.search(t)]
            if sum(map(len, parts)) >= 2:
                self.cjk = {"".join(parts), "".join(reversed(parts))}


def _corporate(a):
    return bool(_CORPORATE & set(a.toks)) or any(t.startswith(_CORPORATE_STEM) for t in a.toks)


def _tokens(s):
    """(folded token, start, end, raw) for each word of s."""
    return [(_fold(m.group()), m.start(), m.end(), m.group()) for m in _WORD.finditer(unicodedata.normalize("NFC", s))]


def _name_at(toks, s, i, a):
    """Match author a from token i: (strong, index after the name) or (False, i)."""
    n, full, short, odd, j = len(toks), set(), 0, 0, i
    if i < n and len(toks[i][0]) >= 4 and len(a.toks) >= 4 and a.acro.startswith(toks[i][0]) and toks[i][3][:1].isupper():
        return "strong", i + 1                              # "Insee (France)": the corporate author's initials
    while j < n:
        t, st, en, raw = toks[j]
        if j > i and re.search(r"[;/(\[:&]|[.]\s*[–—-]", s[toks[j - 1][2]:st]):
            break
        if t in a.full:
            full.add(t)
        elif t in _PART and j > i or t in _HONOR:
            pass
        elif len(t) <= 4 and raw[:1].isupper() and (len(t) == 1 and t in a.init or s[en:en + 1] in ".ª’'" and any(
                x.startswith(t) for x in a.full) or t == "ma" and "maria" in a.full):
            short += 1
        elif j > i and len(t) == 1 and raw.isupper() and s[en:en + 1] == "." and short and not odd and len(a.full) >= 2:
            odd = 1
        elif raw[:1].isupper() and t[0] in a.single:        # credited as "D. M. Hawcroft", printed "David Hawcroft"
            short += 1
        elif any(len(t) >= 5 and len(x) >= 5 and (t.startswith(x[:-1]) or x.startswith(t[:-1])) and abs(len(t) - len(x)) <= 2 for x in a.full):
            full.add(t)      # case endings, one-letter spelling variants
        else:
            break
        j += 1
    while j > i and (toks[j - 1][0] in _PART or toks[j - 1][0] in _HONOR) and toks[j - 1][0] not in a.full:
        j -= 1
    big = [t for t in full if len(t) >= 3 or _CJK.search(t)]
    if len(full) >= 2 and big or big and short:
        return "strong", j
    if len(full) == 1 and big and len(a.full) == 1:
        return "strong" if len(big[0]) >= 4 else "weak", j
    if len(full) == 1 and big:
        return "weak", j
    if len(full) >= 2:
        return "strong", j
    return None, i


def _boundary(s, pos, nxt):
    """May a person's name end at pos, before token nxt?"""
    rest = s[pos:]
    if not rest.strip():
        return True
    gap = rest[:len(rest) - len(rest.lstrip())] if nxt is None else s[pos:nxt[1]]
    if re.match(r"\s*[;,(\[/&\]).…+*|–—-]", gap):
        return True
    if nxt is None:
        return not re.match(r"\s*:", gap)
    return nxt[0] in _CONN and ":" not in gap


_PARTICLE_RAW = re.compile(r"^(?:de|du|des|van|von|der|den|del|della|di|da|dos|das|do|la|le|el|al|bin|binti|ibn|ten|ter|zu|e|y|af|av|d|l)$")


def _name_chunk(c):
    ts = [m.group() for m in _WORD.finditer(c)]
    if not ts or len(ts) > 6:
        return False
    caps = [t for t in ts if t[:1].isupper()]
    return bool(caps) and all(t[:1].isupper() or _PARTICLE_RAW.match(t) for t in ts)


_SPLIT = re.compile(r"\s*[,;&]\s*|\s+(?:[Aa]nd|AND|et|[Uu]nd|y|e|i|и|та|і|[Dd]an|og|och|en|ja|ve|with|avec|con|mit)\s+")


_ABBR = {"рук", "науч", "фак", "каф", "ред", "сост", "акад", "проф", "гос", "унив", "канд", "докт", "univ", "dept", "inst", "prof", "licdo", "drs", "etc",
         "ill", "trad", "pref", "introd", "nauk", "red", "inz", "hab", "mgr", "ing", "dipl", "ter", "lic", "sta", "vda", "mag", "nat", "rer", "phil",
         "esq", "capt", "col", "rev", "hon", "gen", "lieut", "sen", "jun", "jnr", "snr", "jos", "chas", "wm", "geo", "thos", "edw", "alex", "fred",
         "benj", "robt", "saml", "chr", "joh", "fried", "wilh", "aug", "ludw", "heinr", "gust", "ant", "fco", "fdo", "mme", "mlle", "mons", "coord",
         "coords", "dir", "eds", "hrsg", "bearb", "ubers", "oprac", "tlum", "przel", "zest", "ass", "asst", "jur", "med", "theol", "dott", "arch",
         "geom", "avv", "sig", "comp", "transl", "intr", "impr", "hosp", "нац", "ун", "ин", "отв", "доц", "ст", "пер", "им", "худ", "sra", "srta", "supt"}


def _first_sentence(tail):
    """(text up to the first sentence break that is not after an abbreviation and not after a ';', the rest)."""
    semi = tail.find(";")
    for m in _SENT.finditer(tail):
        if 0 <= semi < m.start():
            break
        w = _WORD.findall(tail[:m.start()])
        if w and _fold(w[-1]) in _ABBR and not re.match(r"[.]\s*[–—-]", m.group()):
            continue
        return tail[:m.start()], tail[m.end():]
    return tail, ""


_ISBD_REST = re.compile(r"^(?:" + _OPEN_WORDS + r"|préf|pref|trad|ill|illustr|intro|avec|with|mit|con|2nd|3rd|\d+(?:st|nd|rd|th|e|ª|\.)? ?(?:ed|aufl|éd|изд)|new ed|rev\. ed|sous|under|bajo|unter|"
                        r"supervis|promotor|науч|advis|mémoire|thèse|thesis|diss)", re.I)


_LOWER_BY = re.compile(r"[^\W\d_]\S*\s+(?:\S+\s+){0,12}?(?:by|von|par|por|oleh|przez|av|door)\s+")   # "gehalten von", "done out of French by"
# in a journal title "... in Human Serum by Pyrolysis" is no statement: with nobody credited, ask for a word that makes one
_ROLE_STEM = re.compile(r"publi|trad|trans(?:l|cri)|\bedit(?!orial)|\béd|\bed\.|hrsg|herausg|compil|compuest|compos(?:ed|é|ta)|recue|recop|r[ée]dig|redac|\bescrit|écrit|written|illust|annot|arrang|adapt(?:ed|é|ad|iert)|"
                        r"\bwords\b|music|\btext|introd|pr[ée]f|prolog|report|pr[ée]c[ée]d|accompagn|\brevu|revis|\brev\.|corrig|collat|sous la|übers|bearb|gesamm|zusammen|mitgeteilt|pr[ée]sent|submit|"
                        r"pr[ée]par|\borden|levant|\bgrav|\bdess|grabad|predic|dixo|pronunci|organi[sz](?!ch)|coord|collect|select|direc|dirig|dress[ée]|gezeichn|entworf|corr?eg|aument|augment|utvalg|skrev|skriv|author|autor|\bsign|verf|отв|ред|сост|przekł|oprac|tłum|prevel|uredi", re.I)
_JOURNAL = {"article", "preprint", "review", "letter", "editorial", "erratum", "retraction", "conference-paper", "conference-abstract", "case-report"}
_PEOPLE_PLURAL = re.compile(r"(?:speakers|learners|students|teachers|children|adults|women|men|patients|authors|users|workers|companies|groups)\W*$", re.I)
_CORPORATE_STEM = ("universi", "institut", "lehrstuhl", "fakult", "facult", "studies", "exhibition", "laborat", "college", "school", "academ", "akadem")
_CORPORATE = {"team", "committee", "editorial", "redakcija", "redakcja", "redaktion", "board", "medal", "foundation", "foundatin", "medicine", "society", "publisher",
              "publishers", "publishing", "journal", "press", "staff", "office", "department", "group", "association", "editors", "authors", "collective", "company"}
_CONTENTS = re.compile(r"(?:contenant|containing|conteniendo|contenente|enthaltend|où l['’]on|dans l(?:e|a|es)quel)\b", re.I)    # a subtitle after the slash
_SOFT_OPEN = re.compile(r"^(?:von|di|av|af|door|autor\w*|author|editors?|edited|compiled|red\.|eds?\.|hrsg\.|aut\.|автор|авт\.)$", re.I)
_MID_PHRASE = re.compile(r"\s(?:in|and|or|of|y|et|und|by|with|von|for|to|e|o|ou|oder|on|from)$", re.I)
_ARABIC_BY = re.compile(r"[\s,،.:«»\"-]*(?:\b[إأا]ع\u0640*داد)?[\s:]+(?:[أا][\s.]*)?(?:م[\s.]*)?[دأ][\s.]*$")   # "إعداد د/ name": prepared by Dr
_ARABIC_TITLE = re.compile(r"(?:[\s,،.:«»\"-]*[إأا]ع\u0640*د\u0640*اد)?\s*[\s,،]د[کك]تور[ةه]?\s*$")         # "... دكتور / name"
_ARABIC_WITH = re.compile(r"\sمع(?:\s\S+){1,4}\s*$")          # "an interview with His Excellency / ...": the name finishes the title
_REVIEW_END = re.compile(r"\[(?:recenzja|rec\.?|review|book review|rezension|compte rendu|reseña|рецензия)\]\s*$", re.I)


def _unclosed(s):
    """True when s leaves a bracket open (the slash sits inside it)."""
    return any(s.count(o) > s.count(c) for o, c in ("()", "[]", "«»", "{}")) or (
        s.count("„") + s.count("“") + s.count("”")) % 2 == 1


def _credited_in(chunk, auth):
    """A credited author named strongly in chunk, after at most lower-case role words and titles."""
    ct = _tokens(chunk)
    i = 0
    while i < len(ct):
        for a in auth:
            how, j = _name_at(ct, chunk, i, a)
            if how == "strong" and _boundary(chunk, ct[j - 1][2], ct[j] if j < len(ct) else None) and (
                    j - i >= 2 or i == 0 or all(c[3][:1].islower() or c[0] in _HONOR for c in ct[:i])):
                return True
        if not (ct[i][3][:1].islower() or ct[i][0] in _HONOR or i < 2):
            return False
        i += 1
    return False


def _like(t, names):
    """t is one of names, or a spelling variant of one (Horobuła / Horubała, Brittenham / Britenham)."""
    return len(t) >= 4 and (t in names or len(t) >= 6 and any(
        abs(len(t) - len(x)) <= 2 and t[0] == x[0] and difflib.SequenceMatcher(None, t, x).ratio() >= 0.82 for x in names if len(x) >= 6))


def _parallel(kept, tail, auth):
    """The tail is the title again in another language: it repeats a credited name of the title and goes on in words
    ("Gabriela Mistral y su ropa" after "Gabriela Mistral and her Clothing")."""
    first = re.split(r"[;\[(]|//", tail)[0]
    if _fold(first).strip(" .") == _fold(kept).strip(" ."):
        return False
    credited = {t for a in auth for t in a.full if len(t) >= 4}
    tt = [t[0] for t in _tokens(first)]
    if not credited & set(tt) & set(_WORD.findall(_fold(kept))):
        return False
    more = [t for t in tt if not (t in credited or t in _PART or t in _HONOR or len(t) == 1)]
    return len(more) >= 2 and not all(_name_chunk(c) and len(_WORD.findall(c)) <= 4 for c in _SPLIT.split(first) if _WORD.search(c))


def _title_after(text, words):
    """Text goes on with a title after a name and a colon: "von Andree, ... Wächter: Allgemeine Handelscorrespondenz"."""
    text = re.split(r"[.,]?\s*[–—-]+\s+(?=[^\W\d_])", text)[0]
    for m in re.finditer(r"([^\W\d_]+)[.\])]*\s?:\s+(?=[^\W_a-zà-ÿ]\S*\s+\S)", text):
        before = re.split(r"[;\[(]", text[:m.start(1)])[-1]
        if m.group(1)[:1].isupper() and len(_WORD.findall(before)) >= words - 1 and not _ROLE_STEM.search(m.group(1)) and not _OPENER.match(m.group(1)):
            return True
    return False


def _tail_reason(tail, auth, work_type=None):
    """(why the tail is a statement of responsibility, None) or (None, why not)."""
    tail = unicodedata.normalize("NFC", tail)               # so the offsets _tokens gives fit the text they are used on
    lead = _LEAD.match(tail)
    s = tail[lead.end():] if lead else tail
    if not _WORD.search(s):
        return None, "no words"
    if _CONTENTS.match(s) or s[:1].islower() and re.search(r",? ou (?:L[ea’']s? ?|Un)[^\W\d_]", s):
        return None, "what the book holds"                  # a subtitle after the slash: "contenant l'histoire naturelle ..."
    op = _OPENER.match(s)
    soft = bool(op and _SOFT_OPEN.match(op.group().strip(" :")))
    if not op and s[:1].islower():
        op = _LOWER_BY.match(s)
        soft = True
    opener_raw = op.group().strip() if op and _WORD.search(s[op.end():]) else None
    body = s[op.end():] if opener_raw else s
    op2 = _OPENER.match(body) if opener_raw else None
    while op2 and _WORD.search(body[op2.end():]):           # "Autor: by", "edited by / the Rev."
        body = body[op2.end():]
        op2 = _OPENER.match(body)
    toks = _tokens(body)
    if not toks:
        return None, "no words"
    if _VOLUME.search(body):
        return None, "volume"
    lower = bool(s[:1].islower())
    first, rest = _first_sentence(body)
    imprint = re.search(r"[.]\s*[–—-]+\s+\S[^:]{1,60}:", body)
    credited = set().union(*[a.full for a in auth]) if auth else set()
    if rest and not imprint and not _ISBD_REST.match(rest) and len(_WORD.findall(rest)) >= 2:
        if not all(_fold(w) in credited for w in _WORD.findall(rest)) or not any(
                _fold(w) in credited for w in _WORD.findall(first)):
            return None, "second sentence"
    if _title_after(first, 2):
        return None, "a title after the names"
    pages = _PAGES.search(s) and not imprint
    named = "opener + credited" if opener_raw else "credited name"
    folded_nosp = "".join(_WORD.findall(_fold(body)))
    k = 0
    while k < len(toks) and k < 6 and toks[k][0] in _HONOR:
        k += 1
    chunks = [c for c in _SPLIT.split(first) if c and _WORD.search(c)]
    first_toks = [t[0] for t in _tokens(chunks[0])] if chunks else []
    people = set().union(*[a.full for a in auth if len(a.toks) <= 6 and not _corporate(a)]) if auth else set()
    why = None
    # 1. it opens with a credited author
    for a in auth:
        if a.cjk and any(folded_nosp.startswith(c) for c in a.cjk):
            why = named
            break
        for i in sorted({0, k}):
            if i >= len(toks):
                continue
            how, j = _name_at(toks, body, i, a)
            if how and _boundary(body, toks[j - 1][2], toks[j] if j < len(toks) else None):
                if how == "strong" or opener_raw:
                    why = named
                elif j == len(toks) or k and toks[j - 1][2] >= len(first.rstrip(" .,;")):
                    why = "credited surname, whole tail"
        if why == named:
            break
    known = {t for t in first_toks if t in credited}
    other = [t for t in first_toks if not (t in credited or t in _PART or t in _HONOR)]
    if not why and len(known) >= 2 and not _title_after(first, 1) and (not other or len(other) == 1 and max(map(len, known)) >= 4 and _name_chunk(chunks[0])) and (
            2 * sum(t[3][:1].islower() for t in _tokens(chunks[0])) <= len(first_toks)):
        why = "credited names together"                     # one person split over two author rows
    if not why and chunks and all(_name_chunk(c) for c in chunks[:6]):
        ct = [[t for t in _tokens(c) if t[0] not in _PART] or _tokens(c) for c in chunks[:6]]
        sur = [any(_like(t[0], people) for t in (c[-2:] if len(c) >= 3 else c[-1:])) for c in ct]
        if sur[0] and not re.search(r"\d|[|]", chunks[0]) and not _title_after(first, 1) and (2 <= len(first_toks) <= 4 or len(chunks) >= 2 and all(sur)):
            why = "credited surname in a name"             # "Emmanuel Kant" credited as Immanuel; "Gauthier et Deschamps"
    if not why and auth and re.match(r"(?:Insee|SSM)(?![^\W\d_])", s):
        why = named                                         # the French statistical offices, credited under their long names
    # 2. names, or role words and names, with a credited one among them
    if not why and any(_credited_in(c, auth) for c in _SPLIT.split(body)[:12] if c):
        if opener_raw and (lower or chunks and _name_chunk(chunks[0])):
            why = "opener + credited later"
        elif lower:
            why = "role words + credited"
        elif chunks and first_toks and all(_name_chunk(c) for c in chunks[:3]) and ":" not in chunks[0] and not re.search(r"\d", first) and first_toks[0] not in ("a", "an", "the") or ";" in body and re.match(r"^[^\W\d_]{2,6}\s*[,;]", s) and s[:2].isupper():
            why = "name list with a credited one"
    if not why and lower:                                   # "sacada de la que escribió el padre Miguel Venegas"
        for a in auth:
            if len(a.toks) <= 5 and not _corporate(a):
                hit = [i for i, t in enumerate(toks) if t[3][:1].isupper() and _like(t[0], a.full)]
                if len({toks[i][0] for i in hit}) >= 2 or any(
                        i and (toks[i - 1][3][:1].isupper() or toks[i - 1][0] in _HONOR) for i in hit):
                    why = "role words + credited surname"
                    break
    if why:
        if pages or why == "credited surname in a name" and re.search(r", [^\W\d_][^,]+, (?:1[5-9]|20)\d\d\W*$", first):
            return None, "pages or price"
        return why, None
    if pages or imprint and auth:
        return None, "pages or price"                       # with other people credited: the citation of a reviewed book
    # 3. an opener, with nobody credited by that name
    if opener_raw:
        person = _name_chunk(chunks[0]) and len(_WORD.findall(chunks[0])) >= 2 if chunks else False
        some = any(len(t) >= 4 and t in credited for t in first_toks)
        if (work_type in _JOURNAL or work_type == "dissertation") and not some and not _ROLE_STEM.search(opener_raw) and (
                not _OPENER.match(s) or work_type != "dissertation" and auth and (not person and not re.match(r"(?:an?|one|the authors?) [a-z]", body) or chunks and _PEOPLE_PLURAL.search(chunks[0]))):
            return None, "opener, not a name"
        if lower and (not soft or person or some):
            return "opener, not credited", None
        if not lower and (not soft and (person or re.match(r"(?:a|an|the|one|several|various|un|une|deux) [a-z]", body)) or some and person):
            return "capital opener, not credited", None
        return None, "opener, not a name"
    if not auth and chunks and all(_name_chunk(c) and 2 <= len(_WORD.findall(c)) <= 5 for c in chunks[:8]) and len(first) < 200:
        return None, "names, nobody credited"
    return None, "no name"


def _ends_with_other(kept, tail, auth):
    """kept ends with a credited author whom tail does not name ("... 森田絢子 / 木村恭子 / 永尾達也")."""
    kept = unicodedata.normalize("NFC", kept)
    kt, tt = _fold(kept), set(_WORD.findall(_fold(tail)))
    flat_k, flat_t = "".join(_WORD.findall(kt)), "".join(_WORD.findall(_fold(tail)))
    end = _WORD.findall(kt)[-4:]
    for a in auth:
        if a.cjk:
            if any(flat_k.endswith(c) and c not in flat_t for c in a.cjk):
                return True
        elif 2 <= len(a.toks) <= 4 and len(a.full) >= 2 and len(end) >= 2 and all(
                t in a.full or len(t) == 1 and t in a.init for t in end[-2:]) and len(a.full & set(end)) >= 2 and not a.full & tt:
            ks = _tokens(kept)
            i = len(ks) - 1
            while i > 0 and (ks[i - 1][0] in a.full or len(ks[i - 1][0]) == 1 and ks[i - 1][0] in a.init):
                i -= 1
            if i == 0 or not re.fullmatch(r"\s+", kept[ks[i - 1][2]:ks[i][1]]):
                return True                                 # a name of its own, not "selon Joseph Malègue"
    return False


def statement(title, authors, work_type=None):
    if not title or "/" not in title:
        return None, "no slash"
    if title.lstrip().startswith("/"):
        return None, "starts with a slash"
    cut, why = None, None
    m = _DANGLE.search(title)
    if m and _WORD.search(title[:m.start()]) and not re.search(r"\s/(?:[^\s/][^/]*|\s?[^\s/]{1,3}(?:\s[^\s/]{1,2})?)$", title[:m.start()]):
        cut, why = m.start(), "dangling slash"
    elif re.search(r"[^\W\d_]{2}/$", title) and title.count("/") == 1 and "www" not in title.lower():
        cut, why = len(title) - 1, "dangling slash, no space"
    auth = [a for a in (_Author(x) for x in (authors or []) if x) if a.toks]
    catalogue = any("uteur du texte" in x or "responsable intellectuel" in x for x in authors or [] if x)
    review = not catalogue and (work_type in ("book-review", "peer-review") or bool(_REVIEW.search(title)))
    no = None
    while True:
        cur = title[:cut] if cut is not None else title
        seps = list(_SEP.finditer(cur))
        if not seps:
            break
        sep = seps[-1]
        kept, tail = cur[:sep.start()], cur[sep.end():]
        reason, no = _tail_reason(tail, auth, work_type)
        if reason and not catalogue and work_type in _JOURNAL and reason.startswith(("credited", "name list")) and _parallel(kept, tail, auth):
            reason, no = None, "the title in another language"
        if reason and _ARABIC_WITH.search(kept):
            reason, no = None, "slash inside a phrase"
        if reason and review and not (_REVIEW_END.search(kept) and "not credited" not in reason):
            reason, no = None, "review"
        if reason and not re.match(r"\s.*\s$", sep.group(), re.S) and reason not in ("credited name", "opener + credited"):
            reason, no = None, "slash not set off"
        if reason and reason not in ("credited name", "opener + credited") and _MID_PHRASE.search(kept) or (
                reason and reason.startswith("role words") and work_type in _JOURNAL and re.search(r"(?:^|\s)[^\W\d_]$", kept)):
            reason, no = None, "slash inside a phrase"      # "Gendering in / by the Hebrew Bible", "J / psi"
        if reason and re.search(r"/su[bp]\s?\S{0,3}$", kept):
            reason, no = None, "slash inside a phrase"      # "SF/sub 6/ pressure"
        if reason and _unclosed(kept):
            reason, no = None, "inside brackets"
        if reason:
            kw = _WORD.findall(_fold(kept))
            credited = set().union(*[a.full for a in auth]) if auth else set()
            if sum(map(len, kw)) < (2 if _CJK.search(kept) else 3):
                reason, no = None, "nothing left"
            elif all(w in credited or len(w) == 1 for w in kw):
                reason, no = None, "only names left"
        if reason and why and not why.startswith("dangling") and (
                ";" in tail or _SENT.search(tail) or not (_OPENER.match(tail) or all(
                    _name_chunk(c) or _CJK.search(c) for c in _SPLIT.split(tail) if _WORD.search(c)))):
            return None, "several works"
        if not reason:
            break
        cut = sep.start()
        why = reason if why is None else why + " | " + reason
    if cut is None:
        return None, no or "no separator"
    # a second statement inside what is left is several works in one title ("A / Porter. B / Graham"): leave it whole
    kept = title[:cut]
    for sep in _SEP.finditer(kept):
        inner = unicodedata.normalize("NFC", re.split(r"\s/\s", kept[sep.end():])[0])
        it = _tokens(inner)
        if it and any(_name_at(it, inner, 0, a)[0] == "strong" for a in auth) or _OPENER.match(inner) and inner[:1].islower():
            if why.startswith("dangling slash"):
                return title[_DANGLE.search(title).start():], "dangling slash (several works)"
            return None, "several works"
    if not why.startswith("dangling"):
        kept = _ARABIC_TITLE.sub("", _ARABIC_BY.sub("", kept))
    cut = len(_TRIM.sub("", kept))
    if why in ("credited name", "name list with a credited one", "credited names together", "credited surname in a name") and _ends_with_other(title[:cut], title[cut:], auth):
        return None, "a name list that starts before the slash"
    return title[cut:], why


# ---- end of the SQL function's body (everything above, from the imports on, runs inside Unity Catalog) ----

STATEMENT_COLUMN = "title_author_statement"
STRIP_SWITCH_ON = True
BUILD_TABLE = "openalex.works.openalex_works_build"
PUBLISHED_TABLE = "openalex.works.openalex_works"
CURATED_FIELDS_TABLE = "openalex.works.work_curated_fields"
DECISIONS_TABLE = "openalex.works.title_author_statement_decisions"
TONIGHT_TABLE = "openalex.works.title_author_statement_tonight"
FUNCTION = "openalex.common.title_author_statement"
IUCN_DOI = "https://doi.org/10.2305/iucn.%.rlts.%"
IUCN_ASSESSORS = r"(\s*:(?:\s+[^:]*)?)$"  # from the last colon: "Oncorhynchus nerka (FRASER RIVER, LOWER: Harrison River (late)): Rand, P.S."
ENRICHED_NOTEBOOK = "notebooks/end2end/CreateWorksEnriched.ipynb"
COLUMN_CELL = "-- oxjob #3359: openalex_works_base does not carry title_author_statement"
STRIP_CELL = "-- oxjob #3359: the library catalogue's author statement a work's served title drops."
_GENERATED = """-- GENERATED from libraries/dlt_utils/openalex/dlt/author_statement.py: edit the module, then regenerate with its
-- write_enriched_cells() (python3, from libraries/dlt_utils). A test fails when this cell and the module differ."""


def column_cell_sql(build_table=BUILD_TABLE):
    """The CreateWorksEnriched cell that adds the column to tonight's build (runs whatever the switch says)."""
    return f"""{COLUMN_CELL}, so it is added to the build here
-- (appended last, after #2788's ai_disclosure) and stays NULL on every work whose served title is its whole title.
{_GENERATED}
ALTER TABLE {build_table} ADD COLUMNS (
  {STATEMENT_COLUMN} STRING COMMENT 'oxjob #3359: the end of the title the served title drops, a library catalogue''s author statement or dangling slash (internal, not an API field), NULL when none, title keeps it.'
)"""


def _rule_body():
    """The rule's source, from the imports to the marker above, as the SQL function runs it."""
    from pathlib import Path
    src = Path(__file__).read_text(encoding="utf-8")
    body = src.split('"""', 2)[2].split("\n\n# ---- end of the SQL function's body", 1)[0].strip("\n")
    if "$$" in body:
        raise ValueError("the rule's source holds $$, which ends the SQL function's body")
    # The notebook runner splits a cell at every semicolon, even inside $$ (scripts/check_notebook_sql_dollar.py): written
    # as \\x3b, which a Python string and a regex both read as a semicolon.
    return body.replace(";", "\\x3b")


def rule_version():
    """A fingerprint of the rule's source: any change to it asks every stored answer again, once."""
    import hashlib
    return hashlib.sha256(_rule_body().encode("utf-8")).hexdigest()[:12]


def function_sql(function=FUNCTION):
    """CREATE FUNCTION for the rule. Its body runs on every call, so the rule is built once per worker and kept in a global
    (35 ms a row without that, 0.1 ms with it), under its version: a warm worker never answers with an older rule. An
    error on one title keeps that title whole and says so in `why`; it never stops the night."""
    import textwrap
    return f"""CREATE OR REPLACE FUNCTION {function}(title STRING, authors ARRAY<STRING>, work_type STRING)
RETURNS STRUCT<suffix: STRING, why: STRING>
LANGUAGE PYTHON
DETERMINISTIC
COMMENT 'oxjob #3359: the end of a title that is a library catalogue''s author statement or dangling slash (suffix), and why. A NULL suffix = the title stays whole. Source: openalex-walden libraries/dlt_utils/openalex/dlt/author_statement.py'
AS $$
global _author_statement
try:
    _ready = _author_statement[0] == "{rule_version()}"
except NameError:
    _ready = False
if not _ready:
    def _make():
{textwrap.indent(_rule_body(), " " * 8)}
        return statement
    _author_statement = ("{rule_version()}", _make())
try:
    _r = _author_statement[1](title, list(authors) if authors is not None else [], work_type)
except Exception as _e:
    _r = (None, "error: " + type(_e).__name__)
return {{"suffix": _r[0], "why": _r[1]}}
$$"""


def iucn_assessors_sql(build_table=BUILD_TABLE, curated_table=CURATED_FIELDS_TABLE):
    """SELECT (id, suffix): the assessors at the end of each IUCN Red List account's title, one row a work, curated titles left
    out. What is left must close its brackets: a title deposited clean ("... (FRASER RIVER, LOWER: Harrison River (late))") stays."""
    pattern = IUCN_ASSESSORS.replace("\\", "\\\\")
    return f"""SELECT id, suffix
    FROM (
      SELECT w.id, w.title, regexp_extract(w.title, '{pattern}', 1) AS suffix
      FROM {build_table} w
      LEFT ANTI JOIN (SELECT DISTINCT work_id FROM {curated_table} WHERE title IS NOT NULL) c ON c.work_id = w.id
      WHERE w.doi LIKE '{IUCN_DOI}' AND w.title_abstract_number IS NULL AND w.title RLIKE '[a-z].*{pattern}'
    )
    WHERE regexp_count(left(title, length(title) - length(suffix)), '[(]') = regexp_count(left(title, length(title) - length(suffix)), '[)]')
    QUALIFY row_number() OVER (PARTITION BY id ORDER BY title) = 1"""


def strip_cell_sql(switch_on=None, build_table=BUILD_TABLE, published_table=PUBLISHED_TABLE, decisions_table=DECISIONS_TABLE,
                   tonight_table=TONIGHT_TABLE, curated_table=CURATED_FIELDS_TABLE, function=FUNCTION):
    """The CreateWorksEnriched cell that sets the column, after title_abstract_number's and before the content hash's."""
    on = STRIP_SWITCH_ON if switch_on is None else switch_on
    col = STATEMENT_COLUMN
    header = f"""{STRIP_CELL}
{_GENERATED}
-- Rule {rule_version()}, switch STRIP_SWITCH_ON = {on}. "The stars / by Edgar Morin" is served "The stars". `title` keeps the
-- whole line, so every key, matcher, topic and model input reads the title as deposited. sync_works, BuildLakebaseWorksDocs
-- and export_works serve the title without it (abstract_number.display_title_sql). The content hash below reads the column
-- when set, so a work re-stamps when its statement starts, changes or stops."""
    if not on:
        return header + f"""
-- Switched off: this cell changes nothing and {col} stays NULL on every work.
SELECT 'title author statement: switched off (author_statement.STRIP_SWITCH_ON), {col} stays NULL' AS title_author_statement"""
    schema, table = published_table.split(".")[1:]
    curated = f"(SELECT DISTINCT work_id FROM {curated_table} WHERE title IS NOT NULL)"
    return header + f"""
-- (1) the rule, as a Python SQL function (in its body, \\x3b stands for a semicolon). (2) tonight's titles with a set-off or
-- final slash (~3.5M), without curated titles and titles that already drop an abstract number (so no title loses both ends).
-- (3) the rule's answer for those that are new or changed (title, byline names, type, or the rule itself). All answers stay
-- in {decisions_table} (suffix NULL = keep the title whole), with the reason, for audits.
-- (4) the answers go onto the build, with the assessors that IUCN Red List accounts carry in their title ("Lutra lutra: Loy, A.,
-- Kranz, A. & ..." is served "Lutra lutra", as IUCN's own page prints it). Those DOIs are left out of (2): one suffix a work.
-- Any error: last night's values are kept where title and type are unchanged, and the night publishes as usual.
-- The nightly run owns the function and the tables. Never create them by hand: its CREATE OR REPLACE would then be refused.
BEGIN
  DECLARE EXIT HANDLER FOR SQLEXCEPTION
  BEGIN
    DECLARE EXIT HANDLER FOR SQLEXCEPTION
      SELECT 'title author statement: the cut and its fallback both failed, no {col} tonight' AS title_author_statement;
    IF (SELECT count(*) FROM openalex.information_schema.columns WHERE table_schema = '{schema}' AND table_name = '{table}' AND column_name = '{col}') > 0 THEN
      MERGE INTO {build_table} AS t
      USING (
        SELECT w.id, w.title, w.type, w.{col}
        FROM {published_table} w
        LEFT ANTI JOIN {curated} c ON c.work_id = w.id
        -- only this cell's own answers come back (its stored decision, or an IUCN account): oxjob #3767's parallel-title
        -- suffixes share the column and are rebuilt each night by their own cell, so a revert or an error there never
        -- returns them here without their second title in alternate_titles (desk's outside review, 20 Dec 2026)
        LEFT JOIN {decisions_table} d ON d.work_id = w.id AND d.suffix = w.{col}
        WHERE w.{col} IS NOT NULL AND (d.work_id IS NOT NULL OR coalesce(w.doi LIKE '{IUCN_DOI}', false))
      ) AS p
      ON t.id = p.id
      WHEN MATCHED AND t.title = p.title AND t.type <=> p.type AND t.title_abstract_number IS NULL
        THEN UPDATE SET t.{col} = p.{col};
    END IF;
    SELECT 'title author statement failed, last night''s {col} kept' AS title_author_statement;
  END;
  {function_sql(function)};
  CREATE TABLE IF NOT EXISTS {decisions_table} (
    work_id BIGINT NOT NULL,
    inputs_hash BIGINT NOT NULL COMMENT 'xxhash64 of the rule version, title, type and byline names the answer was given for',
    suffix STRING COMMENT 'the end of the title to drop, with its slash. NULL = the title stays whole',
    why STRING COMMENT 'the rule''s reason, for the cut or for keeping the title. error: ... = the rule failed on this title',
    decided_at TIMESTAMP
  ) COMMENT 'oxjob #3359: the rule''s answer for every title with a set-off or final slash. Written by CreateWorksEnriched, safe to drop (the next run asks again).';
  CREATE OR REPLACE TABLE {tonight_table} AS
  SELECT id, title, type, authors,
    xxhash64('{rule_version()}', title, coalesce(type, ''), coalesce(to_json(authors), '')) AS inputs_hash
  FROM (
    SELECT w.id, w.title, w.type, transform(w.authorships, a -> coalesce(a.raw_author_name, a.author.display_name)) AS authors
    FROM {build_table} w
    LEFT ANTI JOIN {curated} c ON c.work_id = w.id
    WHERE contains(w.title, '/') AND w.title RLIKE '\\\\s/|/\\\\s|/\\\\W*$' AND w.title_abstract_number IS NULL
      AND NOT coalesce(w.doi LIKE '{IUCN_DOI}', false)
  )
  QUALIFY row_number() OVER (PARTITION BY id ORDER BY title, type) = 1;
  MERGE INTO {decisions_table} AS t
  USING (
    SELECT id, inputs_hash, r.suffix AS suffix, r.why AS why
    FROM (
      SELECT n.id, n.inputs_hash, {function}(n.title, n.authors, n.type) AS r
      FROM {tonight_table} n
      LEFT ANTI JOIN {decisions_table} d ON d.work_id = n.id AND d.inputs_hash = n.inputs_hash
    )
  ) AS s
  ON t.work_id = s.id
  WHEN MATCHED THEN UPDATE SET t.inputs_hash = s.inputs_hash, t.suffix = s.suffix, t.why = s.why, t.decided_at = current_timestamp()
  WHEN NOT MATCHED THEN INSERT (work_id, inputs_hash, suffix, why, decided_at) VALUES (s.id, s.inputs_hash, s.suffix, s.why, current_timestamp());
  MERGE INTO {build_table} AS t
  USING (
    SELECT id, suffix FROM (
    SELECT n.id, d.suffix
    FROM {tonight_table} n
    JOIN {decisions_table} d ON d.work_id = n.id AND d.inputs_hash = n.inputs_hash
    WHERE d.suffix IS NOT NULL
    UNION ALL
    {iucn_assessors_sql(build_table, curated_table)}
    ) QUALIFY row_number() OVER (PARTITION BY id ORDER BY suffix) = 1
  ) AS s
  ON t.id = s.id
  WHEN MATCHED THEN UPDATE SET t.{col} = s.suffix;
END"""


def _enriched_notebook_path():
    from pathlib import Path
    return Path(__file__).resolve().parents[4] / ENRICHED_NOTEBOOK


def _cells():
    return {COLUMN_CELL: column_cell_sql(), STRIP_CELL: strip_cell_sql()}


def enriched_cells_in_notebook(path=None):
    """{marker: source text} of the two cells as CreateWorksEnriched.ipynb holds them."""
    import json
    nb = json.loads((path or _enriched_notebook_path()).read_text(encoding="utf-8"))
    sources = ["".join(c["source"]) for c in nb["cells"]]
    return {k: next((s for s in sources if s.startswith(k)), None) for k in _cells()}


def write_enriched_cells(path=None):
    """Rewrite the two cells in CreateWorksEnriched.ipynb from the module (keeps every other cell byte for byte)."""
    import json
    path = path or _enriched_notebook_path()
    nb = json.loads(path.read_text(encoding="utf-8"))
    found = set()
    for cell in nb["cells"]:
        src = "".join(cell["source"])
        for key, new in _cells().items():
            if src.startswith(key):
                cell["source"] = new if isinstance(cell["source"], str) else new.splitlines(keepends=True)
                found.add(key)
    if len(found) != 2:
        raise ValueError(f"expected the two #3359 cells in {path}, found {len(found)}")
    path.write_text(json.dumps(nb, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
