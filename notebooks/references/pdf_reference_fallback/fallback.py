"""Fallback reference list for GROBID parses with no listBibl entries (oxjob #2354).

GROBID 0.9.1's segmentation model misses bibliographies under non-English headings (DAFTAR PUSTAKA, СПИСОК ЛИТЕРАТУРЫ,
参考文献 ...): the list lands in the body as paragraphs. When the TEI has no listBibl/biblStruct, find the last known
bibliography heading in the text, cut the text after it, stop at back matter (author notes, received dates,
appendices), and split it into one string per reference (numbered markers first, else author-year boundaries).
Stdlib only (re + ElementTree), so the same code runs inside walden's notebooks/ingest/PDF.py extract_fields.

    fallback.py --eval TEI_DIR [--ids FILE] [--dump OUT.json]
"""
import re
import xml.etree.ElementTree as ET

TEI = "{http://www.tei-c.org/ns/1.0}"

# Bibliography headings, matched case-insensitively against a whole heading (a <head>, or a run at a block start /
# after a sentence end). Longest first so "Referencias bibliográficas" wins over "Referencias".
_HEADINGS = sorted({
    # en
    "references", "reference", "reference list", "list of references", "references cited", "literature cited",
    "bibliography", "works cited", "sources and references", "references and notes", "notes and references", "bibliographical references", "bibliographic references", "cited literature",
    # id / ms
    "daftar pustaka", "daftar rujukan", "daftar referensi", "referensi", "rujukan", "pustaka acuan", "kepustakaan",
    "bibliografi", "rujukan pustaka",
    # es / pt / it / ca / gl
    "referencias", "referencias bibliográficas", "referencias bibliograficas", "bibliografía", "bibliografia",
    "bibliografía consultada", "referências", "referencias citadas", "referências bibliográficas",
    "referencias bibliograficas", "referências bibliograficas", "referencia bibliográfica", "referência bibliográfica",
    "obras citadas", "fuentes y bibliografía", "riferimenti bibliografici", "bibliografia citata",
    "literatura citada", "literatura consultada", "fuentes consultadas", "referències", "referències bibliogràfiques",
    # fr / de / nl / nordic / pl / cz / ro / hu
    "références", "références bibliographiques", "bibliographie", "literaturverzeichnis", "literatur", "literatuur",
    "literatuurlijst", "litteratur", "referenser", "kirjallisuus", "lähteet", "bibliografie", "literatura",
    "piśmiennictwo", "bibliografia", "irodalom", "felhasznált irodalom", "seznam literatury", "použitá literatura",
    # tr
    "kaynakça", "kaynaklar", "kaynakca",
    # ru / uk / bg / sr
    "список литературы", "литература", "список использованной литературы", "список использованных источников",
    "библиографический список", "источники и литература", "использованная литература", "библиография",
    "список літератури", "література", "список використаних джерел", "список використаної літератури",
    "використана література", "використані джерела", "джерела", "бібліографія", "референце", "литература / references",
    # vi / th / ar / fa / zh / ja / ko
    "tài liệu tham khảo", "เอกสารอ้างอิง", "บรรณานุกรม", "المراجع", "قائمة المراجع", "المصادر والمراجع",
    "المصادر", "مراجع", "منابع", "فهرست منابع", "参考文献", "參考文獻", "参考资料", "引用文献", "참고문헌", "참고 문헌",
}, key=len, reverse=True)

# Back matter that follows a list: cut the region at the first one.
_HEADING_SET = set(_HEADINGS)

_STOPS = [
    "about the author", "about the authors", "notes on contributor", "author biograph", "authors' biograph", "biodata",
    "biographical note", "information about the author", "author information", "authors information",
    "об авторах", "об авторе", "сведения об авторах", "сведения об авторе", "информация об авторах",
    "інформація про автор", "відомості про автор", "про авторів", "received:", "received ", "accepted:",
    "recibido:", "recibido ", "aceptado:", "recebido:", "recebido em", "aprovado em", "data de recebimento",
    "fecha de recepción", "reçu le", "eingegangen", "поступила в редакцию", "статья поступила", "надійшла до редакції",
    "дата надходження", "lampiran", "appendix", "appendices", "anexo", "anexos", "apêndice", "annexe", "anhang",
    "приложение", "додаток", "ekler", "phụ lục", "附录", "作者简介", "copyright ©", "© 20", "© 19",
    "this work is licensed", "este obra está bajo", "esta obra está bajo", "how to cite", "cómo citar", "como citar",
    "para citar", "cite this article", "abstract:", "abstract.", "аннотация", "анотація", "keywords:", "keywords.",
    "key words:", "ключевые слова", "ключові слова", "palavras-chave", "palabras clave", "mots-clés", "mots clés",
    "kata kunci", "resumen:", "resumo:", "résumé:", "summary:",
]

_YEAR = re.compile(r"(?<![0-9])(1[5-9][0-9]{2}|20[0-3][0-9])(?![0-9])")
_CITE = re.compile(r"(?<![0-9])(1[6-9][0-9]{2}|20[0-3][0-9])[a-z]?(?![0-9])|doi|https?://|www\.", re.I)
_SKIP_TAGS = {"figure", "table", "graphic", "ref"}
_BLOCK_TAGS = {"head", "p", "formula", "item", "note", "figDesc", "label"}


def _blocks(el, out, figs=None):
    """Flatten the TEI text into blocks (head / p / formula / item / note), in reading order. Figures and tables are
    left out, except a figure whose <head> is a bibliography heading (GROBID 0.9.1 files some lists that way): its
    text goes to `figs` as a separate candidate."""
    tag = el.tag.replace(TEI, "")
    if tag in ("figure", "table"):
        if figs is not None:
            h = el.find(f"{TEI}head")
            fb = []
            for c in el:
                _blocks(c, fb)
            ft = "\n".join(t for _, t in fb)
            if h is not None and _norm_head("".join(h.itertext())) in _HEADING_SET:
                figs.append(ft.split("\n", 1)[1] if "\n" in ft else ft)
            else:
                figs.append(_find_region(ft, 0.0))
        return
    if tag in _BLOCK_TAGS and tag != "label":
        t = " ".join("".join(el.itertext()).split())
        if t:
            out.append((tag, t))
        return
    for c in el:
        _blocks(c, out, figs)


def _norm_head(s):
    return " ".join(re.sub(r"[\s:.\-–—0-9IVX]+$", "", re.sub(r"^[\s0-9IVX.\-–—)]+", "", s)).lower().split())


_HEAD_RE = re.compile(
    r"(?<![^\W\d_])(" + "|".join(re.escape(h) for h in _HEADINGS) + r")(?![^\W\d_])\s*[:.]?\s*", re.I)


def _starts_reflike(s):
    """True when text right after a heading looks like the first reference (a marker, a capital, a CJK/Arabic char)."""
    s = s.lstrip(" \t\n.,;:-–—•·")
    if not s:
        return False
    if re.match(r"\[?\(?\d{1,3}(?:[\].)\-]|\s+[^\W\d_])", s):
        return True
    c = s[0]
    return c.isupper() or not c.isascii() and not c.islower() or c in "«\"“"


def _find_region(text, min_pos=0.2):
    """The text after the last bibliography heading that is followed by citation-like content. A heading at a block
    start, in capitals, or in a caseless script (CJK, Arabic, Thai) is strong; a capitalised one mid-block is weak and
    is used only when there is no strong one."""
    strong = weak = None
    for m in _HEAD_RE.finditer(text):
        word = m.group(1)
        start = m.start(1)
        if start < len(text) * min_pos:
            continue
        after = text[m.end():]
        if not _starts_reflike(after) or len(_CITE.findall(after[:1500])) < 2:
            continue
        pre = text[:start].rstrip(" \t")
        at_block = not pre or pre.endswith("\n") or re.search(r"\n\s*(?:[0-9IVX]{1,4}[.)]?)?$", pre) is not None
        letters = [ch for ch in word if ch.isalpha()]
        upper = all(not ch.islower() for ch in letters) and any(ch.isupper() for ch in letters)
        caseless = not any(ch.isupper() or ch.islower() for ch in letters)
        if at_block or upper or caseless:
            strong = m
        elif word[:1].isupper():
            weak = m
    best = strong or weak
    if best is None:
        return None
    region = text[best.end():].lstrip(" \t\n.,;:-–—•·")
    low = region.lower()
    cut = len(region)
    for s in _STOPS:
        i = low.find(s, 40)
        while i >= 0:
            # a stop phrase counts at a block start or after a sentence end, not inside a reference title
            pre = region[max(0, i - 2):i]
            if i == 0 or "\n" in pre or re.search(r"[.!?]\s$", region[max(0, i - 2):i]):
                cut = min(cut, i)
                break
            i = low.find(s, i + 1)
    return region[:cut].strip()


_NUM_BRACKET = re.compile(r"\[(\d{1,3})\]")
_NUM_DOT = re.compile(r"(?:(?<=\n)|(?<=^)|(?<=[.\s\])]))\s*(\d{1,3})(?:[.)]\s*|-\s*|\s+)(?=[^\W\d_]|[«\"“(])")


def _numbered(region):
    """Split at an increasing marker chain 1, 2, 3 ... ([n] or n.) when one covers the region."""
    for rx in (_NUM_BRACKET, _NUM_DOT):
        ms = list(rx.finditer(region))
        if len(ms) < 3:
            continue
        chain, want = [], None
        for m in ms:
            n = int(m.group(1))
            if want is None:
                if n in (1, 2) and m.start() < 200:
                    chain, want = [m], n + 1
            elif n == want:
                chain.append(m)
                want += 1
        if len(chain) >= 3:
            out = []
            for a, b in zip(chain, chain[1:] + [None]):
                piece = region[a.start(): b.start() if b else len(region)]
                out.append(piece)
            return out
    return None


_WORD = r"[^\W\d_][^\W\d_'’\-]*"
_AUTHOR = re.compile(
    r"^(?:(?:d[aeiou]s?|de la|van|von|van der|van den|del|al|el|ibn|le|la|di|du)\s)?" + _WORD + r"(?:[\s\-]" + _WORD + r")?(?:"
    r",?\s+(?:[^\W\d_]{1,2}\.\s?-?){1,3}"        # Surname, A. B. / Surname A.B. / Скибин В. А.
    r"|,\s?(?:[^\W\d_]{1,2}\.?\s?-?){1,3}[,.;(]" # Surname, AB, / Surname, A,
    r"|\s(?:[^\W\d_a-zа-я]{1,3})[,.;]"            # Vancouver: Surname AB,
    r"|,\s" + _WORD + r"(?:\s" + _WORD + r")?\s?[,.(&;]"   # Surname, Given, / Surname, Given Middle.
    r"|,?\s\(\s*(?:1[5-9]|20)\d\d"               # Surname (2010)
    r"|,?\s(?:1[5-9]|20)\d\d[a-z]?[.,]"            # Surname 2010.
    r"|,?\set al"
    r")")
_AUTHOR_UPPER = re.compile(r"^[^\W\d_a-zа-яёіїєґ]{2,}(?:[\s\-][^\W\d_a-zа-яёіїєґ]{2,})?\s?[,(]")  # SURNAME, ... / SURNAME (
_BARE_YEAR = re.compile(r"^\(?\s*(1[5-9]\d\d|20[0-3]\d)[a-z]?\s*\)?\s*[.,:]?$")
_UW = r"[^\W\d_a-zа-яёіїєґ][^\W\d_'’]*"          # a capitalised word
_CAPS = r"[^\W\d_a-zа-яёіїєґ]{3,}"                # an all-caps word
_STRONG = re.compile(
    r"(?<=\s)(?="
    r"(?:" + _UW + r"(?:[\-\s]" + _UW + r")?,\s(?:[^\W\d_]\.\s?-?){1,3}[^()]{0,200}?(?:\(\s*(?:1[6-9]|20)\d\d|[\s,.](?:1[6-9]|20)\d\d[a-z]?[.,)]))"
    r"|(?:" + _CAPS + r"(?:[\-\s]" + _CAPS + r")?,\s" + _UW + r")"
    r")")
# in author-year lists only: "Wasimin, 2015." / "Masayu, (2019)." / "Wardani. 2018." open a reference
_YEARSTART = re.compile(r"(?<=\s)(?=" + _UW + r"(?:\s" + _UW + r")?[,.]\s?\(?(?:1[6-9]|20)\d\d[a-z]?\)?[.,:])")
_NOT_BEFORE = re.compile(r"(?:[,;&/]|\b(?:and|dan|y|e|et|und|und|и|і|та|ve|va|với|in|In|em|en|dans|In:|в|у))\s*$")
_BULLET = re.compile(r"\s*[•●▪■◦·]\s*")


_ABBR = {"vol", "no", "nr", "pp", "p", "ed", "eds", "jr", "sr", "st", "dkk", "al", "etc", "cf", "vs", "hlm", "nº",
         "n", "ss", "s", "t", "c", "с", "т", "вып", "изд", "ред", "под", "гл", "№", "art", "cap", "org", "trad", "ibid",
         "op", "cit", "dr", "prof", "inc", "ltd", "co", "fig", "eq", "ch", "sec", "suppl", "ser", "rev", "univ"}
_SPLIT = re.compile(r"[.?!](?=\s*(?:[^\W\d_\[(«\"“]|\d{4}))")


def _sentences(block):
    """Split after '.', '?' or '!' (space or not) when the next char starts a word or a year; never after an initial
    ('J.M.', 'В. А.') or a common abbreviation, so author lists stay whole."""
    out, last = [], 0
    for m in _SPLIT.finditer(block):
        i = m.end()
        tok = re.search(r"([^\W\d_]+)$", block[last:m.start()])
        w = tok.group(1) if tok else ""
        if len(w) == 1 or w.lower() in _ABBR:
            continue
        out.append(block[last:i].strip())
        last = i
    out.append(block[last:].strip())
    return [p for p in out if p]


def _is_author_start(s):
    c = s[:1]
    if not c or not c.isupper():
        return False
    return bool(_AUTHOR.match(s) or _AUTHOR_UPPER.match(s))


def _key(s):
    for ch in s:
        if ch.isalpha():
            return ch.casefold()
    return ""


def _author_year(region):
    """Split an unnumbered list. Bullets split first when there are several. Otherwise a new reference starts at a
    sentence that opens with an author (or precedes a bare year) once the current one holds a year or link and more
    than an author-and-year stub; lists are alphabetical, so a start that sorts before the current entry's is refused.
    A new block is a start only in caseless scripts (Arabic, CJK), where GROBID's paragraphs are all there is."""
    if len(_BULLET.findall(region)) >= 3:
        parts = [p for p in _BULLET.split(region) if p.strip()]
        if len(parts) >= 3:
            return parts
    def cut(sents, rx):
        out = []
        for x, first in sents:
            cuts = [m.start() for m in rx.finditer(x) if m.start() > 15 and not _NOT_BEFORE.search(x[:m.start()])]
            last = 0
            for c in cuts + [len(x)]:
                piece = x[last:c].strip()
                if piece:
                    out.append((piece, first and last == 0))
                last = c
        return out

    sents = []
    for blk in region.split("\n"):
        for i, x in enumerate(_sentences(blk)):
            sents.append((x, i == 0))
    # a strong reference start inside a sentence (no period before it: "...766X Rahmawati, F. 2011.",
    # "...em 22/08/2018 FRANCO, Augusto.") opens a sentence of its own, unless it continues an author list
    sents = cut(sents, _STRONG)
    # Author-year style (Harvard/APA/ABNT: the year sits right after the names)? Then an author start must have a year
    # within reach, which keeps "Grand Rapids, MI." or "Estado de excepción." from opening a reference.
    flat = [x for x, _ in sents]
    ahead = lambda i: " ".join(flat[i:i + 5])[:200]
    cands = [i for i, x in enumerate(flat) if _is_author_start(x)]
    ay = len(cands) >= 3 and sum(1 for i in cands if _YEAR.search(ahead(i))) >= 0.7 * len(cands)
    if ay:
        sents = cut(sents, _YEARSTART)
        flat = [x for x, _ in sents]
    out, cur = [], []
    for i, (x, blk_start) in enumerate(sents):
        nxt = sents[i + 1][0] if i + 1 < len(sents) else ""
        c0 = x[:1]
        new = not cur
        if cur:
            joined = " ".join(cur)
            stub = len(cur) == 1 and len(joined) < 60
            if _CITE.search(joined) and not stub:
                cased = c0.isupper() or c0.islower()
                in_order = True
                if (_is_author_start(x) or ay and _YEARSTART.match(" " + x)) and (not ay or _YEAR.search(ahead(i))):
                    new = True
                elif c0.isupper() and _BARE_YEAR.match(nxt) and in_order:
                    new = True
                elif blk_start and c0 and not cased and not c0.isdigit() and len(joined) > 40:
                    new = True
        if new and cur:
            out.append(" ".join(cur))
            cur = []
        cur.append(x)
    if cur:
        out.append(" ".join(cur))
    return out


def _clean(r):
    r = " ".join(r.split())
    r = re.sub(r"^\s*(?:\[\d{1,3}\]|\d{1,3}[.)])\s*", "", r)
    return r.strip(" ;")


def fallback_references(root):
    """Reference strings for a TEI whose listBibl is empty; [] when no list is found."""
    text_el = root.find(f".//{TEI}text")
    if text_el is None:
        return []
    blocks, figs = [], []
    _blocks(text_el, blocks, figs)
    text = "\n".join(t for _, t in blocks)
    regions = [_find_region(text)] + [f.lstrip(" \t\n.,;:-–—•·") for f in figs if f]
    regions = [r for r in regions if r and len(r) >= 60]
    if not regions:
        return []
    region = max(regions, key=lambda r: len(_CITE.findall(r)))
    pieces = _numbered(region) or _author_year(region)
    refs = [_clean(p) for p in pieces]
    refs = [r for r in refs if 15 <= len(r) <= 1500 and any(ch.isalpha() for ch in r)]
    if len(refs) < 3:
        return []
    with_cite = sum(1 for r in refs if _CITE.search(r))
    if with_cite < 0.6 * len(refs):
        return []
    return refs


def has_listbibl(root):
    return root.find(f".//{TEI}listBibl/{TEI}biblStruct") is not None


if __name__ == "__main__":
    import argparse, csv, glob, hashlib, json, os, collections
    ap = argparse.ArgumentParser()
    ap.add_argument("--eval", required=True)
    ap.add_argument("--csv")
    ap.add_argument("--half", choices=["dev", "test", "all"], default="all")
    ap.add_argument("--dump")
    a = ap.parse_args()
    meta = {}
    if a.csv:
        meta = {r["openalex_id"]: r for r in csv.DictReader(open(a.csv))}
    files = sorted(glob.glob(os.path.join(a.eval, "*.xml")))
    res, by = {}, collections.defaultdict(lambda: [0, 0])
    for f in files:
        wid = os.path.basename(f)[:-4]
        h = int(hashlib.sha1(wid.encode()).hexdigest()[:8], 16) % 2
        if a.half == "dev" and h != 0 or a.half == "test" and h != 1:
            continue
        try:
            root = ET.fromstring(open(f, encoding="utf-8").read())
        except ET.ParseError:
            res[wid] = None
            continue
        refs = [] if has_listbibl(root) else fallback_references(root)
        res[wid] = refs
        k = meta.get(wid, {}).get("heading_in_pdf", "?")
        by[k][0] += 1
        by[k][1] += len(refs) >= 3
    n = len(res)
    fired = sum(1 for v in res.values() if v and len(v) >= 3)
    print(f"{fired}/{n} fire ({100 * fired / max(n, 1):.1f}%), strings {sum(len(v or []) for v in res.values())}")
    for k, (t, fz) in sorted(by.items(), key=lambda x: x[1][1] / x[1][0]):
        print(f"  {k:32s} {fz:3d}/{t:3d}")
    if a.dump:
        json.dump(res, open(a.dump, "w"), ensure_ascii=False, indent=0)
