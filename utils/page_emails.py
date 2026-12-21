"""oxjob #3157 source 6: the author emails a stored ScienceDirect, Atypon, Silverchair, Frontiers or MDPI landing page
prints, each tied to one seat of the work's own byline. Pure Python (regex; lxml through BeautifulSoup only when a
plausible address is left), so the Databricks reader (notebooks/authors/SeatEmailsPages.py) and the local tests run the
same code.

read(html_bytes, names) -> {"platform", "n_cands", "ties": [{"pos", "email", "how", ["ctx"]}]}
`names` is the work's raw author names in seat order; `pos` is the 0-based index into it.

Rules (blind draw of 100 new ties, 12 Dec 2026: 97 right; the `sd` rule is stricter since):
- sd: ScienceDirect's page data holds each author as one JSON object; an address inside it (not in an affiliation or a
  note beside it) ties by family name + first initial, unless the given names differ or its local part names another author.
- cf / mailto / text (Atypon, Silverchair): an address in the page body, only inside an author-like block (class or id
  names author, contrib, byline, corresp ...). Names are looked for in the block's text without its addresses. `_own`:
  the smallest block that names any byline author names exactly one, and the local part names nobody else; `_local`: the
  block names several and the local part names exactly one of them; `_named`: the block names one author but the local
  part names exactly one other byline author, who gets it.
- frontiers (oxjob #3620): the article's "*Correspondence:" line, "Name, address; Name, address" (older pages encode each
  address in base64, newer ones link it); the name before each address ties by family name + first initial, unless the
  text before the address names another author or its local part names another author.
- mdpi (oxjob #3620): an author's envelope link in the byline holds their own address (plain or Cloudflare-encoded) on
  some pages; it ties to that author by family name + first initial, unless its local part names another author. Most
  links hold only a token MDPI's server answers after a captcha: never read.
- A local part names an author when the family name is one of its parts or sits at one of its ends and what is left
  starts with an initial of the given names ("alice" never names Ali).
- Role mailboxes never tie; an address that would tie to two seats of the work ties to none.
"""
import base64
import html as html_lib
import json
import re
import unicodedata
import zlib
from urllib.parse import unquote

VERSION = "pages-v4"
MAX_GZ, MAX_HTML = 5_000_000, 8_000_000   # bytes; a larger page is an error row, never parsed
ADDR = re.compile(r"[A-Za-z0-9][\w.+-]{0,63}@[A-Za-z0-9](?:[A-Za-z0-9-]{0,62}\.)+[A-Za-z]{2,24}\b", re.A)
_ROLE = re.compile(
    r"^(?:info|information|editor|editors|editorial|editorialoffice|edit|editing|eic|chiefeditor|journal|journals|"
    r"office|admin|administrator|administracion|support|help|helpdesk|contact|contacto|contactus|permissions?|"
    r"rights|copyright|webmaster|web|noreply|no-reply|donotreply|do-not-reply|subscriptions?|subscribe|sales|"
    r"marketing|press|media|news|newsletter|library|biblioteca|service|services|customerservice|cs|enquiries|"
    r"inquiries|enquiry|inquiry|submissions?|submit|secretary|secretaria|secretariat|sekretariat|redaccion|"
    r"redakcja|redaktion|redazione|revista|revistas|rivista|jurnal|ojs|publish|publishing|publisher|publications?|"
    r"abuse|privacy|dpo|gdpr|feedback|orders?|reprints?|ads|advertising|mail|email|hello|team|production|review|"
    r"reviews|reviewers?|peerreview|board|desk|postmaster|hostmaster|admissions|membership|members|conference|"
    r"congress|events?|registration|office\.\w+|general|director|direccion|editor\.\w+|journal\.\w+|\w+journal|"
    r"\w+\.journal|\w+-journal|ejournal|e-journal)$", re.I)
_ROLE_WORDS = re.compile(r"journal|editor|revista|rivista|jurnal|redac|redakc|submission|support|noreply|no-reply|"
                         r"webmaster|permission|subscri|helpdesk|secretar|editorial", re.I)
_JUNK = re.compile(r"(?:^|\.)(?:example\.(?:com|org)|domain\.com|email\.com|yourdomain\.com|sentry\.io|wixpress\.com|"
                   r"test\.com)$", re.I)
_FILE = re.compile(r"\.(?:png|jpe?g|gif|svg|webp|css|js|ico|bmp|tiff?)$", re.I)
_NOT_AUTHOR = re.compile(r"acknowledg|ethic|funding|ref-?list|references|data-?avail|permission|comment|footer|share|"
                         r"toolbar|related|recommend|advert", re.I)   # a block that prints other people's addresses
_DEGREE = re.compile(r"[,\s]+(?:jr|sr|ii|iii|iv|m\.?d|ph\.?d|d\.?phil|mph|m\.?sc|b\.?sc|msn|rn|dds|dvm|d\.?o|mbbs|mbchb|mrcp|"
                     r"frcp|frcs|facs|facc|facp|fesc|esq|mba|pharm\.?d|ed\.?d|psy\.?d|dsc|dnp|faha)\.?(?=$|,)", re.I)
_AUTHORISH = re.compile(r"author|contrib|byline|creator|corresp|writer|person|people|affil|"
                        r"orcid|loa\b|hlFld-ContribAuthor|al-author|info-card|citation_author", re.I)
_MAX_BLOCK = 6000
_MAX_CANDS = 60

# Platform markers, matched only against script/link/img/meta tags (oxjob #2214 template_detect.py): a reference that
# links a publisher never names the page's platform.
_STRUCT = re.compile(r"<(?:script|link|img|meta)\b[^>]{0,600}>", re.I)
_OJS = re.compile(r"pkp_structure|/lib/pkp/|/plugins/generic/|ojs\.pkp|open journal systems", re.I)
_SILVER = re.compile(r"silverchair-cdn|silverchair\.com|scm6\.|oup-se-cdn|/ui/app/svg/|scholarlyiq|/umbraco/|"
                     r"/data/sitebuilderassets", re.I)
_SILVER_CLS = re.compile(r'class="[^"]*\b(?:al-author-name|wi-fullname)\b|data-sitename=', re.I)
_ATYPON = re.compile(r"/pb-assets/|literatum|/templates/jsp/|/wro/[a-z0-9]{3,}/|/products/[a-z0-9-]+/releasedassets|"
                     r"/specs/products/|/na\d+/home/|pb-ui|/action/showcitformats|atypon|name=.pbcontext", re.I)
_SD = re.compile(r"sdfestaticassets|sciencedirectassets", re.I)
_FRONTIERS = re.compile(r"frontiersin\.org", re.I)
_MDPI = re.compile(r"mdpi-res\.com", re.I)
_OPEN = re.compile(r"<(script|style|noscript|svg)\b", re.I)
_TEXT = re.compile(r"(?<![\w.+'\u2019/=&%-])" + ADDR.pattern, re.A)
_TAG = re.compile(r"<[^<>]*>")
_CF = re.compile(r'data-cfemail="([0-9a-fA-F]{6,400})"|/cdn-cgi/l/email-protection#([0-9a-fA-F]{6,400})')
_MAILTO = re.compile(r'href\s*=\s*["\']\s*mailto:([^"\'>]{3,300})', re.I)
_SD_AUTHOR = '{"#name":"author"'
_ANCHOR = re.compile(r"(<a\b[^>]*>.*?</a>)", re.S | re.I)
_ENCMAIL = re.compile(r'\bid\s*=\s*["\']encmail["\']', re.I)
_FR_CORRESP = re.compile(r"Correspondence\s*:?\s*(?:</(?:span|strong|b)>)?(.{0,3000}?)</p>", re.S)
_TITLE = re.compile(r"^(?:(?:dr|prof|professor|mr|mrs|ms)\.?\s+)+", re.I)
_MDPI_AUTHORS = re.compile(r'class="art-authors[^"]*">(.*?)<div class="nrm">', re.S)
_MDPI_SPLIT = re.compile(r'<span class="inlineblock\s*">|<span class="">(?=\s*<div class=[\'"](?:profile-card-drop|sciprofiles-link))')
_MDPI_NAME = re.compile(r'sciprofiles-link__name">(.*?)</span>|<div class=\'profile-card-drop\'[^>]*>(.*?)</div>', re.S)
_MDPI_EMAIL = re.compile(r'<a\b[^>]*\bemailCaptcha\b[^>]*>', re.I)


class _TooMany(Exception):
    """More addresses than a byline prints (a directory, a committee list): the page ties nothing."""


def fold(text):
    text = unicodedata.normalize("NFKD", text or "")
    return "".join(c for c in text if not unicodedata.combining(c)).lower()


def clean_address(raw):
    """A plausible personal address in lower case, or None (role mailbox, file name, placeholder)."""
    if not raw:
        return None
    raw = re.sub(r"^\s*mailto:", "", unquote(raw), flags=re.I).split("?")[0].strip().strip(".,;:()<>[]{}'\"").strip()
    m = ADDR.fullmatch(raw)   # the whole value: a part of "o'neil@..." or of two glued addresses is not an address
    if not m:
        return None
    addr = m.group(0).lower().rstrip("._-")
    local, _, domain = addr.partition("@")
    if len(local) < 2 or _FILE.search(addr) or _JUNK.search(domain) or _ROLE.match(local) or _ROLE_WORDS.search(local):
        return None
    return addr


def cf_decode(hexstr):
    try:
        key = int(hexstr[:2], 16)
        return bytes(int(hexstr[i:i + 2], 16) ^ key for i in range(2, len(hexstr) - 1, 2)).decode("utf-8", "replace")
    except ValueError:
        return None


def name_key(name):
    """(family, first initial): 'Doe, Jane A.' and 'Jane A. Doe' -> ('doe', 'j')."""
    name = fold(re.sub(r"[\d*†‡§¶#]+", " ", name or "")).strip(" ,;")
    for _ in range(4):   # "Bob Jones, MD, PhD", "John Smith Jr."
        cut = _DEGREE.sub("", name).strip(" ,;")
        if cut == name or len(cut.split()) < 2:
            break
        name = cut
    if not name:
        return None
    if name.count(",") == 1:
        family, given = [p.strip() for p in name.split(",")]
    else:
        parts = name.split()
        if len(parts) < 2:
            return re.sub(r"[^a-z'-]", "", parts[0]) if parts else "", ""
        family, given = parts[-1], " ".join(parts[:-1])
    family = re.sub(r"[^a-z'\- ]", "", family).strip().split(" ")[-1]
    return family, re.sub(r"[^a-z ]", " ", given).strip()[:1]


def _first(name):
    """The first given name: 'Ud Din, Rameez' and 'Rameez Ud Din' -> 'rameez'."""
    parts = re.findall(r"[a-z]+", fold(name.split(",")[1] if name.count(",") == 1 else name))
    return parts[0] if parts else ""


def match_name(name, names, keys):
    """The one seat with this family name and first initial, unless both spell the first name out and they differ."""
    key = name_key(name)
    if not key or len(key[0]) < 2:
        return None
    hits = [i for i, k in enumerate(keys) if k and k[0] == key[0] and (not key[1] or not k[1] or k[1] == key[1])]
    if len(hits) != 1:
        return None
    a, b = _first(name), _first(names[hits[0]])
    if len(a) > 2 and len(b) > 2 and a[:3] != b[:3]:   # "Yatao Li" is not "Yang Li"; "J. Li" and "JA Li" can be either
        return None
    return hits[0]


def platform(html):
    head = "\n".join(m.group(0) for m in _STRUCT.finditer(html[:1_500_000]))
    if _OJS.search(head):
        return "other"
    if _SILVER.search(head) or _SILVER_CLS.search(html):
        return "silverchair"
    if _SD.search(head) or ('"#name":"' in html and "sciencedirect" in html[:200_000].lower()):
        return "sciencedirect"
    if _ATYPON.search(head):
        return "atypon"
    if _FRONTIERS.search(head):
        return "frontiers"
    if _MDPI.search(head):
        return "mdpi"
    return "other"


def _walk(node, skip):
    """Every dict below node, not entering a child whose #name is in skip."""
    stack = [node]
    while stack:
        x = stack.pop()
        if isinstance(x, dict):
            yield x
            stack += [v for v in x.values() if isinstance(v, (dict, list))]
        elif isinstance(x, list):
            stack += [v for v in x if not (isinstance(v, dict) and v.get("#name") in skip)]


def _sd(html):
    """[(address, "Family, Given")] of ScienceDirect's page data: addresses inside an author's own JSON object."""
    out, at, dec = [], html.find(_SD_AUTHOR), json.JSONDecoder()
    while at >= 0 and len(out) < _MAX_CANDS:
        try:
            obj, end = dec.raw_decode(html, at)
        except ValueError:
            at = html.find(_SD_AUTHOR, at + 10)
            continue
        family = given = None
        addrs = []
        for x in _walk(obj, {"affiliation", "correspondence", "footnote", "author", "collaboration"}):
            kind = x.get("#name")
            if kind == "surname" and family is None:
                family = _sd_text(x)
            elif kind == "given-name" and given is None:
                given = _sd_text(x)
            elif kind == "e-address":
                addrs.append(_sd_text(x))
            elif kind == "encoded-e-address":
                enc = (x.get("$") or {}).get("__encoded") or x.get("__encoded")
                try:
                    node = json.loads(unquote(base64.b64decode(enc or "").decode("utf-8", "replace")))
                    addrs.append(_sd_text(node) if isinstance(node, dict) else None)
                except (ValueError, TypeError):
                    pass
        if family:
            out += [(a, f"{family}, {given or ''}") for a in map(clean_address, addrs) if a]
        at = html.find(_SD_AUTHOR, end)
    return out


def _sd_text(x):
    if isinstance(x.get("_"), str):
        return x["_"]
    return "".join(_sd_text(c) for c in x.get("$$") or [] if isinstance(c, dict))


def _text(fragment):
    return " ".join(html_lib.unescape(_TAG.sub(" ", fragment)).split())


def _anchor_address(a):
    """The address an <a> element carries: base64 (Frontiers' id="encmail"), Cloudflare's hex, a mailto link or its text."""
    if _ENCMAIL.search(a):
        try:
            return clean_address(base64.b64decode("".join(_TAG.sub("", a).split()), validate=True).decode("utf-8", "replace"))
        except ValueError:
            return None
    cf = _CF.search(a)
    if cf:
        return clean_address(cf_decode(cf.group(1) or cf.group(2)))
    href = _MAILTO.search(a)
    return clean_address(html_lib.unescape(href.group(1))) if href else clean_address(_text(a))


def _one_person(name):
    """2 to 6 words, no list ("A and B", "A & B") and no digits."""
    return 2 <= len(name.split()) <= 6 and len(name) <= 60 and not re.search(r"[&\d@]|\b(?:and|und|et)\b", name, re.I)


def _frontiers(html):
    """[(address, name, text before the address)] of a Frontiers article's "*Correspondence:" line. Each address belongs to
    the name before it; a second address right after the first belongs to the same name."""
    m = _FR_CORRESP.search(_no_scripts(html))
    if not m:
        return []
    out, who, seg = [], "", ""
    for i, part in enumerate(_ANCHOR.split(m.group(1))):   # text, <a>, text, <a>, ... text
        if i % 2 == 0:
            seg += part
            continue
        addr = _anchor_address(part)
        text = _text(seg)
        if text.strip(" ,;.*"):   # a new name; else a second address of the last one
            who = _TITLE.sub("", re.split(r"[,;]", text.strip(" ,;.*"))[0]).strip()
        if addr and _one_person(who):
            out.append((addr, who, text))
        seg = ""
    return out[:_MAX_CANDS]


def _mdpi(html):
    """[(address, name)] of an MDPI article's author list: the address in each author's envelope link, when it holds one."""
    m = _MDPI_AUTHORS.search(html)
    if not m:
        return []
    out = []
    for s in _MDPI_SPLIT.split(m.group(1))[1:]:
        nm = _MDPI_NAME.search(s)
        name = _text(nm.group(1) or nm.group(2)) if nm else ""
        for a in _MDPI_EMAIL.findall(s):
            addr = _anchor_address(a)
            if addr and name:
                out.append((addr, name))
    return out[:_MAX_CANDS]


def _no_scripts(html):
    """html without script, style, noscript and svg elements, in one pass (an unclosed one ends the page)."""
    out, at = [], 0
    low = html.lower()
    while True:
        m = _OPEN.search(html, at)
        if not m:
            out.append(html[at:])
            return " ".join(out)
        out.append(html[at:m.start()])
        end = low.find("</" + m.group(1).lower(), m.end())
        if end < 0:
            return " ".join(out)
        at = low.find(">", end)
        if at < 0:
            return " ".join(out)
        at += 1


def _label(el):
    attrs = getattr(el, "attrs", None) or {}
    cls = attrs.get("class") or []
    return " ".join([" ".join(cls) if isinstance(cls, list) else str(cls)]
                    + [str(attrs.get(k) or "") for k in ("id", "itemprop", "data-test")])


def _chain(el):
    """The ancestors of an address up to the first block over _MAX_BLOCK characters: [(author-like, folded text, text)]."""
    chain, node = [], el
    for _ in range(12):
        node = node.parent
        if node is None or node.name in ("body", "html", "[document]"):
            break
        text = node.get_text(" ", strip=True)
        if len(text) > _MAX_BLOCK:
            break
        label = _label(node)
        if _NOT_AUTHOR.search(label) and not _AUTHORISH.search(label):
            break
        chain.append((bool(_AUTHORISH.search(label)), fold(ADDR.sub(" ", text)), text))
    return chain


def _body(html):
    """[(kind, address, chain)] of the addresses in the page body, or [] without building a tree when none is plausible."""
    html = _no_scripts(html)
    seen = {clean_address(cf_decode(a or b)) for a, b in _CF.findall(html)}
    seen |= {clean_address(x) for x in _MAILTO.findall(html)}
    if "@" in html:
        seen |= {clean_address(m.group(0)) for m in _TEXT.finditer(_TAG.sub(" ", html))}
    if not seen - {None}:
        return []
    from bs4 import BeautifulSoup
    soup = BeautifulSoup(html, "lxml")
    out, done = [], set()

    def add(kind, addr, el):
        # every place an address stands is kept: two author cards that share it must disagree below
        if addr and id(el) not in done:
            done.add(id(el))
            if len(out) >= _MAX_CANDS:
                raise _TooMany
            out.append((kind, addr, _chain(el)))
    for el in soup.select("[data-cfemail]"):
        add("cf", clean_address(cf_decode(el.get("data-cfemail") or "")), el)
    for el in soup.select('a[href*="/cdn-cgi/l/email-protection#"]'):
        add("cf", clean_address(cf_decode((el.get("href") or "").split("#")[-1])), el)
    for el in soup.select('a[href^="mailto:" i]'):
        add("mailto", clean_address(el.get("href")), el)
    for text in soup.find_all(string=ADDR):
        if text.parent is None or text.parent.name in ("a", "title", "meta"):
            continue
        for m in list(_TEXT.finditer(str(text)))[:1 if str(text).count("@") == 1 else 9]:
            done.discard(id(text))
            add("text", clean_address(m.group(0)), text)
    return out


def _initials(name, family):
    """First letters of the name's other parts: 'Jane A. Doe' -> {'j', 'a'}."""
    return {p[0] for p in re.findall(r"[a-z]+", fold(name)) if p != family}


def _named_by(local, names, keys):
    """The seats a local part names: the family name is one of its parts, or at one of its ends, and what is left is
    nothing (4+ letters) or starts with an initial of the given names."""
    parts = [p for p in re.split(r"[^a-z]+", local) if p]
    letters, out = "".join(parts), set()
    for i, k in enumerate(keys):
        fam = re.sub(r"[^a-z]", "", k[0]) if k else ""
        if len(fam) < 2:
            continue
        ini = _initials(names[i], fam)
        rests = []
        if fam in parts:
            rests.append("".join(p for p in parts if p != fam))
        if len(fam) >= 3 and letters.startswith(fam):
            rests.append(letters[len(fam):])
        if len(fam) >= 3 and letters.endswith(fam):
            rests.append(letters[:-len(fam)])
        if any((not r and len(fam) >= 4) or (r and r[0] in ini) for r in rests):
            out.add(i)
    return out


def _family_in(text, key):
    """The block names this author: the family name as a word; one of 2 or 3 letters (He, Ma, Li, An) only beside the
    first initial, since it is also a common word or a state."""
    if not key or len(key[0]) < 2:
        return False
    fam = r"(?<![a-z])" + re.escape(key[0]) + r"(?![a-z])"
    if len(key[0]) > 3:
        return bool(re.search(fam, text))
    ini = r"(?<![a-z])" + re.escape(key[1] or "?")
    return bool(key[1] and re.search(ini + r"[a-z]*[.\- ]{1,3}(?:[a-z][a-z.\-]* ){0,2}" + fam + "|" + fam + r",? {0,2}" + ini, text))


def read(body, names, ctx=False):
    if len(body) > MAX_GZ:
        raise OverflowError("page too big")
    if body[:2] == b"\x1f\x8b":
        body = zlib.decompressobj(31).decompress(body, MAX_HTML + 1)
    if len(body) > MAX_HTML:
        raise OverflowError("page too big")
    html = body.decode("utf-8", "replace")
    plat = platform(html)
    if plat == "other" or not names:
        return {"platform": plat, "n_cands": 0, "ties": []}
    names = ["" if "@" in (n or "") else (n or "") for n in names]   # a byline "name" that holds an address never ties
    keys = [name_key(n) for n in names]
    found, n = [], 0
    if plat in ("sciencedirect", "mdpi"):
        for addr, who in (_sd(html) if plat == "sciencedirect" else _mdpi(html)):
            n += 1
            pos = match_name(who, names, keys)
            named = _named_by(fold(addr.split("@")[0]), names, keys)
            if pos is not None and (not named or pos in named):
                found.append((pos, addr, "sd" if plat == "sciencedirect" else "mdpi", f"page author: {who}"))
    elif plat == "frontiers":
        for addr, who, text in _frontiers(html):
            n += 1
            pos = match_name(who, names, keys)
            if pos is None:
                continue
            others = [i for i, k in enumerate(keys) if i != pos and k and k[0] != keys[pos][0] and _family_in(fold(text), k)]
            named = _named_by(fold(addr.split("@")[0]), names, keys)
            if not others and (not named or pos in named):
                found.append((pos, addr, "frontiers", f"page author: {who}"))
    else:
        try:
            cands = _body(html)
        except _TooMany:
            return {"platform": plat, "n_cands": _MAX_CANDS + 1, "ties": []}
        for kind, addr, chain in cands:
            n += 1
            if not any(a for a, _, _ in chain):
                continue
            for _, text, raw in chain:
                hits = [i for i, k in enumerate(keys) if _family_in(text, k)]
                if not hits:
                    continue
                named = _named_by(fold(addr.split("@")[0]), names, keys)
                if len(hits) == 1:
                    if not named or hits[0] in named:
                        found.append((hits[0], addr, f"{kind}_own", raw))
                    elif len(named) == 1:
                        found.append((next(iter(named)), addr, f"{kind}_named", raw))
                else:
                    lp = named & set(hits)
                    if len(lp) == 1 and len(named) == 1:
                        found.append((next(iter(lp)), addr, f"{kind}_local", raw))
                break
    seats = {}
    for pos, addr, _, _ in found:
        seats.setdefault(addr, set()).add(pos)
    ties, done = [], set()
    for pos, addr, how, raw in found:
        if len(seats[addr]) == 1 and addr not in done:
            done.add(addr)
            ties.append({"pos": pos, "email": addr, "how": how, **({"ctx": raw[:900]} if ctx else {})})
    return {"platform": plat, "n_cands": n, "ties": ties}
