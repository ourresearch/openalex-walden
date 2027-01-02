"""Read the front page of US patents from the patent office's weekly bulk files, every era since 1976 (oxjob #4566).

    for rec in parse_file("ipg150106.zip"): ...     # one dict per patent, then a summary dict

Four layouts, one output shape (`empty_record` lists the keys):
  greenbook       1976-2001 grants, tagged text. Codes follow the office's "Patent Full-Text/APS File" manual
                  (uspto.gov/sites/default/files/products/PatentFullTextAPSGreenBook-Documentation.pdf)
  grant-xml-2.x   2001-04 grants, ST.32 tags with B-numbers (root PATDOC)
  pap-1.x         2001-04 applications (root patent-application-publication)
  grant-xml-4.x, app-xml-4.x   2005 on

Only the front-page block is ever parsed as XML, so nothing in claims, figures or description can leak into a field or
break a record. Two things are read outside it: the abstract, and government_interest, which the office prints in a
marked section of the description (`_government`). Structures were checked against the office's DTDs. Standard library
only, no network: DOCTYPEs and external entities are dropped unread.

Good to know when using the output:
- application_number is the file's own text. Green Book's ends in a check digit (5184541 is application 518,454);
  parent_number in the same era has none.
- Green Book related documents: child_number None means this patent's own application.
- Green Book and the 2.x grants leave out the country of US addresses; it is filled in as US when a state is given.
- A parent that also has a PCT number gives two related documents, same relation and child, one per number.
- title and abstract are the office's words, unchanged: only tags go and white space collapses (oxjob #4564: they may be
  served only word for word). Paragraphs of an abstract are joined by a newline.
- parent_case_text (Green Book only) is the paragraph that claims earlier filings. Provisional filings (from June 1995)
  are printed nowhere else in that era, so they are read from it into related_documents. It is part of the full text:
  expect None in front-page files.
- government_interest keeps the section's heading ("STATEMENT REGARDING FEDERALLY SPONSORED RESEARCH ...") when printed.
- `type` is the office's code for an assignee (02 US company, 03 foreign company, 04 US person, 05 foreign person,
  06 US government, 07 foreign government, 08 county, 09 state; a leading 1 means part interest), and the printed
  applicant type for an applicant.
"""
import html.entities
import io
import re
import xml.etree.ElementTree as ET
import zipfile
from datetime import date

# ---------------------------------------------------------------- splitting weekly files

ROOT = re.compile(r"<(PATDOC|patent-application-publication|us-patent-grant|us-patent-application)(?=[\s>])([^>]*)>")
XML_START = re.compile(rb"(?=<\?xml\s+version)")
NOT_DATA = (".dtd", ".ent", ".html", ".htm", ".tif", ".tiff", ".pdf", ".jpg", ".gif")


def iter_records(source):
    """Yield (format, raw_text) for each patent in a weekly file: a zip of one or more files, or a plain file."""
    if isinstance(source, (bytes, bytearray)):
        source = io.BytesIO(source)
    if hasattr(source, "read"):
        if source.seekable() and zipfile.is_zipfile(source):
            yield from _iter_zip(source)
        else:
            if source.seekable():
                source.seek(0)
            yield from _split(source)
    elif zipfile.is_zipfile(source):
        yield from _iter_zip(source)
    else:
        with open(source, "rb") as f:
            yield from _split(f)


def _iter_zip(source):
    with zipfile.ZipFile(source) as z:
        for info in z.infolist():
            name = info.filename.lower()
            if info.is_dir() or name.endswith(NOT_DATA):
                continue
            with z.open(info) as f:
                yield from (_iter_zip(f) if name.endswith(".zip") else _split(f))


def _split(lines):
    """Cut a binary stream into records. Text before the first record (a Green Book tape header) is skipped."""
    buf, kind = [], None  # kind: None before the first record, then "text" or "xml"
    for line in lines:
        if isinstance(line, str):
            line = line.encode("utf-8")
        if kind != "xml" and line[:4] == b"PATN" and not line[4:].strip():
            yield from _emit(buf)
            buf, kind = [line], "text"
            continue
        if kind != "text" and b"<" in line:
            for i, piece in enumerate(XML_START.split(line)):
                # SGML files have no <?xml line; there a DOCTYPE after anything but the <?xml line starts a record
                doctype = piece.lstrip().startswith(b"<!DOCTYPE") and not (buf and _only_declaration(buf))
                if piece.startswith(b"<?xml") or doctype:
                    yield from _emit(buf)
                    buf, kind = [piece], "xml"
                elif kind:
                    buf.append(piece)
        elif kind:
            buf.append(line)
    yield from _emit(buf)


def _only_declaration(buf):
    return len(buf) < 5 and re.fullmatch(rb"\s*<\?xml[^>]*\?>\s*", b"".join(buf)) is not None


def _emit(buf):
    raw = b"".join(buf)
    if not raw.strip():
        return
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        text = raw.decode("latin-1")
    text = text.lstrip("\ufeff")
    if re.search(r"<!DOCTYPE\s+sequence-cwu|<sequence-cwu[\s>]", text[:5000]):
        return  # a gene sequence listing that follows its patent as a document of its own
    yield detect_format(text), text


def detect_format(raw):
    """greenbook, grant-xml-2.5, grant-xml-4.0, pap-1.5, app-xml-4.0 ..., or unknown."""
    if re.match(r"\s*PATN\s*\n", raw):
        return "greenbook"
    m = ROOT.search(raw)
    if not m:
        return "unknown"
    root, attrs = m.groups()
    if root == "patent-application-publication":
        v = re.search(r"pap-v(\d)(\d)", raw[:m.start()])
    else:
        v = re.search(r'(?:DTD|dtd-version)\s*=\s*"v?(\d)\.?(\d)', attrs)
    name = {"PATDOC": "grant-xml", "us-patent-grant": "grant-xml", "us-patent-application": "app-xml"}.get(root, "pap")
    version = f"{v[1]}.{v[2]}" if v else {"PATDOC": "2.x", "patent-application-publication": "1.x"}.get(root, "4.x")
    return f"{name}-{version}"


# ---------------------------------------------------------------- entry points

def empty_record():
    return {
        "publication_number": None, "kind": None, "doc_type": None,
        "application_number": None, "application_series": None, "filing_date": None, "publication_date": None,
        "title": None, "abstract": None,
        "inventors": [], "assignees": [], "applicants": [],
        "us_classes": [], "ipc": [], "cpc": [],
        "patent_citations": [], "literature_citations": [],
        "related_documents": [], "foreign_priority": [], "pct_filing": None, "pct_publication": None,
        "parent_case_text": None, "government_interest": None, "format": None, "parse_warnings": [],
    }


def parse_record(raw_text, fmt=None):
    """One patent's front page as a plain dict. ValueError, naming the patent when it can, if it can't be read."""
    fmt = fmt or detect_format(raw_text)
    parser = next((p for prefix, p in PARSERS if fmt.startswith(prefix)), None)
    try:
        if parser is None:
            raise ValueError(f"unknown format {fmt!r}")
        rec = empty_record()
        rec["format"] = fmt
        rec["doc_type"] = "application" if fmt.startswith(("pap", "app")) else "grant"
        parser(raw_text, rec)
        if not rec["publication_number"]:
            raise ValueError("no publication number")
    except Exception as e:  # whatever is wrong with one record, the caller gets one kind of error
        raise ValueError(f"{_any_number(raw_text) or 'unnumbered record'}: {type(e).__name__}: {e}") from e
    for field in ("title", "filing_date", "publication_date", "application_number", "kind"):
        if not rec[field]:
            rec["parse_warnings"].append(f"no {field}")
    return rec


def parse_file(path):
    """Yield a dict per readable patent, then one summary: {records, parsed, failed, failures (first 20)}."""
    summary = {"records": 0, "parsed": 0, "failed": 0, "failures": []}
    for fmt, raw in iter_records(path):
        summary["records"] += 1
        try:
            rec = parse_record(raw, fmt)
        except ValueError as e:
            summary["failed"] += 1
            if len(summary["failures"]) < 20:
                summary["failures"].append(str(e))
            continue
        summary["parsed"] += 1
        yield rec
    yield summary


def _any_number(raw):
    m = (re.search(r"^WKU  ?(\S{1,8})", raw, re.M) or re.search(r'\sfile="(US[A-Z]*\d+[A-Z]?\d?)', raw)
         or re.search(r"<B110>\s*<DNUM>\s*<PDAT>([^<]+)", raw) or re.search(r"<doc-number>([^<]+)", raw))
    return m and m[1].strip()


# ---------------------------------------------------------------- small shared pieces

def _clean(s):
    s = " ".join(s.split()) if s else None
    return s or None


def _date(s, rec):
    """20150106 -> 2015-01-06; 19981200 -> 1998-12; 19980000 -> 1998. Anything else: None and a warning."""
    s = _clean(s)
    if not s or not s.strip("0"):
        return None
    m = re.fullmatch(r"([12]\d{3})(\d\d)(\d\d)", s)
    if m:
        y, mo, d = m.groups()
        if mo == "00":
            return y
        try:
            date(int(y), int(mo), int(d) or 1)
            return f"{y}-{mo}" if d == "00" else f"{y}-{mo}-{d}"
        except ValueError:
            pass
    rec["parse_warnings"].append(f"bad date {s!r}")
    return None


def _publication(country, number, kind):
    """08697359 -> US-8697359-B1, D0264735 -> US-D264735-S."""
    m = re.fullmatch(r"([A-Z]*)0*(\d+)", (number or "").replace(" ", ""))
    if not m:
        raise ValueError(f"bad publication number {number!r}")
    return "-".join(p for p in (country or "US", m[1] + m[2], kind) if p)


def _country(code):
    return None if (code or "").lower() in ("", "omitted", "unknown") else code


def _person(seq, first, last, suffix, org, place):
    name = " ".join(p for p in (first, last) if p) + (f", {suffix}" if suffix else "")
    return {"sequence": seq, "first": first, "last": last, "name": name or org, **place}


def _party(name, type_, place):
    return {"name": name, "type": type_, **place}


def _citation(country, number, kind, date_, name, cited_by):
    return {"country": country, "number": number, "kind": kind, "date": date_, "name": name, "cited_by": cited_by}


def _related(relation, number=None, date_=None, patent=None, child=None):
    return {"relation": relation, "parent_number": number, "parent_date": date_, "parent_patent_number": patent,
            "child_number": child}


def _unique(items):
    return list(dict.fromkeys(i for i in items if i and i.lower() != "none"))


# ---------------------------------------------------------------- Green Book, 1976-2001

GB_BODY = {"BSUM", "DRWD", "DETD", "CLMS", "DCLM"}
GB_KIND = {"1": "A", "2": "E", "4": "S", "6": "P", "7": "H"}  # APT; 5, a defensive publication, has no kind
GB_RELATION = {"71": "continuation", "81": "continuation", "91": "continuation", "72": "continuation_in_part",
               "82": "continuation_in_part", "73": "substitution", "74": "division", "84": "division"}


def _greenbook_groups(raw):
    """[(group, [[field, text], ...])] up to the description. A line that starts with spaces continues the last one."""
    groups = []
    for line in raw.splitlines():
        tag = line[:4].strip()
        if re.fullmatch(r"[A-Z]{4}\s*", line):
            if tag in GB_BODY:
                break
            groups.append((tag, []))
        elif groups and tag and not line[0].isspace():
            groups[-1][1].append([tag, line[5:].rstrip()])
        elif groups and groups[-1][1] and line.strip():
            groups[-1][1][-1][1] += " " + line.strip()
    return groups


def _gb_country(code):
    """JPX -> JP. Codes carry a third character, X or a digit (GB2)."""
    return re.sub(r"^([A-Z]{2})[X0-9]$", r"\1", code) if code else None


def _gb_place(g):
    country = _gb_country(g.get("CNT")) or ("US" if g.get("STA") else None)
    return {"city": _clean(g.get("CTY")), "state": _clean(g.get("STA")), "country": country}


def _gb_name(nam):
    """'Miller, Jr.; George H.' -> ('George H.', 'Miller, Jr.'); a company has no semicolon -> (None, None)."""
    last, semi, first = (nam or "").partition(";")
    return (_clean(first), _clean(last)) if semi else (None, None)


MONTHS = "jan feb mar apr may jun jul aug sep oct nov dec".split()


def _provisionals(text):
    """[(number, filing date or None)] for each provisional filing named in a sentence: 60/035,205 filed Jan. 10, 1997."""
    found = list(re.finditer(r"\b60/ ?(\d{3}),? ?(\d{3})\b", text))
    out = {}
    for m, after in zip(found, [n.start() for n in found[1:]] + [len(text)]):
        d = re.search(r"filed(?: on)?,? (?:on )?([A-Z][a-z]{2})[a-z]*\.? (\d{1,2}),? (\d{4})", text[m.end():after])
        month = MONTHS.index(d[1].lower()) + 1 if d and d[1].lower() in MONTHS else None
        out.setdefault(f"60/{m[1]}{m[2]}", f"{d[3]}-{month:02d}-{int(d[2]):02d}" if month else None)
    return list(out.items())


def _parse_greenbook(raw, rec):
    relation = child = previous = None
    for group, fields in _greenbook_groups(raw):
        g = {}
        for tag, text in fields:
            g.setdefault(tag, text.strip())
        if group == "PATN":
            number = g.get("WKU", "")[:8]  # the ninth character is the check digit
            prefix = re.match(r"[A-Z]*", number)[0]
            rec["kind"] = GB_KIND.get(g.get("APT")) or {"": "A", "D": "S", "PP": "P", "RE": "E"}.get(prefix)
            if g.get("APT") in ("3", "5"):
                rec["kind"] = None
            rec["publication_number"] = _publication("US", number, rec["kind"])
            rec["publication_date"] = _date(g.get("ISD"), rec)
            rec["application_number"], rec["application_series"] = _clean(g.get("APN")), _clean(g.get("SRC"))
            rec["filing_date"] = _date(g.get("APD"), rec)
            rec["title"] = _clean(g.get("TTL"))
        elif group == "INVT":
            first, last = _gb_name(g.get("NAM"))
            rec["inventors"].append(_person(len(rec["inventors"]) + 1, first, last, None, _clean(g.get("NAM")),
                                            _gb_place(g)))
        elif group == "ASSG":
            first, last = _gb_name(g.get("NAM"))
            name = " ".join(p for p in (first, last) if p) or _clean(g.get("NAM"))
            rec["assignees"].append(_party(name, g.get("COD"), _gb_place(g)))
        elif group == "PRIR":
            rec["foreign_priority"].append({"country": _gb_country(g.get("CNT")), "number": _clean(g.get("APN")),
                                            "date": _date(g.get("APD"), rec)})
        elif group == "REIS":
            rec["related_documents"].append(_related("reissue", _clean(g.get("APN")), _date(g.get("APD"), rec),
                                                     _clean(g.get("PNO"))))
        elif group == "RLAP":
            code, number = g.get("COD", ""), _clean(g.get("APN"))
            if code != "90":  # 90 is "and": one more parent in the same relation
                relation = GB_RELATION.get(code, "other")
                child = previous if code in ("81", "82", "84") else None  # "which is a continuation of ..."
            if number or g.get("PNO"):
                rec["related_documents"].append(_related(relation or "other", number, _date(g.get("APD"), rec),
                                                         _clean(g.get("PNO")), child))
            previous = number
            if relation in (None, "other"):  # 86 ", said", 89 "Ser. No.", 92 ", each": joining words, not relations
                rec["parse_warnings"].append(f"related document code {code!r}")
        elif group == "CLAS":
            rec["us_classes"] += _unique(text.strip() for tag, text in fields if tag in ("OCL", "XCL"))
            rec["ipc"] += _unique(text.strip() for tag, text in fields if tag == "ICL")
        elif group in ("UREF", "FREF"):
            country = "US" if group == "UREF" else _gb_country(g.get("CNT"))
            rec["patent_citations"].append(_citation(country, _clean(g.get("PNO")), None, _date(g.get("ISD"), rec),
                                                     _clean(g.get("NAM")), None))
        elif group == "OREF":
            rec["literature_citations"] += [{"text": _clean(text), "cited_by": None} for tag, text in fields
                                            if re.fullmatch(r"PA[LR0-9]", tag) and text.strip()]
        elif group == "PCTA":
            if g.get("PCN"):
                rec["pct_filing"] = {"number": _clean(g["PCN"]), "date": _date(g.get("PD3"), rec)}
            if g.get("PCP"):
                rec["pct_publication"] = {"number": _clean(g["PCP"]), "date": _date(g.get("PCD"), rec)}
        elif group == "PARN":
            rec["parent_case_text"] = _clean(" ".join(text for _, text in fields))
            have = {re.sub(r"\D", "", d["parent_number"] or "") for d in rec["related_documents"]}
            for number, filed in _provisionals(rec["parent_case_text"] or ""):
                if re.sub(r"\D", "", number) not in have:
                    rec["related_documents"].append(_related("provisional", number, filed))
        elif group == "GOVT":
            rec["government_interest"] = _clean(" ".join(text for _, text in fields))
        elif group == "ABST":
            rec["abstract"] = "\n".join(filter(None, (_clean(text) for _, text in fields))) or None


# ---------------------------------------------------------------- shared by the three XML layouts

# ISO 8879's Greek letters (isogrk1), used in 2001-04 files and unknown to HTML: &mgr; is a mu
GREEK = dict(zip("a b g d e z ee th i k l m n x o p r s t u ph kh ps oh".split(), "αβγδεζηθικλμνξοπρστυφχψω"))
GREEK = {name + "gr": c for n, c in GREEK.items() for name, c in ((n, c), (n.upper(), c.upper()))} | {"sfgr": "ς"}


def _entity(m):
    name = m[1]
    if name in ("amp", "lt", "gt", "quot", "apos"):
        return m[0]
    if name.startswith("#"):
        try:
            n = int(name[2:], 16) if name[1] in "xX" else int(name[1:])
        except ValueError:
            return "&amp;" + name + ";"
        ok = n in (9, 10, 13) or 32 <= n < 0xD800 or 0xE000 <= n < 0xFFFE or 0x10000 <= n < 0x110000
        return f"&#{n};" if ok else ""
    char = html.entities.html5.get(name + ";") or GREEK.get(name)
    return "".join(f"&#{ord(c)};" for c in char) if char else f"&amp;{name};"


def _front_page(raw, tag):
    """The front-page block as an element tree, made safe for a strict XML reader."""
    start, end = raw.find(f"<{tag}"), raw.find(f"</{tag}>")
    if start < 0 or end < start:
        raise ValueError(f"no complete <{tag}> block")
    block = raw[start:end] + f"</{tag}>"
    block = re.sub(r"&(#?\w[\w.-]*);", _entity, block)
    block = re.sub(r"&(?!#\d+;|(?:amp|lt|gt|quot|apos);)", "&amp;", block)
    block = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ufffe\uffff]", "", block)
    # SGML writes empty tags without a slash: close every tag that is never closed
    for name in set(re.findall(r"<([A-Za-z][\w.-]*)", block)) - set(re.findall(r"</([A-Za-z][\w.-]*)", block)):
        block = re.sub(rf"<{re.escape(name)}((?:\s[^<>]*?)?)/?>", rf"<{name}\1/>", block)
    return ET.fromstring(block)


def _plain(markup):
    """Text of a piece of markup that isn't parsed as XML: tags dropped, entities decoded."""
    return _clean(html.unescape(re.sub(r"&(#?\w[\w.-]*);", _entity, re.sub(r"<[^>]*>", "", markup))))


def _abstract(raw, tag):
    m = re.search(rf"<{tag}(?:\s[^>]*)?>(.*?)</{tag}>", raw, re.S)
    parts = re.split(r"</(?:p|PARA|paragraph[\w-]*)>", m[1]) if m else []
    return "\n".join(filter(None, map(_plain, parts))) or None


def _government(raw, tag):
    """The marked statement of government funding: <tag>...</tag>, or <?tag end="lead"?> ... <?tag end="tail"?>."""
    m = (re.search(rf"<(?:{tag})(?:\s[^>]*)?>(.*?)</(?:{tag})>", raw, re.S)
         or re.search(rf'<\?(?:{tag})\s[^>]*?end="lead"[^>]*>(.*?)<\?(?:{tag})\s[^>]*?end="tail"', raw, re.S))
    if not m:
        return None
    text = re.sub(r"</(?:p|heading|H|PARA|paragraph[\w-]*)>", " ", m[1])  # so a heading doesn't run into its text
    return _plain(text)


def _text(node, path=None):
    """All text under a node (or under its first `path` match), tags dropped, white space collapsed."""
    if node is not None and path:
        node = node.find(path)
    return _clean("".join(node.itertext())) if node is not None else None


def _raw_text(node):
    """Like _text, but keeps inner spaces: '179  2DD' and '428 641' are fixed-width US classes."""
    return "".join(node.itertext()).strip()


def _nearest(node, parents, names):
    while node is not None and node.tag not in names:
        node = parents.get(node)
    return names[node.tag] if node is not None else "other"


# ---------------------------------------------------------------- 2001-04 grants, B-number tags

B_RELATION = {"B610": "other", "B620": "division", "B631": "continuation", "B632": "continuation_in_part",
              "B633": "reissue", "B640": "reissue", "B641US": "reissue", "B645": "reexamination",
              "B646US": "reexamination", "B650": "related_publication", "B690US": "related_publication", "B660": "substitution", "B680US": "provisional"}


def _b_place(party):
    state, country = _text(party, "ADR/STATE"), _country(_text(party, "ADR/CTRY"))
    return {"city": _text(party, "ADR/CITY"), "state": state, "country": country or ("US" if state else None)}


def _b_person(party, seq=None):
    return _person(seq, _text(party, "NAM/FNM"), _text(party, "NAM/SNM"), _text(party, "NAM/SFX"),
                   _text(party, "NAM/ONM"), _b_place(party))


def _b_cited_by(node):
    for child in node.iter():
        if child.tag.startswith("CITED-BY-"):
            return _cited_by(child.tag[9:].replace("-", " "))
    return None


def _cited_by(words):
    words = (words or "").lower()
    return next((v for k, v in (("examiner", "examiner"), ("applicant", "applicant"), ("third party", "third_party"),
                                ("other", "other")) if k in words), "unspecified")


def _parse_sgml(raw, rec):
    bib = _front_page(raw, "SDOBI")
    rec["kind"] = _text(bib, "B100/B130")
    rec["publication_number"] = _publication(_text(bib, "B100/B190"), _text(bib, "B100/B110"), rec["kind"])
    rec["publication_date"] = _date(_text(bib, "B100/B140"), rec)
    rec["application_number"], rec["application_series"] = _text(bib, "B200/B210"), _text(bib, "B200/B211US")
    rec["filing_date"] = _date(_text(bib, "B200/B220"), rec)
    rec["title"] = _text(bib, "B500/B540")
    rec["abstract"] = _abstract(raw, "SDOAB")
    rec["government_interest"] = _government(raw, "GOVINT")
    for node in bib.iterfind("B300/*"):
        if node.tag == "B310":
            rec["foreign_priority"].append({"country": None, "number": _text(node), "date": None})
        elif node.tag == "B320" and rec["foreign_priority"]:
            rec["foreign_priority"][-1]["date"] = _date(_text(node), rec)
        elif node.tag == "B330" and rec["foreign_priority"]:
            rec["foreign_priority"][-1]["country"] = _text(node)
    rec["ipc"] = _unique(_raw_text(n) for n in bib.iterfind("B500/B510/*") if n.tag in ("B511", "B512", "B513"))
    rec["us_classes"] = _unique(_raw_text(n) for n in bib.iterfind("B500/B520/*")
                                if n.tag in ("B521", "B522", "B522US"))
    for node in bib.iterfind("B500/B560/*"):
        if node.tag == "B561":
            doc, party = node.find("PCIT/DOC"), node.find("PCIT/PARTY-US")
            name = _b_person(party)["name"] if party is not None else None
            rec["patent_citations"].append(_citation(_text(doc, "CTRY") or "US", _text(doc, "DNUM"), _text(doc, "KIND"),
                                                     _date(_text(doc, "DATE"), rec), name, _b_cited_by(node)))
        elif node.tag == "B562":
            rec["literature_citations"].append({"text": _text(node, "NCIT"), "cited_by": _b_cited_by(node)})
    related = bib.find("B600")
    if related is not None:
        parents = {c: p for p in related.iter() for c in p}
        for node in related.iter():
            if node.tag == "PARENT-US":
                rec["related_documents"].append(_related(
                    _nearest(node, parents, B_RELATION), _text(node, "PDOC/DOC/DNUM"),
                    _date(_text(node, "PDOC/DOC/DATE"), rec), _text(node, "PPUB/DOC/DNUM"),
                    _text(node, "CDOC/DOC/DNUM")))
            elif node.tag == "SIBLING":  # another reissue divided out of the same patent
                rec["related_documents"].append(_related("other", _text(node, "SDOC/DOC/DNUM"),
                                                         _date(_text(node, "SDOC/DOC/DATE"), rec),
                                                         _text(node, "SPUB/DOC/DNUM"), _text(node, "CDOC/DOC/DNUM")))
            elif node.tag == "DOC" and parents[node].tag not in ("CDOC", "PDOC", "PPUB", "SDOC", "SPUB"):
                rec["related_documents"].append(_related(_nearest(node, parents, B_RELATION), _text(node, "DNUM"),
                                                         _date(_text(node, "DATE"), rec)))
    for party in bib.iterfind("B700/B720/B721/PARTY-US"):
        rec["inventors"].append(_b_person(party, len(rec["inventors"]) + 1))
    for party in bib.iterfind("B700/B710/*/PARTY-US"):
        p = _b_person(party)
        rec["applicants"].append(_party(_text(party, "NAM/ONM") or p["name"], None, _b_place(party)))
    for node in bib.iterfind("B700/B730/*"):  # each B731 is followed by its type code, B732US
        if node.tag == "B732US" and rec["assignees"]:
            rec["assignees"][-1]["type"] = _text(node)
        for party in node.iterfind("PARTY-US"):
            p = _b_person(party)
            rec["assignees"].append(_party(_text(party, "NAM/ONM") or p["name"], None, _b_place(party)))
    for field, path in (("pct_filing", "B800/B860/B861/DOC"), ("pct_publication", "B800/B870/B871/DOC")):
        doc = bib.find(path)
        if doc is not None:
            rec[field] = {"number": _text(doc, "DNUM"), "date": _date(_text(doc, "DATE"), rec)}


# ---------------------------------------------------------------- 2001-04 applications

PAP_RELATION = {"continuation-of": "continuation", "continuation-in-part-of": "continuation_in_part",
                "division-of": "division", "reissue-of": "reissue", "non-provisional-of-provisional": "provisional",
                "continuing-reissue-of": "reissue", "substitution-for": "substitution"}


def _pap_place(node):
    """An inventor has a residence, an assignee an address."""
    place = next((p for p in (node.find("residence/residence-us"), node.find("residence/residence-non-us"),
                              node.find("address")) if p is not None), None)
    country = _text(place, ".//country-code") or ("US" if place is not None and place.tag == "residence-us" else None)
    return {"city": _text(place, "city"), "state": _text(place, "state"), "country": _country(country)}


def _pap_person(node, seq=None):
    first = " ".join(p for p in (_text(node, "name/given-name"), _text(node, "name/middle-name")) if p) or None
    return _person(seq, first, _text(node, "name/family-name"), _text(node, "name/name-suffix"),
                   _text(node, "organization-name") or _text(node, "name/organization-name"), _pap_place(node))


def _parse_pap(raw, rec):
    bib = _front_page(raw, "subdoc-bibliographic-information")
    rec["kind"] = _text(bib, "document-id/kind-code")
    rec["publication_number"] = _publication(_text(bib, "document-id/country-code"),
                                             _text(bib, "document-id/doc-number"), rec["kind"])
    rec["publication_date"] = _date(_text(bib, "document-id/document-date"), rec)
    rec["application_number"] = _text(bib, "domestic-filing-data/application-number/doc-number")
    rec["application_series"] = _text(bib, "domestic-filing-data/application-number-series-code")
    rec["filing_date"] = _date(_text(bib, "domestic-filing-data/filing-date"), rec)
    rec["title"] = _text(bib, "technical-information/title-of-invention")
    rec["abstract"] = _abstract(raw, "subdoc-abstract")
    rec["government_interest"] = _government(raw, "federal-research-statement")
    for node in bib.iterfind("foreign-priority-data"):
        rec["foreign_priority"].append({"country": _text(node, "country-code"),
                                        "number": _text(node, "priority-application-number/doc-number"),
                                        "date": _date(_text(node, "filing-date"), rec)})
    rec["ipc"] = _unique(_raw_text(n) for n in bib.iterfind("technical-information/classification-ipc/*/ipc"))
    rec["us_classes"] = _unique((_text(n, "class") or "") + (_text(n, "subclass") or "") or _text(n)
                                for n in bib.iterfind("technical-information/classification-us/*/*"))
    for node in bib.iterfind("inventors/*"):
        if node.tag in ("first-named-inventor", "inventor"):
            rec["inventors"].append(_pap_person(node, len(rec["inventors"]) + 1))
    for node in bib.iterfind("assignee"):
        rec["assignees"].append(_party(_pap_person(node)["name"], _text(node, "assignee-type"), _pap_place(node)))
    for node in bib.iterfind("technical-information/citation/*"):  # allowed by the layout, not seen in a sample
        doc = node.find("document-id")
        if node.tag == "cited-patent-literature":
            rec["patent_citations"].append(_citation(
                _text(doc, "country-code"), _text(doc, "doc-number"), _text(doc, "kind-code"),
                _date(_text(doc, "document-date"), rec), None, None))
        elif node.tag == "cited-non-patent-literature":
            rec["literature_citations"].append({"text": _text(node), "cited_by": None})
    for field, path in (("pct_filing", "pct-application"), ("pct_publication", "pct-publication")):
        doc = bib.find(f"international-conventions/{path}/document-id")
        if doc is not None:
            rec[field] = {"number": _text(doc, "doc-number"), "date": _date(_text(doc, "document-date"), rec)}
    for doc in bib.iterfind("prior-publication/document-id"):
        rec["related_documents"].append(_related("related_publication", _text(doc, "doc-number"),
                                                 _date(_text(doc, "document-date"), rec)))
    continuity = bib.find("continuity-data")
    if continuity is None:
        return
    parents = {c: p for p in continuity.iter() for c in p}
    for node in continuity.iter():
        if node.tag == "parent-child":
            parent = node.find("parent/document-id")
            doc = _related(_nearest(node, parents, PAP_RELATION), _text(parent, "doc-number"),
                           _date(_text(parent, "document-date"), rec), _text(node, ".//parent-patent//doc-number"),
                           _text(node, "child/document-id/doc-number"))
            if parents[node].tag == "a-371-of-international":  # the US stage of a PCT application
                rec["pct_filing"] = rec["pct_filing"] or {"number": doc["parent_number"], "date": doc["parent_date"]}
        elif node.tag == "document-id" and parents[node].tag not in ("parent", "child", "parent-patent"):
            child = _text(parents.get(parents[node]), "parent-child/child/document-id/doc-number")
            if parents[node].tag != "parent-pct":  # a parent's PCT number shares the parent's child
                child = None
            doc = _related(_nearest(node, parents, PAP_RELATION), _text(node, "doc-number"),
                           _date(_text(node, "document-date"), rec), child=child)
        else:
            continue
        rec["related_documents"].append(doc)


# ---------------------------------------------------------------- 2005 on, grants and applications

V4_RELATION = {"continuation": "continuation", "continuation-in-part": "continuation_in_part", "division": "division",
               "reissue": "reissue", "continuing-reissue": "reissue", "us-divisional-reissue": "reissue",
               "reexamination": "reexamination", "us-reexamination-reissue-merger": "reexamination",
               "us-provisional-application": "provisional", "substitution": "substitution",
               "related-publication": "related_publication"}


def _v4_place(node):
    return {"city": _text(node, "address/city"), "state": _text(node, "address/state"),
            "country": _country(_text(node, "address/country"))}


def _v4_person(node, seq=None):
    """Names sit in <addressbook>, or straight in the element when the office left it out."""
    book = node.find("addressbook") if node.find("addressbook") is not None else node
    first = " ".join(p for p in (_text(book, "first-name"), _text(book, "middle-name")) if p) or None
    return _person(seq, first, _text(book, "last-name"), _text(book, "suffix"),
                   _text(book, "orgname") or _text(book, "name"), _v4_place(book))


def _v4_party(node, type_):
    p = _v4_person(node)
    org = _text(node, "addressbook/orgname") or _text(node, "orgname")
    return _party(org or p["name"], type_, {k: p[k] for k in ("city", "state", "country")})


def _symbol(n):
    """<section>G ... -> 'G06F 15/16'."""
    part = {c.tag: _text(c) or "" for c in n}
    return (f"{part.get('section', '')}{part.get('class', '')}{part.get('subclass', '')} "
            f"{part.get('main-group', '')}/{part.get('subgroup', '')}").strip(" /")


def _parse_v4(raw, rec):
    bib = _front_page(raw, "us-bibliographic-data-" + rec["doc_type"])
    pub, app = bib.find("publication-reference/document-id"), bib.find("application-reference/document-id")
    rec["kind"] = _text(pub, "kind")
    rec["publication_number"] = _publication(_text(pub, "country"), _text(pub, "doc-number"), rec["kind"])
    rec["publication_date"] = _date(_text(pub, "date"), rec)
    rec["application_number"] = _text(app, "doc-number")
    rec["application_series"] = _text(bib, "us-application-series-code")
    rec["filing_date"] = _date(_text(app, "date"), rec)
    rec["title"] = _text(bib, "invention-title")
    rec["abstract"] = _abstract(raw, "abstract")
    rec["government_interest"] = _government(raw, "GOVINT|federal-research-statement")
    for node in bib.iterfind("priority-claims/priority-claim"):
        rec["foreign_priority"].append({"country": _text(node, "country"), "number": _text(node, "doc-number"),
                                        "date": _date(_text(node, "date"), rec)})
    # direct children only: the same tags come back inside citations and the field of search
    rec["us_classes"] = _unique(_raw_text(n) for n in bib.iterfind("classification-national/*")
                                if n.tag in ("main-classification", "further-classification"))
    rec["ipc"] = _unique([_raw_text(n) for n in bib.iterfind("classification-ipc/*")
                          if n.tag in ("main-classification", "further-classification")]
                         + [_symbol(n) for n in bib.iterfind("classifications-ipcr/classification-ipcr")])
    for group in bib.iterfind("classifications-cpc"):
        for n in group.iter("classification-cpc"):
            value = {"I": "inventive", "A": "additional"}.get(_text(n, "classification-value"))
            rec["cpc"].append({"code": _symbol(n), "inventive_or_additional": value})
    for cites in bib:
        if cites.tag not in ("us-references-cited", "references-cited"):
            continue
        for cite in cites:
            category = _text(cite, "category")
            cited_by = None if cite.find("category") is None else _cited_by(category)
            if cited_by == "unspecified" and category and "unspecified" not in category:
                rec["parse_warnings"].append(f"citation category {category!r}")
            for node in cite.iterfind("patcit"):
                doc = node.find("document-id")
                number = _text(doc, "doc-number") or _text(node, "text")
                rec["patent_citations"].append(_citation(
                    _text(doc, "country"), number, _text(doc, "kind"), _date(_text(doc, "date"), rec),
                    _text(doc, "name"), cited_by))
            for node in cite.iterfind("nplcit"):
                rec["literature_citations"].append({"text": _text(node, "othercit") or _text(node),
                                                    "cited_by": cited_by})
    for node in bib.iterfind("us-related-documents/*"):
        relation = V4_RELATION.get(node.tag, "other")
        for r in (n for n in node if n.tag in ("relation", "us-relation")):
            parent, pct = r.find("parent-doc/document-id"), r.find("parent-doc/parent-pct-document/document-id")
            patent = _text(r, "parent-doc/parent-grant-document/document-id/doc-number")
            for child in [_text(c, "document-id/doc-number") for c in r.iterfind("child-doc")] or [None]:
                rec["related_documents"].append(_related(relation, _text(parent, "doc-number"),
                                                         _date(_text(parent, "date"), rec), patent, child))
                if pct is not None and _text(pct, "doc-number") != _text(parent, "doc-number"):
                    rec["related_documents"].append(_related(relation, _text(pct, "doc-number"),
                                                             _date(_text(pct, "date"), rec), None, child))
        for doc in (n for path in ("document-id", "document-corrected/document-id") for n in node.iterfind(path)):
            rec["related_documents"].append(_related(relation, _text(doc, "doc-number"), _date(_text(doc, "date"), rec)))
    _v4_people(bib, rec)
    for field, tag in (("pct_filing", "filing"), ("pct_publication", "publishing")):
        doc = bib.find(f"pct-or-regional-{tag}-data/document-id")
        if doc is not None:
            rec[field] = {"number": _text(doc, "doc-number"), "date": _date(_text(doc, "date"), rec)}


def _v4_people(bib, rec):
    """Before 2013 inventors are listed as applicants of type applicant-inventor; since then in a list of their own."""
    parties = [p for p in bib if p.tag in ("us-parties", "parties")]
    people = [_v4_person(n) for p in parties for n in p.iterfind("inventors/*") if n.tag.endswith("inventor")]
    people += [_v4_person(n) for n in bib.iterfind("us-deceased-inventor")]
    listed = {(p["name"] or "").lower() for p in people}
    for n in (n for p in parties for n in p.iterfind("*/*") if n.tag in ("us-applicant", "applicant")):
        type_ = n.get("applicant-authority-category") or n.get("app-type")
        rec["applicants"].append(_v4_party(n, type_))
        person = _v4_person(n)
        if n.get("app-type") == "applicant-inventor" and (person["name"] or "").lower() not in listed:
            people.append(person)
    rec["inventors"] = [{**p, "sequence": i} for i, p in enumerate(people, 1)]
    for n in bib.iterfind("assignees/assignee"):
        rec["assignees"].append(_v4_party(n, _text(n, "addressbook/role") or _text(n, "role")))


PARSERS = [("greenbook", _parse_greenbook), ("grant-xml-2", _parse_sgml), ("pap", _parse_pap),
           ("grant-xml-4", _parse_v4), ("app-xml", _parse_v4)]
