"""Cut the "Author Contributions" statement out of the first-page sidebar of an AGU article's PDF (oxjob #2075, ZD 28567).

AGU journals (DOI 10.1029, set by Wiley) print the CRediT statement in a narrow left column on the first page, and let
it run on at the top of the same column on the next page (or start there). GROBID drops that column, so the stored full
text has no statement or only a piece of it. This module reads the column from the PDF itself;
`utils/credit_statements.py` then reads the roles.

    read(pdf_bytes) -> (statement, doi)
        statement: the statement as one line of text, heading included; None when the PDF has none, or only part of one
        doi:       the AGU DOI the PDF prints on those pages (lower case), so the caller can check it is the work's paper

A statement with no "Writing" line (CRediT lists print them last), or one that ends in the middle of a list of names, is
cut short and counts as none: a partial list would look complete. Needs PyMuPDF, which is not thread-safe: one call at a
time per process.
"""
import re
from collections import Counter

READER_VERSION = "agu-sidebar-2"

MAX_PAGES = 4  # the article's first page is page 1, or 2-3 behind a repository's cover sheet
COLUMN = 0.27  # the sidebar runs from 31 to 150 of 601 pt; the body next to it starts at ~165
TOP, BOTTOM = 0.10, 0.95  # page headers sit above 79 of 788 pt, footers ("SMITH ET AL.  2 of 17") below 749
_TEXT = 2  # PyMuPDF flags: keep spaces, expand ligatures, no images

_HEADING = re.compile(r"^\s*Author\s+Contributions?\s*:", re.I)
_END = re.compile(r"©|\(c\) 20\d\d|^This is an open access article|^This article (?:has been|is a) ", re.I)
_TERM = re.compile(
    r"^\s*(?:conceptuali[sz]ation|data curation|formal analysis|funding acquisition|investigation|methodology"
    r"|project administration|resources|software|supervision|validation|visuali[sz]ation|writing\b[^:\n]{0,30})\s*:", re.I)
_WRITING = re.compile(r"original\s+draft|review\s*(?:&|and)\s*editing", re.I)
_OPEN = re.compile(r"(?:[,:;&‐–-]|\band)$", re.I)
_DOI = re.compile(r"10\.1029/\d{4}[A-Z]{2,4}\d{6}", re.I)


def _lines(page):
    """(x0, y0, x1, y1, text) of the page's lines between header and footer, top to bottom."""
    height = page.rect.height
    out = [(*ln["bbox"], "".join(s["text"] for s in ln["spans"]).strip())
           for b in page.get_text("dict", flags=_TEXT)["blocks"] for ln in b.get("lines", [])]
    return sorted((x for x in out if x[4] and x[1] >= TOP * height and x[3] <= BOTTOM * height),
                  key=lambda x: (round(x[1]), x[0]))


def _column_run(lines, edge):
    """The lines that lie in the left column, from the first one down to where the column ends: a line that starts in it
    and runs past its edge (body text across the page, or a manuscript with no sidebar), or the licence."""
    run = []
    for x0, y0, x1, y1, text in lines:
        if x0 >= edge:
            continue
        if x1 > edge or _END.search(text):
            break
        run.append((x0, y0, x1, y1, text))
    return run


def _beside_body(run, lines, edge):
    return any(b[0] >= edge and b[1] < r[3] and b[3] > r[1] for r in run for b in lines)


def _one_line(parts):
    text = re.sub(r"(?<=\w)([‐-])\n(?=\w)", r"\1", "\n".join(parts))  # "Meyer‐\nVernet" is one name
    return re.sub(r"\s+", " ", text).strip()


def read(pdf_bytes):
    import pymupdf

    with pymupdf.open(stream=pdf_bytes, filetype="pdf") as doc:
        for i in range(min(MAX_PAGES, len(doc))):
            edge, lines = doc[i].rect.width * COLUMN, _lines(doc[i])
            start = next((k for k, ln in enumerate(lines) if ln[2] <= edge and _HEADING.search(ln[4])), None)
            if start is None:
                continue
            parts = [ln[4] for ln in _column_run(lines[start:], edge)]
            # the rest of the list: the top of the next page's column, when that page keeps the column free for it
            for j in range(i + 1, min(i + 3, len(doc))):
                edge, lines = doc[j].rect.width * COLUMN, _lines(doc[j])
                run = _column_run(lines, edge)
                if not run or not (any(_TERM.search(r[4]) for r in run) or _beside_body(run, lines, edge)):
                    break
                parts += [r[4] for r in run]
                if run[-1][3] < 0.85 * doc[j].rect.height:
                    break
            dois = Counter(d.lower() for p in range(min(i + 2, len(doc))) for d in _DOI.findall(doc[p].get_text()))
            text = _one_line(parts)
            whole = _WRITING.search(text) and not _OPEN.search(text)
            return (text if whole else None), (dois.most_common(1)[0][0] if dois else None)
    return None, None
