"""Cut the "Author Contributions" statement out of the first-page sidebar of an AGU article's PDF (oxjob #2075, ZD 28567).

AGU journals (DOI 10.1029, set by Wiley) print the CRediT statement in a narrow left column on the first page, and let
it run on into the same column of the next page. GROBID drops that column, so the stored full text has no statement or
only a piece of it. This module reads the column from the PDF itself; `utils/credit_statements.py` then reads the roles.

    statement(pdf_bytes) -> str | None
        the statement as one line of text, heading included; None when the PDF has none, or only part of one

A statement with no "Writing" line is cut short (CRediT lists print them last), so it counts as none: a partial list
would look complete. Needs PyMuPDF, which is not thread-safe: one call at a time per process.
"""
import re

READER_VERSION = "agu-sidebar-1"

MAX_PAGES = 4  # the article's first page is page 1, or 2-3 behind a repository's cover sheet
COLUMN = 0.27  # the sidebar ends at 150 of 601 pt
LINE_GAP = 8  # pt between two lines' boxes; sidebar lines are ~3 pt apart, its sections 13+
_TEXT_ONLY = 1 | 2  # keep ligatures and spaces, no images

_HEADING = re.compile(r"Author\s+Contributions?\s*:", re.I)
_END = re.compile(r"©|\bThis is an open access article|\bThis article (?:has been|is a) ", re.I)
_TERM_LINE = re.compile(
    r"^\s*(?:conceptuali[sz]ation|data curation|formal analysis|funding acquisition|investigation|methodology"
    r"|project administration|resources|software|supervision|validation|visuali[sz]ation|writing\b[^:\n]{0,30})\s*:",
    re.I | re.M)
_WRITING = re.compile(r"original\s+draft|review\s*(?:&|and)\s*editing", re.I)


def _column(page):
    """The text in the page's left column, top to bottom, as paragraphs (a gap of more than a line ends one). Cut line by
    line: PyMuPDF sometimes puts the sidebar and the body next to it in one block."""
    edge = page.rect.width * COLUMN
    lines = [(ln["bbox"], "".join(s["text"] for s in ln["spans"]))
             for b in page.get_text("dict", flags=_TEXT_ONLY)["blocks"] for ln in b.get("lines", [])
             if ln["bbox"][2] <= edge]
    paragraphs, bottom = [], None
    for box, text in sorted(lines, key=lambda x: (round(x[0][1]), x[0][0])):
        if bottom is None or box[1] - bottom > LINE_GAP:
            paragraphs.append([])
        paragraphs[-1].append(text)
        bottom = box[3]
    return ["\n".join(p) for p in paragraphs]


def _one_line(text):
    text = re.sub(r"(?<=\w)([‐-])\n(?=\w)", r"\1", text)  # "Meyer‐\nVernet" is one name
    return re.sub(r"\s+", " ", text).strip()


def statement(pdf_bytes):
    import pymupdf

    with pymupdf.open(stream=pdf_bytes, filetype="pdf") as doc:
        for i in range(min(MAX_PAGES, len(doc))):
            column = "\n".join(_column(doc[i]))
            start = _HEADING.search(column)
            if not start:
                continue
            first = column[start.start():]
            end = _END.search(first)
            text = first[:end.start()] if end else first
            if i + 1 < len(doc):
                # the rest of the list, if the next page's column goes on with it
                more = _column(doc[i + 1])
                with_terms = [k for k, t in enumerate(more) if _TERM_LINE.search(t)]
                if with_terms:
                    text += "\n" + "\n".join(more[:with_terms[-1] + 1])
            text = _one_line(text)
            return text if _WRITING.search(text) else None
    return None
