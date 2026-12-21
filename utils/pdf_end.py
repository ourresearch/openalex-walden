"""Where a PDF ends: cut web junk after its last valid end, and spot a file that was cut short (oxjob #981).

Some servers append their page template, hidden spam links or zero padding after a complete PDF; some downloads stop
before the end. A PDF ends with `startxref N %%EOF`, where N is the byte its cross-reference table starts at.

The same file is in walden (utils/pdf_end.py) and taxicab (openalex_taxicab/pdf_end.py): change both.
"""
import re

_POINTER = re.compile(rb"startxref[\s\x00]+(\d{1,18})[\s\x00]*$")
_XREF = re.compile(rb"[\s\x00]*(?:xref|\d+\s+\d+\s+obj)")
_OBJECT = re.compile(rb"\d+\s+\d+\s+obj\b")
_BLANK = b" \t\r\n\x0c\x00"
PADDING_KEPT = 512  # readers look for the end in the last 1,024 bytes


def pdf_end(content):
    """(kind, end). `end` is the offset just past the last end marker, or None.

    whole     ends with its end marker (a little blank space may follow): keep the bytes as they are
    junk      complete, then something that is not PDF: keep content[:end]
    loose     ends with its end marker, but the marker's offset is a little wrong; readers rebuild it: keep as is
    cut       no end marker after the last object, or the marker points past the end of the file: bytes are missing
    """
    eof = content.rfind(b"%%EOF")
    if eof < 0:
        return "cut", None
    last = eof
    while eof >= 0:  # the last marker may be inside the junk (an HTML page about PDFs), so step back to a valid one
        pointer = _POINTER.search(content[max(0, eof - 64):eof])
        if pointer and _lands(content, int(pointer.group(1)), eof):
            break
        eof = content.rfind(b"%%EOF", 0, eof)
    valid = eof >= 0
    if not valid:
        eof = last
        pointer = _POINTER.search(content[max(0, eof - 64):eof])
        if pointer and int(pointer.group(1)) > len(content):
            return "cut", None
    end = eof + 5
    if _OBJECT.search(content, end):  # objects after the end: an update to the PDF that was cut off
        return "cut", None
    rest = content[end:]
    if not rest.strip(_BLANK) and len(rest) <= PADDING_KEPT:
        return ("whole" if valid else "loose"), end
    end += 2 if rest[:2] == b"\r\n" else 1 if rest[:1] in (b"\r", b"\n") else 0
    return ("junk" if valid else "loose"), end


def _lands(content, offset, eof):
    """Does startxref's offset point at a cross-reference table or stream? Offsets may count from the %PDF header."""
    header = max(0, content[:1024].find(b"%PDF-"))
    return any(o < eof and _XREF.match(content[o:o + 40]) for o in {offset, offset + header})
