"""Where a PDF ends: cut web junk after its last end, and spot a file that was cut short (oxjob #981).

A PDF ends with `startxref <offset> %%EOF`, and the offset names its cross-reference section. Servers append HTML pages,
spam links or zero padding after that end, and some downloads stop before it. Junk is cut only when nothing after the
end looks like PDF, so a later revision is never cut off. A file that lost only the last bytes of its end marker
(servers that send a few blank lines first and count them in the length) has all its content and is kept.
The same file is in walden (utils/pdf_end.py) and taxicab (openalex_taxicab/pdf_end.py): change both."""
import re

# PDF white space includes NUL, which \s leaves out; every repeat is bounded so a long run of digits can't stall a scan
_POINTER = re.compile(rb"startxref[\s\x00]{1,40}(\d{1,18})[\s\x00]*$")
_OBJECT = rb"\d{1,10}[\s\x00]{1,40}\d{1,5}[\s\x00]{1,40}obj\b"
_XREF = re.compile(rb"[\s\x00]*(?:xref|" + _OBJECT + rb")")
_MORE_PDF = re.compile(rb"startxref|(?<!\d)" + _OBJECT)
_LATER_END = re.compile(rb"startxref[\s\x00]{1,40}\d{1,18}[\s\x00]{0,40}%%EOF")
_STOPS_IN_ITS_END = re.compile(rb"startxref[\s\x00]{0,40}\d{0,18}[\s\x00]{0,4}(?:%|%%|%%E|%%EO)?$")
_BLANK = b" \t\r\n\x0c\x00"
PADDING_KEPT = 512


def pdf_end(content):
    """(kind, end) of a PDF's bytes:
    whole  complete, nothing but a little white space after its end
    junk   something else after its end: keep content[:end]
    loose  has an end that this rule can't confirm: keep it as it is (end is None)
    cut    content is missing (end is None)
    """
    if _STOPS_IN_ITS_END.search(content, max(0, len(content) - 80)):
        return "loose", None
    last = content.rfind(b"%%EOF")
    if last < 0:
        return "cut", None
    header = max(0, content[:1024].find(b"%PDF-"))
    eof, unconfirmed = last, None  # the last end whose offset lands; else the last one with an offset at all
    while eof >= 0:
        offset = _pointer(content, eof)
        if _lands(content, offset, eof, header):
            break
        if offset and not unconfirmed:
            unconfirmed = eof, offset
        eof = content.rfind(b"%%EOF", 0, eof)
    valid = eof >= 0
    if not valid:
        eof, offset = unconfirmed or (last, None)
    end = eof + 5
    if _MORE_PDF.search(content, end):  # a later revision: with its own end, or cut off
        return ("loose" if _LATER_END.search(content, end) else "cut"), None
    if not valid and offset and offset > eof:
        return "cut", None
    if len(content) - end <= PADDING_KEPT and not content[end:].strip(_BLANK):
        return ("whole", end) if valid else ("loose", None)
    if not valid and not offset:
        return "loose", None
    newline = content[end:end + 2]
    return "junk", end + (2 if newline == b"\r\n" else 1 if newline[:1] in (b"\r", b"\n") else 0)


def _pointer(content, eof):
    found = _POINTER.search(content[max(0, eof - 64):eof])
    return int(found.group(1)) if found else None


def _lands(content, offset, eof, header):
    """The offset names a cross-reference section before this end, counted from the file's or the %PDF header's start."""
    return offset is not None and any(o < eof and _XREF.match(content[o:o + 128]) for o in (offset, offset + header))
