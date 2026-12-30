"""arXiv LaTeX source, as reported (oxjob #3581). Reads one item of arXiv's bulk source tars (s3://arxiv/src, requester
pays): a gzipped .tex, a gzipped tar of the submission, or a PDF-only upload. Keeps every .tex/.ltx file's text and the
author-block commands of each file's front matter (\\author, \\email, \\affiliation, \\thanks, \\orcid, ...) in document
order, with the emails and ORCID iDs found there. Nothing is tied to authors here: that is later work.
"""
import gzip
import io
import re
import tarfile

EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}")
MASK = re.compile(r"[^\s{}(),;]*@[A-Za-z0-9][^\s{}(),;]*")  # anything address-shaped, LaTeX-escaped or grouped
ORCID = re.compile(r"(?<![\d-])(\d{4}-\d{4}-\d{4}-\d{3}[\dX])(?![\d-])")
COMMANDS = ("author", "authors", "email", "emails", "emailAdd", "ead", "affiliation", "affiliations", "affil",
            "altaffiliation", "address", "institute", "institution", "inst", "thanks", "footnote", "orcid", "orcidlink",
            "orcidID", "orcidicon", "correspondingauthor", "corresp", "icmlauthor", "icmlaffiliation",
            "icmlcorrespondingauthor", "IEEEauthorblockN", "IEEEauthorblockA", "name", "fnmark", "fntext", "cortext")
CMD = re.compile(r"\\(" + "|".join(sorted(COMMANDS, key=len, reverse=True)) + r")(?![A-Za-z])\*?\s*(\[[^\]]{0,500}\])?\s*\{")
FRONT_END = re.compile(r"\\maketitle(?![A-Za-z])|\\section\*?\s*\{")
BEGIN_DOC = re.compile(r"\\begin\s*\{\s*document\s*\}")
OLD_ID = re.compile(r"^([a-z-]+(?:\.[A-Z]{2})?)(\d{7})$")
MAX_FILE = 20_000_000
MAX_ITEM = 400_000_000


def arxiv_id(item_name):
    base = item_name.rsplit("/", 1)[-1]
    base = re.sub(r"\.(gz|pdf)$", "", base)
    m = OLD_ID.match(base)
    return f"{m.group(1)}/{m.group(2)}" if m else base


def strip_comments(t):
    return "\n".join(re.sub(r"(?<!\\)%.*", "", ln) for ln in t.splitlines())


def braced(t, i, limit=20000):
    """Text of the brace group whose '{' is t[i-1]."""
    d, j, end = 1, i, min(len(t), i + limit)
    while j < end and d:
        c = t[j]
        if c == "\\":
            j += 2
            continue
        d += 1 if c == "{" else -1 if c == "}" else 0
        j += 1
    return t[i:j - 1] if d == 0 else t[i:j]


def front(t):
    """Front matter: up to the first \\maketitle or \\section after \\begin{document} (the preamble often redefines
    both), else the whole file."""
    b = BEGIN_DOC.search(t)
    m = FRONT_END.search(t, b.end() if b else 0)
    return t[:m.start()] if m else t


def mask(s):
    """s with every address-shaped token replaced by [email] (for copies outside the restricted catalog)."""
    return MASK.sub("[email]", s) if s else s


def unescape(s):
    return s.replace("\\_", "_").replace("\\-", "").replace("{\\tt", " ").replace("\\@", "@")


def author_commands(text, file_name):
    t = front(strip_comments(text))
    out = []
    for m in CMD.finditer(t):
        out.append({"file": file_name, "pos": m.start(), "cmd": m.group(1),
                    "opt": (m.group(2) or "")[1:-1] or None, "arg": braced(t, m.end())})
    return out, t


def tex_files(item_name, data):
    """(kind, {file name: text}) for one item of a source tar."""
    if item_name.endswith(".pdf"):
        return "pdf_only", {}
    try:
        raw = gzip.decompress(data)
    except (OSError, EOFError):
        return "other", {}
    files = {}
    try:
        with tarfile.open(fileobj=io.BytesIO(raw)) as tf:
            for m in tf.getmembers():
                if m.isfile() and m.name.lower().endswith((".tex", ".ltx")) and m.size <= MAX_FILE:
                    files[m.name] = tf.extractfile(m).read().decode("utf-8", "replace")
    except tarfile.ReadError:
        if len(raw) <= MAX_FILE:
            t = raw.decode("utf-8", "replace")
            if "\\document" in t or "\\begin{" in t or "\\author" in t:
                files["main.tex"] = t
    return ("latex" if files else "other"), files


def paper(item_name, data, listed=lambda e: False):
    """One output row (without tar fields) for one item. `listed(address)` says an address is on the delete list:
    such addresses are left out of `emails` and replaced by [removed] in every text kept."""
    kind, files = tex_files(item_name, data)
    commands, emails, orcids = [], [], []
    for name, text in files.items():
        cmds, region = author_commands(text, name)
        commands += cmds
        emails += [e.lower().rstrip("._-") for e in EMAIL.findall(unescape(region))]
        orcids += ORCID.findall(text)
    gone = {e for e in emails if listed(e)}
    gone_re = re.compile("|".join(re.escape(e).replace("_", r"\\?_") for e in sorted(gone)), re.I) if gone else None

    def scrub(s):
        return gone_re.sub("[removed]", s) if gone_re and s else s

    return {"arxiv_id": arxiv_id(item_name), "item_name": item_name, "kind": kind,
            "files": [{"name": n, "bytes": len(t.encode()), "text": scrub(t)} for n, t in files.items()],
            "commands": [dict(c, arg=scrub(c["arg"])) for c in commands],
            "emails": [e for e in dict.fromkeys(emails) if e not in gone],
            "orcids": list(dict.fromkeys(orcids))}


def items(fileobj):
    """(member name, member size, bytes or None when over MAX_ITEM) for each file of a source tar, streamed."""
    with tarfile.open(fileobj=fileobj, mode="r|") as outer:
        for m in outer:
            if not m.isfile():
                continue
            f = outer.extractfile(m)
            yield m.name, m.size, (f.read() if m.size <= MAX_ITEM else None)
