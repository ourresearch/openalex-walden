import gzip
import io
import tarfile

from utils import arxiv_latex as al

REVTEX = r"""\documentclass{revtex4-2}
\let\oldsection\section
\renewcommand\section{\oldsection}
% \author{Commented Out}\email{old@x.org}
\begin{document}
\title{T}
\author{Ann Lee}\email{ann\_lee@uni.edu}\affiliation{Dept. of Physics, Uni}
\author{Bo Chen\orcidlink{0000-0002-1825-0097}}\email{bo@lab.org}
\maketitle
\section{Intro} contact more@later.org
\end{document}
"""


def gz_tar(files):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        for name, text in files.items():
            b = text.encode()
            info = tarfile.TarInfo(name)
            info.size = len(b)
            tf.addfile(info, io.BytesIO(b))
    return gzip.compress(buf.getvalue())


def test_front_matter_commands_in_order():
    r = al.paper("2601/2601.00001.gz", gzip.compress(REVTEX.encode()))
    assert r["kind"] == "latex" and r["arxiv_id"] == "2601.00001"
    assert [c["cmd"] for c in r["commands"]] == ["author", "email", "affiliation", "author", "orcidlink", "email"]
    assert r["emails"] == ["ann_lee@uni.edu", "bo@lab.org"]
    assert r["orcids"] == ["0000-0002-1825-0097"]


def test_tar_submission_and_old_ids():
    data = gz_tar({"paper/main.tex": REVTEX, "fig.png": "x"})
    r = al.paper("9912/hep-th9912001.gz", data)
    assert r["arxiv_id"] == "hep-th/9912001"
    assert [f["name"] for f in r["files"]] == ["paper/main.tex"]
    assert al.paper("2601/2601.00004.pdf", b"%PDF")["kind"] == "pdf_only"


def test_delete_list_removes_address_everywhere():
    r = al.paper("2601/2601.00001.gz", gzip.compress(REVTEX.encode()), listed=lambda e: e == "ann_lee@uni.edu")
    assert r["emails"] == ["bo@lab.org"]
    assert "ann" not in r["files"][0]["text"].split("[removed]")[1][:5]
    assert "ann\\_lee@uni.edu" not in r["files"][0]["text"]
    assert all("ann" not in (c["arg"] or "") for c in r["commands"] if c["cmd"] == "email")


def test_items_streams_a_source_tar():
    inner = gzip.compress(REVTEX.encode())
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        info = tarfile.TarInfo("2601/2601.00001.gz")
        info.size = len(inner)
        tf.addfile(info, io.BytesIO(inner))
    buf.seek(0)
    assert [(n, s) for n, s, _ in al.items(buf)] == [("2601/2601.00001.gz", len(inner))]


def test_mask_hides_escaped_addresses():
    assert al.mask(r"\email{ann\_lee@uni.edu} and bo@lab.org") == r"\email{[email]} and [email]"
    assert al.mask(r"\{ann, bo\}@uni.edu") == r"\{ann, bo\}[email]"
