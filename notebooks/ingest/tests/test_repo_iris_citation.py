"""oxjob #2850: Italian IRIS records name their journal or book, volume and pages as dc:relation key:value strings.

Repo.py and RepoBackfill.py each hold the same pure-Python block (iris_citation and its constants). Plain Python, no
Spark: cut the block out of each notebook, check the two are identical, write it out as a module, import it and run it on dc:relation
values seen in repo_items and repo_items_backfill (10 Dec 2026).
"""
import sys
from pathlib import Path

import pytest

INGEST = Path(__file__).resolve().parents[1]
START = "# --- iris citation block (oxjob #2850): start."
END = "# --- iris citation block (oxjob #2850): end ---"


def _block(name):
    text = (INGEST / name).read_text()
    body = text[text.index(START):text.index(END)]
    return body.split("\n", 1)[1]  # without the start marker line, which names the other notebook


@pytest.fixture(scope="module")
def iris_citation(tmp_path_factory):
    folder = tmp_path_factory.mktemp("iris")
    (folder / "iris_block_2850.py").write_text("import html\nimport re\n\n" + _block("Repo.py"))
    sys.path.insert(0, str(folder))
    try:
        import iris_block_2850
    finally:
        sys.path.remove(str(folder))
    return iris_block_2850.iris_citation


def test_both_notebooks_hold_the_same_block():
    assert _block("Repo.py") == _block("RepoBackfill.py")


def test_both_notebooks_apply_it():
    for name in ("Repo.py", "RepoBackfill.py"):
        text = (INGEST / name).read_text()
        assert "iris_citation_udf(" in text.split(END, 1)[1], name
        assert "exists(ids, id -> id.namespace = 'doi')" in text, name  # biblio only from records without a DOI


@pytest.mark.parametrize("relations, expected", [
    # FLORE, ZD 29471 (W7017199658): Marcellini, Rend. Mat. 13 (1980) 271-281
    (["volume:13", "firstpage:271", "lastpage:281", "journal:RENDICONTI DI MATEMATICA"],
     ["RENDICONTI DI MATEMATICA", "13", None, "271", "281"]),
    # UNICA (W2950815368): a chapter; its ISBN, series and editors are other keys
    (["info:eu-repo/semantics/altIdentifier/isbn/9788875941376", "ispartofbook:CVPAE. Riletture e novità", "volume:41",
      "firstpage:127", "lastpage:155", "numberofpages:29", "serie:EPIGR. ANTICH.", "alleditors:Giulia Baratta"],
     ["CVPAE. Riletture e novità", "41", None, "127", "155"]),
    # Bologna (W3087892747): the issue holds the year; kept as the record gives it
    (["volume:93", "issue:2016", "firstpage:277", "lastpage:281", "numberofpages:5",
      "journal:STUDI E PROBLEMI DI CRITICA TESTUALE"],
     ["STUDI E PROBLEMI DI CRITICA TESTUALE", "93", "2016", "277", "281"]),
    # PORTO@Iris (W1000325992): a Roman volume
    (["volume:XLVII", "firstpage:177", "lastpage:188",
      "journal:BOLLETTINO DELLA SOCIETÀ PIEMONTESE DI ARCHEOLOGIA E BELLE ARTI"],
     ["BOLLETTINO DELLA SOCIETÀ PIEMONTESE DI ARCHEOLOGIA E BELLE ARTI", "XLVII", None, "177", "188"]),
    # the backfill's raw XML keeps entities
    (["journal:ASTRONOMY &amp; ASTROPHYSICS", "volume:600"], ["ASTRONOMY & ASTROPHYSICS", "600", None, None, None]),
    (["journal:RESPONSABILIT&#192; CIVILE E PREVIDENZA", "firstpage: 12 "],
     ["RESPONSABILITÀ CIVILE E PREVIDENZA", None, None, "12", None]),
    # placeholders: the container falls back to the book, then to nothing
    (["journal:-", "ispartofbook:Atti del Convegno", "firstpage:5"], ["Atti del Convegno", None, None, "5", None]),
    (["ispartofbook:Titolo volume non avvalorato", "firstpage:1", "lastpage:10"], [None, None, None, "1", "10"]),
    (["ispartofbook:Web Repository", "firstpage:N/A", "lastpage:\"-\""], [None, None, None, None, None]),
    (["journal:IL FORO ITALIANO", "volume:Publish Ahead of Print", "issue:--", "firstpage:0", "lastpage:n.d."],
     ["IL FORO ITALIANO", None, None, None, None]),
    (["journal:NUOVA SECONDARIA", "volume:La rivista non ha numero di volume", "issue:3"],
     ["NUOVA SECONDARIA", None, "3", None, None]),
    (["journal:PROCEEDINGS OF SCIENCE", "volume:444 - 38th International Cosmic Ray Conference (ICRC2023)"],
     ["PROCEEDINGS OF SCIENCE", None, None, None, None]),
    # generic book titles are what the record says: kept
    (["ispartofbook:Book of Abstracts", "firstpage:33"], ["Book of Abstracts", None, None, "33", None]),
    # the first value of a key wins; empty entries are skipped
    (["journal:FIRST", None, "", "journal:SECOND", "volume:1", "volume:2"], ["FIRST", "1", None, None, None]),
    # a page alone is the convention too
    (["firstpage:e0123456"], [None, None, None, "e0123456", None]),
])
def test_iris_citation(iris_citation, relations, expected):
    assert iris_citation(relations) == expected


@pytest.mark.parametrize("relations", [
    None,
    [],
    ["http://hdl.handle.net/11584/255246"],
    ["issue:7"],  # Lirias (KU Leuven): an issue alone is not the convention
    ["issue: 3 (1962)", "Volume: os-9", "Practical Anthropology"],  # Caldas: other keys
    ["volume:12", "lastpage:20"],
    ["info:eu-repo/semantics/altIdentifier/wos/WOS:000123"],
])
def test_records_without_the_convention(iris_citation, relations):
    assert iris_citation(relations) is None


def test_line_breaks_become_one_space(iris_citation):
    # repo_items_backfill (oai:iris.unipa.it:10447/295680): '&#13;' and the raw XML's JSON-escaped '\n'
    assert iris_citation(["ispartofbook:SIAM Conference on IMAGING SCIENCE&#13;\\nBook of abstracts"]) == \
        ["SIAM Conference on IMAGING SCIENCE Book of abstracts", None, None, None, None]
    assert iris_citation(["journal:RIVISTA DI DIRITTO\n  DELL'ECONOMIA"])[0] == "RIVISTA DI DIRITTO DELL'ECONOMIA"


def test_double_escaped_names(iris_citation):
    # repo_items_backfill (oai:cris.unibo.it:11585/837532): the export escaped '&' twice
    assert iris_citation(["journal:ETICA &amp;amp; POLITICA"])[0] == "ETICA & POLITICA"
