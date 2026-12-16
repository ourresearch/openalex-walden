"""oxjob #3589: DSpace and EPrints records state their volume, issue and pages in their own citation, sent as a dc:identifier.

Repo.py and RepoBackfill.py each hold the same pure-Python block (identifier_citation and its constants), which reads #3361's
word lists from the ojs citation block, also held by both. Plain Python, no Spark: cut both blocks out of each notebook,
check the copies are identical, write them out as a module, import it and run it on dc:identifier values read from
repo_items (16 Dec 2026).
"""
import sys
from pathlib import Path

import pytest

INGEST = Path(__file__).resolve().parents[1]
BLOCKS = (("# --- ojs citation block (oxjob #3361): start.", "# --- ojs citation block (oxjob #3361): end ---"),
          ("# --- identifier citation block (oxjob #3589): start.", "# --- identifier citation block (oxjob #3589): end ---"))


def _block(name, start, end):
    text = (INGEST / name).read_text()
    body = text[text.index(start):text.index(end)]
    return body[body.index(" ---\n") + 5:]  # without the start marker, which names the other notebook


@pytest.fixture(scope="module")
def identifier_citation(tmp_path_factory):
    folder = tmp_path_factory.mktemp("idc")
    body = "\n".join(_block("Repo.py", *b) for b in BLOCKS)
    (folder / "idc_block_3589.py").write_text("import html\nimport re\n\n" + body)
    sys.path.insert(0, str(folder))
    try:
        import idc_block_3589
    finally:
        sys.path.remove(str(folder))
    return idc_block_3589.identifier_citation


@pytest.mark.parametrize("start, end", BLOCKS)
def test_both_notebooks_hold_the_same_blocks(start, end):
    assert _block("Repo.py", start, end) == _block("RepoBackfill.py", start, end)


def test_both_notebooks_apply_it():
    for name in ("Repo.py", "RepoBackfill.py"):
        text = (INGEST / name).read_text()
        assert "identifier_citation_udf(" in text and "CITATION_IDENTIFIER_GATE" in text, name


@pytest.mark.parametrize("identifiers, expected", [
    (["Endocrine Journal, T. 67, nr 3, s. 367-371", "0918-8959"], ["67", "3", "367", "371"]),  # Jagiellonian RUJ
    (["Свободная мысль. – 2015. – № 2. – С. 81-94"], [None, "2", "81", "94"]),  # BNTU
    (["Revista CEJ, Brasília, v. 21, n. 72, p. 54-67"], ["21", "72", "54", "67"]),  # BDJur
    (["Vol.66, No.3 (1993.3) p.138-150"], ["66", "3", "138", "150"]),  # KOARA
    (["Доклады Академии наук СССР. - 1975. - Т. 221, № 5. - С. 1204-1206"], ["221", "5", "1204", "1206"]),
    (["bibliographicCitation:Archivum Mathematicum, vol. 46(2010), issue 4, pp. 251-262"], ["46", "4", "251", "262"]),
    (["Historische Kring Eemnes, jg. 32 (2010), nr. 4, p. 196-211 , - (2010)"], ["32", "4", "196", "211"]),
    (["Лиса, А. Б. Заголовок / А. Б. Лиса // Специальное образование. — 2024. — № 2 (74). — С. 3-4."], [None, "2", "3", "4"]),
    (["Statistical Science 2011, Vol. 26, No. 2, 161-161"], ["26", "2", None, None]),  # the comma leads to the pages
    (["Royal Society Open Science, T. 9, nr 7", "2054-5703"], ["9", "7", None, None]),
    (["Ferreira, F A 2023, &apos;A Lei do Retorno&apos;, UL-P LAW REVIEW, vol. 17, no. 2, pp. 104-123."],
     ["17", "2", "104", "123"]),  # escaped, as the backfill's raw XML holds it
    (["Mennin, D. (2019) Evaluation of matron ward rounds. Nursing Management, 26 (3). pp. 22-25. ISSN 1354-5760"],
     [None, None, "22", "25"]),  # EPrints: an unlabelled volume (issue) is not read
    (["Memórias do Instituto Oswaldo Cruz, Rio de Janeiro, v. 33, n. 2, p. 1-5, 1938."], ["33", "2", None, None]),  # from page 1
    (["Ruch Literacki, T. 41, nr 1 (238), s. 1-10"], ["41", "1", None, None]),
    (["Frontiers in Bioengineering and Biotechnology, 2021, vol. 8, articl. no. 614510"], ["8", None, None, None]),
    (["Catalysis Science & Technology, T. 12, nr 6, s. 1892-1901"], ["12", "6", "1892", "1901"]),  # pages, not years
    (["Сільський інженер. 2009. 10 березня (№ 81). С. 5."], [None, "81", None, None]),  # an issue beside a lone page
])
def test_reads_the_citation(identifier_citation, identifiers, expected):
    assert identifier_citation(identifiers) == expected


@pytest.mark.parametrize("identifiers", [
    ["RePEc:kap:poprpr:v:37:y:2018:i:5:d:10.1007_s11113-018-9467-3"],  # an id, not a citation
    ["https://doi.org/10.1000/xyz.2020.12", "10.17721/1728-2640.2021.151.11", "ISSN 1234-5678"],
    ["0000-0002-4867-9409", "Scopus 2-s2.0-105024012952", "txdoc: E2200.6 N477"],
    ["Centre for Economic Performance (2004) CP No.30. London School of Economics"],  # a series number, no volume or pages
    ["What's AHEAD in Human Resources, 1998, Supplement No. 8"],
])
def test_states_nothing(identifier_citation, identifiers):
    assert identifier_citation(identifiers) is None


def test_disagreeing_citations_state_no_value(identifier_citation):
    assert identifier_citation(["Journal A, vol. 3, no. 1, pp. 10-20", "Journal A, vol. 4, no. 1, pp. 11-21"]) == \
        [None, "1", None, None]
