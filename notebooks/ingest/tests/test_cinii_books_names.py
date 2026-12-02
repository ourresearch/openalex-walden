"""oxjob #2631: NACSIS-CAT (CiNii Books) name headings -> byline names.

CiniiBooks.py holds a pure-Python block (nacsis_name, nacsis_byline). Plain Python, no Spark: cut the block out of the
notebook and run it on headings seen in NII's NACSIS-CAT open data (dump of 2026-10-01).
"""
from pathlib import Path

import pytest

INGEST = Path(__file__).resolve().parents[1]
START = "# --- cinii names block (oxjob #2631): start."
END = "# --- cinii names block (oxjob #2631): end ---"


def _ns():
    text = (INGEST / "CiniiBooks.py").read_text()
    body = text[text.index(START):text.index(END)].split("\n", 1)[1]
    ns = {}
    exec(body, ns)
    return ns


NS = _ns()


@pytest.mark.parametrize("heading,name,is_person", [
    ("Maigne, Robert", "Robert Maigne", True),
    ("Gilbert, W. S. (William Schwenck)", "W. S. Gilbert", True),
    ("Kolʹt︠s︡ov, A. V. (Alekseĭ Vasilʹevich)", "A. V. Kolʹtsov", True),
    ("Teixeira, Pedro, b. ca. 1570", "Pedro Teixeira", True),
    ("Contarini, Ambrogio, 15th cent.", "Ambrogio Contarini", True),
    ("Graun, Johann Gottlieb, 1702 or 3", "Johann Gottlieb Graun", True),
    ("Cavour, Camillo Benso, conte di", "Camillo Benso Cavour", True),
    ("Boxer, Arabella, Lady", "Arabella Boxer", True),
    ("Prado, Andrés de, fl. 1663", "Andrés de Prado", True),
    ("Thaʿālibī, ʿAbd al-Malik ibn Muḥammad, 961 or 2 or 8", "ʿAbd al-Malik ibn Muḥammad Thaʿālibī", True),
    ("Jagel, Armin 1966-", "Armin Jagel", True),
    ("Vyāsa Bhāṇḍa, 15th cent", "Vyāsa Bhāṇḍa", True),
    ("渡辺, 信三 ", "渡辺 信三", True),
    ("三亭, 春馬 (2世)", "三亭 春馬", True),
    ("国際交流基金アジアセンター", "国際交流基金アジアセンター", False),
    ("Museum of Modern Art (New York, N.Y.)", "Museum of Modern Art", False),
    ("International On-Line Information Meeting", "International On-Line Information Meeting", False),
    ("Conference on Priorities in Prosthetic and Orthotic Practice, Dundee, Scot., 1969",
     "Conference on Priorities in Prosthetic and Orthotic Practice", False),
    ("Torrelavega (Spain). Excmo. Ayuntamiento", "Torrelavega. Excmo. Ayuntamiento", False),
    ("Fedoseev, Gr. (Grigoriĭ)", "Gr. Fedoseev", True),
    ("Homer", "Homer", True),
    ("Banker Research Unit", "Banker Research Unit", False),
    ("Dante Alighieri", "Dante Alighieri", True),
    ("Berliner Philharmoniker", "Berliner Philharmoniker", False),
    ("International Monetary Fund", "International Monetary Fund", False),
    ("Voltaire, 1694-1778", "Voltaire", True),
    ("United States. Bureau of Labor Statistics", "United States. Bureau of Labor Statistics", False),
    ("Bundeszentrale für Politische Bildung (Germany)", "Bundeszentrale für Politische Bildung", False),
    ("", None, False),
])
def test_name(heading, name, is_person):
    assert NS["nacsis_name"](heading) == (name, is_person)


def test_bodies_only_without_persons():
    assert NS["nacsis_byline"](["石坂, 健治", "国際交流基金アジアセンター"]) == ["石坂 健治"]
    assert NS["nacsis_byline"](["Museum of Modern Art (New York, N.Y.)"]) == ["Museum of Modern Art"]


def test_order_kept_and_duplicates_dropped():
    assert NS["nacsis_byline"](["Savitzkaya, Eugène", "Demoulin, Laurent", "Savitzkaya, Eugène, 1955-"]) == \
        ["Eugène Savitzkaya", "Laurent Demoulin"]


def test_a_single_name_author_stays_beside_a_translator():
    assert NS["nacsis_byline"](["Homer", "Lattimore, Richmond"]) == ["Homer", "Richmond Lattimore"]


def test_a_body_without_a_comma_leaves_the_person_alone():
    assert NS["nacsis_byline"](["Thorn, Philip", "Banker Research Unit"]) == ["Philip Thorn"]


@pytest.mark.parametrize("heading,kind,name,is_person", [
    ("Le Corbusier", "Person", "Le Corbusier", True),
    ("Plato B.C.", "Person", "Plato", True),
    ("Demosthenes B.C.", "Person", "Demosthenes", True),
    ("Great Britain", "Organization", "Great Britain", False),
    ("Kew Chromosome Conference", "Group", "Kew Chromosome Conference", False),
    ("近畿大学薬学総合研究所", "Agent", "近畿大学薬学総合研究所", False),
    ("井端, 正幸", "Agent", "井端 正幸", True),
    ("Smith Barney Research", "Organization", "Smith Barney Research", False),
])
def test_name_with_authority_kind(heading, kind, name, is_person):
    assert NS["nacsis_name"](heading, kind) == (name, is_person)


def test_kinds_line_up_with_headings():
    assert NS["nacsis_byline"](["Ahl, David H.", "Creative Computing"], ["Person", "Organization"]) == ["David H. Ahl"]
    assert NS["nacsis_byline"](["Ahl, David H."], None) == ["David H. Ahl"]
