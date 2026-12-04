"""oxjob #2894: Crossref name-only contributors that end in a country are dropped next to people.

Plain Python (no Spark): cut the #2894 constants out of Crossref.py and run AFF_PLACE_LINE with `re` (it uses no
\\p{..} classes, so Java and Python read it the same); the person guard is checked with \\p{Lu}/\\p{Ll} narrowed to
Latin letters. The full rule ran in local PySpark 3.5 on 33,211 raw Crossref author arrays (oxjob #2894 work/).
"""
import ast
import re
from pathlib import Path

CROSSREF = (Path(__file__).resolve().parents[1] / "Crossref.py").read_text()


def _ns():
    """The #2894 constants, read with ast: string literals, lists of them, + and "|".join(NAME) only."""
    block = CROSSREF[CROSSREF.index("AFF_COUNTRIES = ["):CROSSREF.index("def is_not_place_line")]
    ns = {}

    def ev(node):
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, ast.List):
            return [ev(e) for e in node.elts]
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            return ev(node.left) + ev(node.right)
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "join"
                and len(node.args) == 1 and isinstance(node.args[0], ast.Name)):
            return ev(node.func.value).join(ns[node.args[0].id])
        raise ValueError(ast.dump(node))

    for stmt in ast.parse(block).body:
        ns[stmt.targets[0].id] = ev(stmt.value)
    return ns


NS = _ns()
PLACE = NS["AFF_PLACE_LINE"]
GUARD = NS["AFF_PERSON_COMMA_COUNTRY"].replace(r"\p{Ll}", "a-zß-öø-ÿ").replace(r"\p{Lu}", "[A-ZÀ-ÖØ-Þ]")

DROPPED = [  # W2791594447 (10.19103/as.2017.0023.14) and lines seen in crossref_parsed, 4 Dec 2026
    "ENSFEA, INRA AGIR, France",
    "CNRS LIPM, INRA AGIR, France",
    "Ecole Supérieure d’Agricultures, France",
    "INRA AGIR, France",
    "CIRAD, France",
    "Teagasc, Ireland",
    "USDA-ARS, USA",
    "Embrapa Forestry, Brazil",
    "Laboratório de Virologia, Porto Velho, RO, Brazil.",
    "JSC «Uralmekhanobr» (Ekaterinburg, Russia)",
    "Consejo Nacional de Investigaciones Científicas y Técnicas; Argentina",
    "Запорізький національний університет, Україна",
    "Bioversity International, Nairobi, Kenya",
    "National Astrophysical Observatory of Georgia, Tbilisi, Georgia",
    "Asian Development Bank, The Philippines",
    "Independent Researcher, Lagos, Nigeria;",
    "IITA, Bénin",
]
KEPT = [
    "Geological Survey (U.S.)",          # corporate heading, no comma before the country
    "Edition Diskord (Germany)",
    "The X Study Group",
    "INRAE",
    "Smith, Jordan",                     # Surname, a country that is also a given name
    "Van Dyke, Kenya",
    "France Telecom",
]


def _drops(name):
    return bool(re.search(PLACE, name)) and not re.search(GUARD, name)


def test_affiliation_lines_ending_in_a_country_drop():
    assert [n for n in DROPPED if not _drops(n)] == []


def test_people_and_bare_headings_stay():
    assert [n for n in KEPT if _drops(n)] == []


def test_rule_runs_in_the_parse_chain():
    body = CROSSREF[CROSSREF.index("def filter_valid_authors"):CROSSREF.index("# COMMAND ----------",
                                                                             CROSSREF.index("def filter_valid_authors"))]
    assert "place_lines & F.exists(both, is_person_entry), F.filter(both, is_not_place_line)" in body
    assert "~F.col(\"publisher\").isin(PLACE_LINE_EXCLUDED_PUBLISHERS)),  # oxjob #2894" in CROSSREF


def test_osti_is_left_to_its_own_job():
    # oxjob #2651 holds OSTI's research-organisation and sponsor seats for OSTI's own record
    assert "Office of Scientific and Technical Information (OSTI)" in NS["PLACE_LINE_EXCLUDED_PUBLISHERS"]
