"""Tests for openalex.dlt.author_statement (oxjob #3359): run from libraries/dlt_utils with python -m pytest tests/test_author_statement.py"""
import json
from pathlib import Path

import pytest

from openalex.dlt import author_statement as A
from openalex.dlt.author_statement import statement


def served(title, authors, work_type="book"):
    suffix, _ = statement(title, authors, work_type)
    assert suffix is None or title.endswith(suffix)
    return title[:len(title) - len(suffix)] if suffix else title


CUT = [  # title as deposited, authors credited, what is served
    ("Oeuvres illustrées. 7, Le chevalier de Maison-Rouge / par Alexandre Dumas ; ill. par E. Lampsonius", ["Dumas, Alexandre (1802-1870). Auteur du texte"],
     "Oeuvres illustrées. 7, Le chevalier de Maison-Rouge"),
    ("Calendar anomalies in selected Asian stock markets / Nur Fathiah Mohd Shah", ["Mohd Shah, Nur Fathiah"], "Calendar anomalies in selected Asian stock markets"),
    ("The hydraulics of culverts /", ["Mavis, F. T.    (Frederic Theodore),    1901-    e"], "The hydraulics of culverts"),
    ("Tentang sastra / oleh Wilson Nadeak", ["Wilson Nadeak"], "Tentang sastra"),
    ("Auditing: an integrated approach / Alvin A. Arens, James K. Loebbecke", ["Alvin A. Arens", "James K. Loebbecke"], "Auditing: an integrated approach"),
    ("Mahmud Tarzi photocopy : forgotten nationalist / by Louis Dupree.", [], "Mahmud Tarzi photocopy : forgotten nationalist"),
    ("溫州基督徒與中國草根全球化 / 曹南來 著", ["曹南來"], "溫州基督徒與中國草根全球化"),
    ("Essai d'une histoire de l'obstétricie. Tome 2 / E.G.J. von Siebold ; traduit de l'allemand... par F.J. Herrgott",
     ["Siebold, Eduard Kaspar Jakob von (1801-1861). Auteur du texte"], "Essai d'une histoire de l'obstétricie. Tome 2"),
    ("Baromètre des sorties culturelles 2025 / SSM Culture", ["France. Ministère de la culture (2017-....). Auteur du texte"], "Baromètre des sorties culturelles 2025"),
]
KEPT = [  # nothing may go
    ("A importância do sono / The importance of sleep", ["Maria Silva"], "article"),
    ("Gabriela Mistral and her Clothing / Gabriela Mistral y su ropa", ["Priscilla Alvarado", "Gabriela Mistral Foundatin"], "article"),
    ("Rapid and Precise Analysis of n-6 / n-3 Fatty Acid Ratio in Human Serum by Reactive Pyrolysis-Gas Chromatography", ["Yasuyuki Ishida"], "article"),
    ("Evidence for Indo-European Alternation of Initial /g w / and / w /", ["Ann Lee"], "article"),
    ("Gendering in / by the Hebrew Bible - ten years later", ["Athalya Brenner"], "article"),
    ("Anorganisch / organische Hybridmaterialien ausgehend von Metalloxid-Aerogelen", ["Michael Krumm"], "dissertation"),
    ("Geologische Bilder / von Bernhard Cotta ; 1. Theil: Geologische Beschreibung von Deutschland", ["Cotta, Bernhard von"], "book"),
    ("MS AM 47, A moral and political survey of America / Nathan Dane, v.4. Image 134", ["Dane, Nathan"], "other"),
    ("Comprendre le Proche-Orient / Frédéric Encel et Eric Keslassy, Paris, Bréal, 2005.", ["Michaël Gutmann"], "article"),
    ("/usr/local and / or", ["Ann Lee"], "article"),
    ("Performance Analysis of Hopping Pattern Based on Permutation for FH / SSMA System", ["Choonsik Yim", "Ryuji Kohno"], "conference-paper"),
    ("A title with no slash by Ann Lee", ["Ann Lee"], "article"),
]


@pytest.mark.parametrize("title,authors,want", CUT)
def test_the_catalogues_statement_goes(title, authors, want):
    assert served(title, authors) == want


@pytest.mark.parametrize("title,authors,work_type", KEPT)
def test_title_text_stays(title, authors, work_type):
    assert served(title, authors, work_type) == title


def test_iucn_assessors():
    import re
    for title, want in (("Lutra lutra: Loy, A., Kranz, A. & Roos, A.", "Lutra lutra"), ("Parasuta nigriceps:", "Parasuta nigriceps"),
                        ("Oncorhynchus nerka (FRASER RIVER, LOWER: Harrison River (late)): Rand, P.S.", "Oncorhynchus nerka (FRASER RIVER, LOWER: Harrison River (late))"),
                        ("Chamaedorea nubium : Perez-Farrera, M., Quero, H. & López-Toledo, L.", "Chamaedorea nubium")):
        assert re.search(A.IUCN_ASSESSORS, title) and re.sub(A.IUCN_ASSESSORS, "", title) == want
    on = A.strip_cell_sql(True)
    assert on.count(A.IUCN_DOI) == 3 and "NOT coalesce(w.doi LIKE" in on   # (2), (4) and the fallback (#3767)
    assert ") QUALIFY row_number() OVER (PARTITION BY id ORDER BY suffix) = 1\n  ) AS s" in on  # one suffix a work, or MERGE fails
    assert "'[(]') = regexp_count(" in on  # a cut never leaves a bracket open
    assert "regexp_extract(w.title, '(\\\\s*:(?:\\\\s+[^:]*)?)$', 1)" in on


def test_odd_inputs():
    assert statement(None, None, None) == (None, "no slash")
    assert statement("The stars / ", None, None)[0] == " / "
    assert statement("/ by Ann Lee", ["Ann Lee"], "book")[0] is None
    assert statement("The stars / Ann Lee", [None, ""], "book")[0] is None


def test_the_sql_functions_body_is_the_module():
    sql = A.function_sql()
    assert ";" not in sql  # the notebook runner would split the cell there
    body = sql.split("AS $$\n", 1)[1].rsplit("$$", 1)[0]
    ns = {}
    code = "def udf(title, authors, work_type):\n" + "\n".join("    " + x for x in body.splitlines())
    exec(compile(code, "udf", "exec"), ns)  # what Databricks does with a Python function's body
    for title, authors, want in CUT:
        got = ns["udf"](title, authors, "book")
        assert got["suffix"] == statement(title, authors, "book")[0] and got["why"]
    assert "STRIP_SWITCH_ON" not in body
    warm = ns["_author_statement"]
    ns["_author_statement"] = ("an older rule", lambda *a: ("wrong", "wrong"))  # a worker that still holds the last rule
    assert ns["udf"]("The stars / by Ann Lee", ["Ann Lee"], "book")["suffix"] == " / by Ann Lee" and ns["_author_statement"][0] == warm[0]
    ns["_author_statement"] = (warm[0], lambda *a: 1 / 0)  # an error on a title keeps that title whole
    assert ns["udf"]("The stars / by Ann Lee", ["Ann Lee"], "book") == {"suffix": None, "why": "error: ZeroDivisionError"}


def test_titles_that_raised_an_error_are_kept():
    for t in ("Example / 1 and 2. — Smith", "Some title / (2020). By John Smith", "Some title / By (2020). Trad. John Smith"):
        assert statement(t, ["Smith", "John Smith"], "book")[0] is None or t.endswith(statement(t, ["Smith", "John Smith"], "book")[0])


def test_random_titles_never_raise():
    import random
    rnd = random.Random(3359)
    bits = ["The stars", " / ", "/", " /", "by ", "By ", "par ", "von ", "Ann Lee", "Lee", "李明", "Гоголь", "(", ")", "[", "]", "2020", ". ", " ; ", ", ",
            " — ", "и др.", "Garci\u0301a", "García", "...", "$c", " : ", "d'", "vol. 2", "\u00a0", "", "؛", "إعداد ", "1 and 2", "&", "é", "\u0301"]
    for _ in range(20000):
        t = "".join(rnd.choice(bits) for _ in range(rnd.randint(1, 9)))
        suffix, why = statement(t, rnd.sample(["Ann Lee", "李明", "García", "Гоголь, Н.В.", "", "2"], 2), rnd.choice(["book", "article", "dissertation", None]))
        assert why and (suffix is None or t.endswith(suffix) and t[:len(t) - len(suffix)].strip())


def test_an_accent_spelled_in_two_characters_reads_the_same():
    for t, a in (("The stars / García; notes by Brown", ["García"]), ("Les étoiles / par René Dupont", ["Dupont, René"])):
        import unicodedata
        nfd = unicodedata.normalize("NFD", t)
        assert statement(t, a, "book")[1] == statement(nfd, a, "book")[1] and served(nfd, a) == unicodedata.normalize("NFD", served(t, a))


def test_strip_cell_switch():
    off, on = A.strip_cell_sql(False), A.strip_cell_sql(True)
    assert "BEGIN" not in off and "MERGE" not in off and "CREATE" not in off and ";" not in off
    assert on.count("BEGIN") == 2 and on.rstrip().endswith("END")
    assert "UPDATE SET t.title_author_statement = s.suffix" in on and "UPDATE SET t.title_author_statement = p.title_author_statement" in on
    assert "SET t.title =" not in on  # title itself is never written
    assert A.rule_version() in on and A.column_cell_sql().count("ALTER TABLE") == 1
    assert on.index("DECLARE EXIT HANDLER") < on.index("CREATE OR REPLACE FUNCTION")  # a refused function can't stop the night
    assert on.count("WHERE title IS NOT NULL) c ON c.work_id = w.id") == 3  # curated titles: left whole by both sources and the fallback
    assert on.count("title_abstract_number IS NULL") == 3  # a title that drops its number keeps its statement


def test_enriched_notebook_cells_order_and_hash():
    nb = json.loads((Path(__file__).resolve().parents[3] / A.ENRICHED_NOTEBOOK).read_text(encoding="utf-8"))
    srcs = ["".join(c["source"]) for c in nb["cells"]]
    assert A.enriched_cells_in_notebook() == {A.COLUMN_CELL: A.column_cell_sql(), A.STRIP_CELL: A.strip_cell_sql()}, \
        "CreateWorksEnriched's #3359 cells differ from the module: regenerate (write_enriched_cells)"
    first = lambda prefix: next(i for i, s in enumerate(srcs) if s.startswith(prefix))  # noqa: E731
    joins = first("-- oxjob #2198: the ready joins, in one MERGE")
    names = first("-- oxjob #1156 / #1444: byline names as the work prints them")
    hashed = first("-- Per-run scratch (recreated every run")
    number = first("-- oxjob #1162, ruling D7 (16 Nov 2026), step 4")
    assert first(A.COLUMN_CELL) < joins < names < number < first(A.STRIP_CELL) < hashed
    assert "CASE WHEN title_author_statement IS NOT NULL THEN CONCAT('title_author_statement:', title_author_statement) END" in srcs[hashed]


def test_fallback_restores_only_this_cells_own_answers():
    """oxjob #3767 shares the column: on a night this cell fails, last night's value comes back only when it is this cell's
    own answer (its stored decision, or an IUCN account), never a parallel-title suffix whose second title may be gone."""
    on = A.strip_cell_sql(switch_on=True)
    fallback = on[on.index("DECLARE EXIT HANDLER"):on.index("last night''s")]
    assert f"LEFT JOIN {A.DECISIONS_TABLE} d ON d.work_id = w.id AND d.suffix = w.title_author_statement" in fallback
    assert f"(d.work_id IS NOT NULL OR coalesce(w.doi LIKE '{A.IUCN_DOI}', false))" in fallback
