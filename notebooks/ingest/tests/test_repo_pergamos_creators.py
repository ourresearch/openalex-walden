"""oxjob #2939: Pergamos (University of Athens) theses list each author twice, in Greek and in Latin letters, 'Family Given'.

The expression is read out of Repo.py and run in real Spark where there is one (a dev venv: `uv run --with pyspark --with pytest
pytest notebooks/ingest/tests/test_repo_pergamos_creators.py`); elsewhere that part skips. Records are the feed's own (29 Dec 2026).
"""
import re
from pathlib import Path

import pytest

SRC = (Path(__file__).resolve().parents[1] / "Repo.py").read_text()


def _exprs():
    """HEP_CREATORS_EXPR and the Pergamos block, exactly as Repo.py builds them."""
    ns = {}
    start = SRC.index("HEP_CREATORS_EXPR = r")
    exec(SRC[start:SRC.index("@F.pandas_udf", start)], ns)
    return ns


def test_the_letter_map_is_one_to_one_and_used_once():
    ns = _exprs()
    assert len(ns["PERGAMOS_FROM"]) == len(ns["PERGAMOS_TO"]) == len(set(ns["PERGAMOS_FROM"]))
    assert re.fullmatch("[A-Z]+", ns["PERGAMOS_TO"])
    assert ns["PERGAMOS_FROM"][33:35] == "YU"  # _pergamos_plain_sql takes the Greek letters and Y
    assert SRC.count("F.expr(PERGAMOS_THESIS_CREATORS_EXPR)") == 1
    assert "F.expr(HEP_CREATORS_EXPR)" not in SRC  # reached through the Pergamos expression's ELSE
    assert ns["HEP_CREATORS_EXPR"] in ns["PERGAMOS_THESIS_CREATORS_EXPR"]


POST = ["born_digital_postgraduate_thesis", "Διπλωματική Εργασία", "Postgraduate Thesis"]
GRAD = ["born_digital_graduate_thesis", "Πτυχιακή Εργασία", "Graduate Thesis"]
PHD = ["born_digital_thesis", "Διδακτορική Διατριβή", "Doctoral Dissertation"]
CASES = [
    # one person, two spellings
    (PHD, ["Δουδουλακάκης Αναστάσιος", "Doudoulakakis Anastassios"], ["Δουδουλακάκης, Αναστάσιος"]),
    # two people, each in both spellings
    (POST, ["Λάγαρη Ασημίνα", "Τζήμα Μαρία", "Lagari Asimina", "Tzima Maria"], ["Λάγαρη, Ασημίνα", "Τζήμα, Μαρία"]),
    # the second name typed in Greek, with a look-alike letter, or the same Latin name twice
    (GRAD, ["ΜΑΝΟΥ ΕΛΕΣΑ", "ΜΑΝΟΥ ΕΛΕΣΑ"], ["ΜΑΝΟΥ, ΕΛΕΣΑ"]),
    (PHD, ["Χατζηλία Δέσποινα", "Ηatzilia Despoina"], ["Χατζηλία, Δέσποινα"]),
    (PHD, ["Talatas Linda", "Talatas Linda"], ["Talatas, Linda"]),
    (GRAD, ["ΜΠΟΜΠΟΣ ΓΕΩΡΓΙΟΣ", "BOBOS GEORGIOS"], ["ΜΠΟΜΠΟΣ, ΓΕΩΡΓΙΟΣ"]),
    # the Latin name in the other order
    (PHD, ["Μελέτση Κυριακή", "Kiriaki Meletsi"], ["Μελέτση, Κυριακή"]),
    # two people, one spelling each: both stay
    (GRAD, ["Γκάτση Ένρι", "Mema Gerald"], ["Γκάτση, Ένρι", "Mema, Gerald"]),
    (GRAD, ["Βασιλάκη Μαρία", "Τζεμπελίκου Μαρία"], ["Βασιλάκη, Μαρία", "Τζεμπελίκου, Μαρία"]),
    (POST, ["Ιωσηφίδης Ιωάννης", "Αθανασέλης Ιωάννης"], ["Ιωσηφίδης, Ιωάννης", "Αθανασέλης, Ιωάννης"]),
    # a shared given name, or a shared family name, is not the same person
    (POST, ["Παππά Μαρία", "Smith Maria"], ["Παππά, Μαρία", "Smith, Maria"]),
    (POST, ["Παπαδοπούλου Μαρία", "Παπαδοπούλου Μαρίνα"], ["Παπαδοπούλου, Μαρία", "Παπαδοπούλου, Μαρίνα"]),
    (POST, ["Smith Jan", "Smith Ian"], ["Smith, Jan", "Smith, Ian"]),
    # an odd list, an empty name and a missing one: nothing is dropped, nothing fails
    (POST, ["Λάγαρη Ασημίνα", "Lagari Asimina", "Τζήμα Μαρία"], ["Λάγαρη, Ασημίνα", "Lagari, Asimina", "Τζήμα, Μαρία"]),
    (POST, ["Λάγαρη Ασημίνα", None], ["Λάγαρη, Ασημίνα", None]),
    (POST, [None, "Lagari Asimina"], [None, "Lagari, Asimina"]),
    (POST, [None], [None]),
    (POST, ["", " "], ["", ""]),
    ([None] + POST, ["Λάγαρη\u00a0 Ασημίνα ", "Lagari\n\tAsimina"], ["Λάγαρη, Ασημίνα"]),
    # a Pergamos type we have not looked at
    (["born_digital_other_thesis"], ["Λάγαρη Ασημίνα", "Lagari Asimina"], ["Λάγαρη Ασημίνα", "Lagari Asimina"]),
    # one spelling only; a spaced hyphen; more given names; a leading initial, one word and a comma stay as they are
    (PHD, ["Al-Saigh Rafal"], ["Al-Saigh, Rafal"]),
    (POST, ["Καραβοκύρη Μαρία - Αγγελική"], ["Καραβοκύρη, Μαρία-Αγγελική"]),
    (POST, ["Ιντζόγλου Ευθυμία Δέσποινα"], ["Ιντζόγλου, Ευθυμία Δέσποινα"]),
    (PHD, ["Χ. Παπαδημητρίου"], ["Χ. Παπαδημητρίου"]),
    (PHD, ["Παπαδημητρίου"], ["Παπαδημητρίου"]),
    (PHD, ["Butler, J."], ["Butler, J."]),
    # names with neither Greek nor Latin letters are never 'the same person'
    (PHD, ["Иванов Иван", "Петров Пётр"], ["Иванов, Иван", "Петров, Пётр"]),
    (PHD, [], []),
    (PHD, None, None),
    # not a thesis, and not this feed: unchanged
    (["scientific_publication_article"], ["Papadopoulos A", "Papadopoulos A"], ["Papadopoulos A", "Papadopoulos A"]),
    (None, ["Λάγαρη Ασημίνα", "Lagari Asimina"], ["Λάγαρη Ασημίνα", "Lagari Asimina"]),
]


@pytest.fixture(scope="module")
def spark():
    sql = pytest.importorskip("pyspark.sql")
    try:
        s = sql.SparkSession.builder.master("local[2]").config("spark.driver.memory", "1g").config("spark.ui.enabled", "false").config(
            "spark.sql.ansi.enabled", "true").getOrCreate()  # as on the serverless pipeline
    except Exception as e:  # no JVM
        pytest.skip(f"no local Spark: {e}")
    yield s
    s.stop()


def run_rule(spark, rows):
    """[(oai id, dc:type list, dc:creator list)] -> the names Repo.py's `authors` gets, in order."""
    from pyspark.sql import functions as F
    schema = ("i int, oai_identifier string, `ns0:metadata` struct<`ns1:dc`: struct<`dc:type`: array<string>, "
              "`dc:creator`: array<string>>>")
    df = spark.createDataFrame([(i, o, ((t, c),)) for i, (o, t, c) in enumerate(rows)], schema)
    out = df.select("i", F.expr(_exprs()["PERGAMOS_THESIS_CREATORS_EXPR"]).alias("names")).collect()
    return [r.names for r in sorted(out, key=lambda r: r.i)]


def test_the_rule_in_spark(spark):
    rows = [("oai:lib.uoa.gr:uoadl:%d" % i, t, c) for i, (t, c, _) in enumerate(CASES)]
    assert run_rule(spark, rows) == [want for _, _, want in CASES]


def test_other_feeds_keep_their_names(spark):
    pair = ["Λάγαρη Ασημίνα", "Lagari Asimina"]
    assert run_rule(spark, [
        ("oai:olympias.lib.uoi.gr:123456789/1", PHD, pair),
        ("oai:1045748351789510663.a:1", ["article"], ["蒋荣, 马金明"]),  # HEP_CREATORS_EXPR still splits its own
    ]) == [pair, ["蒋荣", "马金明"]]
