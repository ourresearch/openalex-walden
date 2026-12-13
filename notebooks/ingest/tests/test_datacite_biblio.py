"""DataCite.py's volume / issue / pages from the IsPublishedIn relatedItem (oxjob #3339).

Two checks:
  - copy: notebooks/maintenance/BuildDataCiteBiblioFix.sql (the one-time fill of records parsed before the rule) carries
    the notebook's five expressions verbatim. Pure Python, always runs.
  - cases: the expressions, cut from the notebook with ast, run on local Spark over DataCite-shaped records
    (attributes.relatedItems is array<string> of JSON in datacite_items' inferred schema). Needs a real pyspark + JVM;
    elsewhere it skips. The same cases passed 16/16 on a Databricks SQL warehouse (ANSI on) on 12 Dec 2026.
CI does not run pytest.

    python3 notebooks/ingest/tests/test_datacite_biblio.py     # or: pytest -q this file
"""
import ast
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
SRC = (HERE.parent / "DataCite.py").read_text(encoding="utf-8")
BUILDER = (HERE.parents[1] / "maintenance" / "BuildDataCiteBiblioFix.sql").read_text(encoding="utf-8")
EXPRS = ("DATACITE_BIBLIO_ITEM_SQL", "DATACITE_VOLUME_SQL", "DATACITE_ISSUE_SQL", "DATACITE_FIRST_PAGE_SQL",
         "DATACITE_LAST_PAGE_SQL")


def rule_sql():
    """The notebook's #3339 expressions, read from its source (each is one string literal at top level)."""
    found = {n.targets[0].id: n.value.value for n in ast.parse(SRC).body
             if isinstance(n, ast.Assign) and len(n.targets) == 1 and getattr(n.targets[0], "id", "") in EXPRS
             and isinstance(n.value, ast.Constant) and isinstance(n.value.value, str)}
    assert set(found) == set(EXPRS), f"DataCite.py must define {EXPRS} as plain string literals at top level"
    return found


def item(rel="IsPublishedIn", typ="Journal", **kw):
    d = {"relationType": rel, "relatedItemType": typ}
    d.update(kw)
    return json.dumps(d, ensure_ascii=False)


# (name, relatedItems as JSON strings or None, expected (volume, issue, first_page, last_page))
CASES = [
    ("stz", [item(volume="215", issue="11", firstPage="791", lastPage="792")], ("215", "11", "791", "792")),
    # OJS sends the whole issue label as the issue: dropped, the record's volume and pages kept as stated
    ("issue_label", [item(volume="144", issue="Stimmen der Zeit, Bd. 144 (1948): Stimmen der Zeit, Band 144",
                          firstPage="0a", lastPage="0r")], ("144", None, "0a", "0r")),
    ("is_part_of_only", [item(rel="IsPartOf", typ="Book", volume="3", firstPage="10", lastPage="20")],
     (None, None, None, None)),
    # an IGSN sample names the article describing it: not the sample's pages
    ("igsn_article_item", [item(typ="JournalArticle", volume="4", firstPage="1", lastPage="9")], (None, None, None, None)),
    # Dagstuhl LIPIcs: the proceedings volume first, the series after it
    ("lipics_first_item", [item(typ="ConferenceProceeding", volume="76", firstPage="15:1", lastPage="15:22"),
                           item(typ="Collection", volume="76")], ("76", None, "15:1", "15:22")),
    ("series_as_volume", [item(typ="Book", volume="Zeitschrift für Pädagogik, Beiheft", firstPage="12", lastPage="30")],
     (None, None, "12", "30")),
    ("in_press_issue", [item(volume="7", issue="Articles In Press")], ("7", None, None, None)),
    ("roman", [item(volume="XXI", issue="iv", firstPage="II", lastPage="xvii")], ("XXI", "iv", "II", "xvii")),
    ("dash_page", [item(volume="3", firstPage="-", lastPage="5")], ("3", None, None, None)),
    ("last_page_only", [item(volume="12", lastPage="99")], ("12", None, None, None)),
    ("empty_first_item", [item(volume=" ", issue=""), item(volume="2", issue="1", firstPage="5", lastPage="8")],
     ("2", "1", "5", "8")),
    ("casing_spaces", [item(rel=" ispublishedin ", volume=" 9 ", firstPage=" 1 ")], ("9", None, "1", None)),
    ("malformed_json", ["{not json", item(volume="5")], ("5", None, None, None)),
    ("no_items", None, (None, None, None, None)),
    ("long_page", [item(volume="1", firstPage="article no./ID 3847163")], ("1", None, None, None)),
    ("issue_over_15", [item(volume="1", issue="1 (March 2025)!x")], ("1", None, None, None)),
]


def test_builder_copies_the_notebook_expressions():
    for name, sql in rule_sql().items():
        assert sql in BUILDER, f"BuildDataCiteBiblioFix.sql no longer carries DataCite.py's {name} verbatim"


def test_cases_on_local_spark():
    import pytest
    pyspark = pytest.importorskip("pyspark")
    if not hasattr(pyspark, "__version__"):  # a pyspark stub, not real Spark
        pytest.skip("pyspark stub, not real Spark")
    from pyspark.sql import SparkSession
    from pyspark.sql.types import ArrayType, StringType, StructField, StructType
    spark = (SparkSession.builder.master("local[1]").config("spark.sql.ansi.enabled", "true")
             .appName("test_datacite_biblio").getOrCreate())
    schema = StructType([StructField("name", StringType()),
                         StructField("attributes", StructType([StructField("relatedItems", ArrayType(StringType()))]))])
    df = spark.createDataFrame([(n, (items,)) for n, items, _ in CASES], schema)
    sql = rule_sql()
    got = {r["name"]: (r["volume"], r["issue"], r["first_page"], r["last_page"]) for r in (
        df.selectExpr("name", f"{sql['DATACITE_BIBLIO_ITEM_SQL']} AS _dc_biblio")
        .selectExpr("name", f"{sql['DATACITE_VOLUME_SQL']} AS volume", f"{sql['DATACITE_ISSUE_SQL']} AS issue",
                    f"{sql['DATACITE_FIRST_PAGE_SQL']} AS first_page", f"{sql['DATACITE_LAST_PAGE_SQL']} AS last_page")
        .collect())}
    for name, _, expected in CASES:
        assert got[name] == expected, (name, got[name], expected)


if __name__ == "__main__":
    test_builder_copies_the_notebook_expressions()
    print("copy check: ok")
    try:
        import pyspark  # noqa: F401
    except ImportError:
        print("cases: skipped (no pyspark)")
    else:
        test_cases_on_local_spark()
        print("cases: ok")
