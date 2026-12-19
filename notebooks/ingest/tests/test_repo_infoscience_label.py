"""oxjob #1773: EPFL Infoscience copies open on EPFL's own per-record label (OAI set 'fulltext-public').

No Spark here: Python's own parser reads the rule's SQL expression out of Repo.py (ast, so the string is exactly what
F.expr receives), and the checks below hold its regex, its set and type tests, and its place in is_oa: after the
restricted / embargoed branches, before the licence rule, returning True. The rule itself was run on the warehouse on
16 Dec 2026 against EPFL's records in repo_items (endpoint 7760ae59248d04d82fd): 56,168 records open, 2,647 public master
theses, lectures and books held back; on oxjob #1165's 30 Nov sample of 80, 32/32 closed records stay closed and 24/24
records it opens serve a free PDF (none of the 6 open records whose file is an image or slides).
"""
import ast
import re
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "Repo.py").read_text()


def _expr():
    for node in ast.walk(ast.parse(SRC)):
        if isinstance(node, ast.Assign) and any(getattr(t, "id", None) == "INFOSCIENCE_PUBLIC_FILE_EXPR" for t in node.targets):
            return node.value.value
    raise AssertionError("INFOSCIENCE_PUBLIC_FILE_EXPR not found")


def test_expression_reads_the_raw_id_the_set_and_the_type():
    e = _expr()
    assert "lower(oai_identifier) RLIKE '^oai:infoscience[.](epfl[.]ch|tind[.]io):'" in e
    assert "array_contains(coalesce(set_spec, CAST(array() AS ARRAY<STRING>)), 'fulltext-public')" in e
    assert "AND NOT arrays_overlap(" in e and "array('master thesis', 'lecture', 'book')" in e
    assert "\\" not in e  # no escaping for Spark's string-literal setting to read differently


def test_regex_matches_both_hosts_only():
    pattern = re.search(r"RLIKE '([^']*)'", _expr()).group(1)  # no backslash: Spark's literal is the Java regex
    assert re.match(pattern, "oai:infoscience.epfl.ch:20.500.14299/269825")
    assert re.match(pattern, "oai:infoscience.tind.io:128006")
    assert not re.match(pattern, "oai:infoscienceXepfl.ch:1")
    assert not re.match(pattern, "oai:infoscience.epflXch:1")
    assert not re.match(pattern, "oai:zenodo.org:1")


def test_applied_once_after_the_closed_branches_and_before_the_licence_rule():
    use = 'F.expr(INFOSCIENCE_PUBLIC_FILE_EXPR),\n            F.lit(True)'
    assert SRC.count("F.expr(INFOSCIENCE_PUBLIC_FILE_EXPR)") == 1 and SRC.count(use) == 1
    at = SRC.index(use)
    assert SRC.index('F.col("oai_identifier").startswith("oai:zenodo.org:")') < at
    assert SRC.index('isin("embargoed", "restricted access")') < at
    assert at < SRC.index('F.lower(F.col("_license_prior")).startswith("cc")')
