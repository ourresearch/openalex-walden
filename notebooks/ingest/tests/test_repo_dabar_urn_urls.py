"""oxjob #3855: a record on Croatia's Dabar platform names its item only by a national URN; its landing page is the resolver's.

No Spark here: the rule's SQL expression is read out of Repo.py with ast (exactly what F.expr receives) and its regex, guards
and place are held. The rule itself runs on the warehouse in RepoReparse.py's dry run (22 Dec 2026, #3855 README).
"""
import ast
import re
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "Repo.py").read_text()


def _expr():
    for node in ast.walk(ast.parse(SRC)):
        if isinstance(node, ast.Assign) and any(getattr(t, "id", None) == "DABAR_URN_URLS_EXPR" for t in node.targets):
            return node.value.value
    raise AssertionError("DABAR_URN_URLS_EXPR not found")


def test_only_a_whole_croatian_urn_builds_the_address():
    patterns = set(re.findall(r"RLIKE '([^']*)'", _expr()))
    assert len(patterns) == 1  # the test and the pick read the same URN
    p = patterns.pop()
    assert "\\" not in p  # no escaping for Spark's string-literal setting to read differently
    assert re.search(p, "urn:nbn:hr:105:770652")
    for other in ("urn:nbn:de:101:1-2019", "https://urn.nsk.hr/urn:nbn:hr:105:770652", "urn:nbn:hr:105:", "x urn:nbn:hr:1:2"):
        assert not re.search(p, other)
    assert "concat('https://urn.nsk.hr/'," in _expr()


def test_a_record_with_its_own_page_keeps_it():
    e = _expr()
    assert "AND NOT exists(coalesce(own, array()), u -> NOT contains(u.url, 'doi.org'))" in e
    assert e.rstrip().endswith("ELSE own END)[0]")


def test_urls_is_named_once():
    # Each mention of `urls` copies its whole expression into the plan; twice took the reparse past Spark's 1 GB plan text.
    assert re.findall(r"\burls\b", _expr()) == ["urls"]


def test_applied_once_before_the_filters_that_drop_a_record_with_no_page():
    use = '.withColumn("urls", F.expr(DABAR_URN_URLS_EXPR))'
    assert SRC.count(use) == 1
    assert SRC.index('F.lit("https://zenodo.org/records/")') < SRC.index(use) < SRC.index('.filter(F.size(F.col("urls")) > 0)')
