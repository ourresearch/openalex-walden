"""oxjob #954 (ZD 31214): DDUVS's repository moved from er.dduvs.in.ua to er.dduvs.edu.ua; a record naming the old host gets
the new host's page for the same handle.

No Spark here: the rule's SQL expression is read out of Repo.py with ast (exactly what F.expr receives) and its regex, scope
and place are held. The expression itself ran on the warehouse over the feed's 14,930 live records (27 Dec 2026, #954).
"""
import ast
import re
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "Repo.py").read_text()


def _expr():
    for node in ast.walk(ast.parse(SRC)):
        if isinstance(node, ast.Assign) and any(getattr(t, "id", None) == "DDUVS_OLD_HOST_URLS_EXPR" for t in node.targets):
            return node.value.value
    raise AssertionError("DDUVS_OLD_HOST_URLS_EXPR not found")


def _rewrite(url):
    pattern, replacement = re.findall(r"regexp_replace\(u\.url, '([^']*)', '([^']*)'\)", _expr())[0]
    assert "\\" not in pattern  # no escaping for Spark's string-literal setting to read differently
    return re.sub(pattern, replacement, url)


def test_old_host_pages_move_to_the_new_host():
    for old in ("http://er.dduvs.in.ua/handle/123456789/1865", "https://er.dduvs.in.ua/handle/123456789/10713",
                "http://er.dduvs.in.ua/jspui/handle/123456789/82", "http://er.dduvs.in.ua/xmlui/handle/123456789/82"):
        assert re.fullmatch(r"https://er\.dduvs\.edu\.ua/handle/123456789/[0-9]+", _rewrite(old)), old


def test_other_addresses_are_untouched():
    for other in ("https://er.dduvs.edu.ua/handle/123456789/14108", "https://doi.org/10.31733/2078-3566-2020-3-304-309",
                  "http://er.dduvs.in.ua.example.org/handle/1/2", "http://xer.dduvs.in.ua/handle/1/2",
                  "https://dduvs.in.ua/handle/1/2", "https://www.example.org/er.dduvs.in.ua/handle/1/2"):
        assert _rewrite(other) == other, other


def test_only_this_repository_and_urls_named_once():
    e = _expr()
    assert "WHEN _oai_host = 'er.dduvs.edu.ua'" in e
    assert e.rstrip().endswith("ELSE own END)[0]")
    # Each mention of `urls` copies its whole expression into the plan (DABAR_URN_URLS_EXPR's note).
    assert re.findall(r"\burls\b", e) == ["urls"]


def test_applied_once_after_dabar_and_before_the_host_columns_are_dropped():
    use = '.withColumn("urls", F.expr(DDUVS_OLD_HOST_URLS_EXPR))'
    assert SRC.count(use) == 1
    dabar = '.withColumn("urls", F.expr(DABAR_URN_URLS_EXPR))'
    drop = '.drop("has_pmcid", "pmcid", "_identifier_urls", "_relation_urls", "_oai_host", "_oai_local")'
    assert SRC.index(dabar) < SRC.index(use) < SRC.index(drop) < SRC.index('.filter(F.size(F.col("urls")) > 0)')
