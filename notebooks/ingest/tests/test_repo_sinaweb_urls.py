"""oxjob #4515 (ZD 31939): a Sinaweb journal's record (oai:article_<N>, re-keyed on the endpoint's host by
oai_ids.with_rekeyed_native_id) names no address; it gets its article page, <host>/article_<N>.html.

No Spark here: the rule's SQL expression is read out of Repo.py with ast (exactly what F.expr receives) and its regexes,
scope and place are held. The expression itself ran on the warehouse over the 982 records of jrrs.mui.ac.ir's feed
(1 Jan 2027, #4515): 982 of 982 got https://jrrs.mui.ac.ir/article_<N>.html, and rows with an address of their own, a
host with an install path or an id of another shape kept what they had.
"""
import ast
import re
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "Repo.py").read_text()


def _expr():
    for node in ast.walk(ast.parse(SRC)):
        if isinstance(node, ast.Assign) and any(getattr(t, "id", None) == "SINAWEB_URLS_EXPR" for t in node.targets):
            return node.value.value
    raise AssertionError("SINAWEB_URLS_EXPR not found")


def _regexes():
    return re.findall(r"RLIKE '([^']*)'", _expr())


def _page(oai_identifier, native_id, own_urls=()):
    """A Python reading of the expression, from its own regexes: the page it builds, or None (the record keeps own_urls)."""
    raw_re, key_re = _regexes()
    host_re = re.findall(r"regexp_extract\(native_id, '([^']*)', 1\)", _expr())[0]
    if not (re.search(raw_re, oai_identifier) and re.search(key_re, native_id)):
        return None
    if any("doi.org" not in u for u in own_urls):
        return None
    return "https://" + re.search(host_re, native_id).group(1) + "/" + oai_identifier[4:] + ".html"


def test_a_sinaweb_record_gets_its_article_page():
    assert _page("oai:article_31019", "oai:jrrs.mui.ac.ir:article_31019") == "https://jrrs.mui.ac.ir/article_31019.html"
    assert _page("oai:article_7", "oai:journal.x.org:article_7") == "https://journal.x.org/article_7.html"
    # a doi.org link alone is no address of its own (the filter below drops those)
    assert _page("oai:article_7", "oai:x.org:article_7", ["https://doi.org/10.1/x"]) == "https://x.org/article_7.html"


def test_other_records_keep_what_they_have():
    assert _page("oai:article_7", "oai:x.org:article_7", ["https://x.org/article_7.html"]) is None  # own address
    assert _page("oai:article_7", "oai:article_7") is None  # not re-keyed: an endpoint with no usable host
    assert _page("oai:article_7", "oai:journals.x.org/ojs:article_7") is None  # key host with an install path
    assert _page("oai:x.org:article_7", "oai:x.org:article_7") is None  # raw id already carries a host
    assert _page("oai:ojs.pkp.sfu.ca:article/7", "oai:x.org:article/7") is None
    assert _page("oai:article_7a", "oai:x.org:article_7a") is None


def test_regexes_have_no_backslashes_and_match_oai_ids():
    from_repo = _regexes()[0]
    oai_ids = (Path(__file__).resolve().parents[3] / "libraries/dlt_utils/openalex/dlt/oai_ids.py").read_text()
    assert f'SINAWEB_ID_RE = "{from_repo}"' in oai_ids  # the same id shape that gets re-keyed
    assert "\\" not in _expr()  # no escaping for Spark's string-literal setting to read differently


def test_urls_named_once():
    e = _expr()
    assert e.rstrip().endswith("ELSE own END)[0]")
    # Each mention of `urls` copies its whole expression into the plan (DABAR_URN_URLS_EXPR's note).
    assert re.findall(r"\burls\b", e) == ["urls"]


def test_applied_once_after_dduvs_and_before_the_url_filters():
    use = '.withColumn("urls", F.expr(SINAWEB_URLS_EXPR))'
    assert SRC.count(use) == 1
    dduvs = '.withColumn("urls", F.expr(DDUVS_OLD_HOST_URLS_EXPR))'
    drop = '.drop("has_pmcid", "pmcid", "_identifier_urls", "_relation_urls", "_oai_host", "_oai_local")'
    assert SRC.index(dduvs) < SRC.index(use) < SRC.index(drop) < SRC.index('.filter(F.size(F.col("urls")) > 0)')
