"""oxjob #2965 (ZD 26648): a Higher Education Press page address with spaces in its DOI path is kept whole, as %20.

No Spark here: the two patterns are read out of Repo.py with ast (exactly what rlike and regexp_replace receive) and run
with Python's re in ASCII mode, which reads \\s and \\S as Java does. The rule ran on the warehouse over all of repo_items
(23 Dec 2026): 262 records of 3 HEP journals change, into 262 distinct addresses, and no other record.
"""
import ast
import re
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "Repo.py").read_text()


def _const(name):
    for node in ast.walk(ast.parse(SRC)):
        if isinstance(node, ast.Assign) and any(getattr(t, "id", None) == name for t in node.targets):
            return node.value.value
    raise AssertionError(f"{name} not found")


HOST = _const("HEP_DOI_PATH_URL")
SPACES = _const("HEP_URL_SPACES")
URL = _const("url_pattern")


def _first(pattern, text):
    m = re.search(pattern, text, re.ASCII)
    return m.group(0) if m else ""


def _url(identifier):
    """hep_spaced_url, then url_pattern's first match: the address _identifier_urls keeps."""
    fixed = re.sub(SPACES, "%20", identifier, flags=re.ASCII) if re.search(HOST, identifier, re.ASCII) else identifier
    return _first(URL, fixed)


def test_the_three_spaced_forms_open_as_percent_20():
    # each checked live: 200 and the record's own title
    assert _url("https://cjournal.hep.com.cn/2095-1566/CN/10.3868 / j.issn.2095-1566.2022.01.009") == \
        "https://cjournal.hep.com.cn/2095-1566/CN/10.3868%20/%20j.issn.2095-1566.2022.01.009"
    assert _url("https://cjournal.hep.com.cn/2095-1582/CN/10.3868/j.issn 2095-1574.2016.02.003") == \
        "https://cjournal.hep.com.cn/2095-1582/CN/10.3868/j.issn%202095-1574.2016.02.003"
    assert _url("https://journal.hep.com.cn/jtn/EN/10.3868/j. issn. 2096-0689. 2019. 01. 001") == \
        "https://journal.hep.com.cn/jtn/EN/10.3868/j.%20issn.%202096-0689.%202019.%2001.%20001"


def test_ends_are_not_encoded():
    # a trailing space is not inside the address: url_pattern still stops before it
    assert _url("https://journal.hep.com.cn/jtn/EN/10.3868/j. issn. 2096-0689 ") == \
        "https://journal.hep.com.cn/jtn/EN/10.3868/j.%20issn.%202096-0689"


def test_everything_else_is_cut_as_before():
    for identifier in (
        "https://cjournal.hep.com.cn/2095-1566/CN/10.3868/j.issn.2095-1566.2022.01.009",  # no space: unchanged
        "https://example.org/bitstream/123/paper.pdf (PDF)",  # another host's 'URL (PDF)': the cut is right
        "https://academic.hep.com.cn/fmd/EN/10.1007/s11684 x",  # another HEP host
        "https://cjournal.hep.com.cn/1672-8513/CN/Y2025/V1/I4/1 x",  # a HEP page not on a DOI path
        "see https://cjournal.hep.com.cn/2095-1566/CN/10.3868 / j.issn",  # the address is not the whole value
        "10.3868 / j.issn.2095-1566.2022.01.009",  # the bare DOI
    ):
        assert _url(identifier) == _first(URL, identifier)


def test_applied_once_to_the_identifiers_before_url_pattern():
    use = 'F.transform(F.coalesce(F.col("`ns0:metadata`.`ns1:dc`.`dc:identifier`"), F.array()), hep_spaced_url)'
    assert SRC.count(use) == 1
    assert SRC.count("hep_spaced_url") == 3  # its def, the comment at its use, its use
    start = SRC.index('"_identifier_urls",')
    assert start < SRC.index(use) < SRC.index('"_relation_urls",')
    assert "F.when(x.rlike(HEP_DOI_PATH_URL), F.regexp_replace(x, HEP_URL_SPACES, \"%20\")).otherwise(x)" in SRC
