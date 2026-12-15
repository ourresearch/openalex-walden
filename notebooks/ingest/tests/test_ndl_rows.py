"""oxjob #2619: NDL article-index records (dcndl RDF/XML in OAI-PMH <record>s) -> ndl_parsed rows.

NDL.py holds a pure-Python block (ndl_row, ndl_file_rows and their helpers). Plain Python, no Spark: cut the block out of
the notebook and run it on fixtures/ndl_records.xml (two records as NDL served them, plus records made to test one rule each).
"""
import gzip
from pathlib import Path

import pytest

INGEST = Path(__file__).resolve().parents[1]
START = "# --- ndl rows block (oxjob #2619): start."
END = "# --- ndl rows block (oxjob #2619): end ---"
FIXTURE = Path(__file__).resolve().parent / "fixtures" / "ndl_records.xml"


def _ns():
    text = (INGEST / "NDL.py").read_text()
    body = text[text.index(START):text.index(END)].split("\n", 1)[1]
    ns = {}
    exec("import gzip, re\nimport xml.etree.ElementTree as ET\n" + body, ns)
    return ns


NS = _ns()


@pytest.fixture(scope="module")
def rows():
    return {r["native_id"].rsplit(":", 1)[-1]: r for r in NS["ndl_file_rows"](FIXTURE.read_bytes(), 2027)}


def test_every_column_present(rows):
    for r in rows.values():
        assert list(r) == NS["COLUMNS"] or set(r) == set(NS["COLUMNS"])


def test_pilot_record(rows):
    r = rows["R000000004-I025070349"]
    assert r["native_id"] == "oai:ndlsearch.ndl.go.jp:R000000004-I025070349"  # the form lb.sql scopes on
    assert r["native_id_namespace"] == "pmh"
    assert r["title"] == "イキイキ解説 組織変革10の施策 : 人事部門がリードする! ご機嫌な職場づくり"
    assert [a["name"] for a in r["authors"]] == ["高橋 克徳"]
    assert r["ids"] == [{"id": r["native_id"], "namespace": "pmh", "relationship": "self"}]
    assert (r["raw_native_type"], r["version"], r["is_oa"], r["language"]) == ("article", "publishedVersion", False, "ja")
    assert (r["published_date"], r["updated_date"]) == ("2013-12-01", "2026-10-01")
    assert (r["volume"], r["issue"], r["first_page"], r["last_page"]) == ("23", "12", "27", "41")
    assert (r["ndl_number"], r["ndl_running_number"]) == ("12", "276")
    assert r["source_name"] == "人事マネジメント"
    assert r["publisher"] == "イマージョン"
    assert r["urls"] == [{"url": "https://ndlsearch.ndl.go.jp/books/R000000004-I025070349", "content_type": "html"}]
    assert r["endpoint_id"] == "ndl_zassaku"
    assert r["ndl_journal_bib"] == "000000096416" and r["ndl_issns"] == [] and r["ndl_ndlc"] == ["ZD25"]
    assert r["ndl_deleted"] is False


def test_running_number_is_the_issue_when_ndl_gives_no_other(rows):
    r = rows["R000000004-I2816555"]
    assert r["volume"] is None and r["ndl_number"] is None
    assert r["issue"] == "530"  # 通号 530
    assert (r["first_page"], r["last_page"]) == ("56", "62")  # 'p56～62'
    assert r["ndl_dl_pids"] == ["https://dl.ndl.go.jp/pid/7900746"]
    assert r["ndl_access_rights"] == ["国立国会図書館内限定公開"]
    assert r["is_oa"] is False  # a scan on NDL premises only is no open copy
    assert r["published_date"] == "1987-04-01" and r["source_name"] == "テアトロ : 総合演劇雑誌"


def test_names_issns_pages_dates(rows):
    r = rows["R000000004-I2484529"]
    # a two-character role word dropped, a one-character given name kept, spaces collapsed, a repeated name kept once
    assert [a["name"] for a in r["authors"]] == ["荒木 邦治", "山田 太郎", "吉田 文", "Jason Durkee"]
    assert r["ndl_issns"] == ["0023-6012"]  # issn and issnl forms, one ISSN
    assert (r["first_page"], r["last_page"]) == ("213", "217")  # full-width digits
    assert r["published_date"] == "1982-01-01"  # month 13 falls back to the 1st of the year
    assert r["language"] == "en"
    assert r["ndl_alt_titles"] == ["A case of acute ataxic polyradiculoneuritis"]
    assert r["ndl_classification"] == ["医学--精神神経科学"]  # the bare '記事分類' is dropped
    assert r["source_name"] == "京都府立医科大学雑誌" and r["publisher"] == "京都府立医科大学"


def test_deleted_and_other_sets(rows):
    d = rows["R000000004-I9999999"]
    assert d["ndl_deleted"] is True and d["title"] is None and d["updated_date"] == "2026-10-02"
    assert "R100000002-I000000001" not in rows  # not in set zassaku


def test_gzip_input_reads_the_same(rows):
    gz = NS["ndl_file_rows"](gzip.compress(FIXTURE.read_bytes()), 2027)
    assert {r["native_id"] for r in gz} == {r["native_id"] for r in rows.values()}


def test_record_without_datestamp_stops_the_run():
    xml = (b'<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><ListRecords><record><header>'
           b'<identifier>oai:ndlsearch.ndl.go.jp:R000000004-I1</identifier></header></record></ListRecords></OAI-PMH>')
    with pytest.raises(NS["ShapeError"]):
        NS["ndl_file_rows"](xml, 2027)


@pytest.mark.parametrize("issued,expected", [
    ("2013-12", "2013-12-01"), ("2013", "2013-01-01"), ("2013-12-15", "2013-12-15"), ("2013-02-30", "2013-02-01"),
    ("1799-01", None), ("2099", None), ("", None), (None, None), ("昭和57", None),
])
def test_dates(issued, expected):
    assert NS["ndl_date"](issued, 2027) == expected


@pytest.mark.parametrize("pr,expected", [
    ("p213～217", ("213", "217")), ("p.12-15", ("12", "15")), ("45", ("45", None)), ("p巻頭1～3", ("1", "3")),
    ("????", (None, None)), (None, (None, None)), ("p007-010", ("7", "10")),
])
def test_pages(pr, expected):
    assert NS["ndl_pages"](pr) == expected
