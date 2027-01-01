"""Map_Work_Ids: a crawled Chinese journal record with a short title gets its own id as its title key (oxjob #2785).

A record with no DOI, PMID or arXiv id starts a work only when its title key (normalized title + '_' + first author) is longer
than 20 characters, which a complete Chinese title often isn't. The __PENDING__ build in match_locations_by_identifier.sql now
keys those records by their native_id. This test cuts the `title_author` CASE out of the SQL and runs it in sqlite over flat
stand-ins for the struct fields (no Spark needed).
"""
import re
import sqlite3
from pathlib import Path

SQL = (Path(__file__).resolve().parents[1] / "match_locations_by_identifier.sql").read_text(encoding="utf-8")

NATIVE_ID = "oai:www.cje.net.cn:18949"
OWN_KEY = "chinese-journal:" + NATIVE_ID
TITLE = "长白山森林土壤呼吸"
KEY = TITLE + "_王明"
COLUMNS = ("provenance", "endpoint_id", "native_id", "title", "mk_title_author", "mk_doi", "mk_pmid", "mk_arxiv")


def title_author_case():
    m = re.search(r"CASE WHEN t\.provenance = 'repo'\s+AND \(t\.endpoint_id LIKE 'cn2785x%'.*?END AS title_author,", SQL, flags=re.S)
    assert m, "the __PENDING__ title_author CASE"
    case = re.sub(r"--[^\n]*", "", m.group(0)[: -len(" AS title_author,")])
    return case.replace("t.merge_key.", "mk_").replace("t.", "")


def key(**changes):
    row = dict(provenance="repo", endpoint_id="cn2785x0001", native_id=NATIVE_ID, title=TITLE, mk_title_author=KEY,
               mk_doi="", mk_pmid=None, mk_arxiv="")
    row.update(changes)
    con = sqlite3.connect(":memory:")
    con.create_function("regexp_replace", 3, lambda s, p, r: None if s is None else re.sub(p, r, s))
    con.create_function("concat", 2, lambda a, b: None if a is None or b is None else a + b)   # not built in before sqlite 3.44
    con.execute(f"CREATE TABLE t ({', '.join(c + ' TEXT' for c in COLUMNS)})")
    con.execute(f"INSERT INTO t VALUES ({', '.join('?' * len(COLUMNS))})", [row[c] for c in COLUMNS])
    return con.execute(f"SELECT {title_author_case()} FROM t").fetchone()[0]


def test_short_chinese_title_gets_its_own_key():
    assert len(KEY) <= 20
    assert key() == OWN_KEY
    assert len(OWN_KEY) > 20    # passes the length gate


def test_first_load_endpoints():
    for endpoint in ("jvs2785zdycj8magtech1", "cje2785stxzz8magtech1", "cjae2785yys8magtech01"):
        assert key(endpoint_id=endpoint) == OWN_KEY


def test_long_key_is_unchanged():
    assert key(mk_title_author="长" * 18 + "_王明") == "长" * 18 + "_王明"           # 21 characters
    assert key(mk_title_author="长" * 17 + "_王明") == OWN_KEY                       # 20: still too short to start a work


def test_record_with_an_identifier_is_unchanged():
    assert key(mk_doi="10.13292/j.1000-4890.202001.001") == KEY
    assert key(mk_pmid="12345678") == KEY
    assert key(mk_arxiv="arXiv:2006.11239") == KEY


def test_no_author_is_unchanged():
    assert key(mk_title_author=TITLE) == TITLE


def test_under_six_chinese_characters_is_unchanged():
    assert key(title="征稿简则启", mk_title_author="征稿简则启_王明") == "征稿简则启_王明"
    assert key(title="Soil respiration", mk_title_author="soilrespiration_wang") == "soilrespiration_wang"
    assert key(title="征稿简则启事", mk_title_author="征稿简则启事_王明") == OWN_KEY    # exactly six


def test_other_endpoint_or_provenance_is_unchanged():
    assert key(endpoint_id="0a1b2c3d4e5f") == KEY
    assert key(endpoint_id=None) == KEY
    assert key(provenance="repo_backfill") == KEY
    assert key(provenance="crossref") == KEY


def test_empty_key_is_null():
    assert key(mk_title_author="") is None
    assert key(mk_title_author=None) is None
