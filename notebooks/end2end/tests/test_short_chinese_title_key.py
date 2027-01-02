"""Map_Work_Ids: a record with a short Chinese or Japanese title gets its own id as its title key (oxjobs #2785, #4575).

A record with no DOI, PMID or arXiv id starts a work only when its title key (normalized title + '_' + first author) is longer
than 20 characters, which a complete Chinese title often isn't. The __PENDING__ build in match_locations_by_identifier.sql now
keys those records by their native_id: 'chinese-journal:<id>' for the Chinese journals crawled from their own websites (#2785),
'short-title:<id>' for every other repository record with an author and 6+ Chinese or Japanese characters (#4575). This test
cuts the `title_author` CASE out of the SQL and runs it in sqlite over flat stand-ins for the struct fields (no Spark needed).
"""
import re
import sqlite3
from pathlib import Path

SQL = (Path(__file__).resolve().parents[1] / "match_locations_by_identifier.sql").read_text(encoding="utf-8")

NATIVE_ID = "oai:www.cje.net.cn:18949"
OWN_KEY = "chinese-journal:" + NATIVE_ID
TITLE = "长白山森林土壤呼吸"
KEY = TITLE + "_王明"
COLUMNS = ("provenance", "endpoint_id", "native_id", "title", "type", "raw_type", "mk_title_author", "mk_doi", "mk_pmid",
           "mk_arxiv")


def title_author_case():
    m = re.search(r"CASE WHEN t\.provenance = 'repo'\s+AND \(t\.endpoint_id LIKE 'cn2785x%'.*?END AS title_author,", SQL, flags=re.S)
    assert m, "the __PENDING__ title_author CASE"
    case = re.sub(r"--[^\n]*", "", m.group(0)[: -len(" AS title_author,")])
    return case.replace("t.merge_key.", "mk_").replace("t.", "")


def split_part(s, sep, n):
    """Spark's split_part: NULL in, NULL out; a part past the end is the empty string."""
    if s is None:
        return None
    parts = s.split(sep)
    return parts[n - 1] if n <= len(parts) else ""


def key(**changes):
    row = dict(provenance="repo", endpoint_id="cn2785x0001", native_id=NATIVE_ID, title=TITLE, type="article",
               raw_type="Journal Article", mk_title_author=KEY, mk_doi="", mk_pmid=None, mk_arxiv="")
    row.update(changes)
    con = sqlite3.connect(":memory:")
    con.create_function("regexp_replace", 3, lambda s, p, r: None if s is None else re.sub(p, r, s))
    con.create_function("concat", 2, lambda a, b: None if a is None or b is None else a + b)   # not built in before sqlite 3.44
    con.create_function("split_part", 3, split_part)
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


def test_other_provenance_is_unchanged():
    assert key(provenance="crossref") == KEY
    assert key(provenance="crossref", endpoint_id=None) == KEY


def test_empty_key_is_null():
    assert key(mk_title_author="") is None
    assert key(mk_title_author=None) is None


# oxjob #4575: every other repository record

REPO_ID = "oai:repository.example.ac.jp:00012345"
SHORT_KEY = "short-title:" + REPO_ID
JA_TITLE = "子どもの読書と図書館"       # kana and kanji
JA_KEY = JA_TITLE + "_山田"


def repo_key(**changes):
    row = dict(endpoint_id="0a1b2c3d4e5f", native_id=REPO_ID, title=JA_TITLE, mk_title_author=JA_KEY)
    row.update(changes)
    return key(**row)


def test_other_repository_record_gets_its_own_key():
    assert len(JA_KEY) <= 20 < len(SHORT_KEY)
    assert repo_key() == SHORT_KEY
    assert repo_key(endpoint_id=None) == SHORT_KEY
    assert repo_key(provenance="repo_backfill") == SHORT_KEY
    assert repo_key(title=TITLE, mk_title_author=KEY) == SHORT_KEY                         # Chinese
    assert repo_key(title="インターネット", mk_title_author="インターネット_山田") == SHORT_KEY     # kana only
    assert repo_key(type=None, raw_type=None, title=None) == SHORT_KEY


def test_chinese_journal_endpoint_keeps_its_own_prefix():
    for endpoint in ("cn2785x0001", "jvs2785zdycj8magtech1"):
        assert repo_key(endpoint_id=endpoint, title=TITLE, mk_title_author=KEY) == "chinese-journal:" + REPO_ID


def test_other_repository_five_characters_unchanged_six_changed():
    assert repo_key(title="図書館概論", mk_title_author="図書館概論_山田") == "図書館概論_山田"
    assert repo_key(title="図書館の概論", mk_title_author="図書館の概論_山田") == SHORT_KEY
    # the author's characters don't count
    assert repo_key(title="図書館概論", mk_title_author="図書館概論_山田太郎") == "図書館概論_山田太郎"


def test_other_repository_no_author_is_unchanged():
    assert repo_key(mk_title_author=JA_TITLE) == JA_TITLE
    assert repo_key(mk_title_author=JA_TITLE + "_") == JA_TITLE + "_"


def test_other_repository_record_with_an_identifier_is_unchanged():
    assert repo_key(mk_doi="10.15002/00012345") == JA_KEY
    assert repo_key(mk_pmid="12345678") == JA_KEY
    assert repo_key(mk_arxiv="arXiv:2006.11239") == JA_KEY
    assert repo_key(mk_doi=None, mk_pmid="", mk_arxiv=None) == SHORT_KEY
    assert repo_key(mk_arxiv="arXiv:") == SHORT_KEY                                        # a prefix with no id


def test_left_out_kinds_are_unchanged():
    assert repo_key(type="other") == JA_KEY
    assert repo_key(type="dataset") == JA_KEY
    assert repo_key(raw_type="Project") == JA_KEY
    assert repo_key(raw_type="project") == JA_KEY
    assert repo_key(raw_type="journal") == JA_KEY             # a whole issue
    assert repo_key(raw_type="journal article") != JA_KEY
    title = "教師資格審查資料"
    assert repo_key(title=title, mk_title_author=title + "_王明") == title + "_王明"
    assert repo_key(title="王明" + title + "(一)", mk_title_author="王明" + title + "一_王明") == "王明" + title + "一_王明"


def test_other_repository_long_key_is_unchanged():
    assert repo_key(mk_title_author="長" * 18 + "_山田") == "長" * 18 + "_山田"                # 21 characters
    assert repo_key(mk_title_author="長" * 17 + "_山田") == SHORT_KEY                        # 20


def test_other_scripts_are_unchanged():
    assert repo_key(title="Soil respiration", mk_title_author="soilrespiration_wang") == "soilrespiration_wang"
    assert repo_key(title="한국어 교육 연구", mk_title_author="한국어교육연구_김철수") == "한국어교육연구_김철수"


def test_other_repository_crossref_and_empty_key():
    assert repo_key(provenance="crossref") == JA_KEY
    assert repo_key(mk_title_author="") is None
    assert repo_key(mk_title_author=None) is None
