"""Map_Work_Ids: a DataCite dataset / software / supplement record never binds by the arXiv id it declares (oxjob #4436).

DiffuCpG's Zenodo software (10.5281/zenodo.14622374, .14622375) declares `IsVariantFormOf arXiv:2006.11239`, an identity relation
in normalize.py, so its merge_key.arxiv was the DDPM paper's id and the arxiv tier put it on that paper's work (W3036167779,
ZD 31810). The __PENDING__ build in match_locations_by_identifier.sql now drops that key for those types. This test cuts the
`arxiv` CASE out of the SQL and runs it in sqlite over flat stand-ins for the struct fields (no Spark needed).
"""
import re
import sqlite3
from pathlib import Path

SQL = (Path(__file__).resolve().parents[1] / "match_locations_by_identifier.sql").read_text()


def arxiv_case():
    m = re.search(r"CASE WHEN t\.merge_key\.arxiv IN \('arXiv:', ''\) THEN NULL.*?END AS arxiv,", SQL, flags=re.S)
    assert m, "the __PENDING__ arxiv CASE"
    case = re.sub(r"--[^\n]*", "", m.group(0)[: -len(" AS arxiv,")])
    return case.replace("t.merge_key.arxiv", "mk_arxiv").replace("t.provenance", "provenance").replace("t.type", "type")


def run(rows):
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE t (provenance TEXT, type TEXT, mk_arxiv TEXT)")
    con.executemany("INSERT INTO t VALUES (?, ?, ?)", rows)
    return [r[0] for r in con.execute(f"SELECT {arxiv_case()} FROM t ORDER BY rowid")]


def test_datacite_software_and_dataset_lose_the_borrowed_key():
    assert run([("datacite", "software", "arXiv:2006.11239"),      # DiffuCpG, ZD 31810
                ("datacite", "dataset", "arXiv:2203.04983"),       # MLhad datasets on W4225957483
                ("datacite", "Dataset", "arXiv:2306.03934"),
                ("datacite", "supplementary-materials", "arXiv:1812.09662")]) == [None, None, None, None]


def test_papers_and_other_sources_keep_their_arxiv_key():
    assert run([("repo", "article", "arXiv:2006.11239"),            # arXiv's own OAI record
                ("datacite", "preprint", "arXiv:2006.11239"),       # arXiv's DataCite DOI (#1940)
                ("datacite", "article", "arXiv:2201.00516"),        # a repository copy of the paper (preprint rule)
                ("datacite", "conference-paper", "arXiv:2311.15883"),  # Dagstuhl paper IsVersionOf its preprint (#1864)
                ("datacite", "other", "arXiv:2609.35857"),          # DataCite 'Other': often the paper itself; left as is
                ("repo", "dataset", "arXiv:2101.00001"),            # only DataCite records carry relation-borrowed keys
                ("datacite", None, "arXiv:2101.00002")]) == [
        "arXiv:2006.11239", "arXiv:2006.11239", "arXiv:2201.00516", "arXiv:2311.15883", "arXiv:2609.35857",
        "arXiv:2101.00001", "arXiv:2101.00002"]


def test_degenerate_keys_still_null():
    assert run([("repo", "article", "arXiv:"), ("crossref", "article", "")]) == [None, None]
