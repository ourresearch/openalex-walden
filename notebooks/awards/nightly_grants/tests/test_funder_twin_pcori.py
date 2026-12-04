"""PUBLIC_SHELL_FUNDER_TWIN for PCORI (funder_twin.py rule pcori_report_doi, oxjob #1501, IAMHRF).

PCORI's own records (feed pcori) are keyed by page slug, so a pair names the target key in its evidence ('target_key') and the
nightly proof reads the target's key against it, not against the number. Offline, like test_funder_twin: the rendered proof with
the class listed, and the rule's two extractors run in DuckDB (sqlglot from Spark)."""
import pathlib
import re
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))

import funder_twin
from test_funder_twin import plan

RULE = funder_twin.FUNDER_RULES["pcori_report_doi"]


def test_pcori_rule_names_its_feed_and_target_field():
    assert RULE["funder_id"] == 4320308927 and RULE["feed"] == "pcori" and RULE["target_evidence"] == "target_key"
    assert funder_twin.FUNDER_RULES["rcn_project_bank"].get("target_evidence", "number") == "number"


def test_on_proof_reads_the_target_field_for_pcori_and_the_number_otherwise():
    _, _, q = plan(True)
    want = "WHEN 'pcori_report_doi' THEN get_json_object(m.evidence_json,'$.target_key')"
    assert want in q["ft_pairs"] and "ELSE get_json_object(m.evidence_json,'$.number') END target_expect" in q["ft_pairs"]
    assert "s.target_number=s.target_expect" in q["ft_held"]
    assert "=q.target_expect" in q["ft_number_owners"] and "d.target_expect=p.target_expect" in q["ft_number_owners"]
    assert "l.target_expect IS NOT NULL" in q["FUNDER_TWIN_LISTED_SHAPE"]
    assert "('pcori_report_doi',4320308927,'pcori'" in q["ft_rules"]
    assert "WHEN 'pcori_report_doi' THEN" in q["ft_loser_numbers"]


def test_expect_sql_without_a_target_field_is_the_number():
    saved = dict(funder_twin.FUNDER_RULES)
    try:
        for name in [n for n, r in saved.items() if "target_evidence" in r]:
            funder_twin.FUNDER_RULES.pop(name)
        assert funder_twin.expect_sql("e") == "get_json_object(e,'$.number')"
    finally:
        funder_twin.FUNDER_RULES.clear(); funder_twin.FUNDER_RULES.update(saved)


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb"); sqlglot = pytest.importorskip("sqlglot")
    con = duckdb.connect()
    return lambda sql: con.execute(sqlglot.transpile(sql, read="spark", write="duckdb")[0]).fetchone()[0]


# Spellings seen on PCORI's paper-side records (lower-cased, as award_key is), and the number each one writes.
CASES = [("ad-1304-6218", "1304-6218"), ("ad‐1306‐03980", "1306-3980"), ("1306-01556", "1306-1556"),
         ("cdrn-1501- 26692", "1501-26692"), ("pcori r-1609-36761", "1609-36761"), ("#hl-2019c1-16094", "2019C1-16094"),
         ("me-2018c1-10942", "2018C1-10942"), ("ad-12-11-4956", "1211-4956"), ("opd 1511-33052", "1511-33052"),
         ("cdr-1402–09777", "1402-9777"), ("ptsd-2019c1- 16009", "2019C1-16009"),
         ("ce-1304-6596; ad-1304-6218", None), ("r01ag061189", None), ("u54md000507", None), ("290-2006-00020-i", None),
         ("eacb-22821", None), ("", None)]


@pytest.mark.parametrize("key,number", CASES)
def test_pcori_copy_writes_one_number(duck, key, number):
    got = duck("SELECT " + funder_twin.rule_sql("loser", "'" + key.replace("'", "''") + "'", "'pcori_report_doi'"))
    assert got == number
    if got is not None:
        assert re.fullmatch(RULE["number"], got), "a number the rule writes passes the list's shape check"


def test_trial_ids_read_a_number_the_shape_refuses(duck):
    got = duck("SELECT " + funder_twin.rule_sql("loser", "'nct02368366'", "'pcori_report_doi'"))
    assert got == "0236-8366" and not re.fullmatch(RULE["number"], got)


@pytest.mark.parametrize("key,want", [("pcori-comparing-two-ways-treat-asthma", "pcori-comparing-two-ways-treat-asthma"),
                                      ("pcori-a-dashboard-2683", "pcori-a-dashboard-2683"), ("ad-1304-6218", None),
                                      ("hrb:why-do-nurses-retire-early", None), ("pcori-", None)])
def test_pcori_target_reads_its_key(duck, key, want):
    assert duck("SELECT " + funder_twin.rule_sql("target", "'" + key + "'", "'pcori_report_doi'")) == want
