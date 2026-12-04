"""PUBLIC_SHELL_FUNDER_TWIN for the Health Research Board, Ireland (funder_twin.py rule hrb_register_match, oxjob #1501, IAMHRF).

HRB's register prints no grant number and its records (feed hrb_ireland) are keyed by page slug, so a pair names the target
key, as PCORI's do. Offline, like test_funder_twin: the rule's two extractors run in DuckDB (sqlglot from Spark)."""
import pathlib
import re
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))

import funder_twin
from test_funder_twin import plan

RULE = funder_twin.FUNDER_RULES["hrb_register_match"]


def test_hrb_rule_names_its_feed_and_target_field():
    assert RULE["funder_id"] == 4320312041 and RULE["feed"] == "hrb_ireland" and RULE["target_evidence"] == "target_key"


def test_on_proof_reads_the_target_key_for_hrb():
    _, _, q = plan(True)
    assert "WHEN 'hrb_register_match' THEN get_json_object(m.evidence_json,'$.target_key')" in q["ft_pairs"]
    assert "('hrb_register_match',4320312041,'hrb_ireland'" in q["ft_rules"]
    assert "WHEN 'hrb_register_match' THEN" in q["ft_loser_numbers"]


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb"); sqlglot = pytest.importorskip("sqlglot")
    con = duckdb.connect()
    return lambda sql: con.execute(sqlglot.transpile(sql, read="spark", write="duckdb")[0]).fetchone()[0]


# Spellings seen on HRB's paper-side records (lower-cased, as award_key is), and the number each one writes.
CASES = [("ilp-por-2019-023", "ILP-2019-23"), ("hrb ilp-por-2019-023", "ILP-2019-23"), ("cov19-2020-082", "COV-2020-82"),
         ("arpp‐a‐2018‐003", "ARPP-2018-3"), ("cov19–2020-111", "COV-2020-111"), ("eia-fa-2019-007 scarlet", "EIA-2019-7"),
         ("jpi era net hdhl intimic 2020-1", "JPI-2020-1"), ("jpi-amr-2017-1-a", "JPI-2017-1"), ("hpf-2016-1671-sunita panda", "HPF-2016-1671"),
         ("ctn-2021-010;ctn-2014-012", None), ("eia-2019-010, ilp-por-2022-033, ilp-2024-044", None), ("sdap-2021-020 and rl-15-1579", None),
         ("hra-2014-phr-685", None), ("rl-20200-03 from research leader awards (rl) 2020", None), ("hra-por-2014-498 13181.203206", None),
         ("ilp-por-2012-023", None), ("", None)]


@pytest.mark.parametrize("key,number", CASES)
def test_hrb_copy_writes_one_number(duck, key, number):
    got = duck("SELECT " + funder_twin.rule_sql("loser", "'" + key.replace("'", "''") + "'", "'hrb_register_match'"))
    assert got == number
    if got is not None:
        assert re.fullmatch(RULE["number"], got), "a number the rule writes passes the list's shape check"


@pytest.mark.parametrize("key,want", [("hrb:why-do-nurses-retire-early", "hrb:why-do-nurses-retire-early"),
                                      ("ilp-por-2019-023", None), ("pcori-a-dashboard", None), ("hrb:", None)])
def test_hrb_target_reads_its_key(duck, key, want):
    assert duck("SELECT " + funder_twin.rule_sql("target", "'" + key + "'", "'hrb_register_match'")) == want
