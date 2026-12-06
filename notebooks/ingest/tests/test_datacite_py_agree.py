"""oxjob #126 / #2947: the one-time fix table's builder must apply DataCite.py's DATACITE_PY_AGREE_SQL, and label its rows
with DATACITE_PY_AGREE_RULE_SQL, verbatim.

BuildDataCitePublicationYearFix.sql re-dates DataCite locations parsed before the rule; if the two copies drift, records
parsed before and after the rule get different dates. Plain Python (no Spark): cut the constants block out of the
notebook, render the expression, and look for it, whitespace-normalised, in the builder.
"""
import re
from pathlib import Path

NOTEBOOKS = Path(__file__).resolve().parents[2]
DATACITE = (NOTEBOOKS / "ingest" / "DataCite.py").read_text()
BUILDER = (NOTEBOOKS / "maintenance" / "BuildDataCitePublicationYearFix.sql").read_text()


def _rendered(name="DATACITE_PY_AGREE_SQL"):
    block = DATACITE[DATACITE.index("_DC_NOT_FUTURE ="):DATACITE.index("def _not_heritage_client")]
    ns = {}
    exec(block, ns)
    return ns[name]


def _norm(s):
    return re.sub(r"\s+", " ", s).strip()


def test_builder_applies_the_notebook_rule_verbatim():
    assert _norm(_rendered()) in _norm(BUILDER)


def test_builder_labels_rows_with_the_notebook_rule_verbatim():
    assert _norm(_rendered("DATACITE_PY_AGREE_RULE_SQL")) in _norm(BUILDER)


def test_label_and_date_cases_share_their_conditions():
    # same WHEN conditions, same order: a label can't describe a case other than the one that moved the date
    def whens(sql):
        return re.findall(r"^\s*WHEN (.*?) THEN", sql, flags=re.M)
    assert whens(_rendered()) == whens(_rendered("DATACITE_PY_AGREE_RULE_SQL"))


def test_2947_and_2994_cases_come_after_late_and_before_126_early():
    sql = _rendered("DATACITE_PY_AGREE_RULE_SQL")
    assert (sql.index("'126_late'") < sql.index("'2947_issued'") < sql.index("'2947_nonpaper'")
            < sql.index("'2994_sameyear'") < sql.index("'126_content'"))


def test_3030_pdb_case_comes_last_and_only_at_pdb():
    # last, so adding it relabels no other rule's rows; the prefix test reads the DOI (attributes.prefix is mostly NULL)
    sql = _rendered("DATACITE_PY_AGREE_RULE_SQL")
    assert sql.index("'126_prepub1'") < sql.index("'3030_pdb'")
    # structure DOIs only (10.2210/pdb...), never RCSB's Molecule of the Month articles (10.2210/rcsb_pdb/mom_...)
    assert re.findall(r"^\s*WHEN (.*?) THEN", sql, flags=re.M)[-1].startswith("coalesce(lower(native_id) LIKE '10.2210/pdb%'")


def test_rule_runs_in_the_parse_chain():
    assert 'F.expr(DATACITE_PY_AGREE_SQL)' in DATACITE
