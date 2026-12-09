"""IsUsableAwardId.sql (oxjob #2373): the shared junk-number filter's bare-DOI-prefix rule is Nightly Grants' grant_doi.BARE, and its
#2952 sub-rules are grant_doi.not_a_grant, so the readers that call the function and Nightly agree on what is no grant number."""
import importlib.util
import pathlib
import re

AWARDS = pathlib.Path(__file__).resolve().parents[1]


def _grant_doi():
    spec = importlib.util.spec_from_file_location("gd_u", AWARDS / "nightly_grants" / "lib" / "grant_doi.py")
    mod = importlib.util.module_from_spec(spec)
    import sys
    sys.path.insert(0, str(AWARDS / "nightly_grants" / "lib"))
    spec.loader.exec_module(mod)
    return mod


def test_bare_prefix_rule_is_nightlys():
    sql = (AWARDS / "IsUsableAwardId.sql").read_text()
    rules = re.findall(r"WHEN LOWER\(TRIM\(funder_award_id\)\) RLIKE '([^']+)' THEN FALSE", sql)
    assert rules == [_grant_doi().BARE]


def test_not_a_grant_branches_are_nightlys():
    """#2952's seven sub-rules, as grant_doi.not_a_grant renders them, right after the bare prefix, both after the two lists."""
    gd = _grant_doi()
    sql = (AWARDS / "IsUsableAwardId.sql").read_text(encoding="utf-8")
    bare = f"    WHEN LOWER(TRIM(funder_award_id)) RLIKE '{gd.BARE}' THEN FALSE\n"
    whens = "".join(f"    WHEN {gd.not_a_grant('funder_award_id', r)} THEN FALSE\n" for r in gd.NOT_A_GRANT)
    assert "    ) THEN TRUE\n" + bare + whens + "    WHEN NOT TRIM(funder_award_id) RLIKE '[0-9]' THEN FALSE\n" in sql


def test_lists_come_before_the_rules():
    """Neon review item 7 (8 Dec): the denylist, then the allowlist, then the new rules, so an allowlist row rescues a real grant."""
    sql = (AWARDS / "IsUsableAwardId.sql").read_text(encoding="utf-8")
    deny = sql.index("openalex.common.funder_award_id_denylist")
    allow = sql.index("openalex.common.funder_award_id_allowlist")
    first_rule = sql.index("WHEN LOWER(TRIM(funder_award_id)) RLIKE")
    assert deny < allow < first_rule


def test_one_statement_defining_the_function():
    sql = (AWARDS / "IsUsableAwardId.sql").read_text()
    code = "\n".join(l for l in sql.splitlines() if not l.startswith("--"))
    assert code.count("CREATE OR REPLACE FUNCTION openalex.common.is_usable_award_id(funder_award_id STRING)") == 1
    assert code.rstrip().endswith(");") and code.count(");\n") == 0, "one statement, ending the file"
