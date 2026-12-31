"""PUBLIC_SHELL_FUNDER_TWIN (funder_twin.py, oxjob #1501): paper-side copies of a grant retire into the funder's own record.

Offline: the rendered SQL with and without the class listed, and the Research Council of Norway rule's two number extractors run
in DuckDB (sqlglot from Spark). Without a pair listed the build renders as main does (test_nih_fold's byte-identical test drops
the class's probe like the NIH one)."""
import pathlib
import sys
import types

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))

import funder_twin
from test_nih_fold import RecordingC, Frame, load

FT = funder_twin.FUNDER_TWIN_CLASS


class C(RecordingC):
    """RecordingC whose manifest probe answers for this class."""
    def __init__(self, listed=False, **kw):
        super().__init__(**kw)
        self.ft_listed = listed

    def sql(self, statement, params=None):
        if f"evidence_class='{FT}' LIMIT 1" in statement:
            self.statements.append(("sql", " ".join(statement.split())))
            return Frame([types.SimpleNamespace(x=1)] if self.ft_listed else [])
        return super().sql(statement, params)


def plan(listed, extra=("migration_manifest",)):
    mod = load("ba_ft_" + str(listed), ROOT / "lib" / "build_awards.py")
    c = C(listed=listed, extra=extra)
    mod.prepare(c); mod.allocate(c); mod.plan(c)
    return c, [n for n, _ in c.statements], dict(c.statements)


def test_off_adds_no_statement_but_the_probe():
    c, names, q = plan(False)
    assert not [n for n in names if n.startswith("ft_") or n.startswith("FUNDER_TWIN")]
    assert FT not in q["MIGRATION_EVIDENCE_CLASS"] and FT not in q["MIGRATION_LOSER_NEVER_PUBLIC"]
    assert "migration_proven_ft" not in q["retirements_manifest"]
    c2, names2, _ = plan(False, extra=())
    assert not [s for s in c2.statements if FT in s[1]], "no manifest input: not even the probe"


def test_off_link_gates_render_nothing():
    c = C(listed=False, extra=("migration_manifest",))
    funder_twin.link_conservation(c)
    assert [s for s in c.statements if s[0] != "sql"] == [] and not c.checks


def test_on_class_is_public_and_proved_after_registry_twins():
    c, names, q = plan(True)
    assert f"'{FT}'" in q["MIGRATION_EVIDENCE_CLASS"], "a listed row of the class is a known class"
    assert f"'{FT}'" in q["MIGRATION_LOSER_NEVER_PUBLIC"], "its copies are public records: exempt like the other twin classes"
    src = (ROOT / "lib" / "build_awards.py").read_text()
    assert src.index("mm=registry_twin.filter(c,mm)") < src.index("mm=funder_twin.filter(c,mm)"), "proved after the registry twins"
    assert names.index("public_shell_held") < names.index("ft_pairs") < names.index("migration_proven_ft")
    assert "FROM dev.lab.ngr_s_migration_proven m" in q["ft_pairs"], "reads the pairs the earlier filters passed"
    assert "FROM dev.lab.ngr_s_migration_proven_ft" in q["MIGRATION_LOSER_NEVER_PUBLIC"], "the generic gates read the proven pairs"
    assert "migration_proven_ft" in q["retirements_manifest"]
    for gate in ("FUNDER_TWIN_LISTED_SHAPE", "FUNDER_TWIN_ONE_NUMBER_PER_TARGET", "FUNDER_TWIN_HELD_FUSE"):
        assert gate in c.checks
    assert "greatest(100,0.01*0)" in q["FUNDER_TWIN_HELD_FUSE"]


def test_on_every_held_reason_is_in_the_proof():
    _, _, q = plan(True)
    held = q["ft_held"]
    for reason in funder_twin.HELD_REASONS:
        assert f"'{reason}'" in held, reason
    assert "WHEN 'rcn_project_bank' THEN" in q["ft_loser_numbers"] and "o.award_key" in q["ft_loser_numbers"]
    assert "lower(ta.funder_award_id)" in q["ft_served"] and "awards_v ta" in q["ft_served"]
    assert "o.is_direct AND o.funder_id=q.funder_id" in q["ft_number_owners"]
    assert "(4320323299" not in q["ft_rules"] and "('rcn_project_bank',4320323299,'research_council_norway_project_bank'" in q["ft_rules"]


def test_on_link_gates_are_strict_and_read_only_the_class_ids():
    c = C(listed=True, extra=("migration_manifest",))
    funder_twin.link_conservation(c)
    q = dict(c.statements)
    assert f"evidence_class='{FT}'" in q["ft_applied"]
    assert "JOIN dev.lab.ngr_s_ft_award_ids i ON i.award_id=w.award.id" in q["ft_links_all_before"]
    import list_legs
    assert "EXCEPT SELECT * FROM " + list_legs.dropped_curation_pairs(c) in q["ft_links_all_before"], "as registry_twin's links before"
    assert "FROM dev.lab.ngr_s_ft_links_all_before b" in q["ft_links_before"]
    assert "FROM dev.lab.ngr_s_ft_edges_all b" in q["ft_candidate_edges"]
    for gate in ("FUNDER_TWIN_NO_LOSER_LINKS", "FUNDER_TWIN_MAPPED_LINKS_PRESERVED", "FUNDER_TWIN_TARGET_LINKS_PRESERVED"):
        assert gate in c.checks
    assert "link_producers p" not in q["FUNDER_TWIN_MAPPED_LINKS_PRESERVED"], "strict: every link a copy had must move"


def test_registry_twin_link_gates_render_as_before():
    """_conserve's new table arguments default to the registry twins' own tables."""
    import registry_twin
    c = C(listed=False, extra=("migration_manifest",))
    c.counts["doi_twin_pairs"] = 1
    registry_twin.link_conservation(c)
    q = dict(c.statements)
    assert "FROM dev.lab.ngr_s_twin_links_before b" in q["dt_links_before"]
    assert "FROM dev.lab.ngr_s_twin_candidate_edges b" in q["dt_candidate_edges"]


CASES = [("223254", "223254"), ("nfr 223254/f20", "223254"), ("223254/o10", "223254"), ("#103553", "103553"),
         ("rcn#276730", "276730"), ("‘the nansen legacy’ (rcn#276730)", "276730"), ("2015-223254", "223254"),
         ("223254 223254", "223254"), ("grant 22325", "22325"),
         ("176847, 174867", None), ("171970 and 192013", None), ("223254 and 1000104", None), ("nn9872k", None), ("1000104", "1000104"),
         ("223 273", "223273"), ("223,252/f50", "223252"), ("187\u00a0615", "187615"), ("[262 644]", "262644"), ("nfr 223.252/f20", "223252"),
         ("223 273 and 262 644", None), ("223254, 262 644", None), ("223254 112", "223254"), ("2,223257", "223257"), ("12 345", None),
         ("223 273 456", None), ("254830/e40 371", "254830")]


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb"); sqlglot = pytest.importorskip("sqlglot")
    con = duckdb.connect()
    return lambda sql: con.execute(sqlglot.transpile(sql, read="spark", write="duckdb")[0]).fetchone()[0]


@pytest.mark.parametrize("key,number", CASES)
def test_rcn_copy_writes_one_number(duck, key, number):
    got = duck("SELECT " + funder_twin.rule_sql("loser", "'" + key.replace("'", "''") + "'", "'rcn_project_bank'"))
    assert got == number
    if got is not None and len(got) > 6:
        assert not __import__("re").fullmatch(funder_twin.FUNDER_RULES["rcn_project_bank"]["number"], got), "the list's shape check refuses it"


@pytest.mark.parametrize("key,number", [("rcn-foriss-223254", "223254"), ("rcn-foriss-40123", "40123"),
                                        ("rcn-foriss-1234567", None), ("223254", None), ("rcn-foriss-", None)])
def test_rcn_project_bank_key_number(duck, key, number):
    assert duck("SELECT " + funder_twin.rule_sql("target", "'" + key + "'", "'rcn_project_bank'")) == number


def test_unknown_rule_reads_null(duck):
    assert duck("SELECT " + funder_twin.rule_sql("loser", "'223254'", "'no_such_rule'")) is None
