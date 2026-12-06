"""PUBLIC_DIRECT_TITLE_LEAD_TWIN (title_lead_twin.py, oxjob #2014): NCN's ranking-list records retire into the POLON registry
record of the same project.

Offline: the rendered SQL with and without the class listed, and the NCN rule's call, panel, title and family readers run in
DuckDB (sqlglot from Spark). Without a pair listed the build renders as main does (test_nih_fold's byte-identical test drops
the class's probe like funder_twin's)."""
import pathlib
import re
import sys
import types

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))

import award_source_rank
import funder_twin
import title_lead_twin
from test_nih_fold import RecordingC, Frame, load

TL = title_lead_twin.TITLE_LEAD_TWIN_CLASS
FT = funder_twin.FUNDER_TWIN_CLASS


class C(RecordingC):
    """RecordingC whose manifest probes answer per class."""
    def __init__(self, listed=(), **kw):
        super().__init__(**kw)
        self.listed = set(listed)

    def sql(self, statement, params=None):
        for cls in (TL, FT):
            if f"evidence_class='{cls}' LIMIT 1" in statement:
                self.statements.append(("sql", " ".join(statement.split())))
                return Frame([types.SimpleNamespace(x=1)] if cls in self.listed else [])
        return super().sql(statement, params)


def plan(listed, extra=("migration_manifest",)):
    mod = load("ba_tl_" + "_".join(sorted(listed)), ROOT / "lib" / "build_awards.py")
    c = C(listed=listed, extra=extra)
    mod.prepare(c); mod.allocate(c); mod.plan(c)
    return c, [n for n, _ in c.statements], dict(c.statements)


def test_off_adds_no_statement_but_the_probe():
    c, names, q = plan(())
    assert not [n for n in names if n.startswith("tl_") or n.startswith("TITLE_LEAD_TWIN")]
    assert TL not in q["MIGRATION_EVIDENCE_CLASS"] and TL not in q["MIGRATION_LOSER_NEVER_PUBLIC"]
    assert "migration_proven_tl" not in q["retirements_manifest"]
    c2, _, _ = plan((), extra=())
    assert not [s for s in c2.statements if TL in s[1]], "no manifest input: not even the probe"


def test_off_link_gates_render_nothing():
    c = C(extra=("migration_manifest",))
    title_lead_twin.link_conservation(c)
    assert [s for s in c.statements if s[0] != "sql"] == [] and not c.checks


def test_on_class_is_public_and_proved_after_funder_twins():
    c, names, q = plan((TL,))
    assert f"'{TL}'" in q["MIGRATION_EVIDENCE_CLASS"], "a listed row of the class is a known class"
    assert f"'{TL}'" in q["MIGRATION_LOSER_NEVER_PUBLIC"], "its losers are public records: exempt like the other twin classes"
    src = (ROOT / "lib" / "build_awards.py").read_text()
    assert src.index("mm=funder_twin.filter(c,mm)") < src.index("mm=title_lead_twin.filter(c,mm)"), "proved after the funder twins"
    assert names.index("public_shell_held") < names.index("tl_pairs") < names.index("migration_proven_tl")
    assert "FROM dev.lab.ngr_s_migration_proven m" in q["tl_pairs"], "funder_twin is off: reads the pairs the earlier filters passed"
    assert "FROM dev.lab.ngr_s_migration_proven_tl" in q["MIGRATION_LOSER_NEVER_PUBLIC"], "the generic gates read the proven pairs"
    assert "migration_proven_tl" in q["retirements_manifest"]
    for gate in ("TITLE_LEAD_TWIN_LISTED_SHAPE", "TITLE_LEAD_TWIN_ONE_TO_ONE", "TITLE_LEAD_TWIN_HELD_FUSE"):
        assert gate in c.checks
    assert "greatest(100,0.01*0)" in q["TITLE_LEAD_TWIN_HELD_FUSE"]


def test_both_twin_classes_listed_chain_their_filters():
    _, names, q = plan((TL, FT))
    assert f"'{TL}'" in q["MIGRATION_EVIDENCE_CLASS"] and f"'{FT}'" in q["MIGRATION_EVIDENCE_CLASS"]
    assert names.index("migration_proven_ft") < names.index("tl_pairs")
    assert "FROM dev.lab.ngr_s_migration_proven_ft m" in q["tl_pairs"]


def test_on_every_held_reason_is_in_the_proof():
    _, _, q = plan((TL,))
    held = q["tl_held"]
    for reason in title_lead_twin.HELD_REASONS:
        assert f"'{reason}'" in held, reason
    assert "awards_v lo" in q["tl_served"] and "awards_v ta" in q["tl_served"], "yesterday's served rows"
    assert "WHEN 'ncn_ranking_list' THEN" in q["tl_served"]
    assert "o.is_direct AND o.funder_id=q.funder_id AND o.award_key=q.k" in q["tl_number_owners"]
    assert "('ncn_ranking_list',4320322511,'ncn_ranking_lists','polon_ncn'" in q["tl_rules"]


def test_on_link_gates_are_strict_and_read_only_the_class_ids():
    c = C(listed=(TL,), extra=("migration_manifest",))
    title_lead_twin.link_conservation(c)
    q = dict(c.statements)
    assert f"evidence_class='{TL}'" in q["tl_applied"]
    assert "JOIN dev.lab.ngr_s_tl_award_ids i ON i.award_id=w.award.id" in q["tl_links_all_before"]
    for gate in ("TITLE_LEAD_TWIN_NO_LOSER_LINKS", "TITLE_LEAD_TWIN_MAPPED_LINKS_PRESERVED", "TITLE_LEAD_TWIN_TARGET_LINKS_PRESERVED"):
        assert gate in c.checks
    assert "link_producers p" not in q["TITLE_LEAD_TWIN_MAPPED_LINKS_PRESERVED"], "strict: every link a loser had must move"


def test_ranking_lists_give_way_to_the_registry_for_ncn_only():
    assert award_source_rank.rank("ncn_ranking_lists", 32, 4320322511) == 3
    assert award_source_rank.rank("polon_ncn", 32, 4320322511) == 1
    assert award_source_rank.rank("ncn_ranking_lists", 32, 4320322650) == 1
    assert "provenance='ncn_ranking_lists' AND x.funder_id=4320322511" in award_source_rank.copies_sql("x")


@pytest.mark.parametrize("number,ok", [("2020/39/B/NZ1/01234", True), ("2011/03/B/HS3/01453", True), ("2019/35/O/ST4/01865", True),
                                       ("2021/42/E/ST10/00128", True), ("UMO-2020/39/B/NZ1/01234", False), ("2020/39/B/NZ1/1234", False),
                                       ("39_OPUS_20796", False)])
def test_listed_number_shape(number, ok):
    assert bool(re.fullmatch(title_lead_twin.TITLE_LEAD_RULES["ncn_ranking_list"]["number"], number)) is ok


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb"); sqlglot = pytest.importorskip("sqlglot")
    con = duckdb.connect()
    return lambda sql: con.execute(sqlglot.transpile(sql, read="spark", write="duckdb")[0]).fetchone()[0]


def served(field, key, scheme="OPUS - NZ1"):
    return (f"SELECT {title_lead_twin.rule_sql(field, 'a', chr(39) + 'ncn_ranking_list' + chr(39))} FROM "
            f"(SELECT '{key}' funder_award_id, '{scheme}' funder_scheme) a")


@pytest.mark.parametrize("key,scheme,call,panel", [("39_OPUS_20796", "OPUS - NZ1", 39, "NZ1"), ("3_OPUS_2016", "OPUS - HS3", 3, "HS3"),
                                                   ("43_POLONEZ BIS_22789", "POLONEZ BIS - NZ9", 43, "NZ9"),
                                                   ("42_SONATA BIS_22388", "SONATA BIS - ST10", 42, "ST10"), ("x", "OPUS", None, None)])
def test_ranking_list_call_and_panel(duck, key, scheme, call, panel):
    assert duck(served("loser_call", key, scheme)) == call
    assert duck(served("loser_panel", key, scheme)) == panel


@pytest.mark.parametrize("number,call,panel", [("2020/39/B/NZ1/01234", 39, "NZ1"), ("2011/03/B/HS3/01453", 3, "HS3"),
                                               ("2021/42/E/ST10/00128", 42, "ST10"), ("rubbish", None, None)])
def test_registry_call_and_panel(duck, number, call, panel):
    assert duck(served("target_call", number)) == call
    assert duck(served("target_panel", number)) == panel


def test_keys_keep_polish_letters_and_drop_the_rest(duck):
    t = duck("SELECT " + title_lead_twin.TITLE_KEY.format("'Proteom filmu łzowego – pacjentów z AMD (2017).'"))
    assert t == "proteomfilmułzowegopacjentówzamd2017"
    assert duck("SELECT " + title_lead_twin.FAMILY_KEY.format("'Łoś-Nowak'")) == "łośnowak"
    assert duck("SELECT " + title_lead_twin.FAMILY_KEY.format("'Rak'")) == "rak"
