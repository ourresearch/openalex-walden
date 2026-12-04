"""Offline tests for FUNDER_MOVED_SAME_NUMBER (oxjob #2373, funder_moved.py): a paper-side grant whose papers now carry its number
under another funder retires into that funder's record of the number. Off, nothing renders; on, each held reason is in the proof
and the class gets exactly the cross-funder and shell-target exemptions, from the manifest's generic gates and the composed ones."""
import pathlib
import sys
import types

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))

import funder_moved
from test_nih_fold import RecordingC, Frame, load

FM = funder_moved.FUNDER_MOVED_CLASS


class C(RecordingC):
    """RecordingC whose manifest probe lists the class or not."""
    def __init__(self, listed=False, **kw):
        super().__init__(**kw)
        self.fm_listed = listed

    def sql(self, statement, params=None):
        if f"evidence_class='{FM}' LIMIT 1" in statement:
            self.statements.append(("sql", " ".join(statement.split())))
            return Frame([types.SimpleNamespace(x=1)] if self.fm_listed else [])
        return super().sql(statement, params)


def build(listed, extra=("migration_manifest",)):
    mod = load("ba_fm", ROOT / "lib" / "build_awards.py")
    c = C(listed=listed, extra=extra)
    mod.prepare(c); mod.allocate(c); mod.plan(c)
    return c, [n for n, _ in c.statements], dict(c.statements)


@pytest.mark.parametrize("extra", [("migration_manifest",), ()])
def test_off_renders_nothing_of_the_class(extra):
    c, names, q = build(False, extra)
    assert not [n for n in names if n.startswith("fm_") or n.startswith("FUNDER_MOVED")]
    assert not [n for n, s in c.statements if FM in s and n != "sql"], "the class appears only in the probe"
    assert sum(1 for n, s in c.statements if n == "sql" and FM in s) <= 1, "probed at most once a run"


def test_on_proof_runs_after_the_other_classes_and_before_the_generic_gates():
    c, names, q = build(True)
    assert names.index("migration_proven_rt" if "migration_proven_rt" in names else "migration_pending") < names.index("fm_pairs")
    assert names.index("fm_held") < names.index("migration_proven_fm") < names.index("MIGRATION_LOSER_NEVER_PUBLIC")
    assert "FROM dev.lab.ngr_s_migration_proven_fm m" in q["MIGRATION_LOSER_NEVER_PUBLIC"], "the generic gates read the proven pairs"
    assert sum(1 for n, s in c.statements if n == "sql" and FM in s and "LIMIT 1" in s) == 1, "probed once a run"


@pytest.mark.parametrize("reason", funder_moved.HELD_REASONS)
def test_each_held_reason_is_in_the_proof(reason):
    _, _, q = build(True)
    assert f"'{reason}'" in q["fm_held"]


def test_proof_reads_the_right_relations():
    _, _, q = build(True)
    held = q["fm_held"]
    assert "o.entity_kind='SHELL'" in held and "d.is_direct" in held, "the loser is a paper-side shell"
    assert "LEFT ANTI JOIN awards_v a ON a.id=x.member_id" in held, "both ends served today"
    assert "n.keys=1 AND length(n.nk)>=4 AND n.nk RLIKE '[0-9]' AND NOT n.any_weak" in held, "one strong number on both ends"
    assert "a.funder_id=p.from_funder AND b.funder_id=p.to_funder AND p.from_funder<>p.to_funder" in held, "the listed move, tonight"
    assert "JOIN dev.lab.out_work_awards w ON w.work_id=p.work_id AND w.award.id=concat('https://openalex.org/G',p.target_id)" in q["fm_live"], \
        "a listed paper links to the target in the live links"
    assert q["fm_live"].index("LATERAL VIEW") < q["fm_live"].index(") p"), "Spark takes no JOIN after a LATERAL VIEW: explode in a subquery"
    assert "o.funder_id=p.to_funder AND o.nk=n.nk" in q["fm_number_owners"] and "o.has_target AND o.other_direct=0" in held
    assert "ON o.stable_id=p.loser_id" in q["fm_numbers"], "the number rule reads the loser: a registry target carries several spellings"
    assert "o.stable_id<>p.target_id AND o.is_direct" in q["fm_number_owners"], "only another direct record makes the target ambiguous"
    assert "retirements_rule_proposed t ON t.old_id=p.target_id" in held


def test_list_shape_and_fuse_read_the_whole_list():
    _, _, q = build(True)
    shape = q["FUNDER_MOVED_LISTED_SHAPE"]
    assert "FROM migration_manifest_v m" in shape and "<>try_cast(" in shape and "array<bigint>" in shape
    assert "greatest(100,0.01*0)" in q["FUNDER_MOVED_HELD_FUSE"]
    assert "LEFT ANTI JOIN dev.lab.ngr_s_fm_held h ON h.loser_id=m.loser_id" in q["migration_proven_fm"]


def test_on_exempts_exactly_the_cross_funder_and_shell_target_gates():
    _, _, q = build(True)
    for gate in ("MIGRATION_EVIDENCE_CLASS", "MIGRATION_LOSER_NEVER_PUBLIC", "MIGRATION_TARGET_DIRECT", "RETIREMENT_DIRECT_TARGET"):
        assert f"'{FM}'" in q[gate], gate
    assert q["MIGRATION_SAME_FUNDER"].endswith(f") AND m.evidence_class<>'{FM}'")
    assert (f"NOT EXISTS (SELECT 1 FROM dev.lab.ngr_s_retirements_manifest s WHERE s.old_id=t.old_id AND s.canonical_id=t.canonical_id"
            f" AND s.evidence_class='{FM}')") in q["RETIREMENT_SAME_FUNDER"]
    for gate in ("MIGRATION_LOSER_NO_NATIVE", "MIGRATION_LOSER_BOUND", "MIGRATION_LOSER_ACTIVE_ENTITY", "MIGRATION_TARGET_ACTIVE",
                 "MIGRATION_TARGET_BOUND", "RETIREMENT_CHAIN"):
        assert FM not in q[gate], f"{gate} holds for the class too"


def test_link_conservation_only_when_listed():
    off = C(listed=False, extra=("migration_manifest",))
    funder_moved.link_conservation(off)
    assert not [n for n, _ in off.statements if n.startswith("fm_")]
    on = C(listed=True, extra=("migration_manifest",))
    funder_moved.link_conservation(on)
    q = dict(on.statements)
    assert f"evidence_class='{FM}'" in q["fm_applied"]
    assert {"FUNDER_MOVED_NO_LOSER_LINKS", "FUNDER_MOVED_MAPPED_LINKS_PRESERVED"} <= on.checks.keys()
