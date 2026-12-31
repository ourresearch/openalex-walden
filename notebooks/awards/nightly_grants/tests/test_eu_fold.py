"""Offline tests for EU_GRANT_FAMILY_FOLD (oxjob #690), the second family class in nih_fold.py.

Without EU pairs the build (build_awards + nih_fold, NIH pairs listed or not) and the NIH link gates render exactly as the committed
code at git HEAD does; with them, every hook the class needs is on, each held reason is in the proof, and the EU class never gets
the NIH bare-number exemption from the direct-target gates."""
import functools
import importlib.util
import json
import pathlib
import re
import subprocess
import sys
import tempfile
import types

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))

import nih_fold
from test_nih_fold import RecordingC, Frame, load, four_tier_free, no_lineage, created_date_free, CREATED_DATE_STATEMENTS

EU = "EU_GRANT_FAMILY_FOLD"
NIH = "NIH_PROJECT_YEAR_FOLD"


def _head_lib():
    """build_awards.py and nih_fold.py as committed at git HEAD (main's version while this change is uncommitted or on its branch's
    base), in a temp dir; None outside a git checkout."""
    try:
        top = pathlib.Path(subprocess.check_output(["git", "rev-parse", "--show-toplevel"], cwd=ROOT, text=True).strip())
        base = subprocess.check_output(["git", "merge-base", "HEAD", "origin/main"], cwd=ROOT, text=True).strip()
        d = pathlib.Path(tempfile.mkdtemp(prefix="eu_base_"))
        for f in ("build_awards.py", "nih_fold.py"):
            rel = (ROOT / "lib" / f).resolve().relative_to(top)
            (d / f).write_text(subprocess.check_output(["git", "show", f"{base}:{rel}"], cwd=ROOT, text=True))
        return d
    except Exception:
        return None


HEAD = _head_lib()
needs_head = pytest.mark.skipif(HEAD is None, reason="git base of this branch not found")


B = "B"   # sub-class B rows (a doi in evidence_json) listed: the probe nih_fold.eu_b_active makes


class C(RecordingC):
    """RecordingC whose manifest probe answers per class (B: EU rows with a doi)."""
    def __init__(self, listed=(), **kw):
        super().__init__(**kw)
        self.listed = set(listed)

    def sql(self, statement, params=None):
        if "'$.doi') IS NOT NULL" in statement and " LIMIT 1" in statement:
            self.statements.append(("sql", " ".join(statement.split())))
            return Frame([types.SimpleNamespace(x=1)] if B in self.listed else [])
        for cls in (NIH, EU):
            if f"evidence_class='{cls}' LIMIT 1" in statement:
                self.statements.append(("sql", " ".join(statement.split())))
                return Frame([types.SimpleNamespace(x=1)] if cls in self.listed else [])
        return super().sql(statement, params)


def _render(build_path, fold, listed=(), extra=("migration_manifest",)):
    """Render prepare/allocate/plan/project with build_awards bound to the given nih_fold module."""
    saved = sys.modules.get("nih_fold")
    sys.modules["nih_fold"] = fold
    try:
        mod = load("ba_eu_" + build_path.parent.name + "_" + fold.__name__, build_path)
    finally:
        sys.modules["nih_fold"] = saved
    c = C(listed=listed, extra=extra)
    mod.prepare(c); mod.allocate(c); mod.plan(c); mod.project(c)
    return c


NIH_AMOUNT_STATEMENTS = {"nih_obs", "nih_year_cost", "nih_span"}
# #2326 (missing NIH descriptions, row 56; missing leads, row 59) owns nih_description and nih_lead; test_nih_unlisted pins them
NIH_NEWEST_YEAR_STATEMENTS = {"nih_description", "nih_lead"}
# #2326 (new NIH year records, 9 Dec) adds the NIH pairs' LOSER_RULE_TARGET hold to nih_held; test_nih_years_append pins it
NIH_LOSER_HOLD = re.compile(r" UNION ALL SELECT p\.loser_id,'LOSER_RULE_TARGET' FROM \S+nih_pairs p JOIN \S+retirements_rule t ON t\.canonical_id=p\.loser_id")


def no_nih_loser_hold(s):
    return (s[0], NIH_LOSER_HOLD.sub("", s[1])) if s[0] == "nih_held" else s


# ... and the newest-year fill it adds to awards_candidate (the join and the shown value); test_nih_unlisted pins it
NIH_NEWEST_YEAR_FILL = (
    (re.compile(r"CASE WHEN coalesce\(lower\(trim\(t\.description\)\) IN \([^)]*\),true\) THEN coalesce\(d\.description,t\.description\) "
                r"ELSE t\.description END"), "t.description"),
    (re.compile(r"\s+LEFT JOIN \S+nih_description d ON d\.stable_id=a\.id"), ""),
    (re.compile(r"coalesce\(t\.lead_investigator,l\.lead_investigator\)"), "t.lead_investigator"),
    (re.compile(r"\s+LEFT JOIN \S+nih_lead l ON l\.stable_id=a\.id"), ""))


def no_nih_newest_year_fill(s):
    if s[0] != "awards_candidate":
        return s
    return (s[0], functools.reduce(lambda t, r: r[0].sub(r[1], t), NIH_NEWEST_YEAR_FILL, s[1]))


# #2014's date guard owns the shell rule's retirement statements (proposals, the guard's three steps, the guarded rule, and the
# two manifest checks that read the proposals); test_retirement_dates.py pins each of them
DATE_GUARD_STATEMENTS = {"retirements_rule_proposed", "retirement_date_units", "retirement_date_papers", "retirement_date_held",
                         "retirements_rule", "MIGRATION_CONFLICT_WITH_RULE", "public_shell_held"}
# #2014's direct funder rule owns the ownership statements and the mention's lookup funder; test_direct_funder.py runs them
DIRECT_FUNDER_STATEMENTS = {"ownership_plan", "ENTITY_FUNDER_AMBIGUOUS", "ownership_changes", "NORMALIZATION_COVERAGE",
                            "bound_observations", "resolved_observations"}


def _probe_free(c):
    return [s for s in c.statements if "' LIMIT 1" not in s[1] or "evidence_class=" not in s[1]]


def _four_tier_free(c):
    # four tiers' own statements (test_nih_fold.FOUR_TIER_STATEMENTS) and keep_created_date's (test_created_date pins them)
    return four_tier_free(created_date_free(_probe_free(c)))


def _head_fold():
    spec = importlib.util.spec_from_file_location("nih_fold_head", HEAD / "nih_fold.py")
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    return m


# a run that failed before its swap (oxjob #2488): any of its log rows may explain the registry; test_unpublished_merges pins both
UNFINISHED_RUN_STATEMENTS = {"INHERITED_REDIRECT_EXPLAINED", "INHERITED_GONE_EXPLAINED"}


@needs_head
@pytest.mark.parametrize("listed,extra", [((), ()), ((), ("migration_manifest",)), ((NIH,), ("migration_manifest",))])
def test_without_eu_pairs_build_renders_as_head(listed, extra):
    """No EU pair listed: every statement of the build, NIH pairs or not, is the one main renders today (the probes aside)."""
    old = _render(HEAD / "build_awards.py", _head_fold(), listed, extra)
    new = _render(ROOT / "lib" / "build_awards.py", nih_fold, listed, extra)
    # #2326 (NIH project amounts) owns the sum's year-cost statements; test_funding_population and test_nih_fold pin them
    # the sub-funder fold (#2014) owns shell_targets' lineage pass; test_subfunder_fold pins it
    own = lambda c: [no_lineage(no_nih_loser_hold(no_nih_newest_year_fill(s))) for s in _four_tier_free(c) if s[0] not in NIH_AMOUNT_STATEMENTS | NIH_NEWEST_YEAR_STATEMENTS | DATE_GUARD_STATEMENTS | DIRECT_FUNDER_STATEMENTS | UNFINISHED_RUN_STATEMENTS]
    assert own(new) == own(old)
    assert new.checks.keys() - {"DOI_TWIN_FUSE"} - CREATED_DATE_STATEMENTS == old.checks.keys() - {"DOI_TWIN_FUSE"} - CREATED_DATE_STATEMENTS   # four tiers' one new check


@needs_head
def test_without_eu_pairs_nih_link_gates_render_as_head():
    head = _head_fold()
    old, new = C(), C()
    old.nih = new.nih = True
    head.link_conservation(old); nih_fold.link_conservation(new)
    assert new.statements == old.statements and new.checks.keys() == old.checks.keys()


def eu_build(listed=(EU,)):
    return _render(ROOT / "lib" / "build_awards.py", nih_fold, listed)


def test_with_eu_pairs_every_hook_is_on():
    c = eu_build()
    q = dict(c.statements); names = [n for n, _ in c.statements]
    assert c.eu is True and c.nih is False
    # survivors: the class's targets keep their own (registry) funder; family checked per class
    assert "m.evidence_class family_class" in q["nih_survivors"] and f"WHERE m.evidence_class='{EU}'" in q["nih_survivors"]
    assert "WHEN 'EU_GRANT_FAMILY_FOLD' THEN pinned_funder_id IN (4320314745," in q["NIH_SURVIVOR_FUNDER_IN_FAMILY"]
    assert "WHEN 'EU_GRANT_FAMILY_FOLD' THEN f.canonical_funder_id IN" in q["NIH_SURVIVOR_BINDINGS_IN_FAMILY"]
    # the pre-pin plan of an EU survivor is its registry funder, not min() over a copy's binding
    assert f"WHEN s.family_class='{EU}' THEN s.pinned_funder_id" in q["ownership_plan_unpinned"]
    # exemptions and own-funder lookups are on with EU pairs alone
    assert "nih_s.stable_id=b.stable_id" in q["ENTITY_FUNDER_AMBIGUOUS"] and "nih_s.stable_id=o.stable_id" in q["DIRECT_CORRECTION_UNPROVEN"]
    assert "lookup_funder_id" in q["bound_observations"] and "n.funder_id <=> b.lookup_funder_id" in q["resolved_observations"]
    assert "nih_obs_funder nof" in q["shell_targets"]
    # class allowed, public losers allowed; NOT exempt from the direct-target gates (a survivor is a registry record)
    for gate in ("MIGRATION_EVIDENCE_CLASS", "MIGRATION_LOSER_NEVER_PUBLIC"):
        assert EU in q[gate], gate
    for gate in ("MIGRATION_TARGET_DIRECT", "RETIREMENT_DIRECT_TARGET"):
        assert EU not in q[gate], gate
    assert f"m.evidence_class<>'{EU}'" in q["MIGRATION_SAME_FUNDER"]
    assert f"nm.evidence_class='{EU}'" in q["RETIREMENT_SAME_FUNDER"]
    # proof right after the NIH filter's slot; the later gates read the proven set
    assert names.index("migration_proven") < names.index("eu_pairs") < names.index("eu_held") < names.index("migration_proven_eu")
    assert "migration_proven_eu" in q["MIGRATION_TARGET_ACTIVE"] and "migration_proven_eu" in q["MIGRATION_CONFLICT_WITH_RULE"]
    for gate in ("EU_LISTED_SHAPE", "EU_ONE_NUMBER_PER_TARGET", "EU_HELD_FUSE", "EU_SURVIVOR_FUNDER_PUBLISHED", "FAMILY_SURVIVOR_FUNDER_AS_LISTED",
                 "EU_SURVIVOR_REGISTRY_ONE_FUNDER", "EU_SURVIVOR_ROW_FUSE"):
        assert gate in c.checks, gate
    # no NIH projection on an EU-only night
    assert "awards_candidate_before_nih" not in q and "nih_choice" not in q
    for n in ("eu_survivors_published", "eu_survivors_off_registry", "eu_family_drift", "eu_pending_pairs", "eu_listed_pairs"):
        assert n in c.counts, n


def test_eu_pin_is_the_registry_observations_funder():
    """An EU survivor takes the canonical funder of its own direct erc/cordis observation, else its recorded funder made canonical;
    an NIH survivor still takes the list's institute."""
    q = dict(eu_build((NIH, EU)).statements)
    rf = q["eu_registry_funder"]
    assert "b.is_direct AND b.payload.provenance IN ('erc','cordis')" in rf and "f.canonical_funder_id" in rf
    s = q["nih_survivors"]
    assert f"CASE WHEN m.evidence_class='{EU}' THEN coalesce(rf.funder_id,fc.canonical_funder_id,e.funder_id)" in s
    assert "ELSE coalesce(CAST(get_json_object(m.evidence_json,'$.project_funder_id') AS BIGINT),e.funder_id) END pinned_funder_id" in s
    assert "eu_registry_funder rf ON rf.stable_id=m.target_id" in s and "funder_canon fc ON fc.funder_id=e.funder_id" in s
    assert "funders<>1" in q["EU_SURVIVOR_REGISTRY_ONE_FUNDER"]


def test_list_checks_and_fuse_read_the_whole_eu_list():
    """Applied rows count: the identity check covers them, and the fuse's denominator is every listed EU pair, so pairs still held
    after their batch applied (pending shrinks to them) never trip the fuse on the next night."""
    q = dict(eu_build().statements)
    assert "FROM migration_manifest_v WHERE evidence_class='EU_GRANT_FAMILY_FOLD'" in q["eu_listed"]
    assert "eu_listed GROUP BY target_id" in q["EU_ONE_NUMBER_PER_TARGET"] and "eu_listed WHERE" in q["EU_LISTED_SHAPE"]
    assert "ngr_s_migration_proven m" in q["eu_pairs"] and "migration_manifest_v" not in q["eu_pairs"]   # the proof: pending only


def test_published_row_is_the_listed_registry_row():
    q = dict(eu_build().statements)
    off = q["eu_survivors_off_registry"]
    assert "LEFT JOIN dev.lab.ngr_s_awards_candidate a" in off                       # a missing survivor counts as off
    assert "a.provenance=s.registry AND trim(a.funder_award_id)=s.number" in off     # the listed registry and number, not any
    assert "greatest(100,0.01*0)" in q["EU_SURVIVOR_ROW_FUSE"]


@pytest.mark.parametrize("reason", nih_fold.EU_HELD_REASONS)
def test_each_held_reason_is_in_the_proof(reason):
    held = dict(eu_build().statements)["eu_held"]
    assert f"'{reason}'" in held


def test_held_reasons_read_the_right_relations():
    q = dict(eu_build().statements)
    held = q["eu_held"]
    assert "trim(loser_number)=number AND trim(target_number)=number" in held
    assert "target_provenance=registry" in held
    assert "n.owners=1 AND n.owner_id=p.target_id" in held
    assert "retirements_rule_proposed t ON t.old_id=p.loser_id" in held and "retirements_rule t ON t.canonical_id=p.loser_id" in held
    assert "migration_pending x ON x.target_id=p.loser_id" in held
    assert "key_type='NATIVE'" in held
    # uniqueness counts direct erc/cordis observations under an EU funder, provenance read narrow from bindings
    owners = q["eu_number_owners"]
    assert "payload.provenance provenance FROM dev.lab.ngr_s_bindings WHERE is_direct" in owners
    assert "b.provenance IN ('erc','cordis')" in owners and "o.funder_id IN (4320314745," in owners
    assert "ownership_plan_unpinned ul" in q["eu_pair_numbers"] and "ta.provenance target_provenance" in q["eu_pair_numbers"]
    assert "HAVING n>greatest(100,0.01*0)" in q["EU_HELD_FUSE"]


def test_both_classes_listed():
    c = eu_build((NIH, EU))
    q = dict(c.statements); names = [n for n, _ in c.statements]
    assert f"m.evidence_class IN ('{NIH}','{EU}')" in q["nih_survivors"]
    assert f"m.evidence_class NOT IN ('{NIH}','{EU}')" in q["MIGRATION_SAME_FUNDER"]
    assert f"nm.evidence_class IN ('{NIH}','{EU}')" in q["RETIREMENT_SAME_FUNDER"]
    assert NIH in q["MIGRATION_TARGET_DIRECT"] and EU not in q["MIGRATION_TARGET_DIRECT"]
    assert names.index("migration_proven_nih") < names.index("eu_pairs") < names.index("migration_proven_eu")
    assert "migration_proven_nih" in q["eu_pairs"]
    assert "awards_candidate_before_nih" in q and "eu_survivors" in q


def test_link_conservation_per_class():
    c = C(); c.nih = False; c.eu = True
    nih_fold.link_conservation(c)
    q = dict(c.statements)
    assert f"evidence_class='{EU}'" in q["eu_applied"] and "nih_applied" not in q
    assert "EU_NO_LOSER_LINKS" in c.checks and "EU_MAPPED_LINKS_PRESERVED" in c.checks and "EU_TARGET_LINKS_PRESERVED" in c.checks
    assert "work_survivors" in q["eu_links_before"]
    # the survivor's own links: missing tonight only if no producer makes them any more (registry_twin's contract)
    assert "EXCEPT SELECT work_id,award_id FROM dev.lab.ngr_s_eu_candidate_edges" in q["eu_missing_target"]
    assert "work_matches wm" in q["eu_target_producers"] and "work_links_moved mv" in q["eu_target_producers"]
    both = C(); both.nih = True; both.eu = True
    nih_fold.link_conservation(both)
    assert {"NIH_NO_LOSER_LINKS", "EU_NO_LOSER_LINKS"} <= both.checks.keys() and "NIH_TARGET_LINKS_PRESERVED" not in both.checks


def test_eu_family_is_the_call_code_guards_family():
    fam = nih_fold.EU_PROGRAMME
    assert len(fam) == 86 and len(set(fam)) == 86 and list(fam) == sorted(fam)
    # the family is the programme funders plus the EU bodies outside their names (oxjob #2951)
    assert not set(fam) & set(nih_fold.EU_BODIES) and nih_fold.EU_FAMILY == tuple(sorted(fam + nih_fold.EU_BODIES))
    guard = (ROOT.parent / "tests" / "test_erc_call_code_guard.py").read_text()
    assert f"FAMILY = r'{nih_fold.EU_FAMILY_RLIKE}'" in guard
    for name, member in [("European Research Council", True), ("H2020 European Research Council", True), ("European Commission", True),
                         ("HORIZON EUROPE Health", True), ("European Resuscitation Council", False), ("Wellcome Trust", False)]:
        assert bool(re.search(nih_fold.EU_FAMILY_RLIKE, name)) is member
    assert not set(nih_fold.EU_FAMILY) & set(nih_fold.NIH_FAMILY)


@pytest.mark.parametrize("number,ok", [("101002724", True), ("609823", True), ("101000790", True), ("1010027245", False),
                                       ("101002724 RIDING", False), ("ERC-2021-ADG", False), ("12345", False), ("1012345", False),
                                       ("GA 101002724", False), ("H2020-101002724", False)])
def test_eu_grant_number_shape(number, ok):
    assert bool(re.match(nih_fold.EU_NUMBER, number)) is ok


def test_flag_reads_strict():
    """A stand-in context that answers any attribute (like RecordingC) never reads as EU pairs listed."""
    c = RecordingC()
    assert nih_fold._eu(c) is False and nih_fold.on(c) is False and nih_fold.with_class(c, ("X",)) == ("X",)


# ---------- sub-class B (oxjob #690 step 5): the EU's own grant-DOI record retires into its CORDIS record ----------
@needs_head
@pytest.mark.parametrize("listed", [(EU,), (NIH, EU)])
def test_without_b_rows_build_renders_as_head(listed):
    """EU rows listed, none with a doi (production since night 2026-11-24): every statement is the one main renders (the probes
    aside), so the B code changes nothing until a B batch loads."""
    head = _head_fold()
    old = _render(HEAD / "build_awards.py", head, listed)
    new = _render(ROOT / "lib" / "build_awards.py", nih_fold, listed)
    # the family's members are not the B code's: a change to EU_FAMILY (oxjob #2951) renders as main's here
    fams = sorted({head.EU_FAMILY_SQL, nih_fold.EU_FAMILY_SQL, "(" + ",".join(str(f) for f in nih_fold.EU_PROGRAMME) + ")"}, key=len, reverse=True)
    fam = lambda s: (s[0], functools.reduce(lambda t, f: t.replace(f, "(EU_FAMILY)"), fams, s[1])) if isinstance(s[1], str) else s
    # the sub-funder fold (#2014) owns shell_targets' lineage pass; test_subfunder_fold pins it
    own = lambda c: [no_lineage(no_nih_loser_hold(no_nih_newest_year_fill(fam(s)))) for s in _four_tier_free(c) if s[0] not in NIH_AMOUNT_STATEMENTS | NIH_NEWEST_YEAR_STATEMENTS | DATE_GUARD_STATEMENTS | DIRECT_FUNDER_STATEMENTS | UNFINISHED_RUN_STATEMENTS]
    assert own(new) == own(old)
    assert new.checks.keys() - CREATED_DATE_STATEMENTS == old.checks.keys() - CREATED_DATE_STATEMENTS and new.eu_b is False


def test_b_probe_runs_only_with_eu_rows():
    probe = lambda c: [s for n, s in c.statements if n == "sql" and "'$.doi') IS NOT NULL" in s]
    assert probe(_render(ROOT / "lib" / "build_awards.py", nih_fold, ())) == []
    assert probe(_render(ROOT / "lib" / "build_awards.py", nih_fold, (NIH,))) == []
    assert len(probe(eu_build())) == 1 and f"evidence_class='{EU}' LIMIT 1" in probe(eu_build())[0]


def test_without_b_rows_no_b_statement():
    c = eu_build()
    q = dict(c.statements)
    assert "doi" not in q["eu_pairs"] and "doi" not in q["eu_listed"] and "target_doi" not in q["eu_pair_numbers"]
    assert "$.doi" not in q["MIGRATION_LOSER_NO_NATIVE"] and "eu_rule_into_survivor" not in q["RETIREMENT_SAME_FUNDER"]
    assert "eu_rule_into_survivor" not in q and "eu_b_pending_pairs" not in c.counts
    for reason in nih_fold.EU_B_HELD_REASONS:
        assert reason not in q["eu_held"]


def b_build(listed=(EU, B)):
    return _render(ROOT / "lib" / "build_awards.py", nih_fold, listed)


@pytest.mark.parametrize("reason", nih_fold.EU_HELD_REASONS + nih_fold.EU_B_HELD_REASONS)
def test_b_rows_every_held_reason_is_in_the_proof(reason):
    assert f"'{reason}'" in dict(b_build().statements)["eu_held"]


def test_b_rows_proof():
    c = b_build()
    q = dict(c.statements)
    assert c.eu_b is True
    assert "get_json_object(m.evidence_json,'$.doi') doi" in q["eu_pairs"]
    assert "get_json_object(evidence_json,'$.doi') doi FROM migration_manifest_v" in q["eu_listed"]
    # a B row's doi is 10.3030/<its number> and its registry is cordis; an A row (no doi) as before
    assert "(doi IS NULL OR (doi=concat('10.3030/',number) AND registry='cordis'))" in q["EU_LISTED_SHAPE"]
    held = q["eu_held"]
    # the paper-side-copy reasons are for A rows only
    assert "eu_direct d JOIN dev.lab.ngr_s_eu_pairs p ON p.loser_id=d.stable_id WHERE p.doi IS NULL" in held
    assert "k.key_type='NATIVE' WHERE p.doi IS NULL" in held
    # B: one NATIVE key, the crossref_grant DOI that is the listed doi (read from award_keys, any origin)
    assert "LEFT JOIN dev.lab.ngr_award_keys k ON k.stable_id=p.loser_id AND k.key_type='NATIVE'" in held
    assert "count(k.stable_id)=1 AND min(k.namespace)='crossref_grant'" in held and "=p.doi,false)" in held
    # B: nothing better than a grant DOI binds to the loser, so the registry's rank-1 row wins after the redirect
    assert "LEFT JOIN dev.lab.ngr_s_bindings b ON b.stable_id=p.loser_id" in held and "min(coalesce(b.source_rank,0))>=2" in held
    # B: the target serves the listed doi
    assert "ta.doi target_doi" in q["eu_pair_numbers"] and "target_doi" in held
    assert "eu_b_pending_pairs" in c.counts


def test_b_rows_may_have_their_native_key():
    q = dict(b_build().statements)
    gate = q["MIGRATION_LOSER_NO_NATIVE"]
    assert ("AND NOT (m.evidence_class='EU_GRANT_FAMILY_FOLD' AND get_json_object(m.evidence_json,'$.doi') IS NOT NULL)") in gate
    # the other classes' gates are unchanged: DOI proof only for the DOI classes, the EU class still never public-shell exempt
    assert EU not in q["MIGRATION_DOI_PROOF"] and EU not in q["MIGRATION_TARGET_DIRECT"] and EU not in q["RETIREMENT_DIRECT_TARGET"]


def test_b_rows_new_shell_into_survivor_is_exempt_narrowly():
    c = b_build()
    q = dict(c.statements)
    gate = q["RETIREMENT_SAME_FUNDER"]
    assert "NOT EXISTS (SELECT 1 FROM dev.lab.ngr_s_eu_rule_into_survivor e WHERE e.old_id=t.old_id AND e.canonical_id=t.canonical_id)" in gate
    # the listed B rows that have applied (loser redirected to the listed target) with their loser's recorded funder, made canonical
    rows = q["eu_b_rows"]
    assert ("FROM migration_manifest_v m JOIN dev.lab.ngr_s_entities_before e ON e.stable_id=m.loser_id"
            " AND e.status='REDIRECTED' AND e.redirect_to=m.target_id") in rows
    assert "coalesce(fc.canonical_funder_id,e.funder_id) funder_id" in rows and "get_json_object(m.evidence_json,'$.doi') IS NOT NULL" in rows
    shells = q["eu_rule_shell_obs"]
    # only the shell rule's retirements (never a manifest or DOI-twin one), only into a listed B row's target, which is an EU survivor
    assert "FROM dev.lab.ngr_s_retirements_rule t JOIN dev.lab.ngr_s_eu_b_rows b ON b.target_id=t.canonical_id" in shells
    assert f"nih_survivors s ON s.stable_id=t.canonical_id AND s.family_class='{EU}'" in shells
    assert "WHERE b.funder_id IN (4320314745," in shells and "b.funder_id<>s.pinned_funder_id" in shells
    into = q["eu_rule_into_survivor"]
    # the shell: plan funder before the pin = the loser's funder, no direct observation, an observation under it with the B number
    assert "JOIN dev.lab.ngr_s_ownership_plan_unpinned u ON u.stable_id=x.old_id AND u.funder_id=x.funder_id" in into
    assert "LEFT ANTI JOIN dev.lab.ngr_s_resolved_observations sd ON sd.stable_id=x.old_id AND sd.is_direct" in into
    assert "so.stable_id=x.old_id AND NOT so.is_direct AND so.funder_id=x.funder_id AND so.nk=x.nk" in into
    # the survivor holds the loser's own grant-DOI observation under that funder with that number; each observation's own funder
    assert "d.stable_id=x.canonical_id AND d.is_direct AND d.funder_id=x.funder_id AND d.nk=x.nk AND d.namespace='crossref_grant'" in into
    assert "=x.doi" in into and "nih_obs_funder" in into
    # op21: every join predicate reads one earlier relation (x), never two
    assert "b.funder_id=" not in into and "t.old_id" not in into
    assert "eu_rule_into_survivor" in c.counts


def test_b_rows_with_nih_rows():
    c = b_build((NIH, EU, B))
    q = dict(c.statements)
    assert f"nm.evidence_class IN ('{NIH}','{EU}')" in q["RETIREMENT_SAME_FUNDER"] and "eu_rule_into_survivor" in q["RETIREMENT_SAME_FUNDER"]
    assert "awards_candidate_before_nih" in q and "B_LOSER_KEYS" in q["eu_held"]
    # NIH proof untouched by B
    assert "doi" not in q["nih_pairs"]


def test_b_flag_reads_strict():
    c = RecordingC()
    assert nih_fold._eu_b(c) is False and nih_fold.native_loser_exempt(c, "m") == ""
    c.eu, c.eu_b = False, True
    assert nih_fold._eu_b(c) is False   # never without EU rows


# ---------- sub-class B, executed: the rendered statements run on DuckDB over a small night of dev.lab tables ----------
EC, F, G = 4320320300, 4320338339, 4320337662   # the CORDIS records' funder (EC) and two other EU programme funders
NUM, DOI = "754496", "10.3030/754496"
LOSER, TARGET, SHELL = 9000000001, 101, 9500000001
EXEMPT_STATEMENTS = ("eu_b_rows", "eu_rule_shell_obs", "eu_rule_into_survivor", "nih_unpinned_same_funder")


class Night:
    """One B row applied (night 2 and later): grant-DOI record LOSER (programme funder F, REDIRECTED) -> CORDIS record TARGET (pinned to
    EC), which now holds the loser's grant-DOI observation under F; SHELL, a paper-side shell under F with the grant's number, retires
    into TARGET by the shell rule. Each knob breaks one condition of the exemption."""
    def __init__(self, rule=True, shell_direct=False, shell_plan=F, shell_obs=(F, NUM), loser_funder=F, loser_canon=None,
                 survivor_ns="crossref_grant", survivor_doi="https://doi.org/" + DOI, survivor_obs_funder=F, b_row=True,
                 loser_state=("REDIRECTED", TARGET)):
        duckdb = pytest.importorskip("duckdb")
        self.sqlglot = pytest.importorskip("sqlglot")
        self.db = db = duckdb.connect()
        db.execute("ATTACH ':memory:' AS dev"); db.execute("CREATE SCHEMA dev.lab")
        evidence = {"number": NUM, "registry": "cordis"} | ({"doi": DOI} if b_row else {})
        self.table("migration_manifest_v", "loser_id BIGINT,target_id BIGINT,evidence_class VARCHAR,evidence_json VARCHAR",
                   [(LOSER, TARGET, EU, json.dumps(evidence))])
        recorded = 77 if loser_canon else loser_funder   # a merged funder id the canon maps to loser_canon
        self.table("dev.lab.ngr_s_entities_before", "stable_id BIGINT,funder_id BIGINT,status VARCHAR,redirect_to BIGINT",
                   [(LOSER, recorded, *loser_state), (TARGET, EC, "ACTIVE", None), (SHELL, shell_plan, "ACTIVE", None)])
        self.table("dev.lab.ngr_s_funder_canon", "funder_id BIGINT,canonical_funder_id BIGINT",
                   [(f, f) for f in (EC, F, G)] + ([(77, loser_canon)] if loser_canon else []))
        self.table("dev.lab.ngr_s_nih_survivors", "stable_id BIGINT,pinned_funder_id BIGINT,family_class VARCHAR", [(TARGET, EC, EU)])
        plan = [(TARGET, EC, "DIRECT"), (SHELL, shell_plan, "SHELL")]
        self.table("dev.lab.ngr_s_ownership_plan_unpinned", "stable_id BIGINT,funder_id BIGINT,entity_kind VARCHAR", plan)
        self.table("dev.lab.ngr_s_ownership_plan", "stable_id BIGINT,funder_id BIGINT,entity_kind VARCHAR", plan)
        # resolved_observations carries the owner's plan funder; nih_obs_funder each survivor observation's own funder (unpinned())
        obs = [("cordis", TARGET, EC, NUM, True, "cordis", "754496"),
               ("grant", TARGET, EC, NUM, True, survivor_ns, survivor_doi),
               ("paper", SHELL, shell_plan, shell_obs[1], False, "crossref_work", "W1")]
        if shell_direct:
            obs.append(("shell_direct", SHELL, shell_plan, NUM, True, "openaire", "x"))
        self.table("dev.lab.ngr_s_resolved_observations", "observation_key VARCHAR,stable_id BIGINT,funder_id BIGINT,nk VARCHAR,"
                   "is_direct BOOLEAN,namespace VARCHAR,source_record_id VARCHAR", obs)
        self.table("dev.lab.ngr_s_nih_obs_funder", "observation_key VARCHAR,funder_id BIGINT",
                   [("cordis", EC), ("grant", survivor_obs_funder)] + ([("paper", shell_obs[0])] if shell_obs[0] != shell_plan else []))
        self.table("dev.lab.ngr_s_retirements_rule", "old_id BIGINT,canonical_id BIGINT", [(SHELL, TARGET)] if rule else [])
        self.table("dev.lab.ngr_s_retirements", "old_id BIGINT,canonical_id BIGINT", [(SHELL, TARGET)])   # rule or another source

    def table(self, name, cols, rows):
        self.db.execute(f"CREATE TABLE {name} ({cols})")
        if rows:
            self.db.executemany(f"INSERT INTO {name} VALUES ({','.join('?' * len(rows[0]))})", rows)

    def query(self, q):
        return self.db.execute(self.sqlglot.transpile(q, read="spark", write="duckdb")[0]).fetchall()

    def run(self):
        """The build's own rendered statements, in build order: the exemption's artifacts, then the gate. Returns (exempted, stopped)."""
        q = dict(b_build().statements)
        for name in EXEMPT_STATEMENTS:
            self.db.execute(f"CREATE OR REPLACE TABLE dev.lab.ngr_s_{name} AS "
                            + self.sqlglot.transpile(q[name], read="spark", write="duckdb")[0])
        exempted = self.query("SELECT old_id,canonical_id FROM dev.lab.ngr_s_eu_rule_into_survivor")
        return exempted, self.query(q["RETIREMENT_SAME_FUNDER"])


def test_b_shell_exempt_positive_path_executes():
    """Night 2 and later: the new shell under the loser's programme funder retires into the CORDIS record and the night goes on."""
    exempted, stopped = Night().run()
    assert exempted == [(SHELL, TARGET)] and stopped == []


@pytest.mark.parametrize("knobs", [dict(loser_canon=F, loser_funder=None),   # the loser's entity holds a merged funder id
                                   dict(survivor_doi=DOI.upper())])         # the grant observation's DOI is normalized
def test_b_shell_exempt_positive_variants_execute(knobs):
    exempted, stopped = Night(**knobs).run()
    assert exempted == [(SHELL, TARGET)] and stopped == []


@pytest.mark.parametrize("knobs", [
    dict(rule=False),                         # a manifest or DOI-twin retirement, not the shell rule's
    dict(shell_direct=True),                  # the shell has a direct observation
    dict(shell_plan=G, shell_obs=(F, NUM)),   # the shell's plan funder is not the loser's
    dict(shell_obs=(G, NUM)),                 # the shell's observation is under another funder than the loser's
    dict(shell_obs=(F, "754497")),            # the shell's observation carries another number
    dict(loser_funder=G),                     # the loser was filed under another funder than the observation's
    dict(survivor_ns="openaire"),             # the survivor's observation under F is not the loser's grant-DOI record
    dict(survivor_doi="10.3030/754497"),      # ... or is a grant DOI of another number
    dict(survivor_obs_funder=EC),             # the survivor holds nothing under F (before the B row applied)
    dict(b_row=False),                        # the target is an A row's survivor (no doi): no B exemption at all
    dict(loser_state=("ACTIVE", None)),       # the B row is listed but never applied (held, or tonight is its first night)
    dict(loser_state=("REDIRECTED", 102)),    # the loser redirected to another record than the listed target
], ids=["not_rule", "shell_direct", "shell_plan", "shell_obs_funder", "number", "loser_funder", "survivor_namespace",
        "survivor_doi", "survivor_funder", "a_row", "loser_not_applied", "loser_redirected_elsewhere"])
def test_b_shell_exempt_each_negative_path_stops_the_night(knobs):
    exempted, stopped = Night(**knobs).run()
    assert exempted == [] and stopped == [(SHELL, TARGET)]


def test_b_loser_grant_doi_holds_an_unranked_observation_executes():
    """B_LOSER_GRANT_DOI as rendered: rank 2 or lower only; an unranked (NULL) observation, a rank-1 row or no binding holds the row."""
    duckdb = pytest.importorskip("duckdb")
    sqlglot = pytest.importorskip("sqlglot")
    held = dict(b_build().statements)["eu_held"]
    branch = re.search(r"SELECT p\.loser_id,'B_LOSER_GRANT_DOI'.*?(?= UNION ALL )", held).group(0)
    db = duckdb.connect()
    db.execute("ATTACH ':memory:' AS dev"); db.execute("CREATE SCHEMA dev.lab")
    db.execute("CREATE TABLE dev.lab.ngr_s_eu_pairs (loser_id BIGINT,target_id BIGINT,number VARCHAR,registry VARCHAR,doi VARCHAR)")
    db.executemany("INSERT INTO dev.lab.ngr_s_eu_pairs VALUES (?,?,?,?,?)",
                   [(1, 11, NUM, "cordis", DOI), (2, 12, NUM, "cordis", DOI), (3, 13, NUM, "cordis", DOI), (4, 14, NUM, "cordis", DOI),
                    (5, 15, NUM, "cordis", None)])
    db.execute("CREATE TABLE dev.lab.ngr_s_bindings (stable_id BIGINT,source_rank INT)")
    db.executemany("INSERT INTO dev.lab.ngr_s_bindings VALUES (?,?)", [(1, 2), (1, 3), (2, 2), (2, None), (3, 1), (3, 2), (5, 1)])
    got = sorted(r[0] for r in db.execute(sqlglot.transpile(branch, read="spark", write="duckdb")[0]).fetchall())
    assert got == [2, 3, 4]   # 1 passes; 2 unranked, 3 rank 1, 4 unbound; 5 is an A row (its proof is LOSER_DIRECT / LOSER_NATIVE)
