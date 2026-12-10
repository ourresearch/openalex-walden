"""grant_doi.py (oxjob #2373): a grant DOI names the funder's own grant (rule 1), a bare DOI prefix or a number #2952's rules call no
grant is no grant (rule 2), an aggregator's copy with the funder's DOI retires into the funder's record (rule 3). Off unless config
grant_doi. Offline: the rendered SQL, and the two patterns run in DuckDB (#2952's cases: test_not_a_grant_cases.py)."""
import pathlib
import re
import types

import duckdb
import pytest

from test_nih_fold import RecordingC, load

ROOT = pathlib.Path(__file__).resolve().parents[1]
FWF = 4320321181
ON = {"grant_doi": {"bare_funders": [FWF]}}
ALL = {"grant_doi": {"bare_funders": "all"}}
PROD = {"grant_doi": {"bare_funders": "all", "not_a_grant": "all"}}
gd = load("gd_t", ROOT / "lib" / "grant_doi.py")


def build(config):
    mod = load("ba_gd", ROOT / "lib" / "build_awards.py")
    c = RecordingC(extra=("migration_manifest",), config=config)
    mod.prepare(c); mod.allocate(c); mod.plan(c)
    return [n for n, _ in c.statements], dict(c.statements)


def work(config):
    mod = load("wa_gd", ROOT / "lib" / "work_awards.py")
    return {"work_observations": mod.observations_sql(RecordingC(config=config), "dev.lab.ngr_s_")}


@pytest.mark.parametrize("number,bare", [
    ("10.55776", True), ("doi 10.55776", True), ("doi: 10.37807", True), ("doi 10", True), ("grant-doi 10.54499", True),
    ("10.13039/", True), ("10.13039", True),
    ("10.13", False), ("10.02", False), ("10", False), ("p 36672", False), ("10.55776/p36672", False), ("1055776", False),
    ("grant-doi 10.55776/p36672", False), ("10.000", False), ("10.0030", False), ("10.002946", False), ("doi 10.0030", False)])
def test_bare_prefix_pattern(number, bare):
    assert bool(re.search(gd.BARE, number)) is bare
    assert duckdb.sql(f"SELECT regexp_matches(lower(trim('{number}')), '{gd.BARE}')").fetchall()[0][0] is bare


@pytest.mark.parametrize("number,doi", [
    ("Grant-DOI 10.55776/P36672", "10.55776/p36672"), ("10.55776/P36672.", "10.55776/p36672"), ("DOI:10.55776/F1004", "10.55776/f1004"),
    ("(10.55776/I6101)", "10.55776/i6101"), ("10.55776/P36672; 10.55776/P1", None),
    ("grants 10.55776/P36812 and 10.55776/P25703", None), ("10.55776/P1 and 10.55776/P12", None),
    ("10.55776/P1, 10.55776/P1.", "10.55776/p1"), ("https://doi.org/10.55776/COE12,https://doi.org/10.55776/P36413", None),
    ("P 36672", None), ("10.55776", None), ("W 1243", None)])
def test_doi_in_a_number(number, doi):
    assert duckdb.sql(f"SELECT {gd.in_number(repr(number))}").fetchall()[0][0] == doi


def test_off_renders_as_before():
    names, q = build({})
    assert "gd_own_dois" not in names
    assert "doi AS" not in q["shell_targets"] and "dr.target_id" not in q["shell_targets"]
    assert "source_rank=3" not in q["dt_sides"]
    assert gd.BARE not in q["raw_observations"]
    assert gd.BARE not in work({})["work_observations"]


def test_rule1_shell_route_by_the_funders_own_doi_only():
    names, q = build(ON)
    own, st = q["gd_own_dois"], q["shell_targets"]
    assert "b.source_rank=1" in own and "e.funder_id IS NOT NULL" in own, "targets: DOIs the funder's own record carries"
    assert "doi AS (SELECT s.observation_key,count(DISTINCT d.stable_id) n" in st
    assert "JOIN dev.lab.ngr_s_gd_own_dois d ON s.funder_id=d.funder_id" in st, "same funder"
    assert "WHEN coalesce(g.n,0)=0 AND coalesce(h.n,0)=0 AND coalesce(dr.n,0)=1 THEN dr.target_id" in st, "last, and one target only"
    assert names.index("gd_own_dois") < names.index("shell_targets") < names.index("retirements_rule_proposed")


def test_rule2_scope_fwf_then_all():
    _, q = build(ON)
    rule = f"AND NOT (coalesce(lower(trim(x.funder_award_id)) RLIKE '{gd.BARE}',false) AND coalesce(x.funder_id IN ({FWF}),false))"
    assert rule in q["raw_observations"], "raw: FWF's bare prefixes only"
    assert f"RLIKE '{gd.BARE}',false) AND coalesce(o.source_funder_id IN ({FWF}),false))" in work(ON)["work_observations"], "papers: FWF's only"
    _, q = build(ALL)
    assert f"AND NOT (coalesce(lower(trim(x.funder_award_id)) RLIKE '{gd.BARE}',false))" in q["raw_observations"], "every funder"
    assert f"RLIKE '{gd.BARE}',false))" in work(ALL)["work_observations"] and "source_funder_id IN" not in work(ALL)["work_observations"]


def kn(config, direct=None):
    return gd.keep_number(types.SimpleNamespace(config=config), "x.n", "x.f", direct)


def test_keep_number_unchanged_without_not_a_grant():
    """As before not_a_grant: the clause is the bare prefix's alone (the pre-#2952 text)."""
    assert kn({}) == "" and kn({"grant_doi": {}}) == "" and kn({"grant_doi": {"not_a_grant": []}}) == ""
    assert kn({"grant_doi": {"bare_funders": "all"}}) == f" AND NOT (coalesce(lower(trim(x.n)) RLIKE '{gd.BARE}',false))"
    assert kn({"grant_doi": {"bare_funders": [7, "8"]}}) == (
        f" AND NOT (coalesce(lower(trim(x.n)) RLIKE '{gd.BARE}',false) AND coalesce(x.f IN (7,8),false))")



def test_keep_number_keeps_a_record_with_no_funder():
    """A NULL funder is in no funder list: a scoped rule must keep it. Before 9 Dec, NOT(drop AND NULL IN (...)) was NULL and the
    WHERE dropped the row (latent: prod scopes both rules to 'all'; the same hole dropped 163 records in fwf_ids rule 1)."""
    import duckdb
    k = kn({"grant_doi": {"bare_funders": [FWF]}}).replace(f"lower(trim(x.n)) RLIKE '{gd.BARE}'",
                                                          f"regexp_matches(lower(trim(x.n)), '{gd.BARE}')")   # DuckDB has no RLIKE
    got = duckdb.connect().execute(f"SELECT n, f, (TRUE{k}) kept FROM (VALUES ('10.55776', NULL), ('10.55776', {FWF}), "
                                   "('10.55776', 7), ('P 32903', NULL)) x(n, f)").fetchall()
    assert [r[2] for r in got] == [True, False, True, True]

def test_keep_number_drops_not_a_grant_by_scope():
    bare, nag = f" AND NOT (coalesce(lower(trim(x.n)) RLIKE '{gd.BARE}',false))", gd.not_a_grant("x.n")
    assert kn({"grant_doi": {"not_a_grant": "all"}}) == f" AND NOT (coalesce({nag},false))"
    assert kn({"grant_doi": {"bare_funders": "all", "not_a_grant": [FWF]}}) == bare + f" AND NOT (coalesce({nag},false) AND coalesce(x.f IN ({FWF}),false))"
    assert nag == "(" + " OR ".join(f"({gd.not_a_grant('x.n', r)})" for r in gd.NOT_A_GRANT) + ")"
    _, q = build(PROD)
    raw = f"AND NOT (coalesce({gd.not_a_grant('x.funder_award_id')},false) AND NOT coalesce((x.priority>=3 OR "
    assert raw in q["raw_observations"], "raw, every funder; a grant's own record (ranks 1-3) is kept (Neon review, 9 Dec)"
    assert f"AND NOT (coalesce({gd.not_a_grant('o.award_key')},false))" in work(PROD)["work_observations"], "papers, every funder"
    assert kn(PROD, direct="d") == bare + f" AND NOT (coalesce({nag},false) AND NOT coalesce(d,false))", "not the bare prefix's"
    _, q = build(ALL)
    assert "13039" not in q["raw_observations"] and "13039" not in work(ALL)["work_observations"], "off without not_a_grant"


def test_rule3_aggregator_copies_join_shape_2():
    _, q = build(ON)
    assert "b.source_rank=3 AND x.best=3" in q["dt_sides"], "an aggregator copy is a loser side"
    assert "a.funder_id IS NOT NULL AND a.funder_id=b.funder_id" in q["dt_candidates"], "same funder, as shape 2"
    assert "NOT_ONE_TO_ONE" in q["dt_held"]


def test_keep_number_keeps_allowlisted_numbers():
    """Neon review item 7 (8 Dec): with extra input award_id_allowlist, a number on the allowlist is never dropped by rule 2, as in
    is_usable_award_id (the allowlist comes before the rules there)."""
    allowed = gd.ALLOWED.format(k="x.n")
    cfg = {"grant_doi": {"bare_funders": "all", "not_a_grant": [FWF]}, "extra_inputs": {gd.ALLOWLIST: "openalex.common.funder_award_id_allowlist"}}
    assert kn(cfg) == (f" AND NOT (coalesce(lower(trim(x.n)) RLIKE '{gd.BARE}',false) AND NOT {allowed})"
                       f" AND NOT (coalesce({gd.not_a_grant('x.n')},false) AND coalesce(x.f IN ({FWF}),false) AND NOT {allowed})")
    assert "award_id_allowlist_v" in allowed and "trim(x.n)" in allowed
    assert kn({"grant_doi": {"not_a_grant": "all"}, "extra_inputs": {"other": "t"}}) == f" AND NOT (coalesce({gd.not_a_grant('x.n')},false))"


def test_prod_extra_inputs_are_known():
    """Every extra input config.prod.json binds is one bind_inputs accepts (else the night stops at UNKNOWN_EXTRA_INPUT)."""
    import json, pathlib, re
    root = pathlib.Path(gd.__file__).resolve().parents[1]
    known = re.search(r"self\.require\(view in \(([^)]*)\)", (root / "lib" / "nightly_runtime.py").read_text()).group(1)
    known = set(re.findall(r'"([a-z_]+)"', known))
    extra = set(json.loads((root / "config.prod.json").read_text())["extra_inputs"])
    assert gd.ALLOWLIST in extra and extra <= known, sorted(extra - known)
