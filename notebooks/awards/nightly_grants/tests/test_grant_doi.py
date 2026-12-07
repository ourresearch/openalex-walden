"""grant_doi.py (oxjob #2373): a grant DOI names the funder's own grant (rule 1), a bare DOI prefix is no grant (rule 2), an
aggregator's copy with the funder's DOI retires into the funder's record (rule 3). Off unless config grant_doi. Offline: the rendered
SQL, and the two patterns run in DuckDB."""
import pathlib
import re

import duckdb
import pytest

from test_nih_fold import RecordingC, load

ROOT = pathlib.Path(__file__).resolve().parents[1]
FWF = 4320321181
ON = {"grant_doi": {"bare_funders": [FWF]}}
ALL = {"grant_doi": {"bare_funders": "all"}}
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
    ("grant-doi 10.55776/p36672", False), ("10.000", False)])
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
    rule = f"AND NOT (coalesce(lower(trim(x.funder_award_id)) RLIKE '{gd.BARE}',false) AND x.funder_id IN ({FWF}))"
    assert rule in q["raw_observations"], "raw: FWF's bare prefixes only"
    assert f"RLIKE '{gd.BARE}',false) AND o.source_funder_id IN ({FWF}))" in work(ON)["work_observations"], "papers: FWF's only"
    _, q = build(ALL)
    assert f"AND NOT (coalesce(lower(trim(x.funder_award_id)) RLIKE '{gd.BARE}',false))" in q["raw_observations"], "every funder"
    assert f"RLIKE '{gd.BARE}',false))" in work(ALL)["work_observations"] and "source_funder_id IN" not in work(ALL)["work_observations"]


def test_rule3_aggregator_copies_join_shape_2():
    _, q = build(ON)
    assert "b.source_rank=3 AND x.best=3" in q["dt_sides"], "an aggregator copy is a loser side"
    assert "a.funder_id IS NOT NULL AND a.funder_id=b.funder_id" in q["dt_candidates"], "same funder, as shape 2"
    assert "NOT_ONE_TO_ONE" in q["dt_held"]
