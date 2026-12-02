"""Shape 1b of registry_twin (oxjob #2373): a grant-DOI grant with no funder retires into the funder's own grant that carries its
number, the funder being the one owner of the DOI's prefix. Off unless config number_twins; offline checks of the rendered SQL."""
import pathlib

from test_nih_fold import RecordingC, load

ROOT = pathlib.Path(__file__).resolve().parents[1]
ON = {"number_twins": {"prefixes": "openalex.funders.funder_grant_doi_prefixes"}}


def build(config, extra=("migration_manifest",)):
    mod = load("ba_nt", ROOT / "lib" / "build_awards.py")
    c = RecordingC(extra=extra, config=config)
    mod.prepare(c); mod.allocate(c); mod.plan(c)
    return [n for n, _ in c.statements], dict(c.statements)


def test_off_adds_nothing():
    names, q = build({})
    assert not [n for n in names if n.startswith("nt_") or n == "dt_candidates_all"]
    assert "nt_candidates" not in q["RETIREMENT_SAME_FUNDER"] and "dt_candidates_all" not in q["dt_held"] + q["dt_pairs"]


def test_on_pairs_by_prefix_owner_and_number():
    names, q = build(ON)
    owners, cands = q["nt_prefix_owners"], q["nt_candidates"]
    assert "FROM grant_doi_prefixes_v p" in owners and "HAVING count(DISTINCT f.canonical_funder_id)=1" in owners, "one owner per prefix"
    assert "b.source_rank=2 AND x.best=2" in cands and "a.funder_id IS NULL" in cands, "loser: a grant DOI, nothing better, no funder"
    assert "WHERE b.source_rank=1" in cands and "t.funder_id=p.owner AND t.award_key=l.award_key" in cands, "target: the owner's own grant, same number"
    assert names.index("ownership_plan") < names.index("nt_candidates") < names.index("dt_candidates_all") < names.index("dt_held")


def test_on_uses_shape_2s_holds_fuse_and_retirement():
    names, q = build(ON)
    assert "dt_candidates_all" in q["dt_held"]
    assert "dt_candidates_all d" in q["dt_pairs"] and "NOT_ONE_TO_ONE" in q["dt_held"]
    assert "dt_pairs" in q["retirement_sources"]
    exempt = q["RETIREMENT_SAME_FUNDER"]
    assert exempt.count("(") > 0 and "NOT EXISTS (SELECT 1 FROM" in exempt and "n.loser_id=t.old_id AND n.target_id=t.canonical_id" in exempt
