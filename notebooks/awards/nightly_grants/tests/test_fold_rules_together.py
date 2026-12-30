"""Two rules that redirect grants, on one night: award identity K1 (grant_keys.py, oxjob #2485) and AEI's merge (cross_funder_shell.py
and feed_twin.py, oxjob #3301). Which wins, and that no redirect chains or loops. The generated Spark SQL runs on DuckDB, in K1's
own test night."""
import csv
import json
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
pytest.importorskip("duckdb")
grant_keys = pytest.importorskip("grant_keys")   # K1 lands first

import cross_funder_shell as xfs
import feed_twin
import test_grant_keys as k1

AEI, MINISTRY = 4320335598, 4320321837
G = "https://openalex.org/G{}".format


class Row(dict):
    """A Spark row: by name and by attribute."""
    __getattr__ = dict.__getitem__


def night(tmp_path, declared=1):
    """K1's test night plus two AEI records K1 would fold (200 into 201, which has the links) and a ministry's copy of their number
    (300, no record of its own). declared=1: AEI's finder as a folding K1 loader, which it isn't today."""
    c = k1.night(tmp_path)
    rows = c.sql
    c.sql = lambda q: type("Rows", (), {"collect": lambda self: [Row(vars(r)) for r in rows(q).collect()]})()
    path = tmp_path / "identity" / "grant_keys.csv"
    path.write_text(path.read_text() + f"aei_finder,,,,,elect,,2026-12-10,0,{declared},test\nbdns_aei,,,,,elect,,2026-12-10,0,{declared},test\n")
    ins = ("INSERT INTO bindings VALUES (?, ?, ?, ?, ?, ?, ?, 'raw', {'provenance': ?, 'funder_award_id': ?, 'display_name': ?, 'doi': NULL, "
           "'funder_scheme': NULL, 'start_date': NULL, 'end_date': NULL, 'start_year': 2019, 'end_year': NULL, 'amount': NULL, "
           "'lead_investigator': NULL})")
    for sid, funder, direct, rank, prov, number, title in (
            (200, AEI, True, 1, "aei_finder", "PID2019-100200RB-I00", "Ageing of coastal aquifers"),
            (201, AEI, True, 1, "aei_finder", "PID2019100200RBI00", "Ageing of coastal aquifers"),
            (300, MINISTRY, False, 4, None, "PID2019-100200RB-I00", None),
            (400, AEI, True, 3, "bdns_aei", "SB77000001", "Call of 2019"), (401, AEI, True, 3, "bdns_aei", "SB-77000001", "Call of 2019")):
        c.con.execute(ins, [f"o{sid}", sid, sid, funder, number.lower(), direct, rank, prov, number, title])
        c.con.execute("INSERT INTO ownership_plan VALUES (?, ?)", [sid, funder])
        c.con.execute("INSERT INTO entities_allocated VALUES (?, 'ACTIVE')", [sid])
    for w in (1, 2):
        c.con.execute("INSERT INTO live_work_awards VALUES (?, {'id': ?})", [w, G(201)])
    c.con.execute("CREATE TABLE retirements_manifest (old_id BIGINT, canonical_id BIGINT)")
    c.con.execute("CREATE TABLE migration_manifest_v (loser_id BIGINT, target_id BIGINT)")
    return c


def retirements(c):
    """Every redirect of the night, as build_awards.plan() unions them."""
    return {tuple(r) for r in c.con.execute("""SELECT old_id,canonical_id FROM retirements_rule UNION SELECT old_id,canonical_id
      FROM retirements_manifest UNION SELECT old_id,canonical_id FROM twins UNION SELECT old_id,canonical_id FROM gk_pairs""").fetchall()}


def one_hop(pairs):
    olds = [o for o, _ in pairs]
    return len(olds) == len(set(olds)) and not set(olds) & {t for _, t in pairs}


def test_the_two_rules_share_no_grant_as_shipped():
    """K1 folds records its declared loaders wrote. No AEI or BDNS loader is declared, and a ministry's copy has no record."""
    conf = json.loads((ROOT / "config.prod.json").read_text())
    assert not {s["source"] for s in grant_keys.folding()} & {"aei_finder", "bdns_aei"}
    ours = {int(f) for t, fs in conf["cross_funder_shell"]["funders"].items() for f in [t, *fs]}
    with open(ROOT / "identity" / "funder_families.csv", newline="", encoding="utf-8") as f:
        assert not ours & {int(r["funder_id"]) for r in csv.DictReader(f)}
    class C: config = conf
    assert AEI in xfs.targets(C) and MINISTRY in ours


def test_k1_never_takes_a_ministrys_copy(tmp_path):
    c = night(tmp_path)
    grant_keys.fold(c, manifest=True, twins="twins")
    assert (200, 201) in k1.pairs_of(c)                                         # K1 alone would fold the two AEI records
    touched = {x for p in k1.pairs_of(c) for x in p} | {x for x, _ in k1.held_of(c)}
    assert 300 not in touched and not c.con.execute("SELECT * FROM gk_members WHERE stable_id=300").fetchall()


@pytest.mark.parametrize("target,folds", [(200, False), (201, True)])
def test_the_ministry_copy_wins_and_no_redirect_chains(tmp_path, target, folds):
    """The ministry's copy retires into an AEI record the same night. Into K1's loser (200): K1 waits a night. Into its survivor
    (201): both happen. Either way each redirect is one hop."""
    c = night(tmp_path)
    c.con.execute("INSERT INTO retirements_rule VALUES (300, ?)", [target])
    grant_keys.fold(c, manifest=True, twins="twins")
    assert ((200, 201) in k1.pairs_of(c)) is folds and ((200, "LOSER_IS_TARGET") in k1.held_of(c)) is not folds
    assert (300, target) in retirements(c) and one_hop(retirements(c))


@pytest.mark.parametrize("pair,reason", [((401, 200), "LOSER_RETIRING"), ((400, 200), "TARGET_RETIRING")])
def test_a_listed_bdns_copy_wins_over_a_k1_fold(tmp_path, pair, reason):
    """feed_twin.py's pairs are manifest retirements, made before K1 looks: the grant goes to AEI's record, once."""
    c = night(tmp_path)
    c.con.execute("INSERT INTO retirements_manifest VALUES (?, ?)", list(pair))
    grant_keys.fold(c, manifest=True, twins="twins")
    assert (401, reason) in k1.held_of(c) and pair in retirements(c) and one_hop(retirements(c))


@pytest.mark.parametrize("lost,gate", [(None, None), (3, "GRANT_KEY_FOLD_MAPPED_LINKS_PRESERVED"), (5, "FEED_TWIN_MAPPED_LINKS_PRESERVED"),
                                       (6, "FEED_TWIN_MAPPED_LINKS_PRESERVED")])
def test_both_link_checks_hold_on_one_night_and_each_still_bites(tmp_path, lost, gate):
    """The ministry's copy 300 and BDNS's 400 go to AEI's 201, and K1 folds 200 into it: each rule's own check, as work_awards.run calls
    it. Papers 1-2 are on 201 already, 3 on 200, 4 on 300, 5 on 400, 6 on both 200 and 400 (caught by
    the check that runs first). lost: a paper whose link went missing."""
    c = night(tmp_path)
    ex = c.con.execute
    ex("INSERT INTO retirements_rule VALUES (300, 201)")
    ex("INSERT INTO retirements_manifest VALUES (400, 201)")
    grant_keys.fold(c, manifest=True, twins="twins")
    ex("DELETE FROM live_work_awards")
    for work, grant in ((1, 201), (2, 201), (3, 200), (4, 300), (5, 400), (6, 200), (6, 400)):
        ex("INSERT INTO live_work_awards VALUES (?, {'id': ?})", [work, G(grant)])
    ex("CREATE TABLE work_awards_candidate AS SELECT DISTINCT work_id, {'id': ?} award FROM live_work_awards WHERE work_id IS DISTINCT FROM ?", [G(201), lost])
    ex("CREATE TABLE work_matches AS SELECT DISTINCT work_id, 201::BIGINT stable_id FROM live_work_awards")
    ex("CREATE TABLE work_links_moved (work_id BIGINT, original_work_id BIGINT, stable_id BIGINT)")
    ex("CREATE TABLE work_survivors (loser_work_id BIGINT, survivor_work_id BIGINT)")
    ex("CREATE TABLE list_suppress_keyed (work_id BIGINT, served_work_id BIGINT, award_url VARCHAR)")
    ex("CREATE TABLE list_adds (work_id BIGINT, served_work_id BIGINT, stable_id BIGINT)")
    ex(f"""CREATE TABLE retirement_sources AS SELECT old_id, canonical_id, '{grant_keys.FOLD_SOURCE}' source FROM gk_pairs WHERE old_id=200
      UNION ALL SELECT old_id, canonical_id, 'RULE' FROM retirements_rule UNION ALL SELECT old_id, canonical_id, 'MANIFEST' FROM retirements_manifest""")
    ex(f"ALTER TABLE retirements_manifest ADD COLUMN evidence_class VARCHAR DEFAULT '{feed_twin.FEED_TWIN_CLASS}'")
    c.extra = {"migration_manifest", "feed_twins"}

    def checks():
        feed_twin.link_conservation(c)
        grant_keys.link_conservation(c)
    if lost:
        with pytest.raises(RuntimeError, match=gate):
            checks()
        return
    checks()
    assert all(c.checks.values()) and len([k for k in c.checks if k.endswith("_LINKS_PRESERVED") or k.endswith("_NO_LOSER_LINKS")]) == 6
    assert (c.counts["gk_applied_pairs"], c.counts["gk_applied_moved"]) == (1, 2) and (c.counts["fd_applied_pairs"], c.counts["fd_applied_moved"]) == (1, 2)


def test_a_number_two_aei_records_carry_folds_the_night_after_k1():
    """The ministry's copy waits while two AEI records carry its number; once K1 has made them one, it folds into that one."""
    import test_cross_funder_shell as ours   # its own small funder ids
    copy, number = [("copy", ours.MINECO, "pid2019100200rbi00")], "pid2019100200rbi00"
    assert ours.routed(copy, records=[(200, ours.AEI, number, 1), (201, ours.AEI, number, 1)]) == {}
    assert ours.routed(copy, records=[(201, ours.AEI, number, 1)])["copy"][0] == 201
