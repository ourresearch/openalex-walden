"""Shape 1c of registry_twin (oxjob #2488): a Crossref grant DOI and a loader record of one funder and one number, served as two grants
because they were loaded under two funders that merged later, become one; the better rank survives. Off unless config
same_number_twins. The pairing runs on a small SQLite copy of the rendered SQL; the gap fill is only read as text here."""
import json
import pathlib
import re
import sqlite3

from test_nih_fold import RecordingC, load

ROOT = pathlib.Path(__file__).resolve().parents[1]
R = load("asr_sn", ROOT / "lib" / "award_source_rank.py")
ON = {"same_number_twins": True}
FRQ = 4320331165


def build(config, steps=("prepare", "allocate", "plan")):
    mod = load("ba_sn", ROOT / "lib" / "build_awards.py")
    c = RecordingC(extra=("migration_manifest",), config=config)
    for step in steps:
        getattr(mod, step)(c)
    return [n for n, _ in c.statements], dict(c.statements)


def pairs(bindings, plan, copy=False):
    """Run the rendered sn_candidates on rows (stable_id, namespace, doi, award_key, source_rank) and {stable_id: funder}."""
    sql = re.sub(r"[\w.{}]*?(bindings|ownership_plan)\b", r"\1", build(ON)[1]["sn_candidates"])
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE bindings (stable_id, namespace, source_record_id, award_key, source_rank)")
    db.execute("CREATE TABLE ownership_plan (stable_id, funder_id)")
    db.executemany("INSERT INTO bindings VALUES (?,?,?,?,?)", bindings)
    db.executemany("INSERT INTO ownership_plan VALUES (?,?)", plan.items())
    return sorted(row if copy else row[:3] for row in db.execute(sql).fetchall())


def test_off_adds_nothing():
    names, q = build({})
    assert not [n for n in names if n.startswith("sn_") or n == "dt_candidates_all"]
    assert "dt_candidates_all" not in q["dt_held"] + q["dt_pairs"]


def test_on_uses_shape_2s_holds_fuse_and_retirement():
    names, q = build(ON)
    assert names.index("ownership_plan") < names.index("sn_candidates") < names.index("dt_candidates_all") < names.index("dt_held")
    assert "sn_candidates" in q["dt_candidates_all"] and "dt_candidates_all d" in q["dt_pairs"] and "NOT_ONE_TO_ONE" in q["dt_held"]
    both = build({**ON, "number_twins": {"prefixes": "openalex.funders.funder_grant_doi_prefixes"}})[1]["dt_candidates_all"]
    assert "nt_candidates" in both and "sn_candidates" in both


def test_its_own_stop_line():
    q = build(ON)[1]
    assert "HAVING n>20000" in q["SAME_NUMBER_TWIN_FUSE"] and "WHERE EXISTS" in q["SAME_NUMBER_TWIN_FUSE"]
    assert "WHERE NOT EXISTS" in q["DOI_TWIN_FUSE"] and "sn_candidates" in q["DOI_TWIN_FUSE"]
    assert "sn_candidates" not in build({})[1]["DOI_TWIN_FUSE"]


def test_the_copy_retires_into_the_grant_doi():
    frq = [(1, "crossref_grant", "10.69777/326974", "326974", 2), (2, None, None, "326974", 3)]
    assert pairs(frq, {1: FRQ, 2: FRQ}) == [(2, 1, "10.69777/326974")]
    assert pairs(frq, {1: FRQ, 2: 4320334841}) == [], "FRQNT's list waits until its funder is FRQ"


def test_the_funders_own_record_keeps_its_grant():
    rows = [(1, "crossref_grant", "10.1/a", "a-1", 2), (2, None, None, "a-1", 1)]
    assert pairs(rows, {1: 7, 2: 7}) == [(1, 2, "10.1/a")]


def test_which_side_gave_way():
    doi = (1, "crossref_grant", "10.1/a", "a-1", 2)
    assert pairs([doi, (2, None, None, "a-1", 3)], {1: 7, 2: 7}, copy=True) == [(2, 1, "10.1/a", 1)]
    assert pairs([doi, (2, None, None, "a-1", 1)], {1: 7, 2: 7}, copy=True) == [(1, 2, "10.1/a", 0)]


def held(candidates, dois, shape_2=()):
    """Run the rendered sn_other_doi and dt_held on (loser, target) pairs and the DOIs each grant names (stable_id, doi)."""
    q, db = build(ON)[1], sqlite3.connect(":memory:")
    for t, cols, rows in (("sn_candidates", "loser_id, target_id", candidates), ("sn_dois", "stable_id, doi", dois), ("dt_candidates", "loser_id, target_id", shape_2),
                          ("dt_candidates_all", "loser_id, target_id", sorted({*candidates, *shape_2})), ("retirements_rule", "old_id, canonical_id", ()),
                          ("retirements_manifest", "old_id, canonical_id", ()), ("migration_manifest_v", "target_id", ())):
        db.execute(f"CREATE TABLE {t} ({cols})"); db.executemany(f"INSERT INTO {t} VALUES ({','.join('?' * len(cols.split(',')))})", rows)
    names = re.compile(r"[\w.{}]*?\b(?:\w*_)?(sn_candidates|sn_dois|sn_other_doi|dt_candidates_all|dt_candidates|retirements_rule|retirements_manifest|migration_manifest_v)\b")
    db.execute("CREATE TABLE sn_other_doi AS " + names.sub(r"\1", q["sn_other_doi"]))
    return sorted(db.execute(names.sub(r"\1", q["dt_held"])).fetchall())


def test_two_dois_between_them_are_two_grants():
    assert held([(2, 1)], [(1, "10.1/a")]) == [], "the list names no DOI (all of FRQ's, 16 Dec 2026)"
    assert held([(2, 1)], [(1, "10.1/a"), (2, "10.1/a")]) == []
    assert held([(2, 1)], [(1, "10.1/a"), (2, "10.1/b")]) == [(2, "OTHER_DOI")]
    assert held([(2, 1)], [(1, "10.1/a"), (1, "10.1/b")]) == [(2, "OTHER_DOI")], "either side"
    assert held([(1, 2)], [(1, "10.1/a"), (2, "10.1/a"), (2, "10.1/b")], shape_2=[(1, 2)]) == [], "the funder's own record names this DOI: shape 2 decides, as before"
    three = held([(1, 2), (1, 3)], [(1, "10.1/a"), (2, "10.1/b"), (3, "10.1/c")])
    assert (1, "NOT_ONE_TO_ONE") in three, "a number three grants share stays ambiguous: a conflict takes no candidate away"
    q = build(ON)[1]["sn_dois"]
    assert "payload.doi" in q and "source_rank=2 THEN source_record_id" in q and "source_rank<4" in q, "a paper's mention (rank 4) names no grant DOI"
    assert "OTHER_DOI" not in build({})[1]["dt_held"], "off: the statement is the one prod runs"


def test_what_is_not_a_pair():
    doi = (1, "crossref_grant", "10.1/a", "a-1", 2)
    assert pairs([doi, (2, None, None, "a-2", 3)], {1: 7, 2: 7}) == []                             # another number
    assert pairs([doi, (2, None, None, "a-1", 4)], {1: 7, 2: 7}) == []                             # a paper's mention: the shell rule's
    assert pairs([doi, (1, None, None, "a-1", 3)], {1: 7}) == []                                   # already one grant
    assert pairs([(1, "datacite_award", "10.1/a", "a-1", 2), (2, None, None, "a-1", 3)], {1: 7, 2: 7}) == []   # states no funder
    assert pairs([doi, (2, None, None, "a-1", 3)], {1: None, 2: None}) == []                       # no funder
    two = pairs([doi, (2, None, None, "a-1", 1), (3, None, None, "a-1", 1)], {1: 7, 2: 7, 3: 7})   # DOE: one number, two facilities
    assert len(two) == 2 and len({loser for loser, _, _ in two}) == 1, "two targets for one loser: NOT_ONE_TO_ONE holds it"


def test_a_crossref_record_of_two_grant_dois_never_pairs():
    """DOE, 703 records on 16 Dec 2026: one Crossref record holds two unrelated projects with one number. On a night OSTI's row of one
    is missing, the other is the only partner left."""
    both = [(1, "crossref_grant", "10.1/a", "a-1", 2), (1, "crossref_grant", "10.1/b", "a-1", 2)]
    assert pairs(both + [(2, None, None, "a-1", 1)], {1: 7, 2: 7}) == []
    assert pairs(both + [(2, None, None, "a-1", 1), (3, None, None, "a-1", 1)], {1: 7, 2: 7, 3: 7}) == []
    assert pairs(both[:1] + [(2, None, None, "a-1", 1)], {1: 7, 2: 7}) == [(1, 2, "10.1/a")]


def test_a_chain_goes_one_step_a_night():
    """One number on a funder's own record (1), its grant DOI (2) and a copy (3): 3 -> 2 and 2 -> 1 in one night is RETIREMENT_CHAIN."""
    rows = [(1, None, None, "a-1", 1), (2, "crossref_grant", "10.1/a", "a-1", 2), (3, None, None, "a-1", 3)]
    found = pairs(rows, {1: 7, 2: 7, 3: 7})
    assert found == [(2, 1, "10.1/a"), (3, 2, "10.1/a")]
    q, db = build(ON)[1], sqlite3.connect(":memory:")
    db.execute("CREATE TABLE dt_candidates_all (loser_id, target_id, doi)")
    db.executemany("INSERT INTO dt_candidates_all VALUES (?,?,?)", found)
    for t, cols in (("retirements_rule", "old_id, canonical_id"), ("retirements_manifest", "old_id, canonical_id"), ("migration_manifest_v", "target_id"), ("sn_other_doi", "loser_id, target_id")):
        db.execute(f"CREATE TABLE {t} ({cols})")
    sql = re.sub(r"[\w.{}]*?(dt_candidates_all|retirements_rule|retirements_manifest|migration_manifest_v|sn_other_doi)\b", r"\1", q["dt_held"])
    assert db.execute(sql).fetchall() == [(2, "LOSER_IS_TARGET")], "the copy goes tonight; the grant DOI the next night"
    assert "y.target_id=x.loser_id" not in build({})[1]["dt_held"], "off: the statement is the one prod runs"


def test_frq_lists_are_copies_for_the_funder_their_loader_writes():
    for source, fid in (("frqs", 4320334618), ("frqsc", 4320332645), ("frqnt", 4320334841)):
        assert R.rank(source, 390, fid) == 3 and R.rank(source, 390, 1) == 1
        sql = next((ROOT.parent / "sources").glob(f"{source}.sql")).read_text()
        assert f"funder_id = {fid}" in sql, "the funder id the loader writes; change both together"


def test_gaps_come_only_from_the_copy():
    src = (ROOT / "lib" / "registry_twin.py").read_text()
    body = src.split("def fill_gaps")[1].split("\ndef ")[0]
    assert "copies_sql('b.payload')" in body and "m.payload.provenance='crossref_work'" in body
    assert "plain = c.r, ('display_name', 'description', 'funder_scheme')" in body and "'amount'" not in body, "a copy may hold one year of it"
    assert "AND length({ml})>0 AND {ml}={gl} THEN" in body, "an institution only for the same person"
    assert "'orcid',m.payload.lead_investigator.orcid" in body and "'affiliation',g.lead_investigator.affiliation" in body


def test_prod_config_turns_it_on():
    assert json.loads((ROOT / "config.prod.json").read_text())["same_number_twins"] is True
