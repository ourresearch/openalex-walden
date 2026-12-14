"""Award identity K1 (oxjob #2485): the two identity files and the rule fold (lib/grant_keys.py).

The files: identity/funder_families.csv (one row per member funder; the NIH and EU rows equal nih_fold's literals until those
read the file) and identity/grant_keys.csv (one row per loader). The fold: off unless config grant_keys.fold, and then every
night a declared loader's ACTIVE direct records that share (family, scope, grant key) fold into one survivor when they agree on
a DOI, a distinctive title, the same dates and amount, or a recipient institution with overlapping dates, and never on two
DOIs; a pair that doesn't is held and counted. The generated Spark
SQL runs on tiny DuckDB tables through sqlglot, as test_award_curations does."""
import csv
import json
import re
import pathlib
import sys
import types

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))

import grant_keys
import nih_fold
from test_nih_fold import RecordingC, load

FAMILY_HEADER = ",".join(grant_keys.FAMILY_COLUMNS)
SOURCE_HEADER = ",".join(grant_keys.SOURCE_COLUMNS)


# --- the files as shipped ----------------------------------------------------------------------------------------------------

def test_shipped_files_load():
    fams, srcs = grant_keys.families(), grant_keys.sources()
    assert fams and srcs
    assert {r["family"] for r in fams if r["role"] == "head"} >= {"nih", "eu", "jsps", "dod", "fwf"}


def test_nih_and_eu_rows_equal_the_literals_they_replace():
    assert set(grant_keys.family_members("nih")) == set(nih_fold.NIH_FAMILY)
    assert set(grant_keys.family_members("eu")) == set(nih_fold.EU_FAMILY)


def test_every_declared_loader_is_a_registered_source_or_a_provenance_a_loader_writes():
    registered = {row["source"] for row in csv.DictReader(open(ROOT.parent / "sources.csv", newline="", encoding="utf-8"))}
    code = " ".join(p.read_text(errors="ignore") for p in ROOT.parent.rglob("*")
                    if p.suffix in (".py", ".sql", ".ipynb") and "tests" not in p.parts and p.parent.name != "identity")
    for row in grant_keys.sources():                        # notebook loaders (CreateNCBRAwards.ipynb, ...) write it quoted
        assert row["source"] in registered or re.search(r"[\"']" + re.escape(row["source"]) + r"\\?[\"']", code), row["source"]


def test_family_defaults_for_the_check_at_creation():
    unlisted = grant_keys.family_of(4320321945)                       # MHLW: not listed, a family of its own
    assert unlisted["family"] == "f4320321945" and unlisted["normalizer"] == "generic" and unlisted["on_mismatch"] == "keep"
    onr = grant_keys.family_of(4320337345)                             # ONR, a DoD member, keeps its own sharp side
    assert onr["family"] == "dod" and onr["head"] == 4320306078 and onr["grammar"] == "sharp" and onr["grammar_funder"] == 4320337345
    mext = grant_keys.family_of(4320320912)                            # MEXT has no sharp side: its head's (JSPS, KAKEN)
    assert mext["family"] == "jsps" and mext["grammar"] == "sharp" and mext["grammar_funder"] == 4320334764
    fwf = grant_keys.family_of(4320321181)
    assert fwf["grammar"] == "dir:fwf" and fwf["on_mismatch"] == "drop" and fwf["grammar_funder"] is None


# --- the files' checks ---------------------------------------------------------------------------------------------------------

def package(tmp_path, families_rows, source_rows, sharp=()):
    (tmp_path / "identity").mkdir(parents=True)
    (tmp_path / "identity" / "funder_families.csv").write_text("\n".join([FAMILY_HEADER] + families_rows) + "\n")
    (tmp_path / "identity" / "grant_keys.csv").write_text("\n".join([SOURCE_HEADER] + source_rows) + "\n")
    (tmp_path / "identity" / "sharp_funders.json").write_text(json.dumps({"sharp_funders": [str(s) for s in sharp], "weak_funders": []}))
    return tmp_path


@pytest.mark.parametrize("rows,message", [
    (["a,1,head,,,,,x", "a,2,head,,,,,x"], "two heads"),
    (["a,1,head,,,,,x", "b,1,head,,,,,x"], "in two rows"),
    (["a,1,head,,,,,x", "a,2,member,script,,,,x"], "head row only"),
    (["a,2,member,,,,,x"], "no head row"),
    (["a,1,head,upper,,,,x"], "unknown normalizer"),
    (["a,1,head,,,dir:nowhere,,x"], "grammar"),
    (["a,1,head,,,,strict,x"], "on_mismatch"),
    (["a,F1,head,,,,,x"], "OpenAlex funder id"),
    (["a,1,head,,,,,"], "where the row comes from"),
])
def test_a_families_file_the_rule_cannot_mean_is_refused(tmp_path, rows, message):
    root = package(tmp_path, rows, [])
    with pytest.raises(ValueError, match=message):
        grant_keys.families(root)


@pytest.mark.parametrize("row,message", [
    ("src,,,elect,,,,1,x", "measured"),
    ("src,after:-,,elect,,2026-12-10,0,0,x", "unit"),
    ("src,,facility,elect,,2026-12-10,0,0,x", "scope"),
    ("src,,,elect,,10 Dec,0,0,x", "not a date"),
    ("src,,,elect,,2026-12-10,0,yes,x", "fold is 0 or 1"),
    ("src,,,elect,,2026-12-10,0,0,", "say why"),
])
def test_a_loader_row_the_rule_cannot_mean_is_refused(tmp_path, row, message):
    root = package(tmp_path, [], [row])
    with pytest.raises(ValueError, match=message):
        grant_keys.sources(root)


def test_an_instalment_source_is_declared_but_waits_for_its_projection(tmp_path):
    root = package(tmp_path, [], ["src_e,,,elect,,2026-12-10,0,1,x", "src_i,,,instalments,,2026-12-10,0,1,x",
                                  "src_n,,,elect,,2026-12-10,0,0,x"])
    assert [r["source"] for r in grant_keys.sources(root)] == ["src_e", "src_i", "src_n"]
    assert [r["source"] for r in grant_keys.folding(root)] == ["src_e"]


def test_a_dir_grammar_must_exist(tmp_path):
    root = package(tmp_path, ["a,1,head,,,dir:abc,,x"], [])
    with pytest.raises(ValueError):
        grant_keys.families(root)
    (root / "abc").mkdir()
    assert grant_keys.families(root)[0]["grammar"] == "dir:abc"


# --- rendering on the real plan --------------------------------------------------------------------------------------------------

def build(config, extra=("migration_manifest",)):
    mod = load("ba_gk", ROOT / "lib" / "build_awards.py")
    c = RecordingC(extra=extra, config=config)
    mod.prepare(c); mod.allocate(c); mod.plan(c)
    return c, [n for n, _ in c.statements], dict(c.statements)


def test_off_renders_nothing_new():
    c, names, q = build({})
    assert not [n for n in names if n.startswith("gk_") or n.startswith("GRANT_KEY")]
    assert "GRANT_KEY_FOLD" not in q["retirement_sources"]
    assert not [k for k in c.counts if k.startswith("grant_key")]


def test_off_retirement_sources_is_byte_identical_to_main():
    _, _, on = build({})
    assert on["retirement_sources"].endswith("FROM dev.lab.ngr_s_dt_pairs"), "unset, retirement_sources must render as on main"


def test_on_folds_into_retirements_after_the_other_rules():
    c, names, q = build({"grant_keys": {"fold": True}})
    for n in ("gk_obs", "gk_keys", "gk_groups", "gk_evidence", "gk_candidates", "gk_agree", "gk_held", "gk_pairs"):
        assert n in q, n
    assert names.index("dt_pairs") < names.index("gk_held") < names.index("gk_pairs") < names.index("retirement_sources")
    assert "'GRANT_KEY_FOLD' FROM dev.lab.ngr_s_gk_pairs" in q["retirement_sources"]
    held = q["gk_held"]
    assert "dev.lab.ngr_s_retirements_rule" in held and "dev.lab.ngr_s_dt_pairs" in held and "dev.lab.ngr_s_retirements_manifest" in held
    assert "migration_manifest_v" in held and "'MANIFEST_TARGET'" in held
    baseline = sum(int(s["held_keys"]) for s in grant_keys.folding())
    assert f"greatest(100,0.01*0)+{baseline}" in q["GRANT_KEY_HELD_FUSE"] and c.counts["grant_key_held_baseline"] == baseline
    assert "n>10000" in q["GRANT_KEY_FOLD_FUSE"]
    folding = [s["source"] for s in grant_keys.folding()]
    assert all(f"'{s}'" in q["gk_obs"] for s in folding)
    assert "'hrsa_data_warehouse'" not in q["gk_obs"] and "'mhlw_grants_niph'" not in q["gk_obs"], "declared fold=0: not folded"
    assert "'usaspending'" not in q["gk_obs"], "an instalment source waits for its projection"
    assert "RETIREMENT_SAME_FUNDER" in q and "RETIREMENT_CHAIN" in q


def test_on_without_a_manifest_holds_nothing_on_it():
    _, _, q = build({"grant_keys": {"fold": True}}, extra=())
    assert "retirements_manifest" not in q["gk_held"] and "MANIFEST_TARGET" not in q["gk_held"]


def test_link_conservation_runs_only_after_pairs():
    c = RecordingC(config={"grant_keys": {"fold": True}})
    grant_keys.link_conservation(c)
    assert not c.statements, "no pairs tonight: no link gates"
    c.counts["grant_key_pairs"] = 3
    grant_keys.link_conservation(c)
    q = dict(c.statements)
    assert "source='GRANT_KEY_FOLD'" in q["gk_applied"]
    assert "GRANT_KEY_FOLD_NO_LOSER_LINKS" in q and "GRANT_KEY_FOLD_MAPPED_LINKS_PRESERVED" in q and "GRANT_KEY_FOLD_TARGET_LINKS_PRESERVED" in q


# --- the fold on DuckDB ----------------------------------------------------------------------------------------------------------

duckdb = pytest.importorskip("duckdb")
sqlglot = pytest.importorskip("sqlglot")

PERSON = ("STRUCT(given_name VARCHAR, family_name VARCHAR, orcid VARCHAR, role_start DATE, "
          "affiliation STRUCT(name VARCHAR, country VARCHAR, ids STRUCT(id VARCHAR, type VARCHAR, asserted_by VARCHAR)[]))")
PAYLOAD = (f"STRUCT(provenance VARCHAR, funder_award_id VARCHAR, display_name VARCHAR, doi VARCHAR, funder_scheme VARCHAR, "
           f"start_date DATE, end_date DATE, start_year BIGINT, end_year BIGINT, amount DOUBLE, lead_investigator {PERSON})")


class Night:
    """The runtime's c on DuckDB for grant_keys.fold: artifact, sql, count and zero run the Spark SQL through sqlglot."""
    r = ""

    def __init__(self, root, recipients=True):
        self.con = duckdb.connect()
        self.config = {"grant_keys": {"fold": True}, "package_root": str(root)}
        self.outputs = {"work_awards": "live_work_awards"}
        self.counts, self.checks, self.extra = {}, {}, {"award_recipients_raw"} if recipients else set()

    def duck(self, sql):
        return sqlglot.transpile(sql, read="spark", write="duckdb")[0]

    def has_extra(self, name):
        return name in self.extra

    def sql(self, statement):
        cur = self.con.execute(self.duck(statement))
        cols = [d[0] for d in cur.description]
        rows = [types.SimpleNamespace(**dict(zip(cols, row))) for row in cur.fetchall()]
        return types.SimpleNamespace(collect=lambda: rows)

    def artifact(self, name, query):
        self.con.execute(f"CREATE OR REPLACE TABLE {name} AS {self.duck(query)}")
        return name

    def count(self, name, relation):
        n = self.con.execute(f"SELECT count(*) FROM {self.duck('SELECT * FROM ' + relation)[len('SELECT * FROM '):]}").fetchone()[0]
        self.counts[name] = n
        return n

    def zero(self, name, query):
        rows = self.con.execute(self.duck(query)).fetchall()
        self.checks[name] = not rows
        if rows:
            raise RuntimeError(f"{name}: {rows[:3]}")


def person(org, given=None, family="Lead"):
    return {"given_name": given, "family_name": family, "orcid": None, "role_start": None,
            "affiliation": {"name": org, "country": None, "ids": []}}


# (stable_id, funder, provenance, number, title, doi, scheme, start, end, org, links)
RECORDS = [
    (10, 1, "src_a", "AB-1234", "Study of rivers and lakes", None, None, "2019-01-01", "2021-12-31", "Uni North", 0),
    (11, 1, "src_a", "AB1234", "Study of rivers and lakes", None, None, "2019-01-01", "2021-12-31", "Uni North", 2),   # survivor: links
    (20, 1, "src_a", "CD-5678", "Glaciers, a first study", None, None, "2018-01-01", "2020-12-31", "Uni South", 0),
    (21, 1, "src_a", "CD5678", None, None, None, "2020-06-01", "2022-12-31", "Uni South", 0),                          # org + dates
    (22, 1, "src_a", "CE-5679", "Bitter melon genes of the north", None, None, "2023-01-01", "2025-12-31", "Uni South", 0),
    (23, 1, "src_a", "CE5679", "Specialty rice genes of the south", None, None, "2023-01-01", "2025-12-31", "Uni South", 0),  # titles veto
    (24, 1, "src_a", "CF-5680", "Rice A", None, None, "2023-01-01", "2025-12-31", "Uni South", 0),
    (25, 1, "src_a", "CF5680", "Rice B", None, None, "2023-01-01", "2025-12-31", "Uni South", 0),                     # short titles veto
    (30, 1, "src_a", "EF-9012", "Deserts and dunes project", None, None, "2018-01-01", "2020-12-31", "Uni East", 0),
    (31, 1, "src_a", "EF9012", None, None, None, "2018-01-01", "2020-12-31", "Uni West", 0),                           # no agreement
    (40, 1, "src_a", "GH-3456", "One title for the doi grant", "10.1/g3456", None, "2017-01-01", None, None, 0),
    (41, 1, "src_a", "GH3456", "Another title, same doi", "https://doi.org/10.1/G3456", None, "2017-01-01", None, None, 0),
    (50, 1, "src_a", "IJ-7890", "Undeclared loader pair title", None, None, None, None, None, 0),
    (51, 1, "src_c", "IJ7890", "Undeclared loader pair title", None, None, None, None, None, 0),                     # src_c: not declared
    (60, 1, "src_a", "KL-2468", "A twin retiring elsewhere", None, None, None, None, None, 0),
    (61, 1, "src_a", "KL2468", "A twin retiring elsewhere", None, None, None, None, None, 0),                        # a DOI twin's loser
    (70, 3, "src_b", "MN-1357", "Two funders of one family", None, None, None, None, None, 0),
    (71, 4, "src_b", "MN1357", "Two funders of one family", None, None, None, None, None, 0),                       # FUNDER
    (80, 1, "src_a", "1-2", "Too short a number to pair", None, None, None, None, None, 0),
    (81, 1, "src_a", "12", "Too short a number to pair", None, None, None, None, None, 0),
    (90, 5, "src_h", "h100:2019:aa", "Health centre grant, yearly", None, None, "2019-01-01", None, None, 0),
    (91, 5, "src_h", "h100:2020:bb", "Health centre grant, yearly", None, None, "2020-01-01", None, None, 0),         # unit before ':'
    (92, 6, "src_s", "PQ-1111", "Same number, two schemes", None, "alpha", None, None, None, 0),
    (93, 6, "src_s", "PQ1111", "Same number, two schemes", None, "beta", None, None, None, 0),                       # scope apart
    (94, 7, "src_k", "IUT2-22", "Boundary keeps these apart", None, None, None, None, None, 0),
    (95, 7, "src_k", "IUT22-2", "Boundary keeps this one apart", None, None, None, None, None, 0),                  # boundary family
    (96, 7, "src_k", "IUT2.22", "Boundary keeps these apart", None, None, None, None, None, 0),                     # = 94 by boundary
    (100, 1, "src_a", "RS-1001", "Rural housing preservation grants", None, None, "2019-01-01", "2019-12-31", None, 0),
    (101, 1, "src_a", "RS1001", "Rural housing preservation grants", None, None, "2020-01-01", "2020-12-31", None, 0),  # generic title
    (102, 1, "src_a", "RS-1002", "Rural housing preservation grants", None, None, "2019-01-01", "2019-12-31", None, 0),
    (103, 1, "src_a", "RT-2001", "Rural housing preservation grants", None, None, "2021-01-01", "2021-12-31", None, 0),
    (104, 1, "src_a", "RT2001", "Rural housing preservation grants", None, None, "2021-01-01", "2021-12-31", None, 0),  # same facts
    (110, 1, "src_a", "UV-3001", "A distinctive title, two DOIs", "10.1/uv-a", None, None, None, None, 0),
    (111, 1, "src_a", "UV3001", "A distinctive title, two DOIs", "10.1/uv-b", None, None, None, None, 0),               # two DOIs
    (120, 1, "src_a", "WX-4001", "Joint project on coastal erosion", None, None, "2022-01-01", "2024-12-31", "Uni North", 0),
    (121, 1, "src_a", "WX4001", "Joint project on coastal erosion", None, None, "2022-01-01", "2024-12-31", "Uni South", 0),  # partners
    (122, 1, "src_a", "YZ-5001", "Another joint project title here", None, None, "2023-01-01", "2025-12-31", "Uni North", 0),
    (123, 1, "src_a", "YZ5001", "Another joint project title here", None, None, "2023-12-31", "2026-12-31", "Uni North", 0),  # two PIs
    (124, 1, "src_a", "ZA-6001", "A third shared project title", None, None, "2021-01-01", None, "Uni North", 0),
    (125, 1, "src_a", "ZA6001", "A third shared project title", None, None, "2021-01-01", None, None, 0),               # one names nobody
    (126, 1, "src_a", "riviere-et-equipe-2", "Rivière et équipe", None, None, None, None, None, 0),
    (127, 1, "src_a", "riviere-et-equipe2", "Rivière et équipe", None, None, None, None, None, 0),                   # a title slug
    (128, 1, "src_a", "BC-7001", "A grant whose host is written two ways", None, None, "2020-01-01", None, "Institute of Physics", 0),
    (129, 1, "src_a", "BC7001", "A grant whose host is written two ways", None, None, "2020-01-01", None,
     "Institute of Physics, Ministry of Science", 0),                                                               # one PI
]
LEADS = {120: ("Anna", "Berg"), 121: ("Jan", "Smit"), 122: ("Thi Lan", "Nguyen"), 123: ("Van Minh", "Tran"), 124: ("Eva", "Holm"),
         128: ("Van", "Le"), 129: ("Van", "Le")}
AMOUNTS = {100: 5000.0, 101: 6000.0, 102: 5000.0, 103: 7000.0, 104: 7000.0}   # else none


def night(tmp_path, recipients=True):
    root = package(tmp_path, ["fam,3,head,,,,,test", "fam,4,member,,,,,test", "est,7,head,boundary,,,,test"], [
        "src_a,,,elect,,2026-12-10,1,1,test", "src_b,,,elect,,2026-12-10,0,1,test", "src_h,before::,,elect,,2026-12-10,0,1,test",
        "src_s,,field:funder_scheme,elect,,2026-12-10,0,1,test", "src_k,,,elect,,2026-12-10,0,1,test",
        "src_c,,,elect,,2026-12-10,0,0,declared but not folded"])
    c = Night(root, recipients)
    con = c.con
    con.execute("CREATE MACRO substring_index(s, d, n) AS split_part(s, d, 1)")   # Spark's, for n=1 (the only unit form)
    con.execute("CREATE MACRO arrays_overlap(a, b) AS list_has_any(a, b)")
    con.execute(f"CREATE TABLE bindings (observation_key VARCHAR, stable_id BIGINT, staging_id BIGINT, source_funder_id BIGINT, "
                f"award_key VARCHAR, is_direct BOOLEAN, source_rank INT, family VARCHAR, payload {PAYLOAD})")
    for sid, funder, prov, number, title, doi, scheme, start, end, org, _ in RECORDS:
        con.execute("INSERT INTO bindings VALUES (?, ?, ?, ?, ?, true, 1, 'raw', {'provenance': ?, 'funder_award_id': ?, "
                    "'display_name': ?, 'doi': ?, 'funder_scheme': ?, 'start_date': CAST(? AS DATE), 'end_date': CAST(? AS DATE), "
                    "'start_year': NULL, 'end_year': NULL, 'amount': ?, 'lead_investigator': ?})",
                    [f"o{sid}", sid, sid, funder, number.lower(), prov, number, title, doi, scheme, start, end, AMOUNTS.get(sid),
                     person(org, *LEADS.get(sid, (None, "Lead"))) if org else None])
    con.execute("INSERT INTO bindings VALUES ('o10s', 10, 1010, 1, 'ab1234', false, 4, 'raw', NULL)")   # a paper's mention: not direct
    con.execute("CREATE TABLE ownership_plan AS SELECT DISTINCT stable_id, source_funder_id funder_id FROM bindings")
    con.execute("CREATE TABLE entities_allocated AS SELECT DISTINCT stable_id, 'ACTIVE' status FROM bindings")
    con.execute("CREATE TABLE retirements_rule (old_id BIGINT, canonical_id BIGINT)")
    con.execute("CREATE TABLE twins AS SELECT 61::BIGINT old_id, 999::BIGINT canonical_id")
    con.execute("CREATE TABLE live_work_awards (work_id BIGINT, award STRUCT(id VARCHAR))")
    for sid, *_, links in RECORDS:
        for w in range(links):
            con.execute("INSERT INTO live_work_awards VALUES (?, {'id': ?})", [1000 + sid * 10 + w, f"https://openalex.org/G{sid}"])
    con.execute("CREATE TABLE award_recipients_raw_v (staging_id BIGINT, funder_id BIGINT, award_key VARCHAR, kind VARCHAR, "
                "name VARCHAR, ror VARCHAR)")
    return c


def pairs_of(c):
    return {tuple(r) for r in c.con.execute("SELECT old_id, canonical_id FROM gk_pairs").fetchall()}


def held_of(c):
    return {tuple(r) for r in c.con.execute("SELECT loser_id, reason FROM gk_held").fetchall()}


def test_fold_pairs_by_title_doi_facts_and_institution_with_dates(tmp_path):
    c = night(tmp_path)
    rel = grant_keys.fold(c, manifest=False, twins="twins")
    assert rel == "gk_pairs"
    assert pairs_of(c) == {(10, 11), (21, 20), (41, 40), (91, 90), (96, 94), (104, 103), (125, 124), (129, 128)}
    # 10/11: same title, 11 has the links. 20/21: institution and dates overlap, 21 has no title; 20 starts first.
    # 40/41: the same DOI written two ways. 90/91: HRSA's unit, the number before ':'; 90 starts first.
    # 94/96: the boundary normalizer reads IUT2.22 as IUT2-22, never as IUT22-2 (95 stays apart, in no group).
    # 22/23: one number, one institution, overlapping dates, but two titles: two grants, held (the 10 Dec NAFOSTED case).
    # 24/25: the same with two titles too short to compare: still two titles, held (Neon review, 11 Dec).
    # 100/101: a programme title three keys carry proves nothing, and the dates and amounts differ: held (Neon solve, 11 Dec).
    # 103/104: the same programme title, but the same start, end and amount: one grant. 110/111: two DOIs, held.
    # 120/121: one number and title, different investigators at different institutions: partner awards, held (blind k1c, FWO,
    # NCBR, VLAIO). 122/123: one institution, two principal investigators: held (NAFOSTED). 30/31 name two institutions but
    # one investigator: not partners (held for no agreement). 124/125: only one names anyone, so the title decides: one grant. 128/129: one investigator, the host
    # institution written two ways (NAFOSTED adds the parent ministry): not partners, one grant.
    assert held_of(c) == {(23, "NO_AGREEMENT"), (25, "NO_AGREEMENT"), (31, "NO_AGREEMENT"), (61, "LOSER_RETIRING"),
                          (71, "FUNDER"), (101, "NO_AGREEMENT"), (111, "NO_AGREEMENT"), (121, "PARTNERS"), (123, "PARTNERS")}
    assert c.counts["grant_key_pairs"] == 8 and c.counts["grant_key_held"] == 9 and c.counts["grant_key_held_baseline"] == 1
    assert c.counts["grant_key_held_no_agreement"] == 5 and c.counts["grant_key_held_partners"] == 2
    assert c.counts["grant_key_held_funder"] == 1
    assert c.checks == {"GRANT_KEY_HELD_FUSE": True, "GRANT_KEY_FOLD_FUSE": True}


def test_undeclared_loaders_scopes_and_short_numbers_never_pair(tmp_path):
    c = night(tmp_path)
    grant_keys.fold(c, manifest=False, twins="twins")
    grouped = {r[0] for r in c.con.execute("SELECT stable_id FROM gk_members").fetchall()}
    assert not grouped & {50, 51, 80, 81, 92, 93, 95}, "src_c is declared fold=0; scope apart; under 4 characters; boundary apart"
    assert not grouped & {126, 127}, "a number spelled from the record's title is no grant key (blind k1c, Mitacs)"


def test_a_recipient_institution_counts_as_agreement(tmp_path):
    c = night(tmp_path)
    c.con.execute("INSERT INTO award_recipients_raw_v VALUES (31, 1, 'ef9012', 'organisation', 'Uni East', NULL)")
    grant_keys.fold(c, manifest=False, twins="twins")
    assert (31, 30) in pairs_of(c) and (31, "NO_AGREEMENT") not in held_of(c)


def test_a_pair_touching_another_rule_is_held(tmp_path):
    c = night(tmp_path)
    c.con.execute("INSERT INTO retirements_rule VALUES (555, 11)")              # a shell retires into 11 tonight
    c.con.execute("CREATE TABLE curated AS SELECT 20::BIGINT old_id, 777::BIGINT canonical_id")
    grant_keys.fold(c, manifest=False, twins="twins", curated="curated")
    held = held_of(c)
    assert (10, "TARGET_RETIRING") not in held and (21, "TARGET_RETIRING") in held, "20 retires by a curated merge tonight"
    assert (41, "LOSER_IS_TARGET") not in held
    c2 = night(tmp_path / "x")
    c2.con.execute("INSERT INTO retirements_rule VALUES (555, 10)")             # something retires into the loser 10
    grant_keys.fold(c2, manifest=False, twins="twins")
    assert (10, "LOSER_IS_TARGET") in held_of(c2) and (10, 11) not in pairs_of(c2)


def test_the_held_fuse_stops_a_broken_input(tmp_path):
    c = night(tmp_path)
    for i in range(200):                                                      # 200 new keys whose records never agree
        for side, title in ((0, "Alpha project number"), (1, "Omega project number")):
            c.con.execute("INSERT INTO bindings SELECT ?, ?, ?, 1, ?, true, 1, 'raw', {'provenance': 'src_a', 'funder_award_id': ?, "
                          "'display_name': ?, 'doi': NULL, 'funder_scheme': NULL, 'start_date': NULL, 'end_date': NULL, "
                          "'start_year': NULL, 'end_year': NULL, 'lead_investigator': NULL}",
                          [f"x{i}{side}", 5000 + 2 * i + side, 5000 + 2 * i + side, f"zz{i:04d}", f"ZZ-{i:04d}" if side else f"zz{i:04d}", title])
    c.con.execute("INSERT INTO ownership_plan SELECT stable_id, 1 FROM bindings WHERE stable_id>=5000")
    c.con.execute("INSERT INTO entities_allocated SELECT stable_id, 'ACTIVE' FROM bindings WHERE stable_id>=5000")
    with pytest.raises(RuntimeError, match="GRANT_KEY_HELD_FUSE"):
        grant_keys.fold(c, manifest=False, twins="twins")


def test_off_or_nothing_declared_renders_nothing(tmp_path):
    c = night(tmp_path)
    c.config = {"package_root": c.config["package_root"]}
    assert grant_keys.fold(c, manifest=False, twins="twins") is None
    assert not c.con.execute("SELECT * FROM duckdb_tables() WHERE table_name LIKE 'gk_%'").fetchall()
