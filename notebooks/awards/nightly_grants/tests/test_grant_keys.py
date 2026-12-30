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
    ("src,,,,,elect,,,,1,x", "measured"),
    ("src,after:-,,,,elect,,2026-12-10,0,0,x", "unit"),
    ("src,,,,facility,elect,,2026-12-10,0,0,x", "scope"),
    ("src,,,,,elect,,10 Dec,0,0,x", "not a date"),
    ("src,,part:2,,,instalments,,2026-12-10,0,0,x", "year"),
    ("src,before::,part:2,,,elect,,2026-12-10,0,0,x", "year"),
    ("src,before::,2,,,instalments,,2026-12-10,0,0,x", "year"),
    ("src,,,2015-10-01,,elect,,2026-12-10,0,0,x", "data_from"),
    ("src,,,FY2016,,instalments,,2026-12-10,0,0,x", "data_from"),
    ("src,,,,,elect,,2026-12-10,0,yes,x", "fold is 0 or 1"),
    ("src,,,,,elect,,2026-12-10,0,0,", "say why"),
])
def test_a_loader_row_the_rule_cannot_mean_is_refused(tmp_path, row, message):
    root = package(tmp_path, [], [row])
    with pytest.raises(ValueError, match=message):
        grant_keys.sources(root)


def test_a_parts_source_is_declared_but_waits_for_its_projection(tmp_path):
    root = package(tmp_path, [], ["src_e,,,,,elect,,2026-12-10,0,1,x", "src_i,,,,,parts,,2026-12-10,0,1,x",
                                  "src_n,,,,,elect,,2026-12-10,0,0,x"])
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
    assert "'hrsa_data_warehouse'" in q["gk_obs"] and "'mhlw_grants_niph'" not in q["gk_obs"], "HRSA folds; declared fold=0: not folded"
    assert "'usaspending'" in q["gk_obs"], "USAspending folds since the instalments projection"
    assert "source IN ('hrsa_data_warehouse')" in q["gk_units"] and "same_unit" in q["gk_agree"], "one grant number, letter for letter, is HRSA's proof; no other loader's"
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
        "src_a,,,,,elect,,2026-12-10,1,1,test", "src_b,,,,,elect,,2026-12-10,0,1,test", "src_h,before::,,,,elect,,2026-12-10,0,1,test",
        "src_s,,,,field:funder_scheme,elect,,2026-12-10,0,1,test", "src_k,,,,,elect,,2026-12-10,0,1,test",
        "src_c,,,,,elect,,2026-12-10,0,0,declared but not folded"])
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


# --- a declared unit, and the instalments projection (K2) --------------------------------------------------------------------------

def test_a_declared_unit_is_its_own_proof(tmp_path):
    """HRSA: the loader files a grant's yearly rows under one number, so a programme title many grants share, another title or
    another investigator in a later year holds nothing; two DOIs still do."""
    c = night(tmp_path)
    rows = [(200, "h200:2019:aa", "Health centre programme", "Uni North", ("Ann", "Lee"), None),
            (201, "h200:2020:bb", "Health centre programme, renamed", "Uni North", ("Bo", "Chen"), None),
            (202, "h300:2019:cc", "Health centre programme", "Uni South", ("Cy", "Diaz"), "10.1/h300a"),
            (203, "h300:2020:dd", "Health centre programme", "Uni South", ("Cy", "Diaz"), "10.1/h300b"),
            (204, "h400:2019:ee", "Nursing programme", "Uni West", ("Di", "Evans"), None),      # no DOI, and two later records with one each
            (205, "h400:2020:ff", "Nursing programme", "Uni West", ("Di", "Evans"), "10.1/h400a"),
            (206, "h400:2021:gg", "Nursing programme", "Uni West", ("Di", "Evans"), "10.1/h400b")]
    for sid, number, title, org, lead, doi in rows:
        c.con.execute("INSERT INTO bindings VALUES (?, ?, ?, 5, ?, true, 1, 'raw', {'provenance': 'src_h', 'funder_award_id': ?, "
                      "'display_name': ?, 'doi': ?, 'funder_scheme': NULL, 'start_date': NULL, 'end_date': NULL, 'start_year': NULL, "
                      "'end_year': NULL, 'amount': NULL, 'lead_investigator': ?})",
                      [f"o{sid}", sid, sid, number, number, title, doi, person(org, *lead)])
    c.con.execute("INSERT INTO ownership_plan SELECT stable_id, 5 FROM bindings WHERE stable_id BETWEEN 200 AND 206")
    c.con.execute("INSERT INTO entities_allocated SELECT stable_id, 'ACTIVE' FROM bindings WHERE stable_id BETWEEN 200 AND 206")
    grant_keys.fold(c, manifest=False, twins="twins")
    assert (201, 200) in pairs_of(c) and not [h for h in held_of(c) if h[0] == 201]
    assert (203, "NO_AGREEMENT") in held_of(c)
    assert {(205, "TWO_DOIS"), (206, "TWO_DOIS")} <= held_of(c) and not {o for o, _ in pairs_of(c)} & {205, 206}, "two DOIs never meet in one grant"


def test_a_record_with_another_grants_key_or_a_second_doi_is_held(tmp_path):
    """GPT's review of 16 Dec (0 such pairs among DOE's 2,627): the proof looks at all a record holds, not only at what the two share."""
    c = night(tmp_path)
    def add(sid, key, number, title, doi, lead=("Ann", "Lee"), obs=""):
        c.con.execute("INSERT INTO bindings VALUES (?, ?, ?, 1, ?, true, 1, 'raw', {'provenance': 'src_a', 'funder_award_id': ?, 'display_name': ?, "
                      "'doi': ?, 'funder_scheme': NULL, 'start_date': NULL, 'end_date': NULL, 'start_year': NULL, 'end_year': NULL, 'amount': NULL, "
                      "'lead_investigator': ?})", [f"o{sid}{obs}", sid, sid, key, number, title, doi, person("Uni East", *lead) if lead else None])
    add(300, "qa-100", "QA-100", "Deep water currents survey", None); add(301, "qa100", "QA100", "Deep water currents survey", None)
    add(300, "zz-900", "ZZ-900", "An unrelated grant, same id", None, obs="b")                        # 300 also holds ZZ-900
    add(310, "qb-100", "QB-100", "High alpine soils survey", "10.1/a"); add(310, "qb-100", "QB-100", "High alpine soils survey", "10.1/b", obs="b")
    add(311, "qb100", "QB100", "High alpine soils survey", "10.1/b")                                  # {a, b} and {b}: still two DOIs
    add(320, "qc-100", "QC-100", "Desert lichens mapping survey", None, None)                         # names nobody; its two copies name two people
    add(321, "qc100", "QC100", "Desert lichens mapping survey", None, ("Bo", "Chen")); add(322, "qc.100", "QC.100", "Desert lichens mapping survey", None, ("Cy", "Diaz"))
    add(323, "qc 100", "QC 100", "Desert lichens mapping survey", None, None)                         # a third copy that names nobody: whose is it?
    # the survivor itself is contradicted (Codex's review, 16 Dec): 331's DOI, 341's investigator. A copy that names neither could be either grant's
    add(330, "qd-100", "QD-100", "Arctic seabird colonies survey", "10.1/d"); add(331, "qd100", "QD100", "Arctic seabird colonies survey", "10.1/e")
    add(332, "qd.100", "QD.100", "Arctic seabird colonies survey", None)
    add(340, "qe-100", "QE-100", "Upland peat carbon survey", None); add(341, "qe100", "QE100", "Upland peat carbon survey", None, ("Bo", "Chen"))
    add(342, "qe.100", "QE.100", "Upland peat carbon survey", None, None)
    c.con.execute("INSERT INTO ownership_plan SELECT DISTINCT stable_id, 1 FROM bindings WHERE stable_id BETWEEN 300 AND 343")
    c.con.execute("INSERT INTO entities_allocated SELECT DISTINCT stable_id, 'ACTIVE' FROM bindings WHERE stable_id BETWEEN 300 AND 343")
    c.con.execute("INSERT INTO live_work_awards VALUES (1, {'id': 'https://openalex.org/G320'}), (2, {'id': 'https://openalex.org/G330'}), "
                  "(3, {'id': 'https://openalex.org/G340'})")     # so 320, 330 and 340 are the survivors
    grant_keys.fold(c, manifest=False, twins="twins")
    assert {(301, "MANY_KEYS"), (311, "NO_AGREEMENT"), (321, "PARTNERS"), (322, "PARTNERS"), (323, "PARTNERS")} <= held_of(c), held_of(c)
    assert (332, "TWO_DOIS") in held_of(c) and (342, "PARTNERS") in held_of(c), held_of(c)
    assert not [p for p in pairs_of(c) if p[0] >= 300 or p[1] >= 300]


def test_an_instalments_loaders_records_fold_only_among_themselves(tmp_path):
    c = night(tmp_path)
    root = pathlib.Path(c.config["package_root"]); csv = root / "identity" / "grant_keys.csv"
    csv.write_text(csv.read_text().replace("src_b,,,,,elect,", "src_b,,,,,instalments,"))
    for sid, prov, number in ((400, "src_a", "QD-100"), (401, "src_b", "QD100"), (410, "src_b", "QE-100"), (411, "src_b", "QE100")):
        c.con.execute("INSERT INTO bindings VALUES (?, ?, ?, 1, ?, true, 1, 'raw', {'provenance': ?, 'funder_award_id': ?, 'display_name': ?, 'doi': NULL, "
                      "'funder_scheme': NULL, 'start_date': NULL, 'end_date': NULL, 'start_year': NULL, 'end_year': NULL, 'amount': NULL, 'lead_investigator': NULL})",
                      [f"o{sid}", sid, sid, number.lower(), prov, number, "Coastal peat survey " + number[:2]])
    c.con.execute("INSERT INTO ownership_plan SELECT stable_id, 1 FROM bindings WHERE stable_id BETWEEN 400 AND 411")
    c.con.execute("INSERT INTO entities_allocated SELECT stable_id, 'ACTIVE' FROM bindings WHERE stable_id BETWEEN 400 AND 411")
    grant_keys.fold(c, manifest=False, twins="twins")
    assert (401, "LOADERS") in held_of(c) and (411, 410) in pairs_of(c), held_of(c)


ORG = "STRUCT(given_name VARCHAR, family_name VARCHAR)"
SHOWN = ("funder_award_id VARCHAR, provenance VARCHAR, display_name VARCHAR, description VARCHAR, lead_investigator " + ORG +
         ", co_lead_investigator " + ORG + ", investigators " + ORG + "[], currency VARCHAR, funding_type VARCHAR, funder_scheme VARCHAR, "
         "landing_page_url VARCHAR, start_date DATE, end_date DATE, start_year BIGINT, end_year BIGINT, amount DOUBLE")


def served(tmp_path, rows, elected, sources=None, before=None):
    """project() on tonight's bindings. rows: (award, provenance, number, title, amount, start, end[, priority[, currency]]); elected: the rows
    the election chose, as (award, index into rows)."""
    root = package(tmp_path, [], sources or ["src_u,,,,,instalments,,2026-12-10,0,1,test", "src_y,before::,part:2,,,instalments,,2026-12-10,0,1,test",
                                             "src_e,,,,,elect,,2026-12-10,0,1,test", "src_off,before::,part:2,,,instalments,,2026-12-10,0,0,test"])
    c = Night(root); con = c.con
    con.execute("CREATE MACRO substring_index(s, d, n) AS split_part(s, d, 1)")
    con.execute(f"CREATE TABLE bindings_final (observation_key VARCHAR, stable_id BIGINT, award_key VARCHAR, is_direct BOOLEAN, priority INT, "
                f"family VARCHAR, payload STRUCT({SHOWN}, updated_date TIMESTAMP))")
    for i, (sid, prov, number, title, amount, start, end, *rest) in enumerate(rows):
        con.execute("INSERT INTO bindings_final VALUES (?, ?, ?, true, ?, 'raw', {'funder_award_id': ?, 'provenance': ?, 'display_name': ?, "
                    "'description': NULL, 'lead_investigator': NULL, 'co_lead_investigator': NULL, 'investigators': NULL, 'currency': ?, "
                    "'funding_type': 'grant', 'funder_scheme': NULL, 'landing_page_url': ?, 'start_date': CAST(? AS DATE), 'end_date': CAST(? AS DATE), "
                    "'start_year': year(CAST(? AS DATE)), 'end_year': year(CAST(? AS DATE)), 'amount': ?, 'updated_date': NULL})",
                    [f"k{i:02d}", sid, number.lower(), rest[0] if rest else 0, number, prov, title, rest[1] if len(rest) > 1 else "USD", "https://x/" + number, start, end, start, end, amount])
    con.execute("CREATE TABLE awards_candidate AS SELECT stable_id id, 7::BIGINT funder_id, payload.* EXCLUDE (updated_date) FROM bindings_final WHERE "
                + " OR ".join(f"observation_key='k{i:02d}'" for _, i in elected))
    con.execute("CREATE TABLE gk_keys (stable_id BIGINT, scope VARCHAR, gk VARCHAR)")   # fold()'s; a record with two keys is two grants'
    con.execute("CREATE TABLE retirements (old_id BIGINT, canonical_id BIGINT)")
    if before:
        before(con)
    grant_keys.fill_blanks(c)
    grant_keys.project(c)
    got = con.execute("SELECT id, funder_award_id, display_name, amount, CAST(start_date AS VARCHAR), CAST(end_date AS VARCHAR), start_year, end_year "
                      "FROM awards_candidate ORDER BY id").fetchall()
    return c, {r[0]: r[1:] for r in got}


def test_the_doe_grants_filed_under_two_spellings_show_their_summed_amount_and_dates(tmp_path):
    """Two DOE grants as served on 11 Dec 2026 (totals and dates real, the split between spellings shortened): each spelling holds
    the part of the money filed under it."""
    rows = [(1, "src_u", "FG0297ER41025", "Nuclear theory", 5000000.0, "1997-03-16", "2012-05-31"),
            (1, "src_u", "FG02-97ER41025", "Nuclear theory, continued", 216000.0, "2000-01-01", "2014-05-31"),
            (2, "src_u", "FC2601NT41064", "Coal gas", 319351.0, "2001-09-01", "2004-01-31"),
            (2, "src_u", "FC26-01NT41064", "Deobligation", -978.0, "2005-01-01", "2005-01-31"),
            (3, "src_u", "FG02-99XX00001", "One record only", 40.0, "2001-01-01", "2002-01-01"),
            (4, "src_e", "AB-1", "Elected loader", 10.0, "2001-01-01", "2002-01-01"),
            (4, "src_e", "AB1", "Elected loader", 20.0, "2001-01-01", "2003-01-01")]
    c, out = served(tmp_path, rows, [(1, 1), (2, 3), (3, 4), (4, 5)])          # the election took the smaller record of 1 and 2
    assert out[1] == ("FG0297ER41025", "Nuclear theory", 5216000.0, "1997-03-16", "2014-05-31", 1997, 2014)
    assert out[2] == ("FC2601NT41064", "Coal gas", 318373.0, "2001-09-01", "2005-01-31", 2001, 2005), "money taken back counts"
    assert out[3][2] == 40.0 and out[4][2] == 10.0, "one record, or a loader that elects: as the election left it"
    assert c.counts["grant_key_instalment_awards"] == 2 and all(c.checks.values())
    assert grant_keys.by_year(c) == ["gk_by_year"] and not c.con.execute("SELECT * FROM gk_by_year").fetchall(), "spellings are not years"


def test_a_folded_grants_blanks_come_from_its_other_record(tmp_path):
    """NAFOSTED's G471809302, served without dates on 15 Dec 2026, K1's second night: its two records tie, and the one without dates won."""
    rows = [(1, "src_e", "ĐTĐL.CN.56.22", "Biotechnology", None, None, None), (1, "src_e", "ĐTĐL.CN-56/22", "Biotechnology, longer", 9.0, "2022-12-26", "2026-11-30"),
            (2, "src_e", "AB-1", "Has its own start", 1.0, "2001-01-01", None), (2, "src_e", "AB1", None, 2.0, "1999-01-01", "2003-01-01"),
            (3, "src_e", "CD-1", "Two numbers", None, None, None), (3, "src_e", "EF-2", "Two numbers", 5.0, "2001-01-01", "2002-01-01"),
            (4, "src_off", "x1:2016:ff", "Not folded", None, None, None), (4, "src_off", "x1:2017:gg", "Not folded", 5.0, "2001-01-01", "2002-01-01")]
    lead = lambda con: con.execute("UPDATE bindings_final SET payload = struct_update(payload, lead_investigator := {'given_name': 'Ann', 'family_name': 'Lee'}) WHERE observation_key = 'k03'")
    c, out = served(tmp_path, rows, [(1, 0), (2, 2), (3, 4), (4, 6)], before=lead)
    assert out[1] == ("ĐTĐL.CN.56.22", "Biotechnology", 9.0, "2022-12-26", "2026-11-30", 2022, 2026), "its dates and amount are back, its title stands"
    assert out[2] == ("AB-1", "Has its own start", 1.0, "2001-01-01", None, 2001, None), "a record with a date of its own keeps its dates as they are"
    assert out[3][2:4] == (None, None) and out[4][2:4] == (None, None), "another number, or a loader that does not fold: nothing is taken"
    assert c.con.execute("SELECT lead_investigator.family_name FROM awards_candidate WHERE id = 2").fetchone() == ("Lee",)
    assert c.counts["grant_key_blanks_filled"] == 2 and c.con.execute("SELECT count(*) FROM awards_candidate").fetchone() == (4,)


def test_a_partial_or_empty_total_is_no_amount(tmp_path):
    rows = [(1, "src_u", "A-100", "One part unknown", 10.0, "2001-01-01", None), (1, "src_u", "A100", "One part unknown", None, "2002-01-01", None),
            (2, "src_u", "B-200", "All taken back", 10.0, "2001-01-01", None), (2, "src_u", "B200", "All taken back", -10.0, "2002-01-01", None),
            (3, "src_u", "C-300", "Two numbers, one award", 10.0, "2001-01-01", None), (3, "src_u", "D-400", "Merged by a curator", 5.0, "2002-01-01", None),
            (4, "src_u", "E-500", "Re-ingested", 10.0, "2001-01-01", None, 1), (4, "src_u", "E-500", "Re-ingested", 10.0, "2001-01-01", None, 0),
            (4, "src_u", "E500", "Re-ingested", 1.0, "2001-01-01", None),
            (5, "src_x", "F-600", "Another source won", 99.0, "2001-01-01", None), (5, "src_u", "F-600", "Copy", 10.0, "2001-01-01", None),
            (5, "src_u", "F600", "Copy", 10.0, "2001-01-01", None),
            (6, "src_u", "G-700", "Taken back in cents", 0.1, "2001-01-01", None), (6, "src_u", "G700", "Taken back in cents", 0.2, "2002-01-01", None),
            (6, "src_u", "G7.00", "Taken back in cents", -0.3, "2003-01-01", None),
            (7, "src_u", "H-800", "No currency on one part", 100.0, "2001-01-01", None, 0, "USD"),
            (7, "src_u", "H800", "No currency on one part", 20.0, "2002-01-01", None, 0, None)]
    c, out = served(tmp_path, rows, [(1, 0), (2, 2), (3, 4), (4, 6), (5, 9), (6, 12), (7, 15)])
    assert out[1][2] is None and out[2][2] is None, "complete totals only; zero or less is no amount"
    assert out[3][:3] == ("C-300", "Two numbers, one award", 10.0) and c.counts["grant_key_instalment_unshared"] == 1, "not one grant key: as elected"
    assert out[4][2] == 11.0, "a second copy of one number is the same money"
    assert out[5][2] == 99.0, "another source's record is shown: its own amount"
    assert out[6][2] is None, "0.1 + 0.2 - 0.3 is nothing, not a rounding remainder"
    assert out[7][2] is None, "a part in an unknown currency can't be added"
    assert c.counts["grant_key_instalment_no_amount"] == 4
    relation, = grant_keys.no_total(c)                                          # the field gate's list: withheld, not lost
    assert {r[0] for r in c.con.execute(f"SELECT stable_id FROM {relation}").fetchall()} == {1, 2, 6, 7}


def test_the_main_records_blanks_and_unknowns(tmp_path):
    """Gemini's review, 16 Dec. None of these is in DOE's or HRSA's rows today."""
    cut = ["src_u,,,,,instalments,,2026-12-10,0,1,test", "src_y,before::,part:2,2015-10-01,,instalments,,2026-12-10,0,1,test"]
    rows = [(1, "src_y", "a1:2024:aa", "Rural health", 10.0, "2023-09-30", None), (1, "src_y", "a1:2025:bb", None, 5.0, "2023-09-30", None),
            (2, "src_u", "B-200", "No currency at all", 10.0, "2017-01-01", None, 0, None), (2, "src_u", "B200", "No currency at all", 20.0, "2017-01-01", None, 0, None),
            (3, "src_y", "c3:2018:cc", "Begun 2001, only a year says so", 7.0, None, None),
            (4, "src_y", "d4:2018:dd", "Cents cut short", 100.004, "2016-01-01", None), (4, "src_y", "d4:2019:ee", "Cents cut short", 100.004, "2016-01-01", None),
            (5, "src_y", "e5:202501:ff", "Not a year", 3.0, "2016-01-01", None),
            (6, "src_u", "F-600", "Two grants on one id", 10.0, "2017-01-01", None), (6, "src_u", "F600", "Two grants on one id", 20.0, "2017-01-01", None)]
    def before(con):
        con.execute("UPDATE bindings_final SET payload = struct_update(payload, start_year := 2001) WHERE observation_key = 'k04'")
        con.execute("INSERT INTO gk_keys VALUES (1, '', 'a1'), (10, '', 'a1'), (6, '', 'f600'), (60, '', 'x999')")
        con.execute("INSERT INTO retirements VALUES (10, 1), (60, 6)")     # tonight 6 takes in a record of X-999; 1 takes in its own number
    c, out = served(tmp_path, rows, [(1, 1), (2, 2), (3, 4), (4, 5), (5, 7), (6, 8)], sources=cut, before=before)
    assert out[1][:3] == ("A1", "Rural health", 15.0), "the newest year has no title: the next one's stands"
    assert out[2][2] is None, "money in no known currency is no total"
    assert out[3][2] is None, "a start known only as a year still says it began before the data"
    assert out[4][2] == 200.0 and c.checks["GRANT_KEY_BY_YEAR_ADDS_UP"] is not False
    assert c.con.execute("SELECT amounts_by_year[1].year FROM gk_by_year WHERE id = 5").fetchone() == (None,), "202501 is no year"
    assert out[6][2] == 10.0, "a record of two grants is never summed"


def test_many_grants_with_two_payments_in_a_year_stop_the_night(tmp_path, monkeypatch):
    """A refreshed HRSA file that keeps the rows HRSA corrected would count those payments twice."""
    rows = [(1, "src_y", "a1:2024:aa", "T", 10.0, "2023-09-30", None), (1, "src_y", "a1:2024:bb", "T", 11.0, "2023-09-30", None)]
    c, out = served(tmp_path, rows, [(1, 0)])
    assert c.counts["grant_key_same_year_awards"] == 1 and out[1][2] == 21.0
    monkeypatch.setattr(grant_keys, "SAME_YEAR_FUSE", 0)
    with pytest.raises(RuntimeError, match="GRANT_KEY_SAME_YEAR_FUSE"):
        served(tmp_path / "again", rows, [(1, 0)])


def test_an_award_on_another_list_of_numbers_is_left_to_it():
    c = RecordingC(config={"grant_keys": {"fold": True}, "alternate_ids": True})
    grant_keys.alternate_ids(c, others=("dev.lab.ngr_s_ft_alternate_ids",))
    assert "AND stable_id NOT IN (SELECT id FROM dev.lab.ngr_s_ft_alternate_ids)" in dict(c.statements)["gk_alternate_ids"]
    assert "grant_keys.alternate_ids(c, others=tuple(lists))" in (ROOT / "lib" / "nih_fold.py").read_text()


def test_yearly_records_show_the_grant_number_the_newest_title_and_each_year(tmp_path):
    """HRSA's A30MC49983 and U43MC09134 (hrsa/CARD.md): two rows of one year are both money; a single-year grant shows its number too."""
    rows = [(1, "src_y", "a30mc49983:2023:aa", "State Capacity Program", 200000.0, "2023-09-30", "2026-09-29"),
            (1, "src_y", "a30mc49983:2024:bb", "State Capacity Program", 200000.0, "2023-09-30", "2027-09-29"),
            (1, "src_y", "a30mc49983:2025:cc", "AIM Capacity (A30)", 248275.0, "2023-09-30", "2027-09-29"),
            (2, "src_y", "u43mc09134:2017:dd", "Flex", 1300031.0, "2008-07-01", "2018-06-30"),
            (2, "src_y", "u43mc09134:2017:ee", "Flex", 250000.0, "2008-07-01", "2018-06-30"),
            (3, "src_y", "h18mc00001:2016:ff", "One year", 5.0, "2016-01-01", "2016-12-31"),
            (4, "src_off", "x1:2016:ff", "Switched off", 5.0, "2016-01-01", "2016-12-31")]
    c, out = served(tmp_path, rows, [(1, 0), (2, 4), (3, 5), (4, 6)])
    assert out[1] == ("A30MC49983", "AIM Capacity (A30)", 648275.0, "2023-09-30", "2027-09-29", 2023, 2027)
    assert out[2][0] == "U43MC09134" and out[2][2] == 1550031.0
    assert out[3][0] == "H18MC00001" and out[4][0] == "x1:2016:ff", "fold 0: nothing changes"
    lists = {i: [(e["year"], e["amount"], e["funder_award_id"]) for e in l] for i, l in c.con.execute("SELECT * FROM gk_by_year").fetchall()}
    assert lists == {1: [(2023, 200000.0, "a30mc49983"), (2024, 200000.0, "a30mc49983"), (2025, 248275.0, "a30mc49983")],
                     2: [(2017, 250000.0, "u43mc09134"), (2017, 1300031.0, "u43mc09134")], 3: [(2016, 5.0, "h18mc00001")]}
    assert c.checks["GRANT_KEY_BY_YEAR_ADDS_UP"] and c.counts["grant_key_by_year_awards"] == 3


def test_a_grant_that_began_before_the_loaders_data_shows_its_years_and_no_total(tmp_path):
    """HRSA's file starts in fiscal 2016 (H49MC00098 began in 2001 and shows 2016 to 2018): no total, as NIH's grants from before its
    data (Rohan 19 Nov). A loader that declares no data_from keeps its sum (USAspending)."""
    src = ["src_u,,,,,instalments,,2026-12-10,0,1,test", "src_y,before::,part:2,2015-10-01,,instalments,,2026-12-10,0,1,test"]
    rows = [(1, "src_y", "h49mc00098:2016:aa", "Healthy Start", 1088400.0, "2001-07-01", "2019-03-31"),
            (1, "src_y", "h49mc00098:2017:bb", "Healthy Start", 1088400.0, "2001-07-01", "2019-03-31"),
            (2, "src_y", "d04rh31785:2018:cc", "Outreach", 200000.0, "2015-10-01", "2021-04-30"),
            (2, "src_y", "d04rh31785:2019:dd", "Outreach", 200000.0, "2015-10-01", "2021-04-30"),
            (3, "src_y", "h80cs00001:2016:ee", "One record, begun earlier", 5.0, "2015-09-30", "2016-12-31"),
            (4, "src_y", "h80cs00002:2016:ff", "No start date", 7.0, None, "2016-12-31"),
            (5, "src_u", "FG02-84ER40163", "DOE", 3.0, "1984-01-01", None), (5, "src_u", "FG0284ER40163", "DOE", 4.0, "1984-01-01", None)]
    c, out = served(tmp_path, rows, [(1, 0), (2, 2), (3, 4), (4, 5), (5, 6)], sources=src)
    assert [out[i][2] for i in (1, 2, 3, 4, 5)] == [None, 400000.0, None, 7.0, 7.0]
    lists = {i: [e["amount"] for e in l] for i, l in c.con.execute("SELECT * FROM gk_by_year").fetchall()}
    assert lists[1] == [1088400.0, 1088400.0] and lists[3] == [5.0], "the years stay"
    relation, = grant_keys.no_total(c)
    assert {r[0] for r in c.con.execute(f"SELECT stable_id FROM {relation}").fetchall()} == {1, 3} and all(c.checks.values())


def test_the_lists_join_nihs_and_an_award_on_two_stops():
    c = RecordingC(config={"grant_keys": {"fold": True}, "alternate_ids": True})
    assert nih_fold.by_year_relation(c) == "dev.lab.ngr_s_gk_by_year", "HRSA's years are listed"
    assert grant_keys.alternate_ids(c) == ["dev.lab.ngr_s_gk_alternate_ids"], "DOE's other spelling stays findable"
    assert "source IN ('usaspending')" in dict(c.statements)["gk_alternate_ids"]
    assert grant_keys.by_year(RecordingC()) == [] and grant_keys.alternate_ids(RecordingC(config={"alternate_ids": True})) == []


def test_hrsa_folds_and_turns_off_with_one_cell(tmp_path):
    for f in ("funder_families.csv", "sharp_funders.json"):
        (tmp_path / "identity").mkdir(exist_ok=True); (tmp_path / "identity" / f).write_text((ROOT / "identity" / f).read_text())
    rows = (ROOT / "identity/grant_keys.csv").read_text().splitlines()
    i = next(i for i, l in enumerate(rows) if l.startswith("hrsa_data_warehouse,"))
    assert ",2026-12-10,0,1," in rows[i], "on since Rohan's yes of 16 Dec 2026"
    c = RecordingC(config={"grant_keys": {"fold": True}})
    assert [(s["source"], s["data_from"]) for s in grant_keys.instalment_sources(c)] == [("usaspending", ""), ("hrsa_data_warehouse", "2015-10-01")]
    grant_keys.project(c)
    q = dict(c.statements)
    assert "split_part(b.award_key,':',2)" in q["gk_instalment_rows"] and nih_fold.by_year_relation(c) == "dev.lab.ngr_s_gk_by_year"
    assert "min(source)<>'hrsa_data_warehouse' OR " + nih_fold.began_in_data("min(coalesce(start_date,CASE WHEN start_year BETWEEN 1900 AND 2100 THEN make_date(CAST(start_year AS INT),1,1) END))", "DATE'2015-10-01'") in q["gk_instalments"]
    rows[i] = rows[i].replace(",2026-12-10,0,1,", ",2026-12-10,0,0,")
    (tmp_path / "identity/grant_keys.csv").write_text("\n".join(rows) + "\n")
    off = RecordingC(config={"grant_keys": {"fold": True}, "package_root": str(tmp_path)})
    assert [s["source"] for s in grant_keys.instalment_sources(off)] == ["usaspending"] and grant_keys.by_year(off) == []


def test_the_fold_night_fits_under_its_fuse_and_a_one_night_undo():
    """HRSA 44,045 + DOE 2,627 redirects: above the default fuse, under the configured one, and under sync's 50,000 un-redirects a night."""
    import json
    fuse = json.loads((ROOT / "config.prod.json").read_text())["grant_keys"]["fold_fuse"]
    assert grant_keys.FOLD_FUSE < 44_045 + 2_627 < fuse and 44_045 + 2_627 < 50_000


def test_off_the_projection_renders_nothing():
    c = RecordingC()
    grant_keys.project(c)
    assert not c.statements
    assert grant_keys.no_total(c) == []
