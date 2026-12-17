"""fwf_ids.py (oxjob #1765): FWF's numbers read by FWF's own guide. Rule 1, a scheme FWF doesn't fund is no FWF number; rule 2,
FWF's spellings fold into FWF's own record through the shell rule; rule 3, the 14 grant DOIs registered without 00 twin FWF's
record. Off unless config fwf_ids. Offline: the data files against the guide, the rendered SQL, and the reader run in DuckDB on
the guide's own examples and the 8 Dec measurement's."""
import csv
import pathlib
import types

import duckdb
import pytest

from test_nih_fold import RecordingC, load

ROOT = pathlib.Path(__file__).resolve().parents[1]
FWF = 4320321181
GD = {"grant_doi": {"bare_funders": [FWF]}}   # as config.prod.json
ON = {**GD, "fwf_ids": {"aliases_on": []}}
DK = {**GD, "fwf_ids": {"aliases_on": ["DK"]}}
fi = load("fi_t", ROOT / "lib" / "fwf_ids.py")


def rows(name):
    return list(csv.DictReader(open(ROOT / "fwf" / name, newline="", encoding="utf-8")))


def build(config):
    mod = load("ba_fi", ROOT / "lib" / "build_awards.py")
    c = RecordingC(extra=("migration_manifest",), config={"package_root": str(ROOT), **config})
    mod.prepare(c); mod.allocate(c); mod.plan(c)
    return [n for n, _ in c.statements], dict(c.statements)


def work(config):
    mod = load("wa_fi", ROOT / "lib" / "work_awards.py")
    return mod.observations_sql(RecordingC(config={"package_root": str(ROOT), **config}), "dev.lab.ngr_s_")


# ---- the data is FWF's guide ----

def test_schemes_are_fwfs_sheet_plus_the_guides_not_fwf_list():
    s = rows("schemes.csv")
    fwf = [r["code"] for r in s if r["status"] == "fwf"]
    assert len(fwf) == 59 and len(set(fwf)) == 59
    assert {"P", "PAT", "I", "J", "M", "F", "FG", "S", "W", "Y", "STA", "Z", "WIT", "DOC", "ESP", "CM", "ZK", "KLI", "KIN"} <= set(fwf)
    assert sorted(r["code"] for r in s if r["status"] == "not_fwf") == ["BAS", "COM", "DL", "IPN", "K", "LAP", "NFG", "OOE", "TST"]
    assert sorted(r["code"] for r in s if r["parts"] == "1") == ["CM", "F", "FG", "S", "ZK"]


def test_suffixes_ids_and_aliases():
    suf = [r["suffix"] for r in rows("suffixes.csv")]
    assert len(suf) == 151 and {"B21", "N", "B", "BBL", "NBL", "ÖBI", "VO", "Z32"} <= set(suf)
    ids = {r["written"]: r["grant"] for r in rows("ids.csv")}
    assert ids.pop("W9") == "W901" and ids.pop("W10") == "W1001" and ids.pop("W11") == "W1101"
    assert len(ids) == 14 and all(g == w + "00" for w, g in ids.items())   # the 14 registered with 00
    al = {(r["word"], r["scheme"]): r["on"] for r in rows("aliases.csv")}
    assert al == {("SFB", "F"): "1", ("START", "Y"): "1", ("START", "STA"): "1", ("DOC.fund", "DOC"): "1", ("ESPRIT", "ESP"): "1",
                  ("DK", "W"): "0"}, "DK stays off until Rohan says yes"
    assert {r["word"] for r in rows("aliases.csv") if r["exact"] == "1"} == {"DK"}, "only DK (not in FWF's guide) reads tier 1 only"
    with pytest.raises(AssertionError):
        fi.Rules(ROOT, ["NOPE"])


# ---- rendering ----

def test_off_renders_as_before():
    names, q = build({})
    assert not [n for n in names if n.startswith("fwf_")]
    assert "fwf AS" not in q["shell_targets"] and "fr.target_id" not in q["shell_targets"]
    assert "10.55776/fg37" not in q["dt_sides"]
    assert "IPN" not in q["raw_observations"] and "IPN" not in work({})


def test_rule1_drops_non_fwf_schemes_for_fwf_only():
    _, q = build(ON)
    clause = f" AND NOT (coalesce(x.funder_id={FWF},false) AND coalesce("
    assert clause in q["raw_observations"] and "'^(BAS|COM|DL|IPN|K|LAP|NFG|OOE|TST)[^A-Z0-9]*[0-9]'" in q["raw_observations"]
    assert f" AND NOT (coalesce(o.source_funder_id={FWF},false) AND coalesce(" in work(ON)



def test_rule1_keeps_a_record_with_no_funder():
    """A NULL funder is not FWF: rule 1 must keep it. 9 Dec: NOT(NULL AND true) is NULL, so the WHERE dropped 163 no-funder
    DataCite records whose keys look like K plus digits (10.82286/k041-b956)."""
    kn = fi.keep_number(types.SimpleNamespace(config={**ON, "package_root": str(ROOT)}), "x.n", "x.f")
    con = duckdb.connect()
    rows = [("k041-b956", None), ("K129065", None), ("kabc-1234", None), ("K129065", FWF), ("P 32903", FWF), ("K129065", 123)]
    got = con.execute(f"SELECT n, f, (TRUE{kn}) kept FROM (VALUES " + ",".join(
        f"('{n}', {'NULL' if f is None else f})" for n, f in rows) + ") x(n, f)").fetchall()
    assert [k for _, _, k in got] == [True, True, True, False, True, True]

def test_rule2_is_the_shell_rules_last_route_with_one_target():
    names, q = build(ON)
    st = q["shell_targets"]
    assert "fwf AS (SELECT s.observation_key,t.n,t.target_id FROM shells s JOIN dev.lab.ngr_s_fwf_targets t" in st
    assert f"WHERE s.funder_id={FWF}" in st
    case = "WHEN coalesce(g.n,0)=0 AND coalesce(h.n,0)=0 AND coalesce(dr.n,0)=0 AND coalesce(fr.n,0)=1 THEN fr.target_id"
    assert case in st and st.index("THEN dr.target_id") < st.index(case), "after generic, sharp and the grant DOI"
    assert "source_rank=1" in q["fwf_own"] and "is_direct" in q["fwf_own"], "targets: FWF's own records only"
    assert names.index("fwf_own") < names.index("fwf_reads") < names.index("fwf_targets") < names.index("shell_targets")
    _, q2 = build({"fwf_ids": {"aliases_on": []}})   # grant_doi off: the case reads without the DOI route
    assert "AND coalesce(h.n,0)=0 AND coalesce(fr.n,0)=1 THEN fr.target_id" in q2["shell_targets"]


def test_rule3_00_dois_are_t_sides_of_doi_twins():
    names, q = build(ON)
    assert "('10.55776/fg37','FG3700')" in q["dt_sides"] and "('10.55776/f81','F8100')" in q["dt_sides"]
    assert names.index("fwf_own") < names.index("dt_sides")


# ---- the reader, in DuckDB ----

OWN = ["F73", "F8100", "F8300", "FG3700", "FG20", "F63", "F79", "F80", "F50", "F47", "F40", "F1002", "F10", "F100500", "W901",
       "W1001", "W1101", "W1238", "W1212", "DOC46", "DOC33", "Y463", "Y101", "STA101", "STA32", "ESP208", "ESP54", "P32903", "I4688",
       "P33338", "P33568", "P36125", "P26968", "J3723", "I1035", "CM11", "CM3", "S114", "S100", "I20", "P12345", "KLI357", "COE1", "F55",
       "Y1238", "F12", "F8", "F25", "F35", "F15", "F1", "F9", "F19", "F20"]


def read(numbers, config=ON):
    r = fi.Rules(ROOT, config["fwf_ids"].get("aliases_on", ()))
    con = duckdb.connect()
    con.execute("CREATE TABLE keys(award_key VARCHAR)")
    con.executemany("INSERT INTO keys VALUES (?)", [[n.lower()] for n in numbers])
    con.execute("CREATE TABLE own(stable_id BIGINT, fid VARCHAR)")
    con.executemany("INSERT INTO own VALUES (?, ?)", [[i + 1, f] for i, f in enumerate(OWN)])
    con.execute(f"CREATE TABLE reads AS {fi.reads_sql('SELECT award_key FROM keys', r)}")
    got = {k: (n, t) for k, n, t in con.execute(f"SELECT award_key, n, target_id FROM ({fi.targets_sql('reads', 'own')})").fetchall()}
    return {n: (OWN[got[n.lower()][1] - 1] if got[n.lower()][0] == 1 else "AMBIGUOUS") if n.lower() in got else None for n in numbers}


GUIDE = [  # the guide's own examples
    ("F7302", "F73"), ("FG37", "FG3700"), ("F8108", "F8100"), ("W9", "W901"), ("W10", "W1001"), ("W11", "W1101"),
    ("DOC46-B21", "DOC46"), ("10.55776/DOC46-B21", "DOC46"), ("10.55776/F8100", "F8100"), ("F81", "F8100"), ("F1005", "F100500")]
MEASURED = [  # 8 Dec served copies, by class (SIZE-RECALL.md)
    ("P32903-B", "P32903"), ("I 4688-G", "I4688"), ("P33338N", "P33338"), ("10.55776/P 33568‐N", "P33568"),
    ("I 1035N23", "I1035"), ("FWF-P-36125", "P36125"), ("No. P 26968", "P26968"), ("FWF: J‐3723", "J3723"),
    ("Austrian Science Fund (FWF) P 12345-B21.", "P12345"), ("10.55776/COE 1", "COE1"), ("FWF‐KLI 357", "KLI357"),
    ("SFB F63", "F63"), ("SFB-79", "F79"), ("SFB 8004", "F80"), ("SFB F50-06", "F50"), ("FWF-SFB 4706", "F47"), ("(SFB) F55", "F55"),
    ("F-4018-N23", "F40"), ("F81-08", "F8100"), ("S11404-N23", "S114"), ("S-10007-B07", "S100"),
    ("CM1105", "CM11"), ("CM 300-G", "CM3"), ("FG-2000", "FG20"), ("FG3702", "FG3700"),
    ("START Y463", "Y463"), ("START Y-1238", "Y1238"), ("START 32", "STA32"), ("ESPRIT 208", "ESP208"), ("ESPRIT-54", "ESP54"),
    ("doc.funds46", "DOC46"), ("doc.fund DOC33", "DOC33"), ("FWF/W9", "W901")]


@pytest.mark.parametrize("number,grant", GUIDE + MEASURED)
def test_reader_folds_fwfs_spellings(number, grant):
    assert read([number])[number] == grant


@pytest.mark.parametrize("number,grant", [
    ("F1002", "F1002"),          # the id as written wins over its main id F10 (tier 1 before tier 3)
    ("F8100", "F8100"), ("FG3700", "FG3700"),
    ("START 101", "AMBIGUOUS"),  # Y101 and STA101 both FWF's: no fold
    ("I2096", None),             # I has no parts: not I20
    ("P 12345-01", None),        # P has no parts
    ("P 12345-XYZ", None),       # not one of FWF's suffixes
    ("F 6826", None),            # part 26 is past 25
    ("KLIF 541", None), ("NFN S117", None), ("ERC 716117", None), ("DMS 1305858", None), ("12345", None), ("P 12345, P 54321", None),
    ("K129065", None), ("IPN 57-B22", None), ("LAP374", None),
    # DFG's range: merged into F12 and F8 on 10 Dec (oxjob #1765). With FWF's F, or above 1999, the same digits are FWF's
    ("SFB 1225", None), ("SFB 824", None), ("SFB 01225", None), ("FWF-SFB 1225", None), ("sfb-1225-B09", None),
    ("SFB F1225", "F12"), ("SFB F824", "F8"), ("F1225", "F12"), ("SFB 35-10", "F35"), ("SFB 2500", "F25"),
])
def test_reader_is_strict(number, grant):
    assert read([number])[number] == grant


def reads(numbers):
    con = duckdb.connect()
    con.execute("CREATE TABLE keys AS SELECT * FROM (VALUES " + ",".join(f"('{n.lower()}')" for n in numbers) + ") v(award_key)")
    return {k for k, in con.execute(f"SELECT DISTINCT award_key FROM ({fi.reads_sql('SELECT award_key FROM keys', fi.Rules(ROOT, ON['fwf_ids'].get('aliases_on', ())))})").fetchall()}


def test_an_sfb_in_dfgs_range_gives_no_reading_at_all():
    # both ends of 100-1999, and the same digits split: the reader joins a two-digit end part ('SFB 12 25' is 1225)
    dfg = ["SFB 100", "SFB 119", "SFB 824", "SFB 925", "SFB 999", "SFB 1000", "SFB 1225", "SFB 1499", "SFB 1500", "SFB 1525", "SFB 1925", "SFB 1999",
           "SFB 12 25", "SFB 12\u200925", "SFB 8 24", "SFB 12-25", "SFB 1 225", "SFB 015 25", "SFB 1225 12", "SFB 12/25",
           "SFB 8/24", "SFB 12.25"]
    assert reads(dfg) == set()
    fwf = ["SFB 99", "SFB 2000", "SFB 2015", "SFB F1525", "SFB F15 25", "F1525", "SFB 35-10", "SFB 70 08", "SFB 061-04"]
    assert reads(fwf) == {n.lower() for n in fwf}


def test_dk_only_when_its_row_is_turned_on():
    assert read(["DK W1205", "DK 1238", "DK-W1212", "Project DK9", "DK W11"]) == dict.fromkeys(
        ["DK W1205", "DK 1238", "DK-W1212", "Project DK9", "DK W11"])
    # DK reads FWF's W id as written only (tier 1), never a named id: the 9 Dec census held out exactly these two
    # ('Project DK9' is sub-project 9 of W1214, not W9 = W901). Plain W9/W11 still read as the guide's named ids.
    assert read(["DK 1238", "DK-W1212", "FWF DK W 1238-N23", "Project DK9", "DK W11", "W9", "FWF/W9", "W11"], DK) == {
        "DK 1238": "W1238", "DK-W1212": "W1212", "FWF DK W 1238-N23": "W1238", "Project DK9": None, "DK W11": None,
        "W9": "W901", "FWF/W9": "W901", "W11": "W1101"}


def test_exact_flag_renders_only_with_an_exact_alias_on():
    on, dk = (fi.Rules(ROOT, c["fwf_ids"]["aliases_on"]) for c in (ON, DK))
    assert "exact" not in fi.reads_sql("SELECT award_key FROM keys", on)   # DK off: the reader renders as before the column
    assert fi.reads_sql("SELECT award_key FROM keys", dk).count("exact=0") == 3   # tiers 2, 3 and 4


@pytest.mark.parametrize("number,out", [
    ("IPN 57-B22", True), ("IPN95-B30", True), ("K129065", True), ("K 124544", True), ("K-134567", True), ("K99/R00 AA025408", True),
    ("K3-F-744/005-2019", True), ("LAP374", True), ("LAP 8610-N", True), ("project number LAP 8610-N", True),
    ("10.55776/TST2378624", True), ("FWF BAS 12", True), ("COM 3", True), ("DL 7", True), ("NFG 1", True), ("OOE 22", True),
    ("KLI 357", False), ("KIN 12", False), ("KLP 3", False), ("P 12345", False), ("COMET K1", False), ("COE 1", False),
    ("DLR 5", False), ("K", False), ("NFN S117", False), ("TAI 12", False), ("TCS 3", False), ("L 1234", False), ("D 12", False)])
def test_rule1_reads_only_the_guides_schemes(number, out):
    r = fi.Rules(ROOT)
    assert duckdb.sql(f"SELECT {fi.not_fwf_sql(repr(number), r)}").fetchall()[0][0] is out
