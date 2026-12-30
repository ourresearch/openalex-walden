"""grant_doi.py's wider rules (oxjob #3124): rule 1 folds a placeholder into the one grant carrying its DOI in its own record or
its registration, whatever funder the paper filed it under, behind the guard; rule 2 drops a bare prefix in any dress and a grant
DOI cut short. Off unless config grant_doi.registered / grant_doi.fragments. Offline: the rendered SQL, then the build's own
statements run on DuckDB (via sqlglot) over a small night with one case per guard reason."""
import pathlib
import types

import pytest

from test_nih_fold import RecordingC, load

ROOT = pathlib.Path(__file__).resolve().parents[1]
gd = load("gd_reg", ROOT / "lib" / "grant_doi.py")
PROD = {"grant_doi": {"bare_funders": "all", "not_a_grant": "all"},
        "number_twins": {"prefixes": "openalex.funders.funder_grant_doi_prefixes"}}
WIDE = {"grant_doi": {"bare_funders": "all", "not_a_grant": "all", "registered": True, "fragments": True},
        "number_twins": {"prefixes": "openalex.funders.funder_grant_doi_prefixes"}}
R = "dev.lab.ngr_s_"


def build(config):
    mod = load("ba_reg", ROOT / "lib" / "build_awards.py")
    c = RecordingC(extra=("migration_manifest",), config=config)
    mod.prepare(c); mod.allocate(c); mod.plan(c)
    return [n for n, _ in c.statements], dict(c.statements), c


def work(config):
    mod = load("wa_reg", ROOT / "lib" / "work_awards.py")
    return mod.observations_sql(RecordingC(config=config), R)


def duck():
    duckdb = pytest.importorskip("duckdb")
    sqlglot = pytest.importorskip("sqlglot")
    db = duckdb.connect()
    db.execute("ATTACH ':memory:' AS dev"); db.execute("CREATE SCHEMA dev.lab")
    return db, lambda q: sqlglot.transpile(q, read="spark", write="duckdb")[0]


# ---- off: every statement as before -------------------------------------------------------------------------------------------

def test_off_renders_as_before():
    names, q, _ = build(PROD)
    assert not [n for n in names if n.startswith("gd_") and n != "gd_own_dois"]
    assert "GD_ROUTE_FUSE" not in names and "gd_route_pairs" not in q["RETIREMENT_SAME_FUNDER"]
    assert "JOIN dev.lab.ngr_s_gd_own_dois d ON s.funder_id=d.funder_id" in q["shell_targets"], "old rule 1: same funder, own record"
    assert "gd_fragments" not in q["raw_observations"] and "gd_fragments" not in work(PROD)


def test_each_key_alone():
    reg = {**PROD, "grant_doi": {**PROD["grant_doi"], "registered": True}}
    names, q, _ = build(reg)
    assert "gd_targets" in names and "gd_fragments" not in names and "gd_fragments" not in q["raw_observations"]
    frag = {**PROD, "grant_doi": {**PROD["grant_doi"], "fragments": True}}
    names, q, _ = build(frag)
    assert "gd_fragments" in names and "gd_targets" not in names and "gd_own_dois" in names
    assert f"LEFT JOIN {R}gd_fragments gdf ON gdf.f=" in q["raw_observations"] and f"LEFT JOIN {R}gd_fragments gdf ON gdf.f=" in work(frag)


def test_wide_wiring_order_and_gates():
    names, q, _ = build(WIDE)
    order = ["gd_fragments", "raw_observations", "gd_carriers", "gd_best", "gd_prefix_owners", "gd_targets", "gd_shell_dois",
             "gd_route_dois", "shell_targets", "retirements_rule_proposed", "retirements_rule", "gd_route_pairs", "GD_ROUTE_FUSE",
             "RETIREMENT_SAME_FUNDER"]
    assert [names.index(n) for n in order] == sorted(names.index(n) for n in order)
    assert f"JOIN {R}gd_targets t ON t.doi=x.doi AND t.hold IS NULL" in q["shell_targets"]
    assert "s.funder_id=d.funder_id AND" not in q["shell_targets"].split("doi AS")[1].split("SELECT s.observation_key,s.stable_id")[0], \
        "the DOI decides, not the paper's funder"
    assert f"NOT EXISTS (SELECT 1 FROM {R}gd_route_pairs n WHERE n.old_id=t.old_id" in q["RETIREMENT_SAME_FUNDER"]
    assert "HAVING n>10000" in q["GD_ROUTE_FUSE"]
    _, q, _ = build({**WIDE, "grant_doi": {**WIDE["grant_doi"], "route_fuse": 7}})
    assert "HAVING n>7" in q["GD_ROUTE_FUSE"]


# ---- the number read leniently --------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("number,doi,despaced", [
    ("[10.47379/LS20065]", "10.47379/ls20065", "10.47379/ls20065"),
    ("10.47379/VRG19008]", "10.47379/vrg19008", "10.47379/vrg19008"),
    ("10.46540/4260‐00050B", "10.46540/4260-00050b", "10.46540/4260-00050b"),
    ("10.55776&#x5c;&#x2f;coe12", "10.55776/coe12", "10.55776/coe12"),
    ("10.54499/uidb/ 04674/2020", "10.54499/uidb/", "10.54499/uidb/04674/2020"),
    ("10 . 55776/P34609", None, "10.55776/p34609"),
    ("Grant-DOI 10.55776/P36672.", "10.55776/p36672", "10.55776/p36672"),
    ("grants 10.55776/P36812 and 10.55776/P25703", None, None),
    ("https://doi.org/10.55776/COE12,https://doi.org/10.55776/P36413", None, None),
    ("P 36672", None, None),
    ("10 . 55776/P35087; 10.55776/P35088", None, None),
    ("2010.55776/P36672; 10 . 55776/P33333", None, None),   # the glued one reads, the spaced one is counted (GPT review, 15 Dec)
    ("2010.55776/P36672; 10.55776/ P33333", None, None),     # Codex, 16 Dec: a space after the second's slash, so only the first reads
    ("2010.55776/P36672; 3010.55776/ P33333", None, None), ("10.55776/P36672; 2010.55776/ P33333", None, None),
    # with the spaces out these glue into one string, which is no grant's DOI, so it folds nothing
    ("2010.55776/P36672 and 10.55 776/P33333", None, "10.55776/p36672and10.55776/p33333"),
    ("10.55776/P36672 (2010 . 55776/P33333)", None, "10.55776/p36672(2010.55776/p33333"),
    ("10.55776/ P36672; 2010.55776/P33333", None, None),
    ("2010.55776/COE1 2; 10.55776/COE1 4", None, None), ("2010.55776/COE1; 1 0.55776/COE1", None, None),   # Codex, again: one DOI read twice
    ("10.55776/P36672; 10.55\u00a0776/P33333", None, None), ("10\u202f.55776/P36672; 10.55\u202f776/P33333", None, None),   # spaces \\s misses
    ("10.55776/P36672; 10.55776\\/P33333", None, None), ("10.55776/P36672; 10.55776&#47;P33333", None, None),   # slashes of other kinds
    ("10.55776/P36672; 10&#46;55776/P33333", None, None), ("10.55776/P36672; １０．５５７７６/P33333", None, None),
    ("10.55776/P36672, 10.55776 P33333", None, None),        # no slash at all
    ("10.55776/P36672; 10.55\\u202f776/P33333", None, None), ("10.55776/P36672; 10%2E55776%2FP33333", None, None),   # escapes spelled out
    ("10.55776/P36672; 10.&nbsp;55776/P33333", None, None), ("10.55776/P36672; 10·55776/P33333", None, None),
    ("ryc2022\\u2013035684/aei/10.13039/501100011033", "10.13039/501100011033", "10.13039/501100011033"),   # one DOI beside an escape
    ("10.55776/TCS128 and 0.55776/T1157", None, "10.55776/tcs128and0.55776/t1157"),   # W4417429451: the second lost its 1 (glued: no grant's)
    ("10.55776/P36672; 10.55 &nbsp;776/P33333", None, None), ("10.55776/P36672; 10.55\\n776/P33333", None, None),
    ("DOI: 10.54499/JPND/0001/2022; JPND/0002/2022", "10.54499/jpnd/0001/2022", "10.54499/jpnd/0001/2022"),   # W4412579048: the DOI's own grant
    ("369777 https://doi.org/10.69777/369777", "10.69777/369777", "10.69777/369777"),   # the grant's number holds the prefix's digits
    ("doi: 10.54499/\u202a2023.07458.ceecind/cp2842/ct0002", "10.54499/2023.07458.ceecind/cp2842/ct0002", "10.54499/2023.07458.ceecind/cp2842/ct0002"),
    ("10.54499/la/p/0121/2020\u00a0", "10.54499/la/p/0121/2020", "10.54499/la/p/0121/2020"),   # W4408161615
    ("https://doi.org/10.82133/C42F\\u2010K220", "10.82133/c42f-k220", "10.82133/c42f-k220"),   # W7204274417
    ("10.82133&#x5c;&#x2f;c42f&#x5c;u2010k220", "10.82133/c42f-k220", "10.82133/c42f-k220"),
    ("10.55776\\/COE12", "10.55776/coe12", "10.55776/coe12"),
    ("10.82133%5C%2Fc42f%5Cu2010k220", "10.82133/c42f-k220", "10.82133/c42f-k220"),
    ("https://doi.org/10.82133/C42F%E2%80%90K220", "10.82133/c42f-k220", "10.82133/c42f-k220"),
    ("https://doi.org/10.82133/C42F&#8211;K220", "10.82133/c42f-k220", "10.82133/c42f-k220"),
    ("10.54499%2FUIDB%2F04674%2F2020", "10.54499/uidb/04674/2020", "10.54499/uidb/04674/2020"),
    ("PTDC/BIA-CEL/3594/2020 \\u2014DOI 10.54499/PTDC/BIA-CEL/3594/2020", "10.54499/ptdc/bia-cel/3594/2020", "10.54499/ptdc/bia-cel/3594/2020"),   # W7130412093
    ("10.55776/12; 10.55776/13", None, None), ("10.1234/12 10.1234/13", None, None),
    ("10. 10.55776/P36672 2023/24", "10.55776/p36672", "10.55776/p366722023/24"),   # one DOI after a stray '10.'
    ("UIDB/50006/2020 DOI 10.54499/UIDB/50006/2020", "10.54499/uidb/50006/2020", "10.54499/uidb/50006/2020"),
    ("10.55776/P36672, 10.55776/P36672", None, None),        # one grant twice: two starts, held as before
    ("2010.55776/P36672", "10.55776/p36672", "10.55776/p36672"),
    ("F83 10.55776/F8300", "10.55776/f8300", "10.55776/f8300"),   # with the spaces out the DOI follows a digit
    ("1 0.37807/GBMF9206", None, "10.37807/gbmf9206"),
    ("10.46936/10.25585/60008299", "10.46936/10.25585/60008299", "10.46936/10.25585/60008299"),
    ("https://doi.org/10.46936/10.25585/60008299", "10.46936/10.25585/60008299", "10.46936/10.25585/60008299"),
    ("10.46936/cpbl.proj.2010.2166/60002889", "10.46936/cpbl.proj.2010.2166/60002889", "10.46936/cpbl.proj.2010.2166/60002889"),
    ("10.55 776/P35087; 10.55776/P35088", None, None)])
def test_lenient_doi_in_a_number(number, doi, despaced):
    db, tr = duck()
    db.execute("CREATE OR REPLACE TABLE one_number (k STRING)"); db.execute("INSERT INTO one_number VALUES (?)", [number])
    got = db.execute(tr(f"SELECT {gd.in_number_lenient('k')}, {gd.in_number_lenient('k', True)} FROM one_number")).fetchall()[0]
    assert got == (doi, despaced)


def test_lenient_reading_off_is_old_rule_1():
    """With grant_doi.registered off, rule 1 reads the number as before (brackets and Unicode hyphens kept)."""
    assert gd.in_number("k") == gd.IN_NUMBER.format(k="k") and "translate" not in gd.in_number("k")


# ---- wider rule 1 on DuckDB --------------------------------------------------------------------------------------------------

FRQ, FRQSC, FCT, UNIT, DOE, JGI, FWF, X, EC, ERC, DFF, AUS, JGI_OLD = range(1, 14)
COUNTRY = {FRQ: 'CA', FRQSC: 'CA', FCT: 'PT', UNIT: 'PT', DOE: 'US', JGI: 'US', FWF: 'AT', X: None, EC: 'BE', ERC: 'BE', DFF: 'DK', AUS: 'AU',
           JGI_OLD: 'AU'}   # JGI_OLD: merged into JGI; its own row's country is not the one compared
CANON = {i: i for i in range(1, 13)} | {JGI_OLD: JGI}   # 99, a registration's funder, maps to none
# grant id, source rank, DOI carried (None: the record carries none), plan funder[, the record's own funder if not the plan's]
BINDINGS = [
    (101, 2, "https://doi.org/10.69777/341529", FRQ),                 # FRQ: registration only
    (102, 1, None, FCT), (102, 2, "10.54499/UIDB/04674/2020", FCT),  # FCT: own feed (no DOI) + its Crossref twin
    (103, 1, "10.46936/10.25585/60008299", DOE),                      # OSTI's own record ...
    (104, 2, "10.46936/10.25585/60008299", DOE),                      # ... and the Crossref record holding two facilities' DOIs
    (104, 2, "10.46936/cpbl.proj.2001.2166/60002889", DOE),
    (105, 2, "10.52926/a1", X), (105, 2, "10.52926/a2", X),           # a merged Crossref record, alone: OTHER_DOI
    (106, 2, "10.82286/x1", None),                                    # no funder
    (107, 1, "10.55776/P36672", FWF),                                 # own feed only, prefix table names FWF
    (108, 1, "10.99999/q1", X),                                       # own feed only, prefix unknown: NOT_REGISTRANT
    (109, 3, "10.55776/P99999", FWF),                                 # an aggregator's copy only
    (110, 2, "10.69777/777", FRQ),                                    # a manifest loser tonight
    (111, 2, "10.3030/101", EC), (112, 2, "10.3030/101", ERC),        # two registrations, no own record: SHARED
    (113, 1, "10.3030/202", ERC), (114, 2, "10.3030/202", EC),        # own record, its registration names another funder
    (115, 1, "10.55776/P11111", FWF), (116, 2, "10.55776/p11111", FWF),  # own record + its not yet folded registration
    (117, 2, "10.46540/4260-00050B", DFF),
    (118, 1, "10.55776/COE12", FWF), (140, 1, "10.55776/COE1", FWF), (141, 1, "10.55776/COE3", FWF), (142, 1, "10.55776/COE345", FWF),
    (143, 1, "10.54499/CEECINST/00002/2021", FCT), (143, 2, "10.54499/ceecinst/00002/2021", FCT),
    (144, 1, "10.54499/CEECINST/00002/2021/CP2788/CT0004", FCT), (144, 2, "10.54499/ceecinst/00002/2021/cp2788/ct0004", FCT),
    (145, 1, "10.54499/2022.00128", FCT), (145, 2, "10.54499/2022.00128", FCT),
    (147, 1, "10.54499/2022.00128-X.VRE", FCT), (147, 2, "10.54499/2022.00128-x.vre", FCT),
    (146, 1, "10.54499/2022.00128.CEECIND/CP1735/CT0019", FCT), (146, 2, "10.54499/2022.00128.ceecind/cp1735/ct0019", FCT),
    (119, 1, "10.55776/ZZ1", FWF), (119, 2, "10.55776/zz1", FWF, DFF),  # its registration names DFF: the registration decides
    (120, 2, "10.82133/c42f-k220", DOE),                              # a DataCite record only: its funder is our reading
    (121, 2, "10.46936/dc1", DOE),                                    # a DataCite record whose prefix the table gives to DOE
    (122, 1, "10.55776/P22222", FWF), (122, 2, "10.55776/p22222", FWF, 99),  # its registration names a funder we can't map
    (123, 1, "10.55776/P33333", FWF),
    (125, 2, "10.99998/np1", DOE),                                    # a rank-2 record with no provenance: states no funder
    (126, 1, "10.46936/k2/a", DOE), (126, 2, "10.46936/k2/a", DOE),   # OSTI's grant with a Crossref copy folded into it (K2) ...
    (126, 2, "10.46936/k2/b", DOE), (127, 1, "10.46936/k2/b", DOE),   # ... whose second DOI is another OSTI grant's: both pass
    (128, 1, "10.46936/k2/c", DOE), (128, 2, "10.46936/k2/d", DOE),   # the second DOI is nobody else's: both stay held
]
DATACITE = {120, 121}   # bindings with provenance 'datacite'; NOPROV with none; the rest 'crossref_work'
NOPROV = {125}
# observation, shell id, paper's funder, number, expected target (None: no DOI-route proposal)
SHELLS = [
    ("o1", 201, FRQSC, "https://doi.org/10.69777/341529", 101),
    ("o2", 202, UNIT, "10.54499/uidb/ 04674/2020", 102),
    ("o3", 203, JGI, "10.46936/10.25585/60008299", 103),
    ("o4", 204, X, "10.52926/a1", None),
    ("o5", 205, X, "10.82286/x1", None),
    ("o6", 206, FWF, "[10.55776/P36672]", 107),
    ("o7", 207, X, "10.99999/q1", None),
    ("o8", 208, FWF, "10.55776/p99999", None),
    ("o9", 209, FRQ, "10.69777/777", None),
    ("o10", 210, EC, "10.3030/101", None),
    ("o11", 211, ERC, "10.3030/202", None),
    ("o12", 212, FWF, "10.55776/P11111", 115),
    ("o13", 213, X, "grants 10.55776/P36672 and 10.55776/P11111", None),
    ("o14", 214, DFF, "10.46540/4260‐00050B", 117),
    ("o15", 215, FWF, "10.55776&#x5c;&#x2f;coe12", 118),
    ("o16", 216, FWF, "10.55776/ZZ1", None),
    ("o17", 217, AUS, "10.46936/10.25585/60008299", None),   # FUNDER_COUNTRY: an Australian paper, a US grant
    ("o18", 218, JGI, "10.82133/c42f-k220", None),           # FUNDER_UNCONFIRMED: cross-funder, the grant's funder only ours
    ("o19", 219, DOE, "10.82133/c42f-k220", 120),            # the same funder: no more than the guard
    ("o20", 220, JGI, "10.46936/dc1", 121),                  # cross-funder, the prefix table confirms DOE
    ("o21", 221, JGI_OLD, "10.46936/10.25585/60008299", 103),  # the paper's funder is canonical (JGI, US) before the country check
    ("o22", 222, FWF, "10.55776/P22222", None),              # NOT_REGISTRANT: a registration naming an unknown funder disagrees
    ("o23", 223, FWF, "10 . 55776/P35087; 10.55776/P33333", None),  # two DOIs, one spaced: no fold
    ("o27", 227, FWF, "2010.55776/P36672; 10.55776/ P33333", None),  # two DOIs, the first glued, the second cut by a space: no fold
    ("o29", 229, FWF, "2010.55776/COE12; 10.55776/COE12 4", None),  # the same DOI read twice, the second cut by a space: no fold
    ("o31", 231, FWF, "10.55776/COE1 2", None),              # COE1 as written, COE12 with the spaces out, both grants: no fold
    ("o34", 234, FWF, "10.55776/COE1 2 (COE12)", None), ("o35", 235, FWF, "10.55776/COE1 2\u00a0", None),   # the same, with more text after it
    ("o36", 236, FWF, "10.55776/COE3 4 5", None),            # COE34 is no grant, COE345 is: no fold
    ("o37", 237, FWF, "10.55776/COE1 2. (COE12)", None), ("o38", 238, FWF, "10.55776/COE1 2-N", None),   # Codex: other text after it
    ("o39", 239, FCT, "10.54499/CEECINST/00002/2021 /CP2788/CT0004 (FCT)", None),   # split at a slash
    ("o40", 240, FCT, "10.54499/2022.00128. CEECIND/CP1735/CT0019", None),   # split after a dot
    ("o41", 241, FCT, "10.54499/CEECINST/00002/2021 (FCT)", 143), ("o42", 242, FWF, "10.55776/COE12\u00a0", 118),
    ("o43", 243, FWF, "10.55776/COE12 and https://doi.org/55776/P33333", None),   # the second DOI lost its whole '10.'
    ("o44", 244, FCT, "10.54499/2022.00128 \\u2010X.VRE", None), ("o45", 245, FWF, "10.55776/COE1 &nbsp;2", None),   # split, and what follows is escaped
    ("o46", 246, FCT, "10.54499%2F2022.00128 %E2%80%90X.VRE", None), ("o47", 247, FCT, "10.54499/2022.00128 &#x2D;X.VRE", None),
    ("o48", 248, FCT, "10.54499/2022.00128 (-) X/VRE", None),   # however the gap is written
    ("o49", 249, FCT, "10.54499&#x5c;&#x2f;2022.00128 &#x5c;u2010X.VRE", None),   # escaped twice
    ("o50", 250, FCT, "10.54499/2022.00128 (2022.00128.CEECIND/CP1735/CT0019)", None),   # the longer one named by its number
    ("o51", 251, FWF, "10.55776/COE1%26%238203%3B2", None), ("o52", 252, FWF, "10.55776/COE1 ２", None),   # escaped in a way nothing decodes; a full-width 2
    ("o53", 253, FWF, "https%3A%2F%2Fdoi.org%2F10.55776%2FCOE12", 118),   # COE12 starts no longer DOI: read
    ("o54", 254, FWF, "10.55776/CO E1,2", None), ("o55", 255, FWF, "10.55776/COE 1 2", 118), ("o56", 256, FWF, "10.55776/COE 1&#8203;2", 118),   # the same with the spaces out
    ("o32", 232, FWF, "10.55776/COE1 3", 140),               # COE13 is no grant: COE1
    ("o33", 233, FWF, "10.55776/COE12 and 0.55776/P33333", None),  # the second DOI lost its 1: no fold
    ("o30", 230, FWF, "10.55776/P36672; 10.55\u00a0776/P33333", None),  # the second's prefix holds a no-break space: no fold
    ("o28", 228, FWF, "2010.55776/P36672 and 10.55 776/P33333", None),  # the same, read as one long string: no grant's DOI, no fold
    ("o24", 224, JGI, "10.46936/10.25585/60008299", 103),    # one placeholder, two papers: this one passes,
    ("o25", 224, AUS, "10.46936/10.25585/60008299", None),   # this one is held (FUNDER_COUNTRY): the placeholder stays, not exempt
    ("o26", 226, JGI, "10.99998/np1", None),                 # FUNDER_UNCONFIRMED: cross-funder, no record states DOE
]
HOLDS = {"10.46936/k2/c": "OTHER_DOI", "10.46936/k2/d": "OTHER_DOI", "10.52926/a1": "OTHER_DOI", "10.52926/a2": "OTHER_DOI", "10.82286/x1": "NO_FUNDER", "10.99999/q1": "NOT_REGISTRANT",
         "10.55776/p99999": "COPY_ONLY", "10.69777/777": "TARGET_MANIFEST", "10.3030/101": "SHARED", "10.3030/202": "NOT_REGISTRANT",
         "10.46936/cpbl.proj.2001.2166/60002889": "OTHER_DOI", "10.55776/zz1": "NOT_REGISTRANT", "10.55776/p22222": "NOT_REGISTRANT"}


class Night:
    STATEMENTS = ("gd_carriers", "gd_best", "gd_prefix_owners", "gd_targets", "gd_shell_dois", "gd_longer_dois", "gd_split_dois", "gd_route_dois", "shell_targets",
                  "retirements_rule_proposed", "gd_route_pairs")

    def __init__(self, config=WIDE, date_held=()):
        self.date_held = date_held
        self.db, self.tr = duck()
        db = self.db
        db.execute(f"CREATE TABLE {R}bindings AS SELECT stable_id,source_rank,source_funder_id,{{'doi': doi, 'provenance': prov}} payload"
                   " FROM (VALUES "
                   + ",".join(f"({b[0]},{b[1]},{b[4] if len(b) > 4 else b[3] or 'NULL'},{repr(b[2]) if b[2] else 'NULL'},"
                              + ("NULL)" if b[0] in NOPROV else f"'{'datacite' if b[0] in DATACITE else 'crossref_work'}')") for b in BINDINGS)
                   + ") v(stable_id,source_rank,source_funder_id,doi,prov)")
        plan = {b[0]: b[3] for b in BINDINGS} | {s: f for _, s, f, _, _ in SHELLS} | {299: X}
        db.execute(f"CREATE TABLE {R}ownership_plan (stable_id BIGINT,funder_id BIGINT,entity_kind VARCHAR)")
        db.executemany(f"INSERT INTO {R}ownership_plan VALUES (?,?,?)", [(k, v, "DIRECT" if k < 200 else "SHELL") for k, v in plan.items()])
        db.execute(f"CREATE TABLE {R}funder_canon (funder_id BIGINT,canonical_funder_id BIGINT)")
        db.executemany(f"INSERT INTO {R}funder_canon VALUES (?,?)", list(CANON.items()))
        db.execute("CREATE TABLE funders_v (funder_id BIGINT,country_code VARCHAR)")
        db.executemany("INSERT INTO funders_v VALUES (?,?)", list(COUNTRY.items()))
        db.execute("CREATE TABLE gd_grant_doi_prefixes_v AS SELECT * FROM (VALUES ('10.55776',7),('10.46936',5)) v(prefix,funder_id)")
        db.execute("CREATE TABLE migration_manifest_v AS SELECT 110 loser_id,101 target_id,'X' evidence_class")
        db.execute(f"CREATE TABLE {R}resolved_observations (observation_key VARCHAR,stable_id BIGINT,funder_id BIGINT,nk VARCHAR,"
                   "sk VARCHAR,is_direct BOOLEAN,award_key VARCHAR)")
        db.executemany(f"INSERT INTO {R}resolved_observations VALUES (?,?,?,?,?,false,?)",
                       [(o, s, f, "".join(ch for ch in n.lower() if ch.isalnum()), None, n.lower()) for o, s, f, n, _ in SHELLS])
        db.executemany(f"INSERT INTO {R}resolved_observations VALUES (?,?,?,?,NULL,true,?)",
                       [(f"d{b[0]}{b[1]}", b[0], b[3], f"n{b[0]}", f"n{b[0]}") for b in BINDINGS])
        db.execute(f"CREATE TABLE {R}entities_allocated AS SELECT stable_id,entity_kind,'ACTIVE' status FROM {R}ownership_plan")
        _, self.q, self.c = build(config)
        for name in self.STATEMENTS:
            if name == "gd_route_pairs":   # the date guard's output; its inputs (papers' dates) are not in this harness: none held
                db.execute(f"CREATE OR REPLACE TABLE {R}retirements_rule AS SELECT old_id,canonical_id FROM {R}retirements_rule_proposed"
                           + (f" WHERE old_id NOT IN ({','.join(map(str, self.date_held))})" if self.date_held else ""))
            db.execute(f"CREATE OR REPLACE TABLE {R}{name} AS " + self.tr(self.q[name]))

    def rows(self, sql):
        return self.db.execute(sql).fetchall()


def test_route_proposes_the_one_grant_the_guard_passes():
    n = Night()
    got = dict(n.rows(f"SELECT observation_key,proposed_target FROM {R}shell_targets"))
    assert got == {o: t for o, _, _, _, t in SHELLS}


def test_guard_reasons():
    n = Night()
    holds = dict(n.rows(f"SELECT doi,hold FROM {R}gd_targets WHERE hold IS NOT NULL"))
    assert holds == HOLDS
    assert dict(n.rows(f"SELECT doi,target_id FROM {R}gd_targets WHERE doi='10.46936/10.25585/60008299'")) == \
        {"10.46936/10.25585/60008299": 103}, "OSTI's own record, not the Crossref record holding two grants"


def test_route_pairs_and_the_same_funder_exemption():
    n = Night()
    pairs = sorted(n.rows(f"SELECT old_id,canonical_id FROM {R}gd_route_pairs"))
    split = {s for _, s, _, _, t in SHELLS if t is None}
    assert pairs == sorted({(s, t) for _, s, _, _, t in SHELLS if t and s not in split}), "only folds the shell rule makes"
    assert 224 not in {p[0] for p in pairs}
    n.db.execute(f"CREATE TABLE {R}retirements AS SELECT * FROM {R}gd_route_pairs UNION ALL SELECT 299,101")   # 299: no DOI route
    n.db.execute(f"CREATE TABLE {R}nt_candidates (loser_id BIGINT,target_id BIGINT)")
    stopped = n.rows(n.tr(n.q["RETIREMENT_SAME_FUNDER"]))
    assert [r[:2] for r in stopped] == [(299, 101)], "only the DOI route's cross-funder folds are exempt"
    assert n.rows(n.tr(n.q["GD_ROUTE_FUSE"])) == []


def test_route_pairs_leave_out_date_held_shells():
    """A DOI-route proposal the date guard holds is not retired tonight: not in the exempt pairs, the fuse or the undo's pairs."""
    pairs = {p[0] for p in Night(date_held=(201,)).rows(f"SELECT old_id FROM {R}gd_route_pairs")}
    assert 201 not in pairs and 202 in pairs


def test_repaired_flag():
    """The DOI came from the lenient or space-free reading: brackets, Unicode hyphen, escaped slash."""
    n = Night()
    rep = dict(n.rows(f"SELECT observation_key,repair FROM {R}gd_route_dois WHERE repaired"))
    assert rep == {"o6": "LENIENT", "o14": "LENIENT", "o15": "LENIENT", "o2": "DESPACED", "o28": "DESPACED", "o33": "DESPACED", "o43": "DESPACED", "o42": "LENIENT", "o53": "LENIENT", "o55": "DESPACED", "o56": "DESPACED"}, rep


def test_funder_country():
    """A cross-funder fold stays inside one country: an Australian paper's DOI on a US grant is held (the observation alone)."""
    n = Night()
    held = {r[0] for r in n.rows(f"SELECT observation_key FROM {R}gd_route_dois WHERE country_held")}
    assert held == {"o17", "o25"}, held   # o21: its funder merged into JGI (US); its old row's AU is not compared


def test_funder_unconfirmed():
    """A cross-funder fold into a grant whose funder only a DataCite record (our reading of it) states is held; the same funder,
    or a prefix the reviewed table gives to the grant's funder, folds."""
    n = Night()
    held = {r[0] for r in n.rows(f"SELECT observation_key FROM {R}gd_route_dois WHERE unconfirmed_held")}
    assert held == {"o18", "o26"}, held
    conf = dict(n.rows(f"SELECT doi,confirmed FROM {R}gd_targets WHERE doi IN ('10.82133/c42f-k220','10.46936/dc1','10.69777/341529')"))
    assert conf == {"10.82133/c42f-k220": False, "10.46936/dc1": True, "10.69777/341529": True}, conf


def test_two_dois_of_one_prefix_are_not_glued():
    db, tr = duck()
    got = db.execute(tr("SELECT " + gd.in_number_lenient("'10.55776/p 35087 and 10.55776/p 35088'", True))).fetchone()[0]
    assert got is None


def test_pass_counts_start_at_zero():
    c = RecordingC(config=WIDE)
    gd.registered_route(c, "resolved")
    assert c.counts["gd_route_pass"] == 0 and c.counts["gd_route_pass_despaced"] == 0 and c.counts["gd_route_pass_lenient"] == 0


def test_fragments_only_of_a_plain_prefix():
    """A DOI whose prefix has a sub-part (10.1234.5/abc) gives no fragments: else '1', '10', '10.1' would drop real numbers."""
    db, tr = duck()
    db.execute("CREATE TABLE raw_v AS SELECT * FROM (VALUES ('10.1234.5/abc',1,'crossref_work'),('10.55776/P37150',5,'fwf'))"
               " v(doi,priority,provenance)")
    _, q, _ = build(WIDE)
    frags = {r[0] for r in db.execute(tr(q["gd_fragments"])).fetchall()}
    assert frags and all(f.startswith("10.55776/") for f in frags), frags


def test_prefix_owner_needs_every_row_mapped():
    db, tr = duck()
    _, q, _ = build(WIDE)
    db.execute(f"CREATE TABLE {R}funder_canon AS SELECT * FROM (VALUES (1,1),(2,1)) v(funder_id,canonical_funder_id)")
    db.execute("CREATE TABLE gd_grant_doi_prefixes_v AS SELECT * FROM (VALUES ('10.1',1),('10.1',2),('10.2',1),('10.2',99),('10.3',3)) v(prefix,funder_id)")
    got = dict(db.execute(tr(q["gd_prefix_owners"])).fetchall())
    assert got == {"10.1": 1}, "10.2 has an unmapped row; 10.3 maps to nothing"


def test_a_number_match_still_comes_first():
    """A shell whose number matches a grant of its own funder by number goes there (generic route), not by its DOI."""
    n = Night()
    n.db.execute(f"UPDATE {R}resolved_observations SET nk='n107' WHERE observation_key='o12'")
    n.db.execute(f"CREATE OR REPLACE TABLE {R}shell_targets AS " + n.tr(n.q["shell_targets"]))
    n.db.execute(f"CREATE OR REPLACE TABLE {R}gd_route_pairs AS " + n.tr(n.q["gd_route_pairs"]))
    assert n.rows(f"SELECT proposed_target,generic_targets FROM {R}shell_targets WHERE observation_key='o12'") == [(107, 1)]
    assert (212, 107) not in n.rows(f"SELECT old_id,canonical_id FROM {R}gd_route_pairs")


# ---- wider rule 2 on DuckDB --------------------------------------------------------------------------------------------------

# #2952's regexes look behind, which DuckDB cannot run: the keep_number checks below render rule 2 without not_a_grant
FRAG = {"grant_doi": {"bare_funders": "all", "fragments": True}}


def test_fragments():
    db, tr = duck()
    db.execute("CREATE TABLE raw_v AS SELECT * FROM (VALUES "
               "('10.55776/P37150',5,'fwf'),('10.55776/P36672',5,'fwf'),('10.54499/UIDB/00511/2020',1,'crossref_work'),"
               "('10.55776/I6101',5,'fwf'),('10.69777/341529',1,'crossref_work'),"
               "('10.99999/ZZZZZ9',1,'crossref_work_funders')) v(doi,priority,provenance)")   # last: a paper's deposit, no grant
    names, q, c = build(WIDE)
    db.execute(f"CREATE TABLE {R}gd_fragments AS " + tr(q["gd_fragments"]))
    frags = {r[0] for r in db.execute(f"SELECT f FROM {R}gd_fragments").fetchall()}
    assert {"10.55776/p", "10.55776/p3715", "10.55776/p3", "10.54499/uidb/", "10.54499/u", "10.55776/i610", "10.69777/34"} <= frags
    assert "10.55776/i6101" not in frags and "10.55776/p36672" not in frags, "a grant's own DOI is no fragment"
    assert not any(f.startswith("10.99999") for f in frags), "a paper's deposit carries no grant"
    assert "10.54499/uidb/0051" not in frags, "at most 5 letters and digits of suffix"
    cases = {
        "10.55776/p3715": False, "10.55776/P": False, "10.54499/uidb/": False, "https://doi.org/10.69777": False,
        "grant doi #10.53354": False, "10 . 55776": False, "https://doi.org/10.69777/34": False,
        "10.55776/P36672": True, "10.55776/I6101": True, "10.55776/p 36672": True, "P 3715": True,
        "uid/04138/2025 (doi: https://doi.org/10.54499/": True, "w1262-b29 10.55776": True, "10.99999/zzzz": True,
        "10.2020/abcdefg": True}
    cf = types.SimpleNamespace(config=FRAG, r=R)
    kn = gd.keep_number(cf, "x.n", "x.f", "x.direct")
    got = dict(db.execute(tr(f"SELECT n,(TRUE{kn}) kept FROM (VALUES " + ",".join(f"('{n}',7,false)" for n in cases)
                             + ",('10.55776/p3715#own',7,true)) x(n,f,direct)" + gd.fragment_join(cf, "x.n"))).fetchall())
    for n, kept in cases.items():
        assert got[n] is kept, n


def test_fragments_never_drop_a_grants_own_record():
    db, tr = duck()
    db.execute("CREATE TABLE raw_v AS SELECT '10.55776/P37150' doi,5 priority,'fwf' provenance")
    _, q, c = build(WIDE)
    db.execute(f"CREATE TABLE {R}gd_fragments AS " + tr(q["gd_fragments"]))
    cf = types.SimpleNamespace(config=FRAG, r=R)
    kn = gd.keep_number(cf, "x.n", "x.f", "x.direct")
    got = db.execute(tr(f"SELECT direct,(TRUE{kn}) FROM (VALUES ('10.55776/p3715',7,true),('10.55776/p3715',7,false)) x(n,f,direct)"
                        + gd.fragment_join(cf, "x.n"))).fetchall()
    assert dict(got) == {True: True, False: False}


# ---- follow-up 2: a DOI cut short by its shape alone is no grant number ----------------------------------------------------

@pytest.mark.parametrize("number,dropped", [
    ("10.55776/p", True), ("10.55776/COE", True), ("10.54499/la/p/", True), ("https://doi.org/10.55776", True),
    ("doi: 10.55776/", True), ("grant-doi 10.55776/p.", True), ("10.55 776/p", True),
    ("doi.org/10.55776/p", True), ("doi: https://doi.org/10.55776/p", True), ("10.55776/coe,", True), ("10.54499/la/p/;", True),
    ("10.55776/p3504", False), ("10.82133/kftb-pmnq", False), ("10.0030", False), ("10.13", False), ("P36672", False),
    ("10.55776/P36672", False), ("10.46936/10.25585/60008299", False), ("10.55776/ZZ1", False), ("10.55776/abcde", False),
])
def test_cut_short_by_shape(number, dropped):
    db, tr = duck()
    gd = load("gd_cut", ROOT / "lib" / "grant_doi.py")
    assert db.execute(tr(f"SELECT {gd.cut_short_sql('k')} FROM (SELECT '{number}' k)")).fetchone()[0] is dropped


def test_cut_short_keeps_a_grants_own_record_and_is_off_by_default():
    gd = load("gd_cut_kn", ROOT / "lib" / "grant_doi.py")
    on = gd.keep_number(RecordingC(config={"grant_doi": {**PROD["grant_doi"], "cut_short": True}}), "x.n", "x.f", "x.direct")
    assert gd.cut_short_sql("x.n") in on and on.count("AND NOT coalesce(x.direct,false)") == 2   # not_a_grant's and this one's
    assert gd.cut_short_sql("x.n") not in gd.keep_number(RecordingC(config=PROD), "x.n", "x.f", "x.direct")


# ---- a paper keeps the funder it named beside a DOI cut short -------------------------------------------------------------------

CUT = {"grant_doi": {"bare_funders": "all", "cut_short": True}}
FRQ_STUB, BARE_STUB, JUNK = "https://doi.org/10.69777", "10.55776", "horizon 2020"
CLAIMS = [("grobid", 1, FRQ, FRQ_STUB), ("grobid", 2, FWF, "10.55776/coe"), ("grobid", 3, FWF, BARE_STUB), ("grobid", 4, FWF, "10.55776/p3504"),
          ("grobid", 5, FRQ, FRQ_STUB), ("grobid", 6, X, JUNK)]   # work 5 is a Crossref test member's


def claims_night(config, junk=(), own=(), allow=()):
    """(rows the night reads, cut_short's dropped rows, one_grant's dropped rows) of CLAIMS. junk: the strings one_grant.py drops."""
    wa = load("wa_cut", ROOT / "lib" / "work_awards.py")
    wa.leg_sql = lambda: "SELECT * FROM legs"
    db, tr = duck()
    db.execute("CREATE TABLE legs (source VARCHAR,work_id BIGINT,source_funder_id BIGINT,award_key VARCHAR,sharp_eligible BOOLEAN,is_direct BOOLEAN)")
    db.executemany("INSERT INTO legs VALUES (?,?,?,?,false,false)", CLAIMS)
    db.execute(f"CREATE TABLE {R}crossref_test_works AS SELECT 5::BIGINT work_id")
    db.execute(f"CREATE TABLE {R}not_one_grant (source_funder_id BIGINT,award_key VARCHAR)")
    db.execute(f"CREATE TABLE {R}{gd.OWN_SHORT} (d VARCHAR)")
    for d in own:
        db.execute(f"INSERT INTO {R}{gd.OWN_SHORT} VALUES (?)", [d])
    db.execute("CREATE TABLE award_id_allowlist_v (funder_award_id VARCHAR)")
    for a in allow:
        db.execute("INSERT INTO award_id_allowlist_v VALUES (?)", [a])
    for row in junk:
        db.execute(f"INSERT INTO {R}not_one_grant VALUES (?,?)", row)
    c = RecordingC(config=config)
    works = lambda q: {r[0] for r in db.execute(f"SELECT work_id FROM ({tr(q)}) q").fetchall()}
    return (works(wa.observations_sql(c, R)), works(wa.cut_short_claims_sql(c, R)) if gd.keeps_funder(c) else set(),
            works(wa.observations_sql(c, R, dropped=True)) if config.get("one_grant") else set())


def test_cut_short_rows_are_kept_for_their_funder():
    read, kept, _ = claims_night(CUT)
    assert read == {4, 6} and kept == {1, 2}, "a bare prefix (3) is the older rule's, as before; a test member's (5) is nobody's"


def test_one_stem_for_every_spelling_of_a_short_identifier():
    """own_short and keep_number meet on stem_sql: a grant's own '10.55776/coe' keeps the paper's '10.55776/coe,' too."""
    db, tr = duck()
    gd = load("gd_stem", ROOT / "lib" / "grant_doi.py")
    db.execute("CREATE TABLE s (k STRING)")
    db.executemany("INSERT INTO s VALUES (?)", [("10.55776/coe",), ("10.55776/COE,",), ("doi.org/10.55776/coe;",), ("doi: https://doi.org/10.55776/coe).",)])
    assert db.execute(tr(f"SELECT DISTINCT {gd.stem_sql('k')} FROM s")).fetchall() == [("10.55776/coe",)]


def test_a_grants_own_short_identifier_is_never_cut_short():
    assert claims_night(CUT, own=["10.55776/coe"])[:2] == ({2, 4, 6}, {1})
    db, tr = duck()
    db.execute("CREATE TABLE raw_v (funder_award_id VARCHAR,doi VARCHAR,provenance VARCHAR,priority INT,rank INT)")
    db.executemany("INSERT INTO raw_v VALUES (?,?,'p',1,?)", [("10.54499/a", None, 1), ("X1", "https://doi.org/10.46936/b/", 2), ("10.55776/p", None, 3),
                                                            ("10.55776/coe", None, 4), ("10.69777", None, 1), ("10.55776/P36672", None, 1)])
    c = RecordingC(config=CUT)
    gd.own_short(c)
    q = dict(c.statements)[gd.OWN_SHORT].replace(gd.award_source_rank.rank_sql("x"), "x.rank")
    assert {r[0] for r in db.execute(tr(q)).fetchall()} == {"10.54499/a", "10.46936/b"}, "ranks 1-2 only; a bare prefix is nobody's number"
    # the real rank, with the owner rule: FCT's feed writing a row for another funder is a copy (rank 3), no evidence (Codex, 16 Dec)
    db.execute("CREATE TABLE source_owners_v AS SELECT 'fct' provenance,7 funder_id")
    db.execute("CREATE OR REPLACE TABLE raw_v AS SELECT * FROM (VALUES ('10.54499/la/p/',CAST(NULL AS VARCHAR),'fct',385,8),"
               "('10.54499/uid/',NULL,'fct',385,7)) v(funder_award_id,doi,provenance,priority,funder_id)")
    c = RecordingC(config=CUT)
    gd.prepare_fragments(c, *gd.award_source_rank.owner_join_sql("x"))
    assert {r[0] for r in db.execute(tr(dict(c.statements)[gd.OWN_SHORT])).fetchall()} == {"10.54499/uid"}
    names, q, _ = build({**PROD, "grant_doi": {**PROD["grant_doi"], "cut_short": True}})
    assert names.index(gd.OWN_SHORT) < names.index("raw_observations") and f"FROM {R}{gd.OWN_SHORT}" in q["raw_observations"]
    assert gd.OWN_SHORT not in build(PROD)[0]


def test_an_allowlisted_number_is_kept_in_any_case():
    """Paper numbers arrive lower-cased, the allowlist as it was written: '10.55776/COE' keeps its papers' links too (Codex, 16 Dec)."""
    config = {**CUT, "extra_inputs": {gd.ALLOWLIST: "openalex.common.funder_award_id_allowlist"}}
    assert claims_night(config)[:2] == ({4, 6}, {1, 2}) and claims_night(config, allow=["10.55776/COE "])[:2] == ({2, 4, 6}, {1})


def test_funder_keeping_is_off_with_cut_short():
    for config in (PROD, {"grant_doi": {"cut_short": True}}, {}):
        c = RecordingC(config=config)
        assert not gd.keeps_funder(c) and gd.funder_claims(c) == ""
    wa = load("wa_cut_fwf", ROOT / "lib" / "work_awards.py")
    c = RecordingC(config={**CUT, "fwf_ids": {"aliases_on": []}, "package_root": str(ROOT)})
    fwf = wa.fwf_ids.keep_number(c, "o.award_key", "o.source_funder_id")
    assert fwf.startswith(" AND NOT (") and fwf in wa.cut_short_claims_sql(c, R), \
        "a number on a scheme FWF doesn't fund keeps no funder"


def test_the_nightlys_own_config_keeps_the_funder_of_every_number_cut_short():
    import json
    config = json.loads((ROOT / "config.prod.json").read_text())
    c = RecordingC(config={k: config[k] for k in ("grant_doi", "number_twins")})
    assert gd.keeps_funder(c) and gd.cut_short_sql("x.n") in gd.keep_number(c, "x.n", "x.f")
    assert not gd.fragments(c), "fragments drops the same numbers and keeps no funder: give it a funder leg before turning both on"


def test_a_paper_keeps_the_funder_a_cut_short_doi_named():
    import test_funding_links as t
    db = t.fixture()
    t.table(db, gd.CUT_SHORT_CLAIMS, "source VARCHAR, work_id BIGINT, source_funder_id BIGINT, award_key VARCHAR", [("grobid", 23, 3, FRQ_STUB)])
    c = t.DuckC(db)
    rows = lambda: set(db.execute(f"SELECT work_id,funder_id,source,evidence FROM {t.funding_links.run(c)} WHERE target='funder'").fetchall())
    before = rows()
    c.config.update(CUT)
    after = rows()
    assert after - before == {(23, 4, "fulltext", FRQ_STUB)} and before <= after   # on the funder 3 was merged into


@pytest.mark.skipif(not (ROOT / "lib" / "one_grant.py").exists(), reason="one_grant.py (#2176) is not in this build")
def test_a_number_both_rules_drop_keeps_its_funder_once():
    junk = [(FRQ, FRQ_STUB), (X, JUNK)]
    both = {**CUT, "one_grant": True}
    assert claims_night(both, junk) == ({4}, {1, 2}, {6}), "a row both drop is cut_short's, and in one table only"
    assert claims_night(CUT, junk) == ({4, 6}, {1, 2}, set()), "one_grant off: cut_short still drops and keeps the funder"
    assert claims_night({**both, "grant_doi": {"bare_funders": "all"}}, junk) == ({2, 4}, set(), {1, 6}), "cut_short off: one_grant keeps it"


# ---- part 4: a paper whose PDF text cites a grant's own DOI links to that grant ---------------------------------------------

CITED = [   # work, DOI its text cites, held, the grant it links to (None: no link)
    ("w1", "10.69777/341529", False, 101),
    ("w2", "10.55776/p36672", False, 107),                       # its number, P36672, links it too
    ("w3", "10.55776/p11111", False, 130),                       # its grant was folded into 130 tonight
    ("w4", "10.46936/10.25585/60008299", False, 103),
    ("w5", "10.52926/a1", False, None),                          # OTHER_DOI
    ("w6", "10.3030/101", False, None),                          # SHARED
    ("w7", "10.55776/p99999", False, None),                      # COPY_ONLY
    ("w8", "10.82133/c42f-k220", False, None),                   # FUNDER_UNCONFIRMED: neither a registration nor the prefix names DOE
    ("w9", "10.55776/gone", False, None),                        # NO_GRANT: no grant carries it any more
    ("w10", "10.55776/p33333", True, None),                      # a run step 5e held
    ("w11", "10.69777/777", False, 131),                         # a manifest retires its grant tonight: the link follows it
    ("w12", "10.55776/p36672", False, None),                     # one of Crossref's own test works
]


def cited(extra=True, config=WIDE):
    n = Night()
    n.db.execute("CREATE TABLE grant_doi_mentions_v (work_id VARCHAR,doi VARCHAR,held BOOLEAN)")
    n.db.executemany("INSERT INTO grant_doi_mentions_v VALUES (?,?,?)", [(w, d, h) for w, d, h, _ in CITED])
    n.db.execute(f"CREATE TABLE {R}resolve_candidate (owner_id BIGINT,stable_id BIGINT,status VARCHAR)")
    n.db.executemany(f"INSERT INTO {R}resolve_candidate VALUES (?,?,'ACTIVE')", [(i, {115: 130, 110: 131}.get(i, i)) for i in sorted({b[0] for b in BINDINGS})])
    n.db.execute(f"CREATE TABLE {R}crossref_test_works AS SELECT 'w12' work_id")
    gd = load("gd_cited", ROOT / "lib" / "grant_doi.py")
    c = RecordingC(extra={gd.MENTIONS} if extra else (), config=config)
    rows = gd.cited_rows(c)
    for name, q in c.statements:
        if name == "gd_cited":
            n.db.execute(f"CREATE TABLE {R}gd_cited AS " + n.tr(q))
    return n, c, rows, gd


def test_a_cited_grant_doi_links_its_grant_under_the_folds_holds():
    n, c, rows, gd = cited()
    number = (f"SELECT 'grobid' source,'w2' work_id,{FWF} source_funder_id,'p36672' award_key,false sharp_eligible,false is_direct,"
              f"{FWF} funder_id,'p36672' nk,NULL sk,107 stable_id,'g' match_route,1 elected_pref,1 generic_targets,0 sharp_targets")
    n.db.execute(f"CREATE TABLE {R}work_matches AS " + n.tr(number + rows))
    got = n.rows(f"SELECT work_id,award_key,stable_id,funder_id,source_funder_id FROM {R}work_matches WHERE source='grant_doi_mentions'")
    owner = {130: FWF, 101: FRQ, 107: FWF, 103: DOE, 131: FRQ}
    assert sorted(got) == sorted((w, d, g, owner[g], None) for w, d, _, g in CITED if g)
    holds = dict(n.rows(f"SELECT work_id,hold FROM {R}gd_cited WHERE hold IS NOT NULL"))
    assert holds == {"w5": "OTHER_DOI", "w6": "SHARED", "w7": "COPY_ONLY", "w8": "FUNDER_UNCONFIRMED", "w9": "NO_GRANT"}
    # the fuse counts the four pairs no number gives, not w2's
    gd.CITED_FUSE = 4; gd.cited_fuse(c)
    assert n.rows(n.tr(dict(c.statements)["GD_CITED_FUSE"])) == []
    gd.CITED_FUSE = 3; gd.cited_fuse(c)
    assert n.rows(n.tr(c.statements[-1][1])) == [(4,)]


def test_cited_dois_need_the_input_and_the_wider_rule():
    off = {"grant_doi": {**WIDE["grant_doi"], "registered": False}}
    for extra, config in ((False, WIDE), (True, off)):
        c = RecordingC(extra={"grant_doi_mentions"} if extra else (), config=config)
        gd = load("gd_cited_off", ROOT / "lib" / "grant_doi.py")
        assert gd.cited_rows(c) == "" and gd.cited_fuse(c) is None and c.statements == []


def test_cited_dois_join_tonights_matches_and_no_observation():
    """work_matches is what the link, list, conservation and funding-link steps read. The observations decide placeholders, folds and
    dates, so a cited DOI is in none of them, nor in the number legs."""
    wa = load("wa_cited", ROOT / "lib" / "work_awards.py")
    src = (ROOT / "lib" / "work_awards.py").read_text()
    assert "AND s.nk=w.sk{grant_doi.cited_rows(c)}" in src and src.index("c.artifact('work_matches'") < src.index("grant_doi.cited_fuse(c)") < src.index("c.artifact('work_links'")
    assert "grant_doi_mentions" not in wa.leg_sql()
    readers = [p.name for p in (ROOT / "lib").glob("*.py") if "grant_doi_mentions_v" in p.read_text() or "{MENTIONS}_v" in p.read_text()]
    assert readers == ["grant_doi.py"]
    fl = load("fl_cited", ROOT / "lib" / "funding_links.py")
    assert fl.SOURCE["grant_doi_mentions"] == "fulltext"
