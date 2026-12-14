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
             "gd_route_dois", "shell_targets", "retirements_rule_proposed", "gd_route_pairs", "GD_ROUTE_FUSE", "RETIREMENT_SAME_FUNDER"]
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
    ("1 0.37807/GBMF9206", None, "10.37807/gbmf9206"),
    ("10.46936/10.25585/60008299", "10.46936/10.25585/60008299", "10.46936/10.25585/60008299")])
def test_lenient_doi_in_a_number(number, doi, despaced):
    db, tr = duck()
    lit = "'" + number.replace("'", "''") + "'"
    got = db.execute(tr(f"SELECT {gd.in_number_lenient(lit)}, {gd.in_number_lenient(lit, True)}")).fetchall()[0]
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
    (118, 1, "10.55776/COE12", FWF),
    (119, 1, "10.55776/ZZ1", FWF), (119, 2, "10.55776/zz1", FWF, DFF),  # its registration names DFF: the registration decides
    (120, 2, "10.82133/c42f-k220", DOE),                              # a DataCite record only: its funder is our reading
    (121, 2, "10.46936/dc1", DOE),                                    # a DataCite record whose prefix the table gives to DOE
    (122, 1, "10.55776/P22222", FWF), (122, 2, "10.55776/p22222", FWF, 99),  # its registration names a funder we can't map
    (123, 1, "10.55776/P33333", FWF),
]
DATACITE = {120, 121}   # bindings with provenance 'datacite'; the rest 'crossref_work'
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
    ("o24", 224, JGI, "10.46936/10.25585/60008299", 103),    # one placeholder, two papers: this one passes,
    ("o25", 224, AUS, "10.46936/10.25585/60008299", None),   # this one is held (FUNDER_COUNTRY): the placeholder stays, not exempt
]
HOLDS = {"10.52926/a1": "OTHER_DOI", "10.52926/a2": "OTHER_DOI", "10.82286/x1": "NO_FUNDER", "10.99999/q1": "NOT_REGISTRANT",
         "10.55776/p99999": "COPY_ONLY", "10.69777/777": "TARGET_MANIFEST", "10.3030/101": "SHARED", "10.3030/202": "NOT_REGISTRANT",
         "10.46936/cpbl.proj.2001.2166/60002889": "OTHER_DOI", "10.55776/zz1": "NOT_REGISTRANT", "10.55776/p22222": "NOT_REGISTRANT"}


class Night:
    STATEMENTS = ("gd_carriers", "gd_best", "gd_prefix_owners", "gd_targets", "gd_shell_dois", "gd_route_dois", "shell_targets",
                  "retirements_rule_proposed", "gd_route_pairs")

    def __init__(self, config=WIDE):
        self.db, self.tr = duck()
        db = self.db
        db.execute(f"CREATE TABLE {R}bindings AS SELECT stable_id,source_rank,source_funder_id,{{'doi': doi, 'provenance': prov}} payload"
                   " FROM (VALUES "
                   + ",".join(f"({b[0]},{b[1]},{b[4] if len(b) > 4 else b[3] or 'NULL'},{repr(b[2]) if b[2] else 'NULL'},"
                              f"'{'datacite' if b[0] in DATACITE else 'crossref_work'}')" for b in BINDINGS)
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


def test_repaired_flag():
    """The DOI came from the lenient or space-free reading: brackets, Unicode hyphen, escaped slash."""
    n = Night()
    rep = dict(n.rows(f"SELECT observation_key,repair FROM {R}gd_route_dois WHERE repaired"))
    assert rep == {"o6": "LENIENT", "o14": "LENIENT", "o15": "LENIENT", "o2": "DESPACED"}, rep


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
    assert held == {"o18"}, held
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
