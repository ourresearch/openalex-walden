"""The four-tier rank table for grant sources (rank 1 = highest), on a local SQL engine. No warehouse, no network."""
import json
import pathlib
import re
import sys
import types

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))

import award_source_rank as R
import registry_twin

duckdb = pytest.importorskip("duckdb")

# provenance, old number, funder, expected rank (old numbers are the real ones on main, 19 Nov 2026)
CASES = [
    ("nih_exporter", 3, 1, 1), ("nwopen", 11, 20, 1), ("fwf_open_api", 51, 30, 1), ("ucop_grants", 106, 40, 1),
    ("europepmc_grants", 575, 50, 1),                           # the list the funder registers with Europe PMC (Kyle, 15 Dec)
    ("guys_st_thomas_360giving", 196, 50, 3), ("wolfson_foundation", 155, 50, 3), ("vivensa_360giving", 247, 50, 3),   # 360Giving
    ("gateway_to_research", 30, 4320335087, 3), ("gateway_to_research", 30, 4320306142, 1),   # a copy for Innovate UK, own data for a council
    ("europepmc_grants", 575, 4320334629, 3), ("europepmc_grants", 575, 4320334626, 3),   # BBSRC, MRC: Gateway to Research's record wins
    ("europepmc_grants", 575, 4320319990, 3), ("nihr", 13, 4320319990, 1),                   # NIHR: its own open data wins
    ("crossref_work", 1, 30, 2), ("datacite", 1, 40, 2),
    ("usaspending", 26, 1, 3), ("usaspending_subaward", 703, 1, 3), ("usaspending_cdc", 55, 1, 3), ("iati_fcdo", 600, 1, 3),
    ("idrc_iati", 37, 1, 3), ("hhs_taggs", 417, 1, 3), ("openaire_fwf", 29, 30, 3),
    ("crossref_work_funders", 0, 1, 4), ("crossref_work.grants", 0, 1, 4), ("europepmc_work_funders", 0, 1, 4),
    ("datacite_work_funders", 0, 1, 4), ("crossref_work.grants", 2, 1, 4),
]


def con(rows):
    c = duckdb.connect()
    c.execute("CREATE TABLE raw(id BIGINT,provenance VARCHAR,priority INT,funder_id BIGINT,funder_award_id VARCHAR,doi VARCHAR,updated_date VARCHAR)")
    c.executemany("INSERT INTO raw VALUES (?,?,?,?,?,?,?)", rows)
    return c


def test_a_number_read_as_a_date_is_a_copy():
    """NIHR's trial 15/01/19 is 15/01/2019 in our saved copy; with both on one grant, the right number wins. NIHR's own row wins elsewhere."""
    N = 4320319990
    c = con([(1, "nihr", 13, N, " 15/01/2019", None, None), (2, "europepmc_grants", 575, N, "15/01/19", None, None),
             (3, "nihr", 13, N, "15/01/19", None, None), (4, "nihr", 13, 7, "15/01/2019", None, None), (5, "nihr", 13, N, None, None, None),
             (6, "nihr", 13, N, "09/1801/1055", None, None)])
    got = dict(c.execute(f"SELECT id,{R.rank_sql('x')} FROM raw x").fetchall())
    assert got == {1: 3, 2: 3, 3: 1, 4: 1, 5: 1, 6: 1}
    assert R.rank("nihr", 13, N, number=" 15/01/2019") == 3 and R.rank("nihr", 13, N, number="15/01/19") == R.rank("nihr", 13, N) == 1
    best = f"SELECT funder_award_id FROM (SELECT x.*,{R.rank_sql('x')} source_rank FROM raw x WHERE id IN (%s)) ORDER BY {R.order_sql()} LIMIT 1"
    assert c.execute(best % "1,2").fetchone() == ("15/01/19",)


def test_names_say_rank_one_is_highest():
    assert R.HIGHEST == 1 and R.LOWEST == 4 and list(R.NAMES) == [1, 2, 3, 4]
    assert R.NAMES[1] == "funder's own data" and R.NAMES[4] == "mention-only grant"


def test_sql_and_python_agree_on_every_case():
    c = con([(i, p, n, f, "x", None, None) for i, (p, n, f, _) in enumerate(CASES)])
    got = dict(c.execute(f"SELECT id,{R.rank_sql('x')} FROM raw x").fetchall())
    for i, (p, n, f, want) in enumerate(CASES):
        assert got[i] == want == R.rank(p, n, f), (p, n)


def elect(c, not_own=None, joins=""):
    """The builder's election shape: one winner per funder + number."""
    return c.execute(f"""WITH o AS (SELECT x.*,{R.rank_sql('x', not_own)} source_rank FROM raw x{joins})
        SELECT funder_id,lower(funder_award_id) k,provenance FROM o
        QUALIFY row_number() OVER(PARTITION BY funder_id,lower(funder_award_id) ORDER BY {R.order_sql()},updated_date DESC NULLS LAST,id)=1
        ORDER BY 1,2""").fetchall()


def test_higher_rank_overwrites_lower_whatever_the_old_number():
    c = con([
        (1, "nih_exporter", 3, 1, "R01", None, None), (2, "usaspending_subaward", 703, 1, "R01", None, None),   # old rule: 703 won
        (3, "crossref_work", 1, 2, "G1", "10.1/g1", None), (4, "usaspending", 26, 2, "G1", None, None),        # old rule: 26 beat the grant DOI
        (5, "crossref_work_funders", 0, 3, "M1", None, None), (6, "iati_fcdo", 600, 3, "M1", None, None),
        (7, "crossref_work_funders", 0, 4, "ONLY", None, None),
    ])
    assert elect(c) == [(1, "r01", "nih_exporter"), (2, "g1", "crossref_work"), (3, "m1", "iati_fcdo"), (4, "only", "crossref_work_funders")]
    old = c.execute("""SELECT provenance FROM raw WHERE funder_id IN (1,2)
        QUALIFY row_number() OVER(PARTITION BY funder_id ORDER BY (priority>=3 OR priority=1) DESC,priority DESC)=1 ORDER BY funder_id""").fetchall()
    assert old == [("usaspending_subaward",), ("usaspending",)]   # what main does today


def test_inside_one_rank_the_old_order_is_kept():
    c = con([(1, "gateway_to_research", 3, 1, "EP/1", None, None), (2, "gateway_to_research", 30, 1, "EP/1", None, None)])
    assert c.execute(f"""SELECT priority FROM (SELECT x.*,{R.rank_sql('x')} source_rank FROM raw x)
        QUALIFY row_number() OVER(PARTITION BY funder_id ORDER BY {R.order_sql()})=1""").fetchall() == [(30,)]


def test_a_funders_own_data_wins_only_for_that_funder():
    """Kyle's example: NWO's source must not outrank FWF's on an FWF grant. NWO = funder 20, FWF = funder 30.
    Made-up case: the NWO loader writes a row for an FWF grant and its old number is 99 (really 11; FWF's is 51).
    On main the higher number wins and nothing checks whose grant it is. With NWO's real 11, FWF's row already wins."""
    rows = [(1, "fwf_open_api", 51, 30, "P 12345", None, "2026-01-01"), (2, "nwopen", 99, 30, "P 12345", None, "2026-11-01"),
            (3, "nwopen", 99, 20, "VI.1", None, None)]
    c = con(rows)
    assert elect(c) == [(20, "vi.1", "nwopen"), (30, "p 12345", "nwopen")]            # without the owner list: old number decides
    c.execute("CREATE TABLE source_owners_v AS SELECT * FROM (VALUES ('nwopen',20),('fwf_open_api',30)) t(provenance,funder_id)")
    joins, not_own = R.owner_join_sql("x")
    assert elect(c, not_own, joins) == [(20, "vi.1", "nwopen"), (30, "p 12345", "fwf_open_api")]
    owners = {"nwopen": {20}, "fwf_open_api": {30}}
    assert R.rank("nwopen", 99, 30, owners) == 3 and R.rank("nwopen", 99, 20, owners) == 1 and R.rank("nih_exporter", 3, 7, owners) == 1


def test_every_old_number_test_lives_in_the_rank_table():
    """Kyle's 19 Nov decision 4: one place decides precedence. No file of the grant builder but award_source_rank.py may compare
    the old priority number (`priority>=3` = a loader, `priority=1` = a grant DOI); they ask the rank table instead."""
    bad = []
    for path in list((ROOT / "lib").glob("*.py")) + list((ROOT / "sql").rglob("*.sql")) + [ROOT / "NightlyGrants.py"]:
        if path.name == "award_source_rank.py":
            continue
        for n, line in enumerate(path.read_text().splitlines(), 1):
            if re.search(r"priority\s*(>=|<=|<>|!=|=|<|>)\s*[0-9]", line.split("#")[0]):
                bad.append(f"{path.name}:{n}: {line.strip()[:80]}")
    assert not bad, bad


def test_helpers_agree_with_the_rank():
    c = con([(i, p, n, f, "x", None, None) for i, (p, n, f, _) in enumerate(CASES)])
    got = c.execute(f"""SELECT id,{R.rank_sql('x')},{R.is_direct_sql('x')},{R.is_grant_doi_sql('x')},{R.is_loader_sql('x')},
        {R.namespace_sql('x')} FROM raw x ORDER BY id""").fetchall()
    for (i, rank, direct, doi, loader, ns), (p, n, f, want) in zip(got, CASES):
        assert rank == want and direct == (want < 4) and doi == (want == 2) and loader == (want in (1, 3)), (p, n)
        assert ns == (R.GRANT_DOI[p] if want == 2 else R.NATIVE_LOADERS.get((p, n))), (p, n)


def test_gtr_projects_carry_their_reference_as_a_native_key():
    """A GtR project keeps its grant when GtR files it under another funder (UKRI-wide programmes, 2 Dec 2026): its reference is
    a NATIVE key. Not the paper-built slice (old number 3), and not a row without a reference."""
    c = con([(1, "gateway_to_research", 30, 4320334626, " MR/T040866/1 ", None, None),
             (2, "gateway_to_research", 3, 4320334626, "MR/T040866/1", None, None),
             (3, "gateway_to_research", 30, 4320334626, "  ", None, None),
             (4, "crossref_work", 1, 30, "x", "10.1/ABC", None),
             (5, "nih_exporter", 3, 1, "R01X", None, None)])
    got = c.execute(f"SELECT id,{R.namespace_sql('x')},{R.native_id_sql('x', 'lower(x.doi)')} FROM raw x ORDER BY id").fetchall()
    assert got == [(1, "gtr_project", "mr/t040866/1"), (2, None, None), (3, None, None), (4, "crossref_grant", "10.1/abc"),
                   (5, None, None)]


def test_a_row_without_a_number_has_no_rank():
    """As on main: such an observation fails INVALID_OBSERVATION (is_direct NULL) instead of passing as a mention."""
    c = con([(1, "crossref_work", None, 1, "x", None, None), (2, "nih_exporter", None, 1, "x", None, None)])
    assert c.execute(f"SELECT {R.rank_sql('x')},{R.is_direct_sql('x')} FROM raw x").fetchall() == [(None, None), (None, None)]
    assert R.rank("nih_exporter", None) is None


def test_undecided_sources_are_rank_one_and_named():
    for prov in ("agaur_raisc_socrata",):
        assert R.rank(prov, 100) == 1 and any(R._is(prov, k, x) for k, x, _ in R.UNDECIDED), prov
    assert not any(R._is("innovate_uk", k, x) for k, x, _ in R.UNDECIDED)


def test_a_grant_registered_at_europe_pmc_crossref_or_datacite_beats_360giving():
    """Kyle 15 Dec: funders keep the registered records current; a 360Giving file is a copy, whatever its number in sources.csv."""
    VIVENSA = 4320320080
    for other, old in (("europepmc_grants", 575), ("crossref_work", 1), ("datacite", 1)):
        c = con([(1, "vivensa_360giving", 900, VIVENSA, "R1", None, "2026-12-01"), (2, other, old, VIVENSA, "R1", "10.1/x", "2020-01-01")])
        assert c.execute(f"SELECT id FROM (SELECT x.*,{R.rank_sql('x')} source_rank FROM raw x) ORDER BY {R.order_sql()} LIMIT 1").fetchone() == (2,), other
    c = con([(1, "vivensa_360giving", 247, VIVENSA, "R1", None, None), (2, "crossref_work_funders", 0, VIVENSA, "R1", None, None)])
    assert c.execute(f"SELECT id FROM (SELECT x.*,{R.rank_sql('x')} source_rank FROM raw x) ORDER BY {R.order_sql()} LIMIT 1").fetchone() == (1,)


def test_gateway_to_research_is_a_copy_only_for_innovate_uk():
    """Rohan 23 Nov: where Innovate UK's own list holds a grant, it wins over Gateway to Research's copy. GtR stays the research
    councils' own data, and still serves an Innovate UK grant that Innovate UK's list doesn't hold."""
    IUK = 4320335087
    c = con([(1, "gateway_to_research", 30, IUK, "10001", None, "2026-11-01"), (2, "innovate_uk", 3, IUK, "10001", None, "2020-01-01"),
             (3, "gateway_to_research", 30, IUK, "10002", None, None),
             (4, "gateway_to_research", 30, 4320306142, "EP/X1", None, None), (5, "innovate_uk", 3, 4320306142, "EP/X1", None, None)])
    assert elect(c) == [(4320306142, "ep/x1", "gateway_to_research"), (IUK, "10001", "innovate_uk"), (IUK, "10002", "gateway_to_research")]
    assert R.rank("gateway_to_research", 30, IUK) == 3 and R.rank("gateway_to_research", 30, 4320306142) == 1


class Row(dict):
    __getattr__ = dict.__getitem__

    def asDict(self):
        return dict(self)


class DuckC:
    """Runs a build step on a local DuckDB: artifacts become tables named r+name. Spark-only syntax is translated."""
    def __init__(self, config=None, skip=()):
        self.db, self.r, self.p = duckdb.connect(), "ngr_", "reg_"
        self.counts, self.checks, self.config, self.skip, self.skipped = {}, {}, dict(config or {}), set(skip), {}
        payload = types.SimpleNamespace(dataType=types.SimpleNamespace(fieldNames=lambda: ["id", "doi"]))
        self.spark = types.SimpleNamespace(table=lambda name: types.SimpleNamespace(schema={"payload": payload}))

    def has_extra(self, name):
        return name in self.config.get("extra_inputs", {})

    @staticmethod
    def t(q):
        return (q.replace("LEFT ANTI JOIN", "ANTI JOIN").replace("LEFT SEMI JOIN", "SEMI JOIN")
                .replace(" RLIKE '^10[.][0-9]+/.+'", " SIMILAR TO '10[.][0-9]+/.+'"))

    def sql(self, q):
        cur = self.db.execute(self.t(q))
        cols = [d[0] for d in cur.description]
        rows = [Row(zip(cols, r)) for r in cur.fetchall()]
        return types.SimpleNamespace(collect=lambda: rows)

    def artifact(self, name, q):
        if name in self.skip:
            self.skipped[name] = q
        else:
            self.db.execute(f"CREATE OR REPLACE TABLE {self.r}{name} AS {self.t(q)}")
        return self.r + name

    def zero(self, name, q):
        rows = self.sql(f"SELECT * FROM ({q}) x LIMIT 20").collect()
        self.checks[name] = not rows
        if rows:
            raise RuntimeError(name)

    def count(self, name, relation):
        self.counts[name] = n = self.sql(f"SELECT count(*) n FROM {relation}").collect()[0]["n"]
        return n

    def table(self, name, cols, rows):
        self.db.execute(f"CREATE TABLE {name} ({cols})")
        if rows:
            self.db.executemany(f"INSERT INTO {name} VALUES ({','.join('?' * len(rows[0]))})", rows)


def twins_case():
    """UCOP's shape and every reason a pair is held. Funder 40 = UCOP. Grant ids: 1xx feed (rank 1), 2xx grant DOI (rank 2)."""
    c = DuckC()
    D = "https://doi.org/10.17920/"
    c.table("ngr_bindings", "stable_id BIGINT,source_rank INT,source_record_id VARCHAR,payload STRUCT(doi VARCHAR)", [
        (100, 1, None, {"doi": D + "G9159N"}), (200, 2, "10.17920/g9159n", {"doi": None}),     # the pair: feed keeps its id
        (101, 1, None, {"doi": None}), (201, 2, "10.17920/g9zzzz", {"doi": None}),            # feed without a DOI: no pair
        (102, 1, None, {"doi": D + "DUP"}), (103, 1, None, {"doi": D + "dup"}), (202, 2, "10.17920/dup", {"doi": None}),  # two feeds
        (104, 1, None, {"doi": D + "RET"}), (204, 2, "10.17920/ret", {"doi": None}),          # target retires tonight (manifest)
        (105, 1, None, {"doi": D + "OWN"}), (205, 2, "10.17920/own", {"doi": None}), (205, 1, None, {"doi": None}),   # 205 is own data too
        (106, 3, None, {"doi": D + "AGG"}), (206, 2, "10.17920/agg", {"doi": None}),          # an aggregator is never the target
        (107, 1, None, {"doi": D + "ANC"}), (207, 2, "10.17920/anc", {"doi": None}),          # a manifest pair points at the loser
        (108, 1, None, {"doi": D + "FUN"}), (208, 2, "10.17920/fun", {"doi": None}),          # other funder: no pair
        (109, 1, None, {"doi": D + "INTO"}), (209, 2, "10.17920/into", {"doi": None}),        # a shell retires into the loser tonight
        (110, 1, None, {"doi": D + "SHL"}), (210, 2, "10.17920/shl", {"doi": None}),          # a shell retired into it LAST night: no hold
    ])
    c.table("ngr_ownership_plan", "stable_id BIGINT,funder_id BIGINT",
            [(i, 41 if i == 208 else 40) for i in list(range(100, 111)) + [200, 201, 202, 204, 205, 206, 207, 208, 209, 210]])
    c.table("ngr_retirements_rule", "old_id BIGINT,canonical_id BIGINT", [(300, 209)])               # the shell rule only retires shells
    c.table("ngr_retirements_manifest", "old_id BIGINT,canonical_id BIGINT,evidence_class VARCHAR", [(104, 999, "X")])
    c.table("migration_manifest_v", "loser_id BIGINT,target_id BIGINT,evidence_class VARCHAR", [(104, 999, "X"), (400, 207, "X")])
    c.table("ngr_entities_allocated", "stable_id BIGINT,status VARCHAR,redirect_to BIGINT", [(400, "REDIRECTED", 207), (301, "REDIRECTED", 210)])
    return c


def test_doi_twin_ucop_shape_feed_keeps_its_id():
    """Kyle's UCOP example: the DataCite grant-DOI grant (number = DOI suffix) retires into the feed grant with that DOI."""
    c = twins_case()
    pairs = registry_twin.doi_twins(c, True)
    assert c.sql(f"SELECT old_id,canonical_id FROM {pairs} ORDER BY 1").collect() == [
        {"old_id": 200, "canonical_id": 100}, {"old_id": 210, "canonical_id": 110}]
    held = {r["loser_id"]: r["reason"] for r in c.sql("SELECT * FROM ngr_dt_held").collect()}
    assert held == {202: "NOT_ONE_TO_ONE", 204: "TARGET_RETIRING", 207: "MANIFEST_TARGET", 209: "LOSER_IS_TARGET"}
    assert c.counts["doi_twin_pairs"] == 2 and c.counts["doi_twin_held"] == 4 and c.checks["DOI_TWIN_FUSE"]


def kept_case(rows_before, rows_after, pairs, same_number=((30, 3, True),), **config):
    c = DuckC({"kept_fields_fuse": 100, **config})
    cols = ("id BIGINT,display_name VARCHAR,doi VARCHAR,start_date DATE,end_date DATE,amount DOUBLE,description VARCHAR,funder_scheme VARCHAR,"
            "lead_investigator STRUCT(family_name VARCHAR,affiliation STRUCT(name VARCHAR)),co_lead_investigator VARCHAR,investigators VARCHAR[]")
    c.db.execute("CREATE MACRO size(x) AS len(x)")
    c.table("awards_v", cols, rows_before); c.table("ngr_awards_candidate", cols, rows_after)
    c.table("ngr_retirement_sources", "old_id BIGINT,canonical_id BIGINT,source VARCHAR", pairs)
    c.table("ngr_sn_candidates", "loser_id BIGINT,target_id BIGINT,loser_is_copy BOOLEAN", list(same_number))
    return c


def served(i, title="t", doi=None, start=None, end=None, amount=None, lead=None, people=()):
    return (i, title, doi, start, end, amount, None, None, lead, people[0] if people else None, list(people))


def test_a_merge_that_drops_a_field_is_counted_and_many_stop_the_night():
    who = {"family_name": "Lee", "affiliation": {"name": "MIT"}}
    before = [served(10, start="1999-10-01", lead=who, people=("Kim", "Roy")), served(1), served(20, amount=5.0), served(2, amount=6.0), served(30, amount=7.0), served(3),
              served(4, doi="10.1/x"), served(5, end="2001-01-01")]
    after = [served(1), served(2, amount=11.0), served(3), served(4, doi="10.1/x"), served(5)]
    pairs = [(10, 1, "DOI_TWIN"), (20, 2, "GRANT_KEY_FOLD"), (20, 2, "RULE"), (30, 3, "DOI_TWIN"), (40, 4, "RULE")]
    c = kept_case(before, after, pairs, same_number_twins=True)
    registry_twin.conserve_fields(c)
    assert c.checks["KEPT_FIELDS_LOST"] and {k: v for k, v in c.counts.items() if v} == {
        "merge_lost_start_date": 1, "merge_lost_lead": 1, "merge_lost_lead_institution": 1, "merge_lost_co_lead": 1, "merge_lost_people": 1, "merge_no_amount_on_purpose": 1}, (
        "10's date and lead are gone; 3's amount is withheld by shape 1c; 5 lost its end date with no merge: its source's own change")
    c = kept_case(before, after, pairs, same_number_twins=True, kept_fields_fuse=0)
    with pytest.raises(RuntimeError, match="KEPT_FIELDS_LOST"):
        registry_twin.conserve_fields(c)
    c = kept_case(before, after, pairs)                                        # shape 1c off: its amount would be a loss like any other
    registry_twin.conserve_fields(c)
    assert c.counts["merge_lost_amount"] == 1 and c.counts["merge_no_amount_on_purpose"] == 0
    c = kept_case(before, after, pairs); c.table("no_total", "stable_id BIGINT", [(3,)])
    registry_twin.conserve_fields(c, ["no_total"])
    assert c.counts["merge_lost_amount"] == 0 and c.counts["merge_no_amount_on_purpose"] == 1


def test_only_a_copys_own_amount_may_go():
    """Codex, 16 Dec 2026: the first version excused every grant a same-number proposal named."""
    sn = [(20, 2, True), (30, 3, False), (40, 4, True), (50, 5, True), (60, 6, True)]
    before = [served(10, amount=5.0), served(1), served(20, amount=5.0), served(2, amount=6.0), served(30, amount=7.0), served(3),
              served(41, amount=8.0), served(4), served(50, amount=8.0), served(5), served(60, amount=9.0), served(6)]
    after = [served(i) for i in (1, 2, 3, 4, 5, 6)]
    pairs = [(10, 1, "DOI_TWIN"), (20, 2, "DOI_TWIN"), (30, 3, "DOI_TWIN"), (41, 4, "RULE"), (50, 5, "MANIFEST"), (60, 6, "DOI_TWIN"), (60, 6, "RULE")]
    c = kept_case(before, after, pairs, sn, same_number_twins=True)
    registry_twin.conserve_fields(c)
    assert {r["canonical_id"] for r in c.sql("SELECT canonical_id FROM ngr_kept_fields WHERE lost_amount").collect()} == {1, 2, 3, 4, 5}, (
        "1 is another rule's merge; 2's DOI record showed an amount itself; 3 is the DOI's record giving way to the funder's own; 4's and 5's same-number pairs were held, and another rule merged")
    assert {r["canonical_id"] for r in c.sql("SELECT canonical_id FROM ngr_kept_fields WHERE no_amount_on_purpose").collect()} == {6}


def test_an_nih_project_without_a_total_is_not_a_loss():
    """15 Dec 2026: 93 projects took a later year in and show no total, by NIH's own rule (P30CA016086 began in 1981)."""
    import nih_fold
    c = kept_case([served(10, amount=7044792.0), served(20, amount=5.0)], [served(1), served(2)], [(10, 1, "MANIFEST"), (20, 2, "RULE")], kept_fields_fuse=1)
    assert nih_fold.no_total(c) == [], "no NIH pairs tonight"
    c.nih = True; c.table("ngr_nih_choice", "stable_id BIGINT", [(1,)])
    registry_twin.conserve_fields(c, nih_fold.no_total(c))
    assert c.counts["merge_lost_amount"] == 1 and c.counts["merge_no_amount_on_purpose"] == 1
    assert "conserve_fields(c,nih_fold.no_total(c)" in (ROOT / "lib" / "build_awards.py").read_text()


def test_the_kept_fields_are_read_on_the_final_candidate():
    text = (ROOT / "lib" / "build_awards.py").read_text()
    project = text[text.index("def project(c):"):text.index("def keep_created_date(c):")]
    assert project.index("number_years.project(c)") < project.index("keep_created_date(c)") < project.index("registry_twin.conserve_fields(c")


def test_the_lost_fields_gate_is_on_in_production():
    assert json.loads((ROOT / "config.prod.json").read_text())["kept_fields_fuse"] == 100


def test_doi_twin_fuse_stops_a_runaway_night():
    c = twins_case()
    c.config["doi_twin_fuse"] = 1
    with pytest.raises(RuntimeError, match="DOI_TWIN_FUSE"):
        registry_twin.doi_twins(c, True)


def test_doi_twin_holds_a_loser_the_manifest_retires():
    c = twins_case()
    c.db.execute("INSERT INTO ngr_retirements_manifest VALUES (200, 555, 'PUBLIC_DOI_EQUALS_TARGET_DOI')")
    registry_twin.doi_twins(c, True)
    assert c.counts["doi_twin_pairs"] == 1 and c.counts["doi_twin_held_loser_retiring"] == 1


def links_case(produced_w2):
    """Loser G200 retires into G100. Yesterday: w1 and w2 linked G200, w3 linked G100. Tonight w2's acknowledgement is gone
    upstream unless produced_w2 (then the build lost it: a real failure)."""
    c = DuckC()
    c.outputs = {"work_awards": "live_work_awards"}
    c.table("ngr_dt_applied", "loser_id BIGINT,target_id BIGINT", [(200, 100)])
    G = "https://openalex.org/G"
    c.table("ngr_twin_links_before", "work_id BIGINT,award_id VARCHAR", [(1, G + "200"), (2, G + "200"), (3, G + "100")])
    c.table("ngr_twin_candidate_edges", "work_id BIGINT,award_id VARCHAR", [(1, G + "100"), (3, G + "100")])
    c.table("ngr_work_matches", "work_id BIGINT,stable_id BIGINT", [(1, 100), (3, 100)] + ([(2, 100)] if produced_w2 else []))
    c.table("ngr_work_links_moved", "work_id BIGINT,original_work_id BIGINT,stable_id BIGINT", [])
    c.table("ngr_list_suppress_keyed", "served_work_id BIGINT,work_id BIGINT,award_url VARCHAR", [])
    c.table("ngr_list_adds", "work_id BIGINT,served_work_id BIGINT,stable_id BIGINT", [])
    return c


def test_doi_twin_link_gate_explains_a_paper_gone_upstream():
    c = links_case(produced_w2=False)
    registry_twin._conserve(c, "dt", "DOI_TWIN", strict=False)
    assert c.checks == {"DOI_TWIN_NO_LOSER_LINKS": True, "DOI_TWIN_MAPPED_LINKS_PRESERVED": True, "DOI_TWIN_TARGET_LINKS_PRESERVED": True}
    assert c.counts["dt_explained_removals"] == 1 and c.counts["dt_applied_pairs"] == 1 and c.counts["dt_applied_moved"] == 2
    with pytest.raises(RuntimeError, match="DOI_TWIN_MAPPED_LINKS_PRESERVED"):   # the manifest's strict contract would stop here
        registry_twin._conserve(links_case(produced_w2=False), "dt", "DOI_TWIN", strict=True)


def test_doi_twin_link_gate_stops_when_the_build_loses_a_link():
    with pytest.raises(RuntimeError, match="DOI_TWIN_MAPPED_LINKS_PRESERVED"):
        registry_twin._conserve(links_case(produced_w2=True), "dt", "DOI_TWIN", strict=False)


def test_no_link_gates_without_pairs_or_manifest():
    c = DuckC()
    c.outputs = {"work_awards": "live_work_awards"}
    registry_twin.link_conservation(c)           # no table exists: anything it built would fail here
    assert c.checks == {}


def test_retirement_sources_carry_the_doi_twins_with_and_without_a_manifest():
    import test_nih_fold as T
    for extra in ((), ("migration_manifest",)):
        c = T.render(ROOT / "lib" / "build_awards.py", extra=extra)
        src = [q for name, q in c.statements if name == "retirement_sources"][0]
        assert "'DOI_TWIN' FROM dev.lab.ngr_s_dt_pairs" in src and ("'MANIFEST'" in src) == bool(extra), src


def test_served_grant_keeps_its_registered_doi():
    """#2486 (FCT, ANR, AHA): the feed wins the election and carries no DOI; the grant keeps the DOI the funder registered.
    Guard: no two grants serve one DOI."""
    c = DuckC(skip={"award_metadata_doi_kept"})
    n = {"doi": None, "updated_date": None}
    c.table("ngr_bindings_final", "stable_id BIGINT,source_rank INT,priority INT,source_record_id VARCHAR,observation_key VARCHAR,"
            "payload STRUCT(doi VARCHAR,updated_date VARCHAR)", [
                (1, 1, 385, None, "o1", n), (1, 2, 1, "10.54499/a", "o2", {"doi": "https://doi.org/10.54499/A", "updated_date": None}),
                (2, 1, 385, None, "o3a", n), (2, 2, 1, "10.54499/b", "o3", {"doi": "https://doi.org/10.54499/b", "updated_date": None}),
                (3, 1, 385, None, "o3b", n),                                                        # 3: another funder's-own grant serves 10.54499/b
                (4, 2, 1, "10.54499/c", "o4", {"doi": "10.54499/c", "updated_date": None}), (5, 2, 1, "10.54499/c", "o5", {"doi": "10.54499/c", "updated_date": None}),
                (6, 2, 1, "10.54499/d", "o6", {"doi": "10.54499/d", "updated_date": None}),          # 6 serves its own DOI already
                (7, 1, 397, None, "o7a", n), (7, 2, 1, "10.54499/e", "o7", {"doi": "10.54499/e", "updated_date": None}),
                (8, 4, 0, None, "o8", n)])                                                         # 8: a mention-only grant that carries 10.54499/e
    c.table("meta", "stable_id BIGINT,payload STRUCT(id BIGINT,doi VARCHAR)",
            [(1, {"id": 1, "doi": None}), (2, {"id": 2, "doi": None}), (3, {"id": 3, "doi": "https://doi.org/10.54499/B"}),
             (4, {"id": 4, "doi": None}), (5, {"id": 5, "doi": None}), (6, {"id": 6, "doi": "10.54499/d"}),
             (7, {"id": 7, "doi": None}), (8, {"id": 8, "doi": "https://doi.org/10.54499/E"})])
    out = registry_twin.keep_grant_doi(c, "meta")
    got = {r["stable_id"]: (r["doi"], r["skipped"]) for r in c.sql("SELECT * FROM ngr_doi_keep").collect()}
    assert got == {1: ("https://doi.org/10.54499/A", None), 2: ("https://doi.org/10.54499/b", "SERVED_ELSEWHERE"),
                   4: ("10.54499/c", "SHARED"), 5: ("10.54499/c", "SHARED"), 7: ("10.54499/e", None)}   # rank decides: 8 doesn't block 7
    assert c.counts == {"doi_kept": 2, "doi_kept_with_lower_holder": 1, "doi_kept_served_elsewhere": 1, "doi_kept_shared": 2}
    assert out == "ngr_award_metadata_doi_kept" and "coalesce(m.payload.doi,k.doi) AS doi" in c.skipped["award_metadata_doi_kept"]


def test_builder_uses_the_rank_and_the_one_rule():
    text = (ROOT / "lib" / "build_awards.py").read_text()
    assert "is_direct DESC,priority DESC" not in text and "is_direct DESC,b.priority DESC" not in text
    assert "true is_direct,-1 priority,3 source_rank," in text   # legacy GtR rows stay below grant DOIs, as on main
    assert text.count("award_source_rank.order_sql(") == 3 and "award_source_rank.rank_sql('x',not_own)" in text
    assert "source_rank<{award_source_rank.LOWEST} is_direct" in text and "award_source_rank.namespace_sql('x')" in text
    assert "registry_twin.doi_twins(c," in text and "registry_twin.DOI_TWIN_SOURCE" in text
    assert text.index("registry_twin.keep_grant_doi(c,merge_doi_metadata(c))") < text.index("registry_twin.fill(c,metadata)")
    assert "source_rank,o.priority DESC" in (ROOT / "lib" / "nih_fold.py").read_text()
    assert (ROOT / "lib" / "registry_twin.py").read_text().count("award_source_rank.order_sql('b')") == 3
    assert "award_source_rank.is_direct_sql('x')" in (ROOT / "lib" / "nightly_runtime.py").read_text()
    assert "award_source_rank.is_loader_sql('x')" in (ROOT / "lib" / "pdf_backfill.py").read_text()


# ---- the own-funder rule from sources.csv + owners/source_owners.csv (4 Dec 2026, Kyle's 19 Nov rule) ----
import csv as _csv

GRANTCONNECT_HEALTH, NIH, CDC, FCT, EC, SWECRIS_SPACE = 4320322220, 4320332161, 4320332162, 4320334779, 4320320300, 4320321031


def test_every_multi_funder_source_declares_its_owners():
    rows = list(_csv.DictReader(R.SOURCES_CSV.open(newline="")))
    listed = {r["source"]: set(R._funder_ids(r["funder_ids"])) for r in rows}
    multi = {s for s, f in listed.items() if len(f) > 1 and not any(R._is(s, k, t) for k, t, _ in R.UNDECIDED)}
    declared = R.owner_declarations()      # may name a source sources.csv doesn't list yet (a loader moving in): ignored till then
    assert multi <= set(declared), ("declare owners in owners/source_owners.csv for", sorted(multi - set(declared)))
    for s, d in declared.items():
        assert d in ("all", "none") or (d and set(d) <= listed.get(s, set(d))), (s, d)
    for s, d in declared.items():          # a source the rank table already calls an aggregator owns nothing
        if any(R._is(s, k, t) for k, t, _ in R.AGGREGATORS):
            assert d == "none", s
    assert R.source_owners()[1] == [] and R.source_owners(str(ROOT)) == R.source_owners()


def test_portals_own_none_and_a_source_owns_only_its_own_funders():
    owners, _ = R.source_owners()
    assert owners["grantconnect"] == set() and owners["swecris"] == set() and owners["fct"] == {FCT}
    assert CDC in owners["nih_exporter"] and NIH in owners["nih_exporter"]
    assert all(len(f) == 1 for s, f in owners.items() if s == "nsf_award_search")
    cases = [("grantconnect", 415, GRANTCONNECT_HEALTH, 3), ("swecris", 437, SWECRIS_SPACE, 3), ("fct", 385, FCT, 1),
             ("fct", 385, EC, 3), ("nih_exporter", 3, CDC, 1), ("nih_exporter", 3, NIH, 1),
             ("nsf_award_search", 3, 4320306076, 1), ("nsf_award_search", 3, NIH, 3),          # a funder's list, another funder's grant
             ("europepmc_grants", 575, 4320319992, 1), ("templeton_wp", 39, 1, 1)]               # parked; not in sources.csv
    for p, n, f, want in cases:
        assert R.rank(p, n, f, owners) == want, (p, f)
    c = con([(i, p, n, f, "x", None, None) for i, (p, n, f, _) in enumerate(cases)])
    joins, not_own = R.owner_join_sql("x", R.owners_relation_sql(owners))
    got = dict(c.execute(f"SELECT x.id,{R.rank_sql('x', not_own)} FROM raw x{joins}").fetchall())
    assert [got[i] for i in range(len(cases))] == [w for *_, w in cases]


def test_the_build_reads_the_owner_files_unless_a_run_gives_the_input():
    text = (ROOT / "lib" / "build_awards.py").read_text()
    assert "award_source_rank.source_owners(c.config.get('package_root'))" in text and "award_source_rank.owners_relation_sql(owned)" in text
    assert "if c.has_extra('source_owners'):" in text
