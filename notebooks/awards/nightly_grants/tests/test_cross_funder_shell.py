"""Cross-funder copies (lib/cross_funder_shell.py, oxjob #3301): a paper-side grant under a listed funder retires into the funder's
own record of the same number, and the paper keeps the funder it named. The rule runs as real SQL on DuckDB (through sqlglot)."""
import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))
import cross_funder_shell as xfs  # noqa: E402
import funding_links  # noqa: E402
from test_nih_fold import RecordingC, load  # noqa: E402

duckdb = pytest.importorskip("duckdb")
sqlglot = pytest.importorskip("sqlglot")

AEI, MINECO, MICINN, ERDF, NSF = 10, 20, 21, 30, 40
ON = {"cross_funder_shell": {"funders": {str(AEI): [MINECO, MICINN]}}}


def build(config):
    mod = load("ba_xfs", ROOT / "lib" / "build_awards.py")
    c = RecordingC(config=config)
    mod.prepare(c); mod.allocate(c); mod.plan(c)
    return [n for n, _ in c.statements], dict(c.statements)


@pytest.mark.parametrize("config", [{}, {"cross_funder_shell": {}}, {"cross_funder_shell": {"funders": {}}}])
def test_off_renders_nothing(config):
    names, q = build(config)
    assert not [n for n in names if n.startswith("xfs_") or "CROSS_FUNDER" in n or "cross_funder" in n]
    assert "xr." not in q["shell_targets"] and "retirements_cross_funder" not in q["RETIREMENT_SAME_FUNDER"]


def test_on_is_the_last_route_and_the_only_exemption():
    names, q = build(ON)
    assert "WHEN xr.n=1 AND coalesce(g.n,0)=0 AND coalesce(h.n,0)=0" in q["shell_targets"]
    assert names.index("retirements_rule") < names.index("retirements_cross_funder") < names.index("RETIREMENT_SAME_FUNDER")
    assert "retirements_cross_funder x WHERE x.old_id=t.old_id" in q["RETIREMENT_SAME_FUNDER"]
    assert "HAVING n>10000" in q["CROSS_FUNDER_SHELL_FUSE"]


class DuckC:
    def __init__(self, config):
        self.db, self.r, self.config, self.extra = duckdb.connect(), "", config, ()

    def has_extra(self, name):
        return name in self.extra

    def artifact(self, name, q, params=None):
        self.db.execute(f"CREATE OR REPLACE TABLE {name} AS {sqlglot.transpile(q, read='databricks', write='duckdb')[0]}")
        return name

    def table(self, name, cols, rows):
        self.db.execute(f"CREATE TABLE {name} ({cols})")
        for r in rows:
            self.db.execute(f"INSERT INTO {name} VALUES ({','.join('?' * len(r))})", r)


def routed(shells, records=(), papers=(), config=ON, manifest=None, starts=None):
    """{shell number and funder: (target, proof)} for shells [(key, funder, nk)], beside 100 AEI pid grants. starts: {number: start date}."""
    c = DuckC(config)
    own = [(f"o{i}", 1000 + i, AEI, f"pid2019{i:06d}gb", True, 1) for i in range(100)]
    own += [(f"d{k}", k, f, nk, True, rank) for k, f, nk, rank in records]
    c.table("obs", "observation_key VARCHAR, stable_id BIGINT, funder_id BIGINT, nk VARCHAR, is_direct BOOLEAN, source_rank INT",
            own + [(k, 9000 + i, f, nk, False, 4) for i, (k, f, nk) in enumerate(shells)])
    c.table("starts", "nk VARCHAR, d DATE", list((starts or {}).items()))
    c.db.execute("""CREATE TABLE bindings AS SELECT observation_key, {'start_date': d, 'start_year': CASE WHEN d IS NOT NULL THEN year(d)
        WHEN nk LIKE '%2015%' THEN 2015 WHEN nk LIKE '%2016%' THEN 2016 END} payload FROM obs LEFT JOIN starts USING(nk)""")
    c.table("funder_canon", "funder_id BIGINT, canonical_funder_id BIGINT", [(f, f) for f in (AEI, MINECO, MICINN, ERDF, NSF)])
    c.table("work_observations_in_v", "work_id BIGINT, source_funder_id BIGINT, award_key VARCHAR", list(papers))
    if manifest is not None:
        c.extra = ("migration_manifest",)
        c.table("migration_manifest_v", "loser_id BIGINT, target_id BIGINT", manifest)
    xfs.route(c, "obs")
    return {k: (t, p) for k, t, p in c.db.execute("SELECT observation_key, target_id, proof FROM xfs_proven").fetchall()}


def test_a_ministry_copy_folds_and_a_co_funders_copy_stays():
    got = routed([("ministry", MINECO, "pid2019000007gb"), ("erdf", ERDF, "pid2019000007gb"), ("nsf", NSF, "pid2019000007gb")])
    assert got == {"ministry": (1007, "NUMBER_PREFIX")}


def test_a_number_two_records_carry_does_not_fold():
    assert routed([("s", MINECO, "pid2019000007gb")], records=[(5, ERDF, "pid2019000007gb", 1)]) == {}
    assert routed([("s", MINECO, "pid2019000007gb")], records=[(5, MINECO, "pid2019000007gb", 2)]) == {}


def test_an_id_a_manifest_pair_points_at_stays():
    """Copy 9000 is where an earlier redirect ends: retired, it would stop the next night (MIGRATION_APPLIED_MISMATCH)."""
    shells = [("pointed_at", MINECO, "pid2019000007gb"), ("free", MICINN, "pid2019000007gb")]
    assert set(routed(shells, manifest=[(77, 9000)])) == {"free"} and set(routed(shells, manifest=[(9000, 77)])) == {"pointed_at", "free"}


def test_a_record_that_is_not_the_funders_own_takes_nothing():
    assert routed([("s", MINECO, "cpp2021009045")], records=[(5, AEI, "cpp2021009045", 3)]) == {}


def test_a_rare_prefix_needs_a_paper_that_credits_both():
    rec = [(5, AEI, "zzz2021009045", 1)]
    assert routed([("s", MINECO, "zzz2021009045")], records=rec) == {}
    papers = [(1, MINECO, "ZZZ2021-009045"), (1, AEI, "PID2019-000001GB")]
    assert routed([("s", MINECO, "zzz2021009045")], records=rec, papers=papers) == {"s": (5, "PAPER_CREDITS_BOTH")}
    apart = [(1, MINECO, "ZZZ2021-009045"), (2, AEI, "PID2019-000001GB")]
    assert routed([("s", MINECO, "zzz2021009045")], records=rec, papers=apart) == {}


def test_a_short_or_bare_number_does_not_fold():
    rec = [(5, AEI, "ab12345", 1), (6, AEI, "201900012345", 1)]
    papers = [(1, MINECO, "AB12345"), (1, MINECO, "201900012345"), (1, AEI, "PID2019-000001GB")]
    assert routed([("a", MINECO, "ab12345"), ("b", MINECO, "201900012345")], records=rec, papers=papers) == {}


def test_grants_of_calls_before_the_first_year_take_no_copies():
    """AEI began operating in June 2016: a ministry's copy of a 2015 grant stays, and so does one of a grant with no year."""
    rec = [(5, AEI, "pid2015065432r", 1), (6, AEI, "pid2016078901p", 1), (7, AEI, "pid2099000001x", 1)]
    shells = [("y2015", MINECO, "pid2015065432r"), ("y2016", MINECO, "pid2016078901p"), ("none", MINECO, "pid2099000001x")]
    dated = {"cross_funder_shell": {**ON["cross_funder_shell"], "first_year": {str(AEI): 2016}}}
    assert routed(shells, records=rec, config=dated) == {"y2016": (6, "NUMBER_PREFIX")}
    assert set(routed(shells, records=rec)) == {"y2015", "y2016", "none"}


def test_a_start_date_does_not_move_a_grant_to_another_call():
    """AEI's own start dates are mostly in the year after the call (two years after for Severo Ochoa 2021): the number gives the call."""
    rec = [(5, AEI, "agl201563569r", 1), (6, AEI, "pid2016078901p", 1), (7, AEI, "cex2021001142s", 1)]
    starts = {"agl201563569r": "2016-01-01", "pid2016078901p": "2017-01-01", "cex2021001142s": "2023-01-01"}
    dated = {"cross_funder_shell": {**ON["cross_funder_shell"], "first_year": {str(AEI): 2016}}}
    shells = [("y2015", MINECO, "agl201563569r"), ("y2016", MINECO, "pid2016078901p"), ("y2021", MINECO, "cex2021001142s")]
    assert routed(shells, records=rec, config=dated, starts=starts) == {"y2016": (6, "NUMBER_PREFIX"), "y2021": (7, "NUMBER_YEAR")}


def test_the_number_still_proves_itself_by_its_call_year_when_the_start_is_later():
    """RTI2018-095756-B-I00 starts on 1 Jan 2019. A start long after the year in the number proves nothing."""
    rec = [(5, AEI, "rti2018095756bi00", 1)]; shells = [("s", MINECO, "rti2018095756bi00")]
    assert routed(shells, records=rec, starts={"rti2018095756bi00": "2019-01-01"}) == {"s": (5, "NUMBER_YEAR")}
    assert routed(shells, records=rec, starts={"rti2018095756bi00": "2022-01-01"}) == {}


def test_the_mapping_lets_through_what_the_rule_folds():
    """sources/aei_finder.sql releases a held reference for the same funders and call years as config.prod.json folds."""
    conf = json.loads((ROOT / "config.prod.json").read_text())["cross_funder_shell"]
    sql = (ROOT.parent / "sources" / "aei_finder.sql").read_text()
    block = sql[sql.index("aei_finder_ministries AS ("):sql.index("AS m(funder_id)")]
    assert {int(x) for x in re.findall(r"\((43\d{8})\)", block)} == set(conf["funders"]["4320335598"])
    assert int(re.search(r"(\d{4}) AS first_call_year", block).group(1)) == conf["first_year"]["4320335598"]


def test_the_paper_keeps_the_funder_it_named():
    c = DuckC(ON)
    url = "https://openalex.org/F{}".format
    c.db.execute("CREATE TABLE awards_candidate AS SELECT 7 id, {'id': '" + url(AEI) + "'} funder UNION ALL SELECT 8, {'id': '" + url(ERDF) + "'}")
    c.table("work_matches", "work_id BIGINT, funder_id BIGINT, source VARCHAR, award_key VARCHAR, stable_id BIGINT", [
        (1, MINECO, "grobid", "pid2019-7", 7),    # the ministry named by the number alone: kept as its own claim
        (2, AEI, "grobid", "pid2019-7", 7),       # AEI's own mention: nothing to add
        (3, ERDF, "grobid", "pid2019-7", 7),      # not a listed pair
        (4, MINECO, "grobid", "x", 8), (5, MINECO, "grobid", "y", None)])
    xfs.links(c)
    leg = xfs.claims_sql(c).replace("UNION ALL", "", 1)
    got = c.db.execute(sqlglot.transpile(leg, read="databricks", write="duckdb")[0]).fetchall()
    assert got == [(1, MINECO, "grobid", "pid2019-7")]
    assert leg.strip() in funding_links.rows_sql("", (), xfs.claims_sql(c)) and xfs.claims_sql(DuckC({})) == ""


@pytest.mark.parametrize("copies", [[MINECO], [MINECO, MICINN]])
@pytest.mark.parametrize("own_record", [True, False])
def test_folded_copies_never_move_the_record_even_on_a_night_it_is_missing(copies, own_record):
    """Night 2 with AEI's record gone from raw: the mentions bound to it through the redirect neither rename it nor stop the night."""
    def run(config, funders):
        _, q = build(config)
        c = DuckC(config)
        rows = [("own", 1, AEI, True)] * own_record + [(f"m{f}", 1, f, False) for f in funders]
        c.table("bindings", "observation_key VARCHAR, stable_id BIGINT, source_funder_id BIGINT, is_direct BOOLEAN, namespace VARCHAR, source_record_id VARCHAR",
                [(*r, None, None) for r in rows])
        for e in ("entities_allocated", "entities_before"):
            c.table(e, "stable_id BIGINT, funder_id BIGINT, entity_kind VARCHAR", [(1, AEI, "DIRECT")])
        c.table("funder_canon", "funder_id BIGINT, canonical_funder_id BIGINT", [(f, f) for f in (AEI, MINECO, MICINN, NSF)])
        c.table("lookup", "observation_key VARCHAR, native_hit BIGINT", [(r[0], None) for r in rows])
        for n in ("ownership_plan", "ownership_changes", "ENTITY_FUNDER_AMBIGUOUS"):
            c.artifact(n, q[n].replace("dev.lab.ngr_s_", "").replace(",map('ignoreNullFields','false')", ""))
        get = lambda sql: c.db.execute(sql).fetchall()
        return (get("SELECT funder_id,entity_kind FROM ownership_plan"), get("SELECT count(*) FROM ENTITY_FUNDER_AMBIGUOUS")[0][0],
                get("SELECT count(*) FROM ownership_changes WHERE is_direct")[0][0])
    assert run(ON, copies) == ([(AEI, "DIRECT")], 0, 0)
    if not own_record:                               # an unlisted funder still stops the night, as before
        assert run(ON, [NSF])[2] == 1 and run({}, [MINECO])[2] == 1


def test_a_shared_prefix_folds_on_the_records_own_year_in_the_number():
    """RTI is another funder's too, so the letters prove nothing; letters, the record's call year and a serial do."""
    records = [(1, AEI, "rti2016095756bi00", 1), (2, AEI, "rti991112223", 1)] + [(500 + i, NSF, f"rti{i:06d}", 1) for i in range(300)]
    got = routed([("year", MINECO, "rti2016095756bi00"), ("no_year", MINECO, "rti991112223")], records, config=ON)
    assert got == {"year": (1, "NUMBER_YEAR")}


@pytest.mark.parametrize("nk,year,proven", [
    ("rti2018095756bi00", 2018, True), ("di1608971", 2016, True), ("rti2018095756bi00", 2017, False),
    ("di1608971", 2018, False), ("rti201812", 2018, False), ("rti2018095756bi00", None, False)])
def test_the_year_in_the_number_is_the_records_own(nk, year, proven):
    sql = "SELECT " + xfs.NUMBER_YEAR.format("nk", "y") + " FROM (SELECT " + f"'{nk}' nk, CAST({year or 'NULL'} AS INT) y)"
    got = duckdb.connect().execute(sqlglot.transpile(sql, read="databricks", write="duckdb")[0]).fetchone()[0]
    assert bool(got) is proven


def test_a_paper_keeps_its_link_where_a_list_took_the_funders_record_for_another_grant():
    import list_legs
    lists = {"cross_funder_shell": {**ON["cross_funder_shell"], "wrong_funder_lists": ["wrong_w1"]}}

    def kept(config):
        c = DuckC(config)
        c.table("list_suppress_v", "list_name VARCHAR, work_id BIGINT, award_id BIGINT",
                [("wrong_w1", 1, 100), ("wrong_w1", 2, 100), ("wrong_w1", 3, 100), ("other_list", 1, 100), ("wrong_w1", 4, 100)])
        c.table("work_survivors", "loser_work_id BIGINT, survivor_work_id BIGINT", [(30, 3)])
        c.table("work_matches", "work_id BIGINT, stable_id BIGINT, funder_id BIGINT, source VARCHAR, award_key VARCHAR",
                [(w, 100, f, "crossref", "k") for w, f in ((1, MINECO), (2, AEI), (30, MICINN), (4, ERDF))])
        c.db.execute(f"CREATE TABLE awards_candidate AS SELECT 100::BIGINT id, {{'id': 'https://openalex.org/F{AEI}'}} funder")
        xfs.links(c)
        q = list_legs.suppress_keyed_sql(c, "work_survivors", "true")
        return sorted(c.db.execute("SELECT list_name,work_id FROM (" + sqlglot.transpile(q, read="databricks", write="duckdb")[0] + ")").fetchall()), q
    rows, _ = kept(lists)
    # lifted: work 1 (its ministry mention finds the grant) and 3 (the mention is on a work merged into it). Not an AEI mention alone,
    # not a co-funder's, not another list
    assert rows == [("other_list", 1), ("wrong_w1", 2), ("wrong_w1", 4)]
    for off in (ON, {}):
        rows, q = kept(off)
        assert len(rows) == 5 and "ANTI" not in q


def test_a_persons_removal_is_never_lifted():
    names, q = build({})
    import list_legs, inspect
    assert "{suppress_keyed_sql(c, survivors, on)}\n      UNION ALL SELECT 'curations'" in inspect.getsource(list_legs.apply)
