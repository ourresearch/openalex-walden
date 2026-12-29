"""A grant number with and without its ending is one grant (lib/number_endings.py, oxjob #3524): the route papers' numbers take, and the number
sources/europepmc_grants.sql loads a registered grant under. Both run as real SQL on DuckDB (through sqlglot)."""
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(ROOT / "tests"))
import number_endings  # noqa: E402
from test_feed_twin import DuckC  # noqa: E402
from test_nih_fold import RecordingC, load  # noqa: E402

duckdb = pytest.importorskip("duckdb")
sqlglot = pytest.importorskip("sqlglot")
MRC, BHF, MSS, ESRC = 4320334626, 4320319992, 4320320084, 4320334630
SQL = (ROOT.parent / "sources" / "europepmc_grants.sql").read_text()


def build(config):
    mod = load("ba_ends", ROOT / "lib" / "build_awards.py")
    c = RecordingC(extra=("migration_manifest",), config={"package_root": str(ROOT), **config})
    mod.prepare(c); mod.allocate(c); mod.plan(c)
    return dict(c.statements)


def test_off_renders_as_before():
    q = build({})
    assert "number_ending_targets" not in q and "ends AS" not in q["shell_targets"] and "ne." not in q["shell_targets"]


def test_on_it_is_a_route_only_when_no_earlier_one_places_the_grant():
    q = build({"number_endings": True, "fwf_ids": {"aliases_on": []}})["shell_targets"]
    free = "coalesce(g.n,0)=0 AND coalesce(h.n,0)=0"
    assert free in q and "AND ne.n=1 THEN ne.target_id" in q and q.index("fr.target_id") < q.index("ne.target_id")


def joined(number, listed, funder=MRC, registered=()):
    """The grant a paper's number goes to. listed: the funder's own grants, {id: number}; None: it stays apart. registered: numbers as Europe PMC
    writes them, in the link to the grant's record there."""
    c = DuckC(); c.config = {"number_endings": True}; ex = c.db.execute
    ex("CREATE TABLE resolved (observation_key VARCHAR, stable_id BIGINT, funder_id BIGINT, award_key VARCHAR, is_direct BOOLEAN)")
    for i, n in listed.items():
        ex("INSERT INTO resolved VALUES (?, ?, ?, lower(?), true)", [f"d{i}", i, funder, n])
    ex("INSERT INTO resolved VALUES ('paper', 900, ?, lower(?), false)", [funder, number])
    ex("CREATE TABLE raw_observations (source_funder_id BIGINT, payload STRUCT(provenance VARCHAR, landing_page_url VARCHAR))")
    for n in registered:
        ex("INSERT INTO raw_observations VALUES (?, {'provenance': 'europepmc_grants', 'landing_page_url': ?})", [funder, f"https://europepmc.org/grantfinder/grantdetails?query=gid%3A%22{n}%22%20ga%3A%22X%22"])
    ex("CREATE TABLE shells AS SELECT * FROM resolved WHERE NOT is_direct")
    got = c._run(number_endings.route(c, "shells", "resolved")).fetchall()
    return got[0][2] if got and got[0][1] == 1 else None


@pytest.mark.parametrize("number, listed, grant", [
    ("G0401527", {1: "G0401527/1"}, 1),
    ("g0401527", {1: "G0401527 /1", 2: "G0401528/1"}, 1),
    ("G1001029", {1: "G1001029-E01/1"}, 1),
    ("MR/K00316X", {1: "MR/K00316X/1"}, 1),
    ("G0501107", {1: "G0501107/1", 2: "G0501107/2"}, None),          # two parts: which one can't be told
    ("G0401527/2", {1: "G0401527/1"}, None),                         # another part
    ("G0401527/1", {1: "G0401527"}, None),
    ("MC_UU_12015", {1: "MC_UU_12015/6"}, None),                     # a unit is not one of its programmes
    ("0401527", {1: "G0401527/1"}, None),
])
def test_a_paper_that_leaves_the_ending_out(number, listed, grant):
    assert joined(number, listed) == grant


@pytest.mark.parametrize("number, listed, funder, grant", [
    ("PG/06/145", {1: "PG/06/145/21955"}, BHF, 1),
    ("PG/06/145/21955", {1: "PG/06/145"}, BHF, 1),
    ("PG/06/145/2195", {1: "PG/06/145/21955"}, BHF, 1),              # a digit lost
    ("RG/11/12/29055", {1: "RG/11/12/29052", 2: "PG/11/65/29055"}, BHF, None),      # another grant's serial: the paper misprinted RG/11/12
    ("RG/11/12/29113", {1: "RG/11/12", 2: "FS/PhD/21/29113"}, BHF, None),
    ("PG/06/145/21955", {1: "PG/06/145", 2: "FS/07/001/21990"}, BHF, 1),
    ("PG/08/050", {1: "PG/08/050/23060", 2: "PG/08/050/25135"}, BHF, None),
    ("FS/CRTF/25", {1: "FS/CRTF/25/24768"}, BHF, None),              # no number before the serial
    ("619", {1: "619/01"}, MSS, 1),
    ("G0401527", {1: "G0401527/1"}, ESRC, None),                     # only the funders listed
])
def test_a_serial_joins_unless_it_is_another_grants(number, listed, funder, grant):
    assert joined(number, listed, funder) == grant


def test_a_serial_europe_pmc_lists_counts_when_our_number_lacks_it():
    # FS/06/069/21490 is loaded as our FS/06/069; a paper's FS/06/064/21490 is that grant misprinted, not FS/06/064
    listed = {1: "FS/06/064", 2: "FS/06/069"}
    assert joined("FS/06/064/21490", listed, BHF) == 1
    assert joined("FS/06/064/21490", listed, BHF, ["FS/06/069/21490"]) is None
    assert joined("FS/06/069/21490", listed, BHF, ["FS/06/069/21490"]) == 2
    # a serial on two grants: the number written in full is still the one it names
    assert joined("PG/07/020/22503", {1: "PG/07/020", 2: "FS/CRERF/DJT/24/22503"}, BHF, ["PG/07/020/22503"]) == 1


def loaded(registered, ours):
    """{registered number: number it is loaded under}, the mapping's own SQL. registered: (funder, number, start); ours: (provenance, funder, number, start)."""
    con = duckdb.connect()
    con.execute("CREATE TABLE europepmc_grants_input (funder_id VARCHAR, funder_award_id VARCHAR, start_date VARCHAR)")
    con.execute("CREATE TABLE raw (provenance VARCHAR, funder_id BIGINT, funder_award_id VARCHAR, start_date DATE)")
    for row in registered:
        con.execute("INSERT INTO europepmc_grants_input VALUES (?, ?, ?)", [str(row[0]), *row[1:]])
    for row in ours:
        con.execute("INSERT INTO raw VALUES (?, ?, ?, ?)", list(row))
    ctes = SQL[SQL.index("endings AS ("):SQL.index("-- Grants another funder's feed serves")].rstrip().rstrip(",").replace("openalex.awards.openalex_awards_raw", "raw")
    ctes = ctes.replace("TRY_TO_DATE(g.start_date, 'yyyy-MM-dd')", "TRY_CAST(g.start_date AS DATE)")   # DuckDB has no TRY_TO_DATE
    q = sqlglot.transpile("WITH " + ctes + " SELECT funder_award_id, load_number FROM numbered", read="databricks", write="duckdb")[0]
    return dict(con.execute(q).fetchall())


GTR = "gateway_to_research"


@pytest.mark.parametrize("registered, ours, want", [
    ((MRC, "G0401527", "2006-04-01"), [(GTR, MRC, "G0401527/1", "2006-03-31")], "G0401527/1"),
    ((MRC, "G0401232", "2005-10-01"), [(GTR, MRC, "G0401232/2", "2008-03-31")], "G0401232"),                                     # a later part only
    ((MRC, "G1100643", "2012-01-01"), [(GTR, MRC, "G1100643/1", "2011-12-31"), (GTR, MRC, "G1100643/2", "2013-06-01")], "G1100643/1"),
    ((MRC, "G0401527", None), [(GTR, MRC, "G0401527/1", "2006-03-31")], "G0401527"),                                              # no start to compare
    ((MRC, "G0401527", "2006-04-01"), [(GTR, MRC, "G0401527/1", None)], "G0401527"),                                              # a number from a paper
    ((MRC, "G0401527/2", "2006-04-01"), [(GTR, MRC, "G0401527/1", "2006-04-01")], "G0401527/2"),
    ((MRC, "MR/J000094/1", "2012-04-01"), [(GTR, MRC, "MR/J000094/1", "2012-04-01")], "MR/J000094/1"),
    ((BHF, "PG/06/145/21955", "2007-01-01"), [("bhf_annual_reports", BHF, "PG/06/145", None)], "PG/06/145"),
    ((BHF, "PG/06/145/21955", "2007-01-01"), [("bhf_annual_reports", BHF, "PG/06/145/21955", None), ("bhf_annual_reports", BHF, "PG/06/145", None)], "PG/06/145/21955"),
    ((MSS, "619", "2001-01-01"), [("ms_society_grants", MSS, "619/01", None)], "619/01"),
    ((MRC, "G110379", "2012-01-04"), [(GTR, MRC, "G110379/1", "2012-01-04")], "G110379/1"),                                       # six digits
    ((ESRC, "ES/L002892", "2014-03-01"), [(GTR, ESRC, "ES/L002892/1", "2014-03-01")], "ES/L002892"),
])
def test_a_registered_grant_takes_the_number_we_serve_it_under(registered, ours, want):
    assert loaded([registered], ours) == {registered[1]: want}


def test_one_registered_grant_a_number():
    rows = [(BHF, "RE/08/001", None), (BHF, "RE/08/001/23904", "2008-04-01")]
    assert loaded(rows, [("bhf_annual_reports", BHF, "RE/08/001/23904", None)]) == {"RE/08/001/23904": "RE/08/001/23904"}


def test_two_parts_of_one_undated_number_stay_two():
    assert loaded([(MSS, "619/01", None), (MSS, "619/02", None)], [("ms_society_grants", MSS, "619", None)]) == {"619/01": "619/01", "619/02": "619/02"}
    assert loaded([(MSS, "619", None), (MSS, "619/01", None), (MSS, "619/02", None)], [("ms_society_grants", MSS, "619", None), ("ms_society_grants", MSS, "619/01", None)]) == {
        "619": "619", "619/01": "619/01", "619/02": "619/02"}
    assert loaded([(MSS, "619", None)], [("ms_society_grants", MSS, "619/01", None), ("ms_society_grants", MSS, "619/02", None)]) == {"619": "619"}
    assert loaded([(MSS, "619/01", None), (MSS, "619", None)], [("ms_society_grants", MSS, "619", None)]) == {"619": "619"}


def test_both_places_use_the_same_patterns():
    listed = re.findall(r"\((\d+), '(\^[^\n]*\$)'\)", SQL[SQL.index("endings AS ("):SQL.index("our_numbers AS (")])
    assert [(int(f), p) for f, p in listed] == [(f, p) for f, _, p, _ in number_endings.ENDINGS]
