"""Funding links (lib/funding_links.py, oxjob #2014): one row per funding claim, and End 2 End's funders step (in
CreateWorksEnriched) serves the view work_funders over it.

The serving tests run the real SQL on DuckDB (the builder, the view in sql/NIGHTLY-DDL.sql, and the funders step's redirects through
sqlglot) on one fixture with every case the old six-leg funders cell handled: a merged funder, a withdrawn funder, a text name off the
keep list, a grant link a SUPPRESS list took out (it keeps its funder), a pinned list, GtR with and without a paper, the union's
provenances, and one pair named by several legs. EXPECTED is what the old cell gave on this fixture (asserted equal at 820bfa1f,
before the switch); on 30 Nov's real inputs the two gave the same work.funders for all 38,383,112 works (oxjob #2014 COMPARE)."""
import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))
import funding_links  # noqa: E402
import work_awards  # noqa: E402

duckdb = pytest.importorskip("duckdb")
sqlglot = pytest.importorskip("sqlglot")

WORKS_ENRICHED = ROOT.parents[1] / "end2end/CreateWorksEnriched.ipynb"
DDL = (ROOT / "sql/NIGHTLY-DDL.sql").read_text()
F = "https://openalex.org/F"
G = "https://openalex.org/G"


class Row(dict):
    __getattr__ = dict.__getitem__


class DuckC:
    """A Nightly stand-in on DuckDB: artifacts become tables named r+name, bind() makes {view}_v, swap() copies."""
    def __init__(self, db):
        self.db, self.r, self.counts, self.checks = db, "", {}, {}
        self.config = {"funding_links": {"output": "work_funding_links", "inputs": {
            "fulltext_work_funders": "openalex.works.fulltext_work_funders", "funder_names_keep": "openalex.common.funder_names_keep",
            "funder_reported_work_funders": "openalex.awards.funder_reported_work_funders"}}, "family_min_ratio": 0.98}
        self.swapped = {}

    @staticmethod
    def t(q):
        return q.replace("LEFT ANTI JOIN", "ANTI JOIN").replace(":rid", "'r1'")

    def sql(self, q):
        try:
            cur = self.db.execute(self.t(q))
        except duckdb.CatalogException as exc:            # Spark's wording for a missing table
            raise RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] " + str(exc)) from exc
        cols = [d[0] for d in cur.description]
        rows = [Row(zip(cols, r)) for r in cur.fetchall()]
        return type("Result", (), {"collect": lambda self: rows})()

    def artifact(self, name, q, params=None):
        self.db.execute(f"CREATE OR REPLACE TABLE {self.r}{name} AS {self.t(q)}")
        return self.r + name

    def write(self, q, params=None):
        return self.sql(q)

    def zero(self, name, q):
        rows = self.sql(f"SELECT * FROM ({q}) x LIMIT 20").collect()
        self.checks[name] = not rows
        if rows:
            raise RuntimeError(name + repr(rows))

    def count(self, name, relation):
        self.counts[name] = n = self.sql(f"SELECT count(*) n FROM {relation} x").collect()[0].n
        return n

    def bind(self, view, relation):
        self.db.execute(f"CREATE OR REPLACE VIEW {view}_v AS SELECT * FROM {relation}")

    def require(self, condition, name):
        if not condition:
            raise RuntimeError(name)

    def swap(self, mapping):
        for dest, src in mapping.items():
            self.db.execute(f"CREATE OR REPLACE TABLE {dest} AS SELECT * FROM {src}")
            self.swapped[dest] = src


def table(db, name, cols, rows):
    db.execute(f"CREATE TABLE {name} ({cols})")
    for r in rows:
        db.execute(f"INSERT INTO {name} VALUES ({','.join('?' * len(r))})", r)


def award(i, funder, name):
    return {"id": G + str(i), "display_name": None, "funder_award_id": "n" + str(i), "funder_id": F + str(funder), "funder_display_name": name}


def fixture():
    db = duckdb.connect()
    db.execute("ATTACH ':memory:' AS openalex")
    for s in ("funders", "mid", "works", "common", "awards"):
        db.execute(f"CREATE SCHEMA openalex.{s}")
    # registry: 3 merged into 4; 5 withdrawn; 2 has no ROR
    table(db, "openalex.funders.funders", "funder_id BIGINT, display_name VARCHAR, ror_id VARCHAR, merge_into_id BIGINT", [
        (1, "NIH", "r1", None), (2, "NSF", None, None), (3, "Wellcome (old)", "r3", 4), (4, "Wellcome", "r4", None),
        (5, "Withdrawn Org", None, None), (6, "JSPS", "r6", None), (7, "ANR", "r7", None)])
    table(db, "openalex.funders.deleted_funders", "funder_id BIGINT", [(5,)])
    table(db, "openalex.mid.work_funder", "paper_id BIGINT, funder_id BIGINT, award VARCHAR, award_ids VARCHAR[]",
          [(10, 1, None, []), (11, 3, None, [])])
    table(db, "openalex.works.fulltext_work_funders", "work_id BIGINT, funder_name VARCHAR, funder_display_name VARCHAR, funder_id VARCHAR, ror_id VARCHAR, doi VARCHAR", [
        (12, "NSF", "NSF", F + "2", None, None), (12, "Wellcome Trust", "Wellcome", F + "3", None, None),
        (13, "a name off the list", "NIH", F + "1", None, None), (14, "Withdrawn", "Withdrawn Org", F + "5", None, None),
        (10, "NIH", "NIH", F + "1", None, None)])
    table(db, "openalex.common.funder_names_keep", "name VARCHAR", [("NSF",), ("Wellcome Trust",), ("Withdrawn",), ("NIH",)])
    table(db, "openalex.awards.gtr_awards", "id BIGINT, funder STRUCT(id VARCHAR, display_name VARCHAR), work_id BIGINT", [
        (900, {"id": F + "4", "display_name": "Wellcome"}, 15), (901, {"id": F + "1", "display_name": "NIH"}, None)])
    table(db, "openalex.awards.crossref_work_funders", "work_id BIGINT, funder_id BIGINT, award_ids VARCHAR[]", [(16, 2, ["a"]), (10, 1, [])])
    table(db, "openalex.awards.funder_reported_work_funders", "work_id BIGINT, funder_id BIGINT, provenance VARCHAR", [
        (17, 6, "kaken_work_funders"), (17, 6, "europepmc_work_funders"), (18, 7, "anr_work_funders"), (18, 3, "datacite_work_funders")])
    # the paper-side readers' own tables, as the night binds them (read only for a reader in funding_links.direct_claims)
    for leg, rows in (("europepmc", [(17, 6, [])]), ("datacite", [(18, 3, [])]), ("pubmed", [])):
        table(db, f"openalex.awards.{leg}_work_funders", "work_id BIGINT, funder_id BIGINT, award_ids VARCHAR[]", rows)
    table(db, "openalex.works.funder_work_survivors", "loser_work_id BIGINT, survivor_work_id BIGINT", [])
    table(db, "openalex.works.openalex_works_build", "id BIGINT, funders STRUCT(id VARCHAR, display_name VARCHAR, ror VARCHAR)[]",
          [(w, []) for w in range(10, 25)])
    # tonight's grant links (work_awards.py scratch): 21 merged into 20; work 19's link to G501 is SUPPRESSed; G503 comes from a list
    A = "work_id BIGINT, award STRUCT(id VARCHAR, display_name VARCHAR, funder_award_id VARCHAR, funder_id VARCHAR, funder_display_name VARCHAR), release_id VARCHAR"
    table(db, "awards_candidate", "id BIGINT, funder STRUCT(id VARCHAR, display_name VARCHAR)", [
        (500, {"id": F + "1", "display_name": "NIH"}), (501, {"id": F + "2", "display_name": "NSF"}),
        (502, {"id": F + "3", "display_name": "Wellcome (old)"}), (503, {"id": F + "6", "display_name": "JSPS"})])
    table(db, "work_links_moved", "work_id BIGINT, original_work_id BIGINT, stable_id BIGINT, from_list BOOLEAN, source VARCHAR, evidence VARCHAR", [
        (20, 20, 500, False, "crossref_work_funders", "r01"), (20, 20, 500, False, "europepmc_work_funders", "r01"),
        (20, 21, 502, False, "grobid", "x1"), (19, 19, 501, False, "pubmed_work_funders", "n5"),
        (22, 22, 503, True, "kaken_direct_v1", "kaken_list"), (15, 15, 500, False, "gtr", None)])
    table(db, "list_suppress_keyed", "list_name VARCHAR, work_id BIGINT, award_id BIGINT, reason VARCHAR, served_work_id BIGINT, award_url VARCHAR",
          [("wrong_funder_w1", 19, 501, "wrong", 19, G + "501")])
    # a person's funder curations (oxjob #2652; none by default) and tonight's merged works (21 merged into 20)
    db.execute("CREATE TABLE funder_curations_keyed (curation_id VARCHAR, served_work_id BIGINT, funder_stable_id BIGINT, action VARCHAR, "
               "not_applied VARCHAR, work_id BIGINT AS (served_work_id), funder_id BIGINT AS (funder_stable_id))")   # as written: no merge
    table(db, "work_survivors", "loser_work_id BIGINT, survivor_work_id BIGINT", [(21, 20)])
    table(db, "list_audit", "action VARCHAR, list_name VARCHAR, list_version BIGINT, source VARCHAR, work_id BIGINT, "
          "served_work_id BIGINT, list_award VARCHAR, award_stable_id BIGINT, status VARCHAR, detail VARCHAR, reason VARCHAR, "
          "award VARCHAR, release_id VARCHAR", [])   # list_legs.apply's, written before this table
    served = [(20, award(500, 1, "NIH"), "r1"), (20, award(502, 3, "Wellcome (old)"), "r1"), (22, award(503, 6, "JSPS"), "r1"),
              (15, award(500, 1, "NIH"), "r1")]
    table(db, "work_awards_candidate", A, served)
    table(db, "openalex.awards.work_awards", A, served)
    table(db, "openalex.awards.work_award_list_audit", "action VARCHAR, status VARCHAR, served_work_id BIGINT, award STRUCT(id VARCHAR, display_name VARCHAR, funder_award_id VARCHAR, funder_id VARCHAR, funder_display_name VARCHAR)",
          [("SUPPRESS", "REMOVED", 19, award(501, 2, "NSF"))])
    for view, rel in (("work_funder", "openalex.mid.work_funder"), ("gtr", "openalex.awards.gtr_awards"),
                      ("crossref_work_funders", "openalex.awards.crossref_work_funders"), ("live_funders", "openalex.funders.funders"),
                      ("europepmc_work_funders", "openalex.awards.europepmc_work_funders"),
                      ("datacite_work_funders", "openalex.awards.datacite_work_funders"),
                      ("pubmed_work_funders", "openalex.awards.pubmed_work_funders")):
        db.execute(f"CREATE VIEW {view}_v AS SELECT * FROM {rel}")
    return db


EXPECTED = [(10, F + "1", "NIH", "r1"), (11, F + "4", "Wellcome", "r4"), (12, F + "2", "NSF", None), (12, F + "4", "Wellcome", "r4"),
            (15, F + "1", "NIH", "r1"), (15, F + "4", "Wellcome", "r4"), (16, F + "2", "NSF", None), (17, F + "6", "JSPS", "r6"),
            (18, F + "4", "Wellcome", "r4"), (18, F + "7", "ANR", "r7"), (19, F + "2", "NSF", None), (20, F + "1", "NIH", "r1"),
            (20, F + "4", "Wellcome", "r4"), (22, F + "6", "JSPS", "r6")]


def funders_step():
    """The query of End 2 End's funders step, found by the view it reads, so moving or renaming the step doesn't break the test."""
    view = "openalex.awards.work_funders"
    cells = ["".join(c["source"]) for c in json.loads(WORKS_ENRICHED.read_text())["cells"] if c["cell_type"] == "code"]
    ctes = [cte.this for cell in cells if view in cell
            for cte in sqlglot.parse_one(cell.replace("%sql", ""), read="databricks").find_all(sqlglot.exp.CTE)
            if view in map(sqlglot.exp.table_name, cte.this.find_all(sqlglot.exp.Table))]
    assert len(ctes) == 1, f"{len(ctes)} steps in CreateWorksEnriched read {view}, not 1"
    return ctes[0].sql("duckdb")


def served_pairs(db):
    """The funders step's (work, funder) pairs after tonight's work redirects, before it rolls them into work.funders arrays."""
    return sorted(db.execute(f"SELECT DISTINCT work_id, id, display_name, ror FROM ({funders_step()})").fetchall())


def view_sql():
    stmt = [s for s in DDL.split(";") if "CREATE OR REPLACE VIEW {P}work_funders" in s][0]
    return stmt.split(" AS ", 1)[1].replace("{P}", "").replace("LEFT ANTI JOIN", "ANTI JOIN")


def built():
    """The builder, then what the night's swap and the one-time DDL do: the table and the view End 2 End reads."""
    db = fixture()
    c = DuckC(db)
    links = funding_links.run(c)
    db.execute(f"CREATE TABLE work_funding_links AS SELECT * FROM {links}")
    db.execute(f"CREATE VIEW openalex.awards.work_funders AS {view_sql()}")
    return db, c, links


def test_funders_step_serves_what_the_six_legs_served():
    db, c, links = built()
    assert sorted(db.execute(view_sql()).fetchall()) == EXPECTED
    assert served_pairs(db) == EXPECTED


def test_funders_step_still_applies_tonights_work_redirects():
    """A merged-away paper's funders move to its survivor; while the loser is still a live row it keeps them too (as before)."""
    db, c, links = built()
    db.execute("INSERT INTO openalex.works.funder_work_survivors VALUES (12, 23), (16, 24)")
    db.execute("DELETE FROM openalex.works.openalex_works_build WHERE id = 16")
    moved = [(23, F + "2", "NSF", None), (23, F + "4", "Wellcome", "r4"), (24, F + "2", "NSF", None)]
    assert served_pairs(db) == sorted([p for p in EXPECTED if p[0] != 16] + moved)


def test_each_claim_is_a_row_with_its_source():
    db, c, links = built()
    rows = sorted(db.execute("SELECT work_id,target,funder_id,award_id,source,evidence,status,status_reason,release_id FROM work_funding_links").fetchall(),
                  key=lambda r: tuple(str(x) for x in r))
    assert (20, "award", 1, 500, "crossref_deposit", "r01", "served", None, "r1") in rows
    assert (20, "award", 1, 500, "europepmc", "r01", "served", None, "r1") in rows        # one link, two sources: two rows
    assert (20, "award", 4, 502, "fulltext", "x1", "served", None, "r1") in rows           # grant's funder 3 merged into 4
    assert (19, "award", 2, 501, "pubmed", "n5", "suppressed", "wrong_funder_w1", "r1") in rows
    assert (22, "award", 6, 503, "kaken_direct_v1", "kaken_list", "served", None, "r1") in rows   # a list keeps its own source
    assert (15, "award", 1, 500, "gtr", None, "served", None, "r1") in rows
    assert (10, "funder", 1, None, "legacy", None, "served", None, "r1") in rows
    assert (10, "funder", 1, None, "fulltext", "NIH", "served", None, "r1") in rows
    assert (10, "funder", 1, None, "crossref_deposit", None, "served", None, "r1") in rows
    assert (11, "funder", 4, None, "legacy", None, "served", None, "r1") in rows
    assert (15, "funder", 4, None, "gtr", "900", "served", None, "r1") in rows
    assert (17, "funder", 6, None, "funder_list:kaken", None, "served", None, "r1") in rows
    assert (17, "funder", 6, None, "europepmc", None, "served", None, "r1") in rows
    assert (18, "funder", 7, None, "funder_list:anr_opendata", None, "served", None, "r1") in rows
    assert (18, "funder", 4, None, "datacite_deposit", None, "served", None, "r1") in rows
    assert (14, "funder", 5, None, "fulltext", "Withdrawn", "served", None, "r1") in rows   # the claim stays; the view drops the funder
    assert not [r for r in rows if r[0] == 13]                                              # a name off the keep list is no claim
    assert len(rows) == 19                                                                 # 13 funder rows, 6 grant rows
    assert c.counts["funding_links_served_pairs"] == 15 and links == "funding_links" and not c.swapped   # NightlyGrants swaps it
    assert c.checks == {"FUNDING_LINKS_AWARDS_EQUAL": True} and c.counts["funding_links_rows_without_ids"] == 0


def test_a_text_that_gives_a_doi_as_number_and_as_citation_is_one_claim():
    """GROBID's number can be the DOI step 5e reads in the same text (19,629 pairs on 16 Dec 2026): both are 'fulltext', so one row."""
    db = fixture()
    for source in ("grobid", "grant_doi_mentions"):
        db.execute("INSERT INTO work_links_moved (work_id,stable_id,source,evidence) VALUES (20, 502, ?, '10.35802/203139')", [source])
    links = funding_links.run(DuckC(db))
    rows = db.execute(f"SELECT source,evidence,status FROM {links} WHERE target='award' AND work_id=20 AND award_id=502").fetchall()
    assert sorted(rows) == [("fulltext", "10.35802/203139", "served"), ("fulltext", "x1", "served")]


def test_an_unreadable_or_unknown_funder_id_is_kept_not_served_and_never_stops_the_night():
    """The one deliberate difference from the old six-leg cell (0 such rows served on 30 Nov): it served a funder id the registry
    doesn't hold under the paper's own name, and an unreadable id as it came. Here the row is kept and counted, and the view serves
    neither, as it doesn't serve a withdrawn funder."""
    db = fixture()
    db.execute("INSERT INTO openalex.works.fulltext_work_funders VALUES (12, 'NSF', 'Odd', 'F2', NULL, NULL)")
    db.execute("INSERT INTO openalex.awards.crossref_work_funders VALUES (16, 999, []), (16, NULL, [])")
    c = DuckC(db)
    links = funding_links.run(c)
    assert c.counts["funding_links_rows_without_ids"] == 2                              # 'F2' and NULL; 999 is readable
    assert db.execute(f"SELECT count(*) FROM {links} WHERE work_id = 16 AND funder_id = 999").fetchone()[0] == 1
    db.execute(f"CREATE TABLE work_funding_links AS SELECT * FROM {links}")
    assert sorted(db.execute(view_sql()).fetchall(), key=repr) == sorted(EXPECTED, key=repr)


def served_with(db, direct):
    c = DuckC(db)
    c.config["funding_links"]["direct_claims"] = direct
    links = funding_links.run(c)
    db.execute(f"CREATE OR REPLACE TABLE work_funding_links AS SELECT * FROM {links}")
    return sorted(db.execute(view_sql()).fetchall(), key=repr), c


def test_a_direct_reader_follows_its_own_table_not_the_add_only_union():
    """Casey's review, 3 Dec: the union never drops a pair, so a link its own source dropped stayed served. A reader listed in
    direct_claims is read from its own table: a pair only the union still holds leaves the paper, a pair only the reader has
    arrives, and a reader not listed (DataCite here) is still read from the union, unchanged."""
    db = fixture()
    db.execute("INSERT INTO openalex.awards.funder_reported_work_funders VALUES (24, 7, 'europepmc_work_funders'), "
               "(23, 6, 'datacite_work_funders')")                                                 # union only
    db.execute("INSERT INTO openalex.awards.europepmc_work_funders VALUES (23, 2, [])")            # Europe PMC's table only
    served, c = served_with(db, ["europepmc_work_funders"])
    assert (23, F + "2", "NSF", None) in served and not [p for p in served if p[0] == 24]
    assert (23, F + "6", "JSPS", "r6") in served                                                   # DataCite: still the union
    assert sorted(set(served) - {(23, F + "2", "NSF", None), (23, F + "6", "JSPS", "r6")}, key=repr) == sorted(EXPECTED, key=repr)
    rows = db.execute("SELECT work_id, funder_id, source FROM work_funding_links WHERE target = 'funder' AND source = 'europepmc' "
                      "ORDER BY 1").fetchall()
    assert rows == [(17, 6, "europepmc"), (23, 2, "europepmc")]                                    # the same source label as before


def test_all_three_readers_direct_and_the_funders_own_lists_still_from_the_union():
    db = fixture()
    db.execute("DELETE FROM openalex.awards.datacite_work_funders")                                # DataCite dropped (18, 3)
    db.execute("INSERT INTO openalex.awards.funder_reported_work_funders VALUES (24, 1, 'pubmed_work_funders')")   # union only
    db.execute("INSERT INTO openalex.awards.pubmed_work_funders VALUES (11, 1, ['R01'])")          # PubMed's table only
    served, c = served_with(db, list(funding_links.PAPER_READERS))
    gone, new = {(18, F + "4", "Wellcome", "r4"), (24, F + "1", "NIH", "r1")}, {(11, F + "1", "NIH", "r1")}
    assert set(served) == (set(EXPECTED) - gone) | new
    assert (17, F + "6", "JSPS", "r6") in served and (18, F + "7", "ANR", "r7") in served       # KAKEN and ANR: funders' own lists


def test_a_direct_claim_that_is_not_a_paper_reader_stops_the_night():
    for bad in (["crossref_work_funders"], ["kaken_work_funders"], ["europepmc_work_funders", "europepmc_work_funders"]):
        c = DuckC(fixture())
        c.config["funding_links"]["direct_claims"] = bad
        with pytest.raises(RuntimeError, match="FUNDING_LINKS_DIRECT_CLAIMS"):
            funding_links.run(c)


def test_the_prod_configs_direct_claims_are_readers_the_night_binds():
    import nightly_runtime
    cfg = json.loads((ROOT / "config.prod.json").read_text())
    direct = cfg["funding_links"].get("direct_claims", [])
    assert set(direct) <= set(funding_links.PAPER_READERS) <= nightly_runtime.REQUIRED_INPUTS <= set(cfg["inputs"])
    assert {p for p in funding_links.PAPER_READERS} <= set(funding_links.SOURCE)


def test_served_grant_rows_must_equal_work_awards():
    db = fixture()
    db.execute(f"INSERT INTO work_awards_candidate VALUES (23, {{'id': '{G}504', 'display_name': NULL, 'funder_award_id': 'n', 'funder_id': '{F}1', 'funder_display_name': 'NIH'}}, 'r1')")
    with pytest.raises(RuntimeError, match="FUNDING_LINKS_AWARDS_EQUAL"):
        funding_links.run(DuckC(db))


def test_a_drop_in_served_pairs_stops_the_publish():
    db = fixture()
    db.execute("CREATE TABLE work_funding_links AS SELECT 1::BIGINT work_id,'funder' AS target,f::BIGINT funder_id,NULL::BIGINT award_id,'x' AS source,"
               "NULL evidence,'served' status,NULL status_reason,'r0' release_id FROM range(100, 200) t(f)")
    c = DuckC(db)
    with pytest.raises(RuntimeError, match="FUNDING_LINKS_PAIRS_DROP"):
        funding_links.run(c)
    assert not c.swapped


def last_night(db, rows):
    """Last night's published table: (first work, how many works, funder, source) funder claims."""
    db.execute("CREATE TABLE work_funding_links (work_id BIGINT, target VARCHAR, funder_id BIGINT, award_id BIGINT, source VARCHAR, "
               "evidence VARCHAR, status VARCHAR, status_reason VARCHAR, release_id VARCHAR)")
    for first, n, funder, source in rows:
        db.execute("INSERT INTO work_funding_links SELECT f, 'funder', ?, NULL, ?, NULL, 'served', NULL, 'r0' FROM range(?, ?) t(f)",
                   [funder, source, first, first + n])


def reader_night(db, tables, **fuse):
    """A night that reads PubMed and Europe PMC from their own tables (tables: {leg: rows}), against last_night's."""
    for leg, rows in tables.items():
        db.execute(f"DELETE FROM openalex.awards.{leg}_work_funders")
        db.executemany(f"INSERT INTO openalex.awards.{leg}_work_funders VALUES (?, ?, [])", rows)
    c = DuckC(db)
    c.config["funding_links"].update(direct_claims=["europepmc_work_funders", "pubmed_work_funders"], min_ratio=0, reader_drop={
        "source_min_ratio": 0.9, "funder_min_ratio": 0.7, "funder_min_pairs": 10, "reviewed": {}, **fuse})
    funding_links.run(c)
    return c


def test_a_half_written_reader_table_stops_the_publish():
    """A reader read from its own table has no add-only copy behind it: far fewer pairs than last night served from it stop the night."""
    db = fixture()
    last_night(db, [(100, 20, 1, "pubmed"), (17, 1, 6, "europepmc")])
    with pytest.raises(RuntimeError, match="FUNDING_LINKS_SOURCE_DROP: pubmed 20 -> 17"):
        reader_night(db, {"pubmed": [(w, 1) for w in range(100, 117)]})


def test_one_funder_losing_a_large_share_of_a_readers_papers_stops_the_publish():
    """4 Dec 2026: a reader rule cut most of one funder's papers (JSPS) while the reader's total barely moved. A funder whose drop was
    reviewed passes down to the floor it was given, one under funder_min_pairs isn't judged, and a funder merged tonight is counted under its survivor."""
    night = {"pubmed": [(w, 1) for w in range(100, 300)] + [(w, 6) for w in range(300, 306)]}       # JSPS: 6 of 20 left
    db = fixture()
    last_night(db, [(100, 200, 1, "pubmed"), (300, 20, 6, "pubmed"), (17, 1, 6, "europepmc")])
    with pytest.raises(RuntimeError, match="FUNDING_LINKS_FUNDER_DROP: pubmed F6 20 -> 6$"):
        reader_night(db, night)
    with pytest.raises(RuntimeError, match="FUNDING_LINKS_FUNDER_DROP: pubmed F6 20 -> 6$"):
        reader_night(db, night, reviewed={"pubmed": {"6": 7}})
    c = reader_night(db, night, reviewed={"pubmed": {"6": 6}})
    assert (c.counts["funding_links_pubmed_pairs_before"], c.counts["funding_links_pubmed_pairs"]) == (220, 206)
    reader_night(db, night, funder_min_pairs=21)
    db = fixture()
    last_night(db, [(100, 20, 3, "pubmed"), (17, 1, 6, "europepmc")])                               # F3 merged into F4
    reader_night(db, {"pubmed": [(w, 4) for w in range(100, 120)]})


def test_rows_without_a_funder_id_are_no_drop():
    """A row whose funder can't be read is kept, not served: the same 20 on both nights are neither a lost funder nor part of the total."""
    db = fixture()
    last_night(db, [(100, 30, 1, "pubmed"), (200, 20, None, "pubmed"), (17, 1, 6, "europepmc")])
    c = reader_night(db, {"pubmed": [(w, 1) for w in range(100, 130)] + [(w, None) for w in range(200, 220)]})
    assert (c.counts["funding_links_pubmed_pairs_before"], c.counts["funding_links_pubmed_pairs"]) == (30, 30)


def test_a_check_run_builds_and_publishes_nothing():
    db = fixture()
    c = DuckC(db)
    c.config["stop_before_apply"] = True
    assert funding_links.run(c) == "funding_links" and c.counts["funding_links_served_pairs"] == 15


def test_every_leg_has_a_source_and_the_view_uses_the_builders_rule():
    assert {leg[0] for leg in work_awards.LEGS} <= set(funding_links.SOURCE)
    assert funding_links.SERVED in DDL
    assert re.search(r"CREATE OR REPLACE VIEW \{P\}work_funders AS .*FROM \{P\}work_funding_links", DDL, re.S)



def test_a_persons_funder_add_and_remove(monkeypatch):
    """oxjob #2652: an add is one more served claim (source 'person'); a remove sets every row of that (work, funder) 'removed',
    including a grant row list_legs took out as 'funder_removed', so the funder leaves the paper; a grant remove keeps the funder."""
    db = fixture()
    db.executemany("INSERT INTO funder_curations_keyed VALUES (?, ?, ?, ?, ?)", [
        ("c1", 24, 7, "ADD", None),          # ANR on a paper with no funder
        ("c2", 18, 4, "REMOVE", None),       # Wellcome off 18 (its claim came as F3, merged into F4)
        ("c3", 20, 4, "REMOVE", None),       # Wellcome off 20: its grant G502 was taken out by list_legs (row below)
        ("c4", 16, 2, "REMOVE", "SUPERSEDED"),   # a row that lost: nothing happens
        ("c5", 24, 1, "REMOVE", None)])          # NIH off 24, which doesn't carry NIH: NOT_SERVED, as for a grant
    # list_legs.apply's audit: the grant row c3 took off; each funder curation's own row is written by funding_links
    db.execute("INSERT INTO list_audit VALUES ('SUPPRESS', 'curations', NULL, 'c3', 20, 20, '502', 502, 'REMOVED', 'funder', "
               "'funder_removed', NULL, 'r1')")
    db.execute(f"INSERT INTO list_suppress_keyed VALUES ('curations', 21, 502, 'funder_removed', 20, '{G}502')")
    db.execute(f"DELETE FROM work_awards_candidate WHERE work_id = 20 AND award.id = '{G}502'")
    c = DuckC(db)
    links = funding_links.run(c)
    db.execute(f"CREATE TABLE work_funding_links AS SELECT * FROM {links}")
    db.execute(f"CREATE VIEW openalex.awards.work_funders AS {view_sql()}")
    got = sorted(db.execute("SELECT work_id, id, display_name, ror FROM openalex.awards.work_funders").fetchall())
    want = sorted(set(EXPECTED) - {(18, F + "4", "Wellcome", "r4"), (20, F + "4", "Wellcome", "r4")} | {(24, F + "7", "ANR", "r7")})
    assert got == want
    rows = db.execute("SELECT work_id, target, funder_id, award_id, source, evidence, status, status_reason FROM work_funding_links "
                      "WHERE status = 'removed' OR source = 'person' ORDER BY 1, 2, 4").fetchall()
    assert rows == [(18, "funder", 4, None, "datacite_deposit", None, "removed", "person"),
                    (20, "award", 4, 502, "fulltext", "x1", "removed", "person"),
                    (24, "funder", 7, None, "person", "c1", "served", None)]
    audit = dict(db.execute("SELECT source, status FROM list_audit WHERE award_stable_id IS NULL").fetchall())
    assert audit == {"c1": "ADDED", "c2": "REMOVED", "c3": "REMOVED", "c4": "SUPERSEDED", "c5": "NOT_SERVED"}
    assert db.execute("SELECT count(*) FROM list_audit WHERE detail <> 'funder' OR list_award NOT LIKE 'F%' "
                      "AND award_stable_id IS NULL").fetchone()[0] == 0
    assert {k: v for k, v in c.counts.items() if k.startswith("funder_curations_")} == {
        "funder_curations_added": 1, "funder_curations_removed": 2, "funder_curations_superseded": 1, "funder_curations_not_served": 1}


def test_a_funder_add_the_paper_already_carries_reads_already_linked(monkeypatch):
    """An add of a funder another source already serves on the paper changes nothing it shows: ALREADY_LINKED, as for a grant."""
    db = fixture()
    db.execute("INSERT INTO funder_curations_keyed VALUES ('c1', 18, 4, 'ADD', NULL)")     # Wellcome on 18 (a deposit says so)
    funding_links.run(DuckC(db))
    assert db.execute("SELECT source, status, detail FROM list_audit").fetchall() == [("c1", "ALREADY_LINKED", "funder")]
