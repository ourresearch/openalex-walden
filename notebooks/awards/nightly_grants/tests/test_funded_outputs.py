"""An award's funded_outputs and funded_outputs_count come from the night's own links (oxjob #1766), so an award and its works agree.
The SQL runs in DuckDB via sqlglot, as test_award_country.py; those tests are skipped without them. No warehouse, no network."""
import pathlib
import sys
import types

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))

import work_awards

W = "https://openalex.org/W{}".format
G = "https://openalex.org/G{}".format


class DuckC:
    """Runs each artifact and check as the night would, on in-memory tables named without the scratch prefix."""
    r = ""

    def __init__(self, links, served, awards=(1, 2, 3)):
        self.sqlglot = pytest.importorskip("sqlglot")
        self.con = pytest.importorskip("duckdb").connect()
        self.checks, self.counts = {}, {}
        self.con.execute("CREATE TABLE work_awards_candidate (work_id BIGINT, award STRUCT(id VARCHAR, display_name VARCHAR))")
        for work, award in links:
            self.con.execute("INSERT INTO work_awards_candidate VALUES (?, {'id': ?, 'display_name': 'x'})", [work, G(award)])
        self.con.execute("CREATE TABLE works_v (id BIGINT)")
        self.con.executemany("INSERT INTO works_v VALUES (?)", [[w] for w in served])
        # the columns as build_awards.project leaves them: placeholders between other fields
        self.con.execute("CREATE TABLE awards_candidate (id BIGINT, display_name VARCHAR, funded_outputs VARCHAR[], funded_outputs_count BIGINT, release_id VARCHAR)")
        self.con.executemany("INSERT INTO awards_candidate VALUES (?, 'award', [], 0, 'r1')", [[a] for a in awards])

    def run(self, query):
        return self.con.execute(self.sqlglot.transpile(query, read="spark", write="duckdb")[0])

    def sql(self, query, params=None):
        return types.SimpleNamespace(columns=[d[0] for d in self.run(query).description])

    def artifact(self, name, query, params=None):
        self.run(f"CREATE OR REPLACE TABLE {name} AS {query}")
        return name

    def zero(self, name, query):
        rows = self.run(query).fetchall()
        self.checks[name] = not rows
        if rows:
            raise RuntimeError(name + ": " + repr(rows))

    def count(self, name, relation):
        self.counts[name] = self.run(f"SELECT count(*) FROM {relation}").fetchone()[0]

    def require(self, condition, name):
        if not condition:
            raise RuntimeError(name)

    def awards(self):
        rows = self.con.execute("SELECT id, funded_outputs, funded_outputs_count FROM awards_candidate ORDER BY id").fetchall()
        return {r[0]: (r[1], r[2]) for r in rows}


def test_award_lists_tonights_links_first_100_by_work_id_and_counts_them_all():
    links = [(w, 1) for w in range(250, 0, -1)] + [(7, 2), (900, 2)]
    c = DuckC(links, served=list(range(1, 251)) + [900])
    work_awards.funded_outputs(c)
    got = c.awards()
    assert got[1] == ([W(i) for i in range(1, 101)], 250)        # numeric order, not text order (W10 after W9)
    assert got[2] == ([W(7), W(900)], 2)
    assert got[3] == ([], 0)                                      # no links: an empty list, never NULL
    assert c.counts["awards_with_more_outputs_than_shown"] == 1
    assert c.checks == {"FUNDED_OUTPUTS_SAME_ROWS": True, "FUNDED_OUTPUTS_MATCH_LINKS": True}


def test_a_link_on_a_work_that_is_not_served_is_not_counted():
    # 55 was merged away and its survivor is not served: the works side cannot show the link, so the award does not count it
    c = DuckC([(5, 1), (55, 1), (55, 2)], served=[5])
    work_awards.funded_outputs(c)
    assert c.awards() == {1: ([W(5)], 1), 2: ([], 0), 3: ([], 0)}


def test_the_other_columns_and_their_order_are_untouched():
    c = DuckC([(5, 1)], served=[5])
    work_awards.funded_outputs(c)
    assert [d[0] for d in c.con.execute("SELECT * FROM awards_candidate").description] == \
        ["id", "display_name", "funded_outputs", "funded_outputs_count", "release_id"]
    assert c.con.execute("SELECT count(*) FROM awards_candidate WHERE display_name='award' AND release_id='r1'").fetchone()[0] == 3


def test_the_guard_stops_the_night_when_a_link_has_no_award_document():
    c = DuckC([(5, 1), (6, 99)], served=[5, 6])                  # award 99 has links and no document
    with pytest.raises(RuntimeError, match="FUNDED_OUTPUTS_MATCH_LINKS"):
        work_awards.funded_outputs(c)


def test_the_award_side_no_longer_reads_the_pinned_works():
    build = (ROOT / "lib" / "build_awards.py").read_text()
    assert "award_aggregates" not in build
    assert "CAST(array() AS ARRAY<STRING>) funded_outputs,CAST(0 AS BIGINT) funded_outputs_count" in build
    src = (ROOT / "lib" / "work_awards.py").read_text()
    run = src[src.index("def run(c):"):src.index("OUTPUTS_SHOWN =")]
    # filled inside the links step, after the last change to work_awards_candidate, so no later step can publish the placeholders
    assert run.index("list_legs.apply(") < run.index("nih_fold.link_conservation(c)") < run.index("funded_outputs(c)")
    assert work_awards.OUTPUTS_SHOWN == 100
