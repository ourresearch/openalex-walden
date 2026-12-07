"""Parts (award_relations.roll_up / part_funder, Kyle's rule of 7 Dec 2026): the real SQL on DuckDB through sqlglot.

A centre P (funder NCI) with sub-projects A and B (NIH umbrella), a sub-project C under two centres, a DFG component D not in the
listed sources, a sub-award S under P, and a sub-project E whose centre is itself a component. Only A and B roll up."""
import pathlib
import sys
import types

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lib"))

import award_relations
import sync_awards

NIH, NCI, DFG = 4320332161, 4320337351, 4320320879
P, A, B, C, P2, D, PD, S, E, PE = 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
EDGES = [  # child, parent, type, source
    (A, P, "component", "nih_exporter_components"), (B, P, "component", "nih_exporter_components"),
    (C, P, "component", "nih_exporter_components"), (C, P2, "component", "nih_exporter_components"),
    (D, PD, "component", "dfg_components"), (S, P, "sub_award", "usaspending_subawards"),
    (E, PE, "component", "nih_exporter_components"), (PE, P2, "component", "nih_exporter_components")]
FUNDER = {P: NCI, A: NIH, B: NCI, C: NIH, P2: NCI, D: DFG, PD: DFG, S: NIH, E: NIH, PE: NIH}


class Night:
    r = ""

    def __init__(self, config, curated_funder=()):
        duckdb = pytest.importorskip("duckdb")
        self.sqlglot = pytest.importorskip("sqlglot")
        self.con = con = duckdb.connect()
        self.config, self.counts, self.checks = config, {}, {}
        con.execute("CREATE TABLE relations_candidate (child_id BIGINT, parent_id BIGINT, relation_type VARCHAR, sources VARCHAR[])")
        con.executemany("INSERT INTO relations_candidate VALUES (?, ?, ?, [?])", EDGES)
        con.execute("""CREATE TABLE awards_candidate (id BIGINT, display_name VARCHAR, funder_id BIGINT,
                       funder STRUCT(id VARCHAR, display_name VARCHAR), amount DOUBLE)""")
        for i, f in FUNDER.items():
            con.execute("INSERT INTO awards_candidate VALUES (?, ?, ?, {'id': ?, 'display_name': ?}, ?)",
                        [i, f"award {i}", f, f"https://openalex.org/F{f}", f"funder {f}", 100.0 if i == P else None])
        self.award_curations_ok = bool(curated_funder)
        con.execute("CREATE TABLE award_overlay (id BIGINT, has_funder BOOLEAN)")
        for i in curated_funder:
            con.execute("INSERT INTO award_overlay VALUES (?, true)", [i])
        con.execute("CREATE MACRO arrays_overlap(a, b) AS len(list_intersect(a, b)) > 0")   # Spark's built-in

    def duck(self, sql):
        return self.sqlglot.transpile(sql, read="spark", write="duckdb")[0]

    def artifact(self, name, query, params=None):
        self.con.execute(f"CREATE OR REPLACE TABLE {name} AS {self.duck(query)}")
        return name

    def sql(self, statement, params=None):
        cur = self.con.execute(self.duck(statement))
        cols = [d[0] for d in cur.description]
        rows = [types.SimpleNamespace(**dict(zip(cols, row))) for row in cur.fetchall()]
        return types.SimpleNamespace(collect=lambda: rows, columns=cols)

    def zero(self, name, query):
        rows = self.sql(f"SELECT * FROM ({query}) x LIMIT 5").collect()
        self.checks[name] = not rows
        assert not rows, (name, rows)

    def count(self, name, relation):
        self.counts[name] = int(self.sql(f"SELECT count(*) n FROM {relation}").collect()[0].n)
        return self.counts[name]

    def require(self, cond, name):
        assert cond, name

    def rows(self, q):
        return self.con.execute(q).fetchall()


ON = {"parts": {"roll_up_sources": ["nih_exporter_components"]}}


def test_only_single_parent_parts_of_a_listed_source_roll_up():
    n = Night(ON)
    award_relations.roll_up(n)
    assert sorted(n.rows("SELECT child_id, parent_id FROM relations_roll_up")) == [(A, P), (B, P), (PE, P2)]
    # C has two centres, E's centre PE is itself a part, D is DFG, S is a sub-award: all left where they are
    assert n.counts["parts_rolled_up"] == 3 and n.counts["parts_left_in_place"] == 2       # C and E


def test_a_part_takes_its_centres_funder_and_keeps_its_amount():
    n = Night(ON)
    award_relations.roll_up(n)
    n.artifact("projected", award_relations.part_funder(n))
    got = {i: (f, fs, amt) for i, f, fs, amt in n.rows("SELECT id, funder_id, funder.id, amount FROM projected")}
    assert got[A] == (NCI, f"https://openalex.org/F{NCI}", None)          # was the NIH umbrella
    assert got[B][0] == NCI and got[PE][0] == NCI and got[P] == (NCI, f"https://openalex.org/F{NCI}", 100.0)
    assert got[C][0] == NIH and got[D][0] == DFG and got[S][0] == NIH and got[E][0] == NIH
    assert n.counts["parts_funder_changed"] == 2                            # A and PE; B already NCI
    assert len(got) == len(FUNDER)


def test_a_curated_funder_stays():
    n = Night(ON, curated_funder=[A])
    award_relations.roll_up(n)
    n.artifact("projected", award_relations.part_funder(n))
    assert n.rows(f"SELECT funder_id FROM projected WHERE id={A}") == [(NIH,)]


def test_link_type_only_when_configured():
    assert "link_type" not in award_relations.link_sql(types.SimpleNamespace(config={}))
    on = award_relations.link_sql(types.SimpleNamespace(config={"parts": {"link_type": True}}))
    assert "'link_type',CASE n.relation_type WHEN 'component' THEN 'component' WHEN 'sub_award' THEN 'sub-award' END)" in on
    assert on.count("named_struct") == 2 and on.startswith(award_relations.LINK[:-1])


def test_sync_requires_the_link_type_mapping_only_when_on():
    assert not any(k.endswith(".link_type") for k in sync_awards.required_mappings({}))
    req = sync_awards.required_mappings({"parts": {"link_type": True}})
    assert {k for k in req if k.endswith(".link_type")} == {f"{a}.link_type" for a in
                                                             ("parent_awards", "parent_awards_full", "sub_awards", "sub_awards_full")}


def test_work_links_roll_up_to_the_top_level_award():
    """work_awards.move_links, the statement the night runs: a link on A moves to P, one on a merged-away paper (14 -> 12) to the
    surviving paper; a paper already on P keeps one link after the dedupe. parts_links_rolled_up counts (served paper, part)
    pairs, not work_links rows: 5 rows on parts here (A on 11 from two sources, A on 12 and on 14, B on 11) are 3 pairs."""
    import work_awards
    n = Night(ON)
    award_relations.roll_up(n)
    n.relations_resolved = True                                          # award_relations.resolve ran first
    n.con.execute("CREATE TABLE work_links (work_id BIGINT, stable_id BIGINT, from_list BOOLEAN, source VARCHAR, evidence VARCHAR)")
    n.con.execute(f"""INSERT INTO work_links VALUES (11, {A}, false, 'g', 'x'), (11, {A}, false, 'crossref', 'x2'), (12, {A}, false, 'g', 'x'),
                      (12, {P}, false, 'g', 'y'), (13, {C}, false, 'g', 'z'), (14, {A}, false, 'g', 'w'), (11, {B}, false, 'g', 'v')""")
    n.con.execute("CREATE TABLE survivors (loser_work_id BIGINT, survivor_work_id BIGINT)")
    n.con.execute("INSERT INTO survivors VALUES (14, 12)")
    assert work_awards.move_links(n, "survivors", True)
    assert sorted(set(n.rows("SELECT work_id, stable_id FROM work_links_moved"))) == [(11, P), (12, P), (13, C)]
    assert n.counts["parts_links_rolled_up"] == 3
    assert work_awards.move_links(n, "survivors", False)               # moves off: paper 14 keeps its own pair
    assert n.counts["parts_links_rolled_up"] == 4
    n.relations_resolved = False
    with pytest.raises(AssertionError, match="PARTS_RESOLVE_FIRST"):
        work_awards.move_links(n, "survivors", True)


def test_night_resolves_relations_before_work_links():
    text = (ROOT / "NightlyGrants.py").read_text()
    assert text.index("build_awards.run(c)") < text.index("award_relations.resolve(c)") < text.index("work_awards.run(c)")


def test_prod_config_rolls_up_nih_sub_projects_and_waits_on_the_mapping_for_link_type():
    import json
    parts = json.loads((ROOT / "config.prod.json").read_text())["parts"]
    assert parts == {"link_type": False, "roll_up_sources": ["nih_exporter_components"]}


def test_to_top_moves_a_row_on_a_part_to_its_top_level_award():
    """award_relations.to_top, used by list_legs and the link-conservation gates: by id (the URL kept in step, the id as it was
    kept on request), or by URL alone; top_relation gives a table to read after FROM. Parts off: the SQL or table itself."""
    n = Night(ON)
    award_relations.roll_up(n)
    n.con.execute("CREATE TABLE k (work_id BIGINT, award_id BIGINT, award_url VARCHAR)")
    n.con.execute(f"INSERT INTO k VALUES (11, {A}, 'https://openalex.org/G{A}'), (13, {C}, 'https://openalex.org/G{C}')")
    n.artifact("by_id", award_relations.to_top(n, "SELECT * FROM k", "award_id", "award_url", keep="named_award_id"))
    assert sorted(n.rows("SELECT work_id, award_id, award_url, named_award_id FROM by_id")) == [
        (11, P, f"https://openalex.org/G{P}", A), (13, C, f"https://openalex.org/G{C}", C)]
    n.artifact("by_url", award_relations.to_top(n, "SELECT work_id, award_url FROM k", url="award_url"))
    assert sorted(n.rows("SELECT work_id, award_url FROM by_url")) == [(11, f"https://openalex.org/G{P}"), (13, f"https://openalex.org/G{C}")]
    n.artifact("rel", f"SELECT work_id, award_id FROM {award_relations.top_relation(n, 'k', 'award_id')} x")
    assert sorted(n.rows("SELECT * FROM rel")) == [(11, P), (13, C)]
    off = Night({})
    assert award_relations.to_top(off, "SELECT * FROM k", "stable_id", "award_url", keep="x") == "SELECT * FROM k"
    assert award_relations.top_relation(off, "s_work_matches") == "s_work_matches"
