"""one_grant.py (oxjob #2176): a paper-side string that can't be one grant's number makes no grant. The whole rule runs here on a
small set of claims: the module's own SQL, put through sqlglot onto DuckDB, with Spark's regex functions run by Python re (DuckDB's
has no look-around)."""
import pathlib
import re

import duckdb
import pytest
import sqlglot
from sqlglot import exp

from test_nih_fold import RecordingC, load

ROOT = pathlib.Path(__file__).resolve().parents[1]
og = load("og_t", ROOT / "lib" / "one_grant.py")
ON = {"one_grant": True}
F, G, OLD_F = 1, 2, 11   # OLD_F: a funder merged into F
NSERC, EC = 4320334593, 4320320300   # two of the 51 funders with a tested format; here NSERC is merged into G


def rx(p):   # a Java pattern as Python reads it
    return re.compile(p.replace(r"[^\p{L}\p{N}]", r"[\W_]").replace(r"\p{L}", r"[^\W\d_]"))


def py_like(s, p): return bool(rx(p).search(s))
def py_replace(s, p, r): return rx(p).sub(r, s)
def py_all(s, p, i): return [m.group(i) for m in rx(p).finditer(s)]


def py_extract(s, p, i):
    m = rx(p).search(s)
    return (m.group(i) or "") if m else ""


def to_duck(sql):
    """Spark SQL on DuckDB, its regex functions run by the four above."""
    def fn(name, n, last): return exp.Anonymous(this=name, expressions=[n.this.copy(), n.expression.copy(), *last])
    tree = sqlglot.parse_one(re.sub(r"\bexists\((?!\s*SELECT)", "any_of(", sql), read="spark")
    for n in reversed([n for n in tree.find_all(exp.Anonymous) if n.name.lower() == "any_of"]):   # Spark's exists(array, x -> test)
        n.replace(exp.GT(this=exp.ArraySize(this=exp.ArrayFilter(this=n.expressions[0].copy(), expression=n.expressions[1].copy())), expression=exp.Literal.number(0)))
    for n in reversed(list(tree.find_all(exp.RegexpLike, exp.RegexpReplace, exp.RegexpExtractAll, exp.RegexpExtract))):   # inner first
        group = [(n.args.get("group") or exp.Literal.number(1)).copy()]
        n.replace(fn("py_like", n, []) if isinstance(n, exp.RegexpLike) else
                  fn("py_replace", n, [n.args["replacement"].copy()]) if isinstance(n, exp.RegexpReplace) else
                  fn("py_all" if isinstance(n, exp.RegexpExtractAll) else "py_extract", n, group))
    return tree.sql(dialect="duckdb")


class Duck:
    """The runtime one_grant.prepare needs, on DuckDB."""
    r = "og_t_"

    def __init__(self, raw, claims, works, config=None, allow=(), served=()):
        self.config, self.counts, self.allow = config or ON, {}, allow
        self.con = con = duckdb.connect()
        for f, args, ret in ((py_like, 2, "BOOLEAN"), (py_replace, 3, "VARCHAR"), (py_all, 3, "VARCHAR[]"), (py_extract, 3, "VARCHAR")):
            con.create_function(f.__name__, f, ["VARCHAR"] * (args - 1) + ["BIGINT" if f in (py_all, py_extract) else "VARCHAR"], ret)
        con.execute("CREATE MACRO arrays_overlap(a, b) AS list_has_any(a, b)")
        con.execute(f"CREATE TABLE funder_map_v AS SELECT * FROM (VALUES (1,1),(2,2),(11,1),({NSERC},2),({EC},{EC})) t(source_funder_id,canonical_funder_id)")
        con.execute("CREATE TABLE raw_v (funder_id BIGINT,funder_award_id VARCHAR,provenance VARCHAR,priority INT,display_name VARCHAR)")
        con.execute("CREATE TABLE awards_v (funder_id BIGINT,funder_award_id VARCHAR)")
        con.execute("CREATE TABLE gtr_v (funder_id BIGINT,funder_award_id VARCHAR)")
        con.execute("CREATE TABLE work_observations_in_v (work_id BIGINT,source_funder_id BIGINT,award_key VARCHAR,is_direct BOOLEAN)")
        con.execute("CREATE TABLE award_id_allowlist_v (funder_award_id VARCHAR)")
        con.execute("""CREATE TABLE works_v (id BIGINT,authorships STRUCT(author STRUCT(id VARCHAR),institutions STRUCT(id VARCHAR)[])[],
          primary_topic STRUCT(field STRUCT(id VARCHAR)))""")
        for w, author, inst, field in works:
            con.execute("INSERT INTO works_v VALUES (?,[{'author':{'id':?},'institutions':[{'id':?}]}],{'field':{'id':?}})", [w, author, inst, field])
        for table, rows in (("raw_v", [(*r, None)[:5] for r in raw]), ("awards_v", served), ("work_observations_in_v", claims), ("award_id_allowlist_v", [(a,) for a in allow])):
            if rows:
                con.executemany(f"INSERT INTO {table} VALUES ({','.join('?' * len(rows[0]))})", rows)

    def sql(self, q):
        return self.con.sql(to_duck(q))

    def artifact(self, name, q):
        self.con.execute(f"CREATE OR REPLACE TABLE {self.r}{name} AS " + to_duck(q))
        return self.r + name

    def zero(self, name, q): assert not self.sql(q).fetchall(), name
    def has_extra(self, name): return name == "award_id_allowlist" and bool(self.allow)
    def identity_file(self, name): return (ROOT / "identity" / name).read_text(encoding="utf-8")


class Row(dict):
    __getattr__ = dict.get


def night(numbers, raw=(), allow=(), author=None, inst=None, field=None, per=30, direct=(), known={}, out=False, inst_of=None):
    """The strings one night drops. numbers: (funder, string) each named by `per` papers of different teams, institutions and fields,
    unless author / inst / field gives every paper the same one. direct: what a reviewed link list names; known: {what: on how many papers}.
    out: last night dropped them all."""
    claims, works, w = [], [], 0
    for f, n in numbers:
        for i in range(per):
            w += 1
            claims.append((w, f, n.lower(), False))
            works.append((w, author or f"A{w}", (inst_of(i) if inst_of else inst or f"I{i % 10}") if i < known.get("inst", per) else None,
                          (field or f"T{i % 5}") if i < known.get("field", per) else None))
    raw = [(f, n, "crossref_work_funders", 1) for f, n in numbers] + list(raw)
    claims += [(0, f, n.lower(), True) for f, n in direct]
    c = Duck(raw, claims, works, allow=allow, served=[] if out else [r[:2] for r in raw])
    c.sql_rows = c.sql
    c.sql = lambda q: type("R", (), {"collect": lambda s: [Row(zip([d[0] for d in c.sql_rows(q).description], r)) for r in c.sql_rows(q).fetchall()],
                                     "fetchall": lambda s: c.sql_rows(q).fetchall()})()
    og.prepare(c)
    return {(a, b): r for a, b, r in c.con.execute("SELECT source_funder_id,award_key,rule FROM og_t_not_one_grant").fetchall()}, c


OWN = "cordis"   # a funder's own feed: priority 3 and up is a grant loader (award_source_rank.py)


def children(f, prefix, n, form="{:04d}"):
    return [(f, prefix + form.format(i * 7 + 1), "crossref_work_funders", 1) for i in range(n)]


@pytest.mark.parametrize("number,rule", [
    ("2012", "year"), ("/2017", "year"), ("2014-2020", "year"), ("2014–2020", "year"), ("(2018 - 2022)", "year"), ("2007/13", "year"), ("2021 to 2027", "year"),
    ("HORIZON 2020", "nodigit"), ("HORIZON2020", "nodigit"), ("PRIN 2017", "nodigit"), ("CAREER", "nodigit"), ("PICT-2012", "nodigit"), ("H2020-MSCA-IF-2018", "nodigit"),
    ("2020-2014", None), ("1990-2020", None), ("1999-1999", None), ("2012/99", None), ("1999/02", "year"), ("1999/98", None), ("1937/12", None),
    ("2020NTSFXF", None), ("R01CA123456", None), ("51287", None), ("EP/J016918", None), ("P30", None), ("FP7", None), ("12-2012", None)])
def test_shape_of_a_widely_cited_string(number, rule):
    assert night([(F, number)])[0].get((F, number.lower())) == rule


def test_stub_takes_thirty_longer_numbers_or_ten_after_a_separator():
    assert (F, "n00014") in night([(F, "N00014")], children(F, "N00014-12-1-", 30))[0]
    assert (F, "n00014") not in night([(F, "N00014")], children(F, "N00014-12-1-", 29))[0]   # a grant with parts (PT13/0001)
    assert (F, "de-ac02-") in night([(F, "DE-AC02-")], children(F, "DE-AC02-", 10, "{:02d}CH11231"))[0]
    assert (F, "de-ac02-") not in night([(F, "DE-AC02-")], children(F, "DE-AC02-", 9, "{:02d}CH11231"))[0]
    assert (F, "n00014") not in night([(F, "N00014")], children(G, "N00014-12-1-", 60))[0]   # another funder's numbers are no evidence


def test_a_start_as_long_as_the_funders_usual_number_is_a_whole_number():
    """A contract number with each institute's code after it ('451-03-68/2022-14/200124'): graders could not call it cut short (15 Dec)."""
    parts = children(F, "451-03-68/2022-14/200", 30, "{:03d}")
    assert (F, "451-03-68/2022-14") in night([(F, "451-03-68/2022-14")], parts)[0]   # 17 digits is the usual number: 11 are fewer
    assert not night([(F, "451-03-68/2022-14")], parts + [(F, str(171000 + i), "crossref_work_funders", 1) for i in range(40)])[0]


def test_a_grants_own_short_name_is_kept_and_a_programmes_is_not():
    def titled(*titles): return [(G, f"65400{i}", OWN, 10, t) for i, t in enumerate(titles)]
    sine = "World class Science and Innovation with Neutrons in Europe 2020 – SINE2020"
    assert (F, "sine2020") in night([(F, "SINE2020")])[0]
    assert not night([(F, "SINE2020")], titled(sine))[0]   # any funder's own data: here the Commission's project, filed under another
    assert night([(F, "SINE2020")], [(G, "654000", "crossref_work_funders", 1, sine)])[0]   # a paper's note is no such data
    assert night([(F, "H2020")], titled(*(f"H2020: project {i}" for i in range(4))))[0]   # in many titles: a programme
    assert (F, "horizon2020") in night([(F, "HORIZON2020")], titled("Horizon2020: wind", *(f"Support {i} (Horizon 2020)" for i in range(3))))[0]   # any spelling
    assert night([(F, "Discovery Grant")], titled("Discovery Grant"))[0]   # words of a title, not a name
    assert night([(F, "2014-2020")], titled("A profile (2014-2020)"))[0]


def test_a_string_near_a_line_stays_where_it_was():
    """One institution on 12 of 30 papers: under the line of half, but not by enough to be sure (upper bound 58%)."""
    near = dict(inst_of=lambda i: "I0" if i < 12 else f"I{i}")
    assert not night([(F, "HORIZON 2020")], **near)[0]
    assert night([(F, "HORIZON 2020")], out=True, **near)[0]
    assert not night([(F, "HORIZON 2020")], out=True, inst_of=lambda i: "I0" if i < 15 else f"I{i}")[0]   # it reached the line: back
    assert not night([(F, "HORIZON 2020")], [(F, "HORIZON 2020", OWN, 10)], out=True)[0]   # and at once when the funder lists it


def test_renewals_supplements_and_lists_are_no_children():
    rest = [f"-{i:02d}" for i in range(1, 40)] + [f"-{i:02d}S1" for i in range(1, 40)] + [f"-{y}" for y in range(1990, 2024)] + [f"-{i}, 77{i}" for i in range(100, 140)]
    assert (F, "ca123456") not in night([(F, "CA123456")], [(F, "CA123456" + x, "crossref_work_funders", 1) for x in rest])[0]


def test_a_letter_prefix_the_funder_counts_grants_under_is_no_label():
    series = [(F, f"ABC {n}", "crossref_work_funders", 1) for n in (1204, 1317, 4410, 5120, 6033, 7046)]
    assert (F, "abc 2015") not in night([(F, "ABC 2015")], series)[0]
    assert (F, "abc 2015") in night([(F, "ABC 2015")], series[:5])[0]   # ABC 2015 itself is a sixth: 5 of 6 is under 85%


@pytest.mark.parametrize("spread,dropped", [
    ({}, True), ({"author": "A0"}, False), ({"inst": "I0"}, False),   # one team; one institution (CEITEC 2020)
    ({"field": "T0"}, False),                                        # one field (AIDA-2020)
    ({"per": 24}, False), ({"per": 25}, True)])                      # 24 papers are too few to tell
def test_only_many_unrelated_teams(spread, dropped):
    assert ((F, "horizon 2020") in night([(F, "HORIZON 2020")], **spread)[0]) is dropped


def test_every_spelling_counts_toward_the_spread_and_is_judged_by_its_own_shape():
    got, c = night([(F, "2012-13"), (F, "201213")], per=15)
    assert got == {(F, "2012-13"): "year", (OLD_F, "2012-13"): "year"}   # 201213 can be a grant's number


def test_what_the_funder_holds_is_kept():
    assert not night([(F, "2012")], [(F, "2012", OWN, 10)])[0]
    assert not night([(F, "PICT-2012")], [(F, "pict 2012", OWN, 10)])[0]   # letters and digits equal
    assert not night([(F, "PICT-2012")], [(OLD_F, "PICT-2012", OWN, 10)])[0]   # held under a merged funder
    spans = [(F, f"{y}-{y + 1}", OWN, 10) for y in range(1990, 1995)]
    assert not night([(F, "2014-2015")], spans)[0]   # Cariplo numbers grants this way
    assert night([(F, "2014-2015")], spans[:4])[0]
    assert night([(F, "2012")], [(G, "2012", OWN, 10)])[0]   # another funder's record is no evidence


def test_tested_format_and_allowlist_are_kept():
    got = night([(F, "RGPIN-2020"), (G, "RGPIN-2020")])[0]
    assert (F, "rgpin-2020") in got and (G, "rgpin-2020") not in got   # the guard holds after its funder merged into another
    assert (EC, "horizon 2020") in night([(EC, "HORIZON 2020")])[0]
    assert not night([(F, "CAREER")], allow=("Career",))[0]


@pytest.mark.parametrize("funder,number,fits", [
    (NSERC, "rgpin-2020-04567", True), (EC, "654000", True), (EC, "horizon 2020", False), (EC, "2014-2020", False), (F, "654000", False)])
def test_the_real_formats_file_runs(funder, number, fits):
    c = Duck([], [], [])
    assert c.con.execute(to_duck(f"SELECT {og.tested_format(c, str(funder), repr(number))}")).fetchall() == [(fits,)]


def test_a_number_a_reviewed_link_list_names_is_kept():
    assert (F, "career") in night([(F, "CAREER")])[0]
    assert not night([(F, "CAREER")], direct=[(OLD_F, "Career")])[0]


def test_a_string_in_another_script_is_not_pooled_with_its_digits():
    assert (F, "2020") not in night([(F, "2020"), (F, "РНФ-2020")], per=20)[0]   # 20 papers each, not 40
    assert (F, "2020") in night([(F, "2020"), (F, "(2020)")], per=20)[0]


@pytest.mark.parametrize("blank", ["inst", "field"])
def test_thin_evidence_keeps_the_grant(blank):
    """30 papers of 30 teams, but an institution or a field is known on 3 of them only."""
    assert not night([(F, "HORIZON 2020")], known={blank: 3})[0]


def test_a_merged_funders_rows_are_dropped_too():
    assert set(night([(OLD_F, "CAREER")])[0]) == {(F, "career"), (OLD_F, "career")}


def test_same_inputs_same_set_and_no_links_we_serve_are_read():
    raw = children(F, "N00014-12-1-", 30)
    (a, c), (b, _) = night([(F, "N00014"), (F, "CAREER")], raw), night([(F, "N00014"), (F, "CAREER")], raw)
    assert a == b and c.counts == {"one_grant_stub": 1, "one_grant_nodigit": 1}
    rec = RecordingC(config=ON)
    rec.identity_file = lambda n: "{funder}=0"
    og.prepare(rec)
    read = set(re.findall(r"\b(\w+_v)\b", " ".join(q for _, q in rec.statements)))
    assert read <= {"raw_v", "gtr_v", "funder_map_v", "work_observations_in_v", "works_v", "award_id_allowlist_v", "awards_v"}


def statements(config):
    ba, wa = load("ba_og", ROOT / "lib" / "build_awards.py"), load("wa_og", ROOT / "lib" / "work_awards.py")
    c = RecordingC(config=config)
    c.identity_file = lambda n: "{funder}=0"
    ba.prepare(c)
    return dict(c.statements), wa.observations_sql(c, "dev.lab.ngr_s_")


def test_off_renders_as_before_and_on_spares_direct_rows():
    q, w = statements({})
    assert "nog" not in q["raw_observations"] + w and not any(n.startswith("og_") or n == og.TABLE for n in q)
    q, w = statements(ON)
    direct = og.award_source_rank.is_direct_sql("x")
    assert f"AND (nog.award_key IS NULL OR coalesce({direct},false))" in q["raw_observations"]
    assert "AND (nog.award_key IS NULL OR coalesce(o.is_direct,false))" in w
    assert "nog.source_funder_id=x.funder_id AND nog.award_key=lower(x.funder_award_id)" in q["raw_observations"]
    assert "ON nog.source_funder_id=o.source_funder_id AND nog.award_key=lower(o.award_key)" in w


def test_the_claims_kept_for_the_funder_are_the_rows_this_rule_alone_drops():
    """Every other rule's clause stays as it is (grant_doi, fwf_ids): a row they drop gives no funder claim here."""
    wa = load("wa_og2", ROOT / "lib" / "work_awards.py")
    c = RecordingC(config={**ON, "grant_doi": {"bare_funders": "all", "not_a_grant": "all"}, "fwf_ids": {}})
    kept, dropped = wa.observations_sql(c, "r_"), wa.observations_sql(c, "r_", dropped=True)
    mine = "(nog.award_key IS NULL OR coalesce(o.is_direct,false))"
    assert kept.count(mine) == 1 and dropped == kept.replace(f"AND {mine}", f"AND NOT {mine}")
    assert "gd_" in kept or "10[.]" in kept or "grant" in kept


def test_a_paper_keeps_the_funder_a_dropped_number_named():
    """The PDF reader's numbers have no funder leg of their own: without this one, 7,002 papers lost the funder on 14 Dec."""
    import test_funding_links as t
    db = t.fixture()
    t.table(db, og.DROPPED, "source VARCHAR, work_id BIGINT, source_funder_id BIGINT, award_key VARCHAR", [("grobid", 23, 3, "horizon 2020")])
    c = t.DuckC(db)
    before = set(db.execute(f"SELECT work_id,funder_id,source,evidence FROM {t.funding_links.run(c)} WHERE target='funder'").fetchall())
    c.config["one_grant"] = True
    after = set(db.execute(f"SELECT work_id,funder_id,source,evidence FROM {t.funding_links.run(c)} WHERE target='funder'").fetchall())
    assert after - before == {(23, 4, "fulltext", "horizon 2020")} and before <= after   # on the funder 3 was merged into


def test_a_list_row_on_a_dropped_string_is_no_miss():
    """16 Dec: ec_programme_placeholder_w1 names H2020 'grants' this rule drops, so its rows found nothing and the night stopped.
    Only those rows stop counting, also once the grant is GONE; a row whose grant is missing for any other reason is still a miss."""
    ll = load("ll_og", ROOT / "lib" / "list_legs.py")
    con = duckdb.connect()
    con.execute("CREATE TABLE s_list_audit(action VARCHAR,list_name VARCHAR,work_id BIGINT,award_stable_id BIGINT,status VARCHAR)")
    con.execute("CREATE TABLE s_entities_before(stable_id BIGINT,funder_id BIGINT,award_key VARCHAR,status VARCHAR)")
    con.execute("CREATE TABLE s_not_one_grant(source_funder_id BIGINT,award_key VARCHAR)")
    con.execute("CREATE TABLE s_awards_candidate(id BIGINT)")
    con.execute("INSERT INTO s_not_one_grant VALUES (1,'h2020'),(1,'2012-13')")
    con.execute("INSERT INTO s_awards_candidate VALUES (14)")   # 2012-13, kept by its other spelling 201213
    con.execute("INSERT INTO s_entities_before VALUES (10,1,'H2020','ACTIVE'),(11,1,'h2020','GONE'),(12,2,'h2020','GONE'),(13,1,'634201','GONE'),(14,1,'2012-13','ACTIVE')")
    con.execute("""INSERT INTO s_list_audit VALUES ('SUPPRESS','ec',100,10,'NOT_SERVED'),('SUPPRESS','ec',101,11,'NOT_SERVED'),
      ('SUPPRESS','ec',102,12,'NOT_SERVED'),('SUPPRESS','ec',103,13,'NOT_SERVED'),('SUPPRESS','ec',104,99,'NOT_SERVED'),('SUPPRESS','ec',107,14,'NOT_SERVED'),
      ('SUPPRESS','ec',105,10,'REMOVED'),('ADD','ec',106,10,'NOT_SERVED')""")
    got = con.execute(sqlglot.transpile(ll.no_grant_rows_sql("s_"), read="databricks", write="duckdb")[0]).fetchall()
    assert sorted(x[1] for x in got) == [100, 101], "another funder's h2020, a real number, an unknown grant and one still served are misses"
