"""A name one funder owns decides alone only at home (switch abroad_single_owner; #2821's head audit, 2 Dec 2026).

The UK's Science and Engineering Research Council (1965-94) went to Singapore's SERC, the only owner of the name in our
catalogue, for every country. Now the single owner answers alone when an author is from its country, or no country is known;
for authors elsewhere the LLM decides with their countries, keyed ABROAD + those countries, and until it has, neither the old
'*' answer nor the rules' exact match serves them (readers only add, so they wait)."""
import os
import sys

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")))
from utils.funder_matcher import decide as D  # noqa: E402
from utils.funder_matcher import keys as K  # noqa: E402
from utils.funder_matcher import nightly as N  # noqa: E402
from utils.funder_matcher.index import Index  # noqa: E402

SERC, ECMWF, NOCC, FIRM = ("Science and Engineering Research Council", "European Centre for Medium-Range Weather Forecasts",
                           "Some Body Without A Country", "Baxter International")
FUNDERS = [dict(funder_id=1, display_name=SERC, other_names=[], country_code="SG", ror_key=None, ror_name=None, works_count=900),
           dict(funder_id=2, display_name=ECMWF, other_names=[], country_code="GB", ror_key=None, ror_name=None, works_count=5000),
           dict(funder_id=3, display_name=NOCC, other_names=[], country_code=None, ror_key=None, ror_name=None, works_count=10),
           dict(funder_id=4, display_name=FIRM, other_names=[], country_code="US", ror_key="0abcdefgh", ror_name=None, works_count=10,
                company=True)]
NAMES = [(K.name_key(n.lower()), n.lower(), f) for f, n in ((1, SERC), (2, ECMWF), (3, NOCC), (4, FIRM))]


@pytest.fixture(scope="module")
def ix():
    return Index(NAMES, FUNDERS, [])


def test_the_single_owner_answers_alone_only_at_home(ix):
    S = D.Settings()
    assert D.route(ix, SERC, ["SG"], {}, S) == ("answer", [1], "exact")
    assert D.route(ix, SERC, ["SG", "GB"], {}, S) == ("answer", [1], "exact"), "one author at home is enough"
    assert D.route(ix, SERC, [], {}, S) == ("answer", [1], "exact"), "no country known: as before"
    assert D.route(ix, NOCC, ["GB"], {}, S) == ("answer", [3], "exact"), "an owner with no country: as before"
    assert D.route(ix, SERC, ["GB"], {}, S)[0] == "llm"
    assert D.route(ix, ECMWF, ["IT"], {}, S)[0] == "llm", "abroad, even a body used everywhere is confirmed by the LLM"
    assert D.route(ix, SERC, ["GB"], {}, D.Settings(abroad_single_owner=False)) == ("answer", [1], "exact")
    assert D.route(ix, FIRM, ["NL"], {}, S) == ("answer", [4], "exact"), "a company is the same firm everywhere"


def test_abroad_is_keyed_by_the_authors_countries(ix):
    S = D.Settings()
    assert D.context_key(ix, SERC, ["SG", "GB"], settings=S) == ("*", [])
    assert D.context_key(ix, SERC, [], settings=S) == ("*", [])
    assert D.context_key(ix, SERC, ["GB", "AU"], settings=S) == ("^AU,GB", ["SG", "^"])
    assert D.context_key(ix, SERC, ["GB"]) == ("*", []), "no settings: as before"
    assert D.context_key(ix, SERC, ["GB"], settings=D.Settings(abroad_single_owner=False)) == ("*", [])


class _Env:
    def __init__(self, rows):
        self.rows = rows

    def exists(self, t):
        return True

    def temp_view(self, *a):
        pass

    def sql(self, q):
        return self.rows


def test_an_abroad_item_is_asked_beside_the_names_star_answer():
    items = [{"name_key": "serc", "context_key": "^GB", "owner_countries": ["SG", "^"]},
             {"name_key": "serc", "context_key": "*", "owner_countries": []}]
    env = _Env([{"name_key": "serc", "context_key": "*", "owner_countries": []}])
    assert [i["context_key"] for i in N._drop_done(env, "answers", items)] == ["^GB"]
    env = _Env([{"name_key": "serc", "context_key": "*", "owner_countries": []},
                {"name_key": "serc", "context_key": "^GB", "owner_countries": ["SG", "^"]}])
    assert N._drop_done(env, "answers", items) == [], "answered abroad: done"


def _duck(sql):
    for a, b in (("* EXCEPT (", "* EXCLUDE ("), ("collect_set(country_code)", "list(DISTINCT country_code)"), ("array_sort(", "list_sort("),
                 ("array_contains(", "list_contains("), ("array_join(", "array_to_string("), ("array_intersect(", "list_intersect("),
                 ("try_element_at(", "list_extract("), ("array()", "CAST([] AS VARCHAR[])"), ("size(", "len(")):
        sql = sql.replace(a, b)
    return sql


def _final(on):
    duckdb = pytest.importorskip("duckdb")
    from utils.funder_matcher.final import final_sql
    c = duckdb.connect()
    c.execute("CREATE TABLE rules (mention_id VARCHAR, source VARCHAR, funder_id BIGINT, resolution_path VARCHAR, hold_reason VARCHAR, "
              "ror_funder_id BIGINT, confirmed_by VARCHAR)")
    c.execute("CREATE TABLE mentions (mention_id VARCHAR, work_id BIGINT, funder_name VARCHAR, name_key VARCHAR)")
    c.execute("CREATE TABLE wc (work_id BIGINT, country_code VARCHAR)")
    c.execute("CREATE TABLE answers (name_key VARCHAR, context_key VARCHAR, owner_countries VARCHAR[], funder_ids BIGINT[], status VARCHAR, "
              "decider VARCHAR, run_at TIMESTAMP DEFAULT TIMESTAMP '2026-11-24 00:00:00')")
    c.execute("CREATE TABLE cat (funder_id BIGINT, country_code VARCHAR, ror_key VARCHAR)")
    c.executemany("INSERT INTO cat VALUES (?, ?, ?)", [(1, "SG", None), (2, "GB", None), (4, "US", "0abcdefgh")])
    c.execute("CREATE TABLE ror (id VARCHAR, types VARCHAR[])")
    c.execute("INSERT INTO ror VALUES ('https://ror.org/0abcdefgh', ['company'])")
    c.execute("CREATE TABLE wa (work_id BIGINT, authorships VARCHAR[])")
    M = [("a1", "serc", ["SG"]),            # at home: the single owner
         ("a2", "serc", ["GB"]),            # abroad, not asked yet: waits (not the '*' answer, not the rules' exact match)
         ("a3", "serc", ["FR"]),            # abroad, the LLM confirmed the owner for French authors
         ("a4", "serc", ["AU"]),            # abroad, the LLM said none for Australian authors
         ("a5", "ecmwf", ["IT"]),           # abroad, not asked yet
         ("a6", "serc", []),                # no country known: the single owner
         ("a7", "baxter", ["NL"]),          # a company abroad: the single owner
         ("a8", "serc", ["AT"])]            # abroad by its few known countries, but 150 authors: no evidence, the single owner
    c.executemany("INSERT INTO rules VALUES (?, 'crossref', ?, 'exact', NULL, NULL, NULL)",
                  [(m, {"ecmwf": 2, "baxter": 4}.get(n, 1)) for m, n, _ in M])
    c.execute("INSERT INTO wa VALUES (7, [" + ",".join(["'x'"] * 150) + "])")
    c.executemany("INSERT INTO mentions VALUES (?, ?, ?, ?)", [(m, i, n, n) for i, (m, n, _) in enumerate(M)])
    c.executemany("INSERT INTO wc VALUES (?, ?)", [(i, cc) for i, (_, _, ccs) in enumerate(M) for cc in ccs])
    c.executemany("INSERT INTO answers (name_key, context_key, owner_countries, funder_ids, status, decider) VALUES (?, ?, ?, ?, ?, ?)", [
        ("serc", "*", [], [1], "match", "exact"), ("serc", "^FR", ["SG", "^"], [1], "match", "llm"),
        ("serc", "^AU", ["SG", "^"], [], "none", "llm"), ("ecmwf", "*", [], [2], "match", "exact"),
        ("baxter", "*", [], [4], "match", "exact")])
    kw = dict(abroad_single_owner=True, ror="ror", authorships="wa") if on else {}
    c.execute(_duck(final_sql("rules", "mentions", "wc", "answers", "out", "cat", **kw)))
    return {r[0]: r[1:] for r in c.execute("SELECT mention_id, funder_id, resolution_path, hold_reason FROM out").fetchall()}


def test_final_serves_the_single_owner_abroad_only_on_its_own_answer():
    got = _final(True)
    assert got["a1"] == (1, "matcher exact", None)
    assert got["a2"] == (None, "rules (not asked yet): exact", "awaiting_matcher")
    assert got["a3"] == (1, "matcher llm", None)
    assert got["a4"] == (None, "matcher llm", None)
    assert got["a5"] == (None, "rules (not asked yet): exact", "awaiting_matcher")
    assert got["a6"] == (1, "matcher exact", None)
    assert got["a7"] == (4, "matcher exact", None)
    assert got["a8"] == (1, "matcher exact", None)


def test_final_off_is_as_before():
    got = _final(False)
    assert {m: v[0] for m, v in got.items()} == {"a1": 1, "a2": 1, "a3": 1, "a4": 1, "a5": 2, "a6": 1, "a7": 4, "a8": 1}
