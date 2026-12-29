"""Every array the API hashes has one order whatever order its input rows arrive in (pa1014-det, Rohan + Casey 10-15: no run-to-run
variation). The content hash (create_api.py) covers institution_awarded and the recipient arrays, so an order that follows the
shuffle re-stamps updated_date for nothing. Pure SQL in DuckDB via sqlglot, as test_award_country.py; skipped without them.
The negative controls run the pre-fix SQL on the same two input orders and show it does differ."""
import pathlib
import random
import re
import sys

import pytest

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT / "lib"))
sys.path.insert(0, str(HERE))

import award_country
import award_investigators
import org_id_rors
import nih_fold
import award_recipients
import test_award_country as tac
import test_award_flows as taf

PAYLOAD = (ROOT / "sql/api_payload.sql").read_text()
# the pre-fix form of the one array the API built unsorted (sql/api_payload.sql before pa1014-det)
UNSORTED_PAYLOAD = re.sub(r"ARRAY_SORT\(COLLECT_LIST\(STRUCT\(\s*CONCAT\('https://openalex.org/I'(.*?)\)\)\) AS institution_awarded",
                          r"COLLECT_LIST(STRUCT(CONCAT('https://openalex.org/I'\1)) AS institution_awarded", PAYLOAD, flags=re.S)
FLOW_COLUMNS = ("amount_usd DOUBLE", "amount_usd_basis VARCHAR", "recipient_countries VARCHAR[]", "recipient_regions VARCHAR[]",
                "recipient_countries_full VARCHAR[]", "recipient_regions_full VARCHAR[]", "recipients VARCHAR[]", "recipients_full STRUCT(id VARCHAR, display_name VARCHAR, ror VARCHAR, country_code VARCHAR, roles VARCHAR[], share DOUBLE, basis VARCHAR, asserted_by VARCHAR)[]")


def payload_fixture(order_seed):
    """Six awards, each matched to several institutions through every route (matcher answer, override, model scores, several
    names on one award); every input relation is inserted in an order drawn from order_seed."""
    f = tac.Fixture()
    f.con.execute("SET threads=1")
    cols = {r[0] for r in f.con.execute("DESCRIBE awards").fetchall()}
    for col in FLOW_COLUMNS:                    # older fixture (before 2bf0cf47) lacks the funding-flows columns
        if col.split()[0] not in cols:
            f.con.execute(f"ALTER TABLE awards ADD COLUMN {col}")
    rng = random.Random(order_seed)
    insts = list(f.con.execute("SELECT * FROM institutions_api_v").fetchall())
    rng.shuffle(insts)
    f.con.execute("DELETE FROM institutions_api_v")
    for row in insts:
        f.con.execute("INSERT INTO institutions_api_v VALUES (?, ?, ?, ?, ?, ?)", list(row))
    us = [52, 80, 82, 10]
    legacy = [("LEGACY A", [(i, 0.9) for i in us]), ("LEGACY B", [(i, 0.8) for i in (50, 71, 51)]),
              ("LEGACY C", [(i, 0.7) for i in (40, 41, 42, 60, 61)])]
    answers = [("ANSWERED D", [83, 84, 81, 70]), ("ANSWERED E", [52, 10, 80])]
    rng.shuffle(legacy); rng.shuffle(answers)
    for name, scored in legacy:
        scored = list(scored); rng.shuffle(scored)
        f.legacy(name, scored=scored)
    for name, ids in answers:
        ids = list(ids); rng.shuffle(ids)
        f.answer(name, ids)
    awards = [("nih_exporter", ("LEGACY A", None), None, [("ANSWERED E", None)]),
              ("cordis", ("LEGACY B", None), ("LEGACY C", None), []),
              ("cordis", ("LEGACY C", None), None, [("ANSWERED D", None), ("LEGACY A", None)]),
              ("cordis", ("ANSWERED D", None), None, []),
              ("cordis", ("ANSWERED E", None), ("LEGACY A", None), [("LEGACY B", None), ("LEGACY C", None)]),
              ("cordis", ("LEGACY A", None), None, [])]
    idx = list(range(len(awards))); rng.shuffle(idx)
    ids = {}
    for k in idx:                               # award ids are fixed by k, the insert order is not
        prov, lead, co, inv = awards[k]
        f.next_id = k
        ids[k] = f.award(prov, lead=lead, co_lead=co, investigators=inv)
    return f


def institution_arrays(f, payload):
    sql = (payload.replace("{AWARDS}", "awards").replace("{ANSWERS}", "answers")
           .replace("{COUNTRY_LOOKUP}", award_country.lookup_relation_sql(ROOT))
           .replace("{INVESTIGATOR_LINKS}", award_investigators.EMPTY_LINKS).replace("{ORG_ID_RORS}", f"({org_id_rors.EMPTY})").replace("{LEAD_ORGANISATION_SOURCES}", "NULL").replace("{AMOUNTS_BY_YEAR}", nih_fold.EMPTY_BY_YEAR))
    sql = f.sqlglot.transpile(sql, read="spark", write="duckdb")[0]
    rows = f.con.execute(f"SELECT id, institution_awarded, institution_awarded_full FROM ({sql}) ORDER BY id").fetchall()
    return [(i, a, b) for i, a, b in rows]                     # whole elements, every field in order


def test_institution_awarded_is_identical_whatever_the_input_order():
    runs = [institution_arrays(payload_fixture(seed), PAYLOAD) for seed in range(8)]
    assert all(len(ids) >= 2 for _, ids, _ in runs[0][:5])          # the fixture really has multi-institution awards
    assert all(r == runs[0] for r in runs)
    for _, a, b in runs[0]:
        assert [x["id"] for x in a] == sorted(x["id"] for x in a) and a == b
        assert all(list(x) == ["id", "display_name", "ror", "country_code", "type", "lineage"] for x in a)   # schema unchanged


def test_negative_control_the_unsorted_collect_list_follows_the_input_order():
    assert UNSORTED_PAYLOAD != PAYLOAD and "ARRAY_SORT(COLLECT_LIST(STRUCT(" not in UNSORTED_PAYLOAD.split("institution_awarded_per_award")[1]
    runs = [institution_arrays(payload_fixture(seed), UNSORTED_PAYLOAD) for seed in range(8)]
    assert any(r != runs[0] for r in runs)
    ids = lambda run: sorted(sorted(x["id"] for x in a) for _, a, _ in run)
    assert ids(runs[0]) == ids(runs[1])                                                         # same sets, other order


# ---------- recipient countries / regions (lib/award_recipients.py) ----------
def recipient_arrays_sql():
    c = taf.FakeC(extra=["award_recipients_raw"])      # the flows suite's fake runtime: the generated SQL, nothing executed
    award_recipients.run(c)
    return dict(c.artifacts)["recipient_arrays"].replace("dev.lab.ngr_s_", "s_")


def recipient_db(order_seed, sql):
    duckdb = pytest.importorskip("duckdb"); sqlglot = pytest.importorskip("sqlglot")
    con = duckdb.connect(); con.execute("SET threads=1")
    con.execute("CREATE TABLE s_recipients_selected (award_id BIGINT, kind VARCHAR, country_code VARCHAR, region_code VARCHAR, "
                "region_vocabulary VARCHAR, basis VARCHAR, share DOUBLE, share_exact DOUBLE, equal_split BOOLEAN)")
    con.execute("CREATE TABLE s_awards_candidate_before_recipients (id BIGINT, amount_usd DOUBLE)")
    rows = [(1, "country", "KE", None, None, "funder_reported", 0.5), (1, "country", "UG", None, None, "funder_reported", 0.25),
            (1, "country", "TZ", None, None, "funder_reported", 0.25), (1, "region", None, "289", "1", "funder_reported", 0.5),
            (1, "region", None, "289", "2", "funder_reported", 0.5),                 # one code under two vocabularies: the old tie
            (2, "country", "ZA", None, None, "funder_reported", 1 / 3), (2, "country", "NA", None, None, "funder_reported", 1 / 3),
            (2, "country", "BW", None, None, "funder_reported", 1 / 3), (2, "region", None, "298", "1", "funder_reported", 1.0)]
    rng = random.Random(order_seed); rng.shuffle(rows)
    for r in rows:
        con.execute("INSERT INTO s_recipients_selected VALUES (?, ?, ?, ?, ?, ?, round(?, 4), ?, false)", list(r) + [r[6]])
    con.execute("INSERT INTO s_awards_candidate_before_recipients VALUES (1, 1000.0), (2, 999.0)")
    q = sqlglot.transpile(sql, read="spark", write="duckdb")[0]
    return con.execute(f"SELECT award_id, recipient_countries, recipient_regions FROM ({q}) ORDER BY award_id").fetchall()


def test_recipient_arrays_are_identical_whatever_the_input_order_and_keep_their_fields():
    sql = recipient_arrays_sql()
    assert "neg_share" in sql and "array_sort(" not in sql
    runs = [recipient_db(seed, sql) for seed in range(8)]
    assert all(r == runs[0] for r in runs)
    (a1, c1, g1), (a2, c2, g2) = runs[0]
    assert [x["country_code"] for x in c1] == ["KE", "TZ", "UG"]      # largest share first, then the code (unchanged rule)
    assert [x["country_code"] for x in c2] == ["BW", "NA", "ZA"]
    assert list(c1[0]) == ["country_code", "share", "amount_usd", "basis"] and list(g1[0]) == ["code", "vocabulary", "display_name", "share"]
    assert [x["code"] for x in g1] == ["289", "289"] and len({x["vocabulary"] for x in g1}) == 2


def test_country_amounts_come_from_the_unrounded_share_and_add_up_to_the_award():
    """oxjob #4139 (ZD 31213): amount_usd was total x the 4-decimal share, so 3 x 0.3333 of G5554630264's 111,130,310.74 left
    11,113.03 out and 6 x 0.1667 of G1141665284's 8,487,713.34 put 1,697.52 too many in. Now each entry is within a cent of
    total x exact share and the parts add up to total x sum(shares), whatever order the rows arrive in."""
    duckdb = pytest.importorskip("duckdb"); sqlglot = pytest.importorskip("sqlglot")
    sql = sqlglot.transpile(recipient_arrays_sql(), read="spark", write="duckdb")[0]
    awards = {10: (111130310.74, [("GB", 1 / 3), ("KE", 1 / 3), ("UG", 1 / 3)]),                      # G5554630264, Wellcome
              11: (8487713.34, [(cc, 1 / 6) for cc in ("CA", "GB", "GH", "RW", "US", "ZA")]),       # G1141665284, Wellcome
              12: (2150687.50, [("DE", 1 / 3), ("DK", 1 / 3), ("PT", 1 / 3)]),                      # G6324992947, CORDIS
              13: (1000.00, [("KE", 0.6), ("UG", 0.2)]),                    # IATI-like: the other 0.2 went to a region
              14: (None, [("FR", 0.5), ("IT", 0.5)]),                       # no amount: no country amount
              15: (1234567.89, [("BE", 0.123456789), ("NL", 0.876543211)]),  # a funder's own shares, more than 4 decimals
              16: (0.01, [("AR", 1 / 3), ("BR", 1 / 3), ("CL", 1 / 3)]),     # one cent to share out: one entry gets it
              17: (98765432.10, [("ES", 0.333333), ("FR", 0.333333), ("SE", 0.333333)]),   # CORDIS: 6 decimals, sum 0.999999
              18: (5432109.87, [("AT", 0.500004), ("HU", 0.500004)])}       # sum 1.000008, CORDIS's largest: still a full split
    runs = []
    for seed in range(6):
        con = duckdb.connect(); con.execute("SET threads=1")
        con.execute("CREATE TABLE s_recipients_selected (award_id BIGINT, kind VARCHAR, country_code VARCHAR, region_code VARCHAR, "
                    "region_vocabulary VARCHAR, basis VARCHAR, share DOUBLE, share_exact DOUBLE, equal_split BOOLEAN)")
        con.execute("CREATE TABLE s_awards_candidate_before_recipients (id BIGINT, amount_usd DOUBLE)")
        rows = [(a, cc, s) for a, (_, cs) in awards.items() for cc, s in cs] + [(13, None, 0.2)]
        random.Random(seed).shuffle(rows)
        for a, cc, s in rows:
            kind, region = ("country", None) if cc else ("region", "289")
            con.execute("INSERT INTO s_recipients_selected VALUES (?, ?, ?, ?, ?, 'organisation_location', round(?, 4), ?, false)",
                        [a, kind, cc, region, "1" if region else None, s, s])
        for a, (total, _) in awards.items():
            con.execute("INSERT INTO s_awards_candidate_before_recipients VALUES (?, ?)", [a, total])
        runs.append({a: c for a, c in con.execute(f"SELECT award_id, recipient_countries FROM ({sql})").fetchall()})
    assert all(r == runs[0] for r in runs)
    got = runs[0]
    cents = lambda v: round(v * 100)
    for a, (total, cs) in awards.items():
        served = {x["country_code"]: x for x in got[a]}
        assert {cc: x["share"] for cc, x in served.items()} == {cc: round(s, 4) for cc, s in cs}    # the share served is unchanged
        if total is None:
            assert all(x["amount_usd"] is None for x in served.values()); continue
        whole = sum(s for _, s in cs)
        full = abs(whole - 1) < award_recipients.FULL_SPLIT_TOLERANCE     # a full split rounded upstream counts as exactly 1
        for cc, s in cs:
            exact = total * 100 * (s / whole if full else s)
            assert abs(cents(served[cc]["amount_usd"]) - exact) < 1, (a, cc)                        # within a cent of the exact part
            assert served[cc]["amount_usd"] == round(served[cc]["amount_usd"], 2)
        assert sum(cents(x["amount_usd"]) for x in served.values()) == round(total * 100 * (1 if full else whole)), a
    assert [x["amount_usd"] for x in got[10]] == [37043436.91, 37043436.92, 37043436.91]   # GB, KE, UG: 111,130,310.74
    assert sum(cents(x["amount_usd"]) for x in got[11]) == 848771334 and sum(cents(x["amount_usd"]) for x in got[12]) == 215068750
    assert [x["amount_usd"] for x in got[13]] == [600.0, 200.0]
    assert sorted(x["amount_usd"] for x in got[16]) == [0.0, 0.0, 0.01]
    assert sum(cents(x["amount_usd"]) for x in got[17]) == 9876543210 and sum(cents(x["amount_usd"]) for x in got[18]) == 543210987


def test_negative_control_recipients_unsorted_follow_the_input_order_and_the_old_comparator_tied():
    sql = recipient_arrays_sql()
    unsorted = re.sub(r"sort_array\((collect_list\(named_struct\(.*?\)\))\) items", r"\1 items", sql, flags=re.S)
    assert unsorted.count("sort_array(") == 0
    # The amounts window (#4139) hands single-threaded DuckDB its country rows in served order; Spark's group-by shuffle makes
    # no such promise. Read them back in input order, as a shuffle may deliver them, so the control still shows the sort is needed.
    assert unsorted.count("FROM country_amounts GROUP BY award_id") == 1
    unsorted = unsorted.replace("FROM country_amounts GROUP BY award_id",
                                "FROM (SELECT ca.* FROM s_recipients_selected i JOIN country_amounts ca ON ca.award_id=i.award_id "
                                "AND ca.country_code=i.country_code) x GROUP BY award_id")
    runs = [recipient_db(seed, unsorted) for seed in range(8)]
    assert any(r != runs[0] for r in runs)
    # the pre-fix comparator, (share desc, code), on award 1's two regions: 0 = a tie, left to collect_list order
    old = lambda l, r: -1 if l["share"] > r["share"] else 1 if l["share"] < r["share"] else -1 if l["k"] < r["k"] else 1 if l["k"] > r["k"] else 0
    a = {"share": 0.5, "k": "289", "vocabulary": "oecd_dac_region"}; b = {"share": 0.5, "k": "289", "vocabulary": "publisher"}
    assert old(a, b) == 0 and a != b


def test_yesterday_is_hashed_with_its_institution_arrays_sorted_so_order_alone_never_restamps():
    import create_api
    cols = {"id", "updated_date", "institution_awarded", "institution_awarded_full"}
    rel = create_api.previous_sorted("previous_api_v", cols)
    assert rel == ("(SELECT * EXCEPT(institution_awarded,institution_awarded_full),array_sort(institution_awarded) institution_awarded,"
                   "array_sort(institution_awarded_full) institution_awarded_full FROM previous_api_v) p")
    assert create_api.previous_sorted("previous_api_v", {"id", "updated_date"}) == "previous_api_v"   # an older table: unchanged
    # executed: yesterday stored [I9, I10] unsorted, tonight builds the sorted array; the normalised yesterday equals tonight
    duckdb = pytest.importorskip("duckdb"); sqlglot = pytest.importorskip("sqlglot")
    con = duckdb.connect()
    con.execute("CREATE TABLE previous_api_v AS SELECT 1 id, TIMESTAMP '2026-10-01' updated_date, "
                "[{'id': 'https://openalex.org/I9'}, {'id': 'https://openalex.org/I10'}] institution_awarded, "
                "[{'id': 'https://openalex.org/I9'}, {'id': 'https://openalex.org/I10'}] institution_awarded_full")
    q = sqlglot.transpile(f"SELECT to_json(institution_awarded) j, to_json(institution_awarded_full) f FROM {rel}", read="spark", write="duckdb")[0]
    j, f = con.execute(q).fetchone()
    tonight = con.execute("SELECT to_json(list_sort([{'id': 'https://openalex.org/I10'}, {'id': 'https://openalex.org/I9'}]))").fetchone()[0]
    assert j == f == tonight
