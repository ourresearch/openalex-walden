"""Groups of registrations (SCHEMA § 11): at most five, one per registry, never a held pair, whatever the order."""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lib"))
import trial_groups as tg  # noqa: E402

KEY = {"nct:1": (0, "nct:1"), "nct:2": (0, "nct:2"), "isrctn:1": (1, "isrctn:1"), "drks:1": (1, "drks:1"),
       "omon:1": (1, "omon:1"), "omon:2": (1, "omon:2"), "repec:1": (2, "repec:1"), "renis:1": (2, "renis:1"),
       "tfda:1": (2, "tfda:1")}


def new(*regs):
    return {r: KEY[r] for r in regs}


def test_two_new_registrations_found_one_trial_led_by_the_lead():
    p = tg.plan({}, new("isrctn:1", "nct:1"), [("isrctn:1", "nct:1")], [])
    assert p == {"merges": [], "joins": [], "follows": [("isrctn:1", "nct:1")], "waits": [], "refused": []}


def test_a_new_registration_joins_its_partners_trial():
    p = tg.plan({7: ["nct:1", "isrctn:1"]}, new("drks:1"), [("drks:1", "nct:1")], [])
    assert p["joins"] == [("drks:1", 7)] and not p["merges"] and not p["refused"]


def test_two_trials_merge_into_the_older_and_a_new_one_joins_the_survivor():
    p = tg.plan({9: ["nct:1"], 4: ["isrctn:1"]}, new("drks:1"), [("nct:1", "isrctn:1"), ("drks:1", "nct:1")], [])
    assert p["merges"] == [(9, 4, "isrctn:1", "nct:1")] and p["joins"] == [("drks:1", 4)]


def test_three_trials_merge_into_one_and_each_loses_once():
    p = tg.plan({3: ["nct:1"], 5: ["isrctn:1"], 8: ["drks:1"]}, {}, [("nct:1", "drks:1"), ("nct:1", "isrctn:1")], [])
    assert [m[:2] for m in p["merges"]] == [(5, 3), (8, 3)]


def test_one_registration_per_registry():
    p = tg.plan({7: ["nct:1"]}, new("omon:1", "omon:2"), [("omon:1", "nct:1"), ("omon:2", "nct:1")], [])
    assert p["joins"] == [("omon:1", 7)] and p["waits"] == ["omon:2"]   # never a second trial for one we hold
    assert p["refused"] == [("join_refused", "omon:2", "nct:1", 7, None, tg.SAME_REGISTRY)]


def test_at_most_five():
    p = tg.plan({7: ["nct:1", "isrctn:1", "drks:1", "omon:1", "repec:1"]}, new("renis:1"), [("renis:1", "nct:1")], [])
    assert not p["joins"] and p["refused"][0][-1] == tg.TOO_BIG


def test_a_held_pair_never_shares_a_trial_even_through_a_third():
    p = tg.plan({7: ["nct:1", "isrctn:1"]}, new("drks:1"), [("drks:1", "nct:1")], [("isrctn:1", "drks:1")])
    assert not p["joins"] and p["refused"][0][-1] == tg.HELD


def test_a_pair_a_split_separated_is_not_merged_again():
    p = tg.plan({7: ["nct:1"], 8: ["isrctn:1"]}, {}, [("isrctn:1", "nct:1")], [], [("isrctn:1", "nct:1")])
    assert not p["merges"] and p["refused"] == [("merge_refused", "isrctn:1", "nct:1", 8, 7, tg.DAMPED)]


def test_order_of_pairs_does_not_change_the_plan():
    pairs = [("drks:1", "nct:1"), ("isrctn:1", "nct:1"), ("omon:1", "drks:1")]
    plans = [tg.plan({7: ["nct:1"]}, new("drks:1", "isrctn:1", "omon:1"), x, []) for x in (pairs, pairs[::-1])]
    assert plans[0] == plans[1] and len(plans[0]["joins"]) == 3


def test_who_leaves_a_trial():
    n, d, i, o = "nct:1", "drks:1", "isrctn:1", "omon:1"
    leaves = lambda pairs, different, regs=(n, d, i, o): tg.leaving(n, list(regs), tg.neighbours(pairs), different)  # noqa: E731
    assert leaves([], [(n, d)], (n, d)) == {d}                       # found different from the founder
    assert leaves([], [(d, i)], (n, d, i)) == {d, i}                 # neither is tied here any more, and they are two trials
    assert leaves([(n, d)], [(d, i)], (n, d, i)) == {i}              # the one the founder's pair holds stays
    assert leaves([(n, d), (i, o)], [(d, i)]) == {i, o}              # a set with no tie to the founder leaves whole
    assert leaves([(n, d), (d, i)], [(n, i)], (n, d, i)) == {i}      # different from the founder itself: other pairs don't hold it
    assert leaves([(i, o)], [(n, i)], (n, i, o)) == {i, o}           # what only it tied here goes with it
    assert leaves([(n, d), (n, i)], [(d, i)], (n, d, i)) == set()    # the founder's own pairs hold both: the evidence disagrees
    x = "renis:1"   # in no trial yet, or in another: a chain through it still holds
    assert leaves([(n, x), (x, i), (i, o)], [(d, i)]) == {d}
    assert leaves([(n, d)], [], (n, d, i)) == set()                  # a lost pair alone splits nothing
    assert tg.leaving("nct:2", [n, d], {}, [(n, d)]) == set()        # a founder that isn't here: nothing is decided


def test_settle_holds_the_weaker_pair_of_a_group_that_cannot_stand():
    out = tg.settle([("nct:1", "isrctn:1"), ("nct:1", "omon:1"), ("isrctn:1", "omon:2")], [])
    assert out == {("isrctn:1", "omon:2"): tg.SAME_REGISTRY}


def test_a_new_record_linking_two_trials_we_hold_joins_one_and_merges_neither():
    for pairs in ([("drks:1", "nct:1"), ("drks:1", "isrctn:1")], [("drks:1", "isrctn:1"), ("drks:1", "nct:1")]):
        p = tg.plan({100: ["nct:1"], 200: ["isrctn:1"]}, new("drks:1"), pairs, [])
        assert p["merges"] == [] and p["joins"] == [("drks:1", 200)] and p["refused"][0][-1] == tg.BRIDGE
    linked = tg.plan({100: ["nct:1"], 200: ["isrctn:1"]}, new("drks:1"), pairs + [("isrctn:1", "nct:1")], [])
    assert [m[:2] for m in linked["merges"]] == [(200, 100)] and linked["joins"] == [("drks:1", 100)] and not linked["refused"]


def test_a_new_record_may_merge_two_trials_of_other_registries():
    p = tg.plan({100: ["renis:1"], 200: ["tfda:1"]}, new("drks:1"), [("drks:1", "renis:1"), ("drks:1", "tfda:1")], [])
    assert p["merges"] == [(200, 100, "drks:1", "tfda:1")] and p["joins"] == [("drks:1", 100)]


def test_a_known_trial_keeps_its_anchor_when_a_later_pair_would_bridge():
    p = tg.plan({100: ["nct:1", "drks:1"], 200: ["isrctn:1"]}, {}, [("drks:1", "isrctn:1"), ("drks:1", "nct:1")], [])
    assert p["merges"] == [] and p["refused"][0][0] == "merge_refused"


def test_of_two_new_groups_kept_apart_one_founds_the_trial_and_the_other_waits():
    p = tg.plan({}, new("omon:1", "omon:2", "drks:1"), [("drks:1", "omon:1"), ("drks:1", "omon:2")], [])
    assert p["follows"] == [("omon:1", "drks:1")] and p["waits"] == ["omon:2"]


def test_lead_order_reads_whole_trial_before_date():
    """Among national registers, a record of the whole trial leads before one country's notice, even when it is dated
    later or not at all; it never leads a register of whole trials or ClinicalTrials.gov."""
    import sqlite3
    import trial_ids as ti
    con = sqlite3.connect(":memory:")
    con.create_function("get_json_object", 2, lambda j, path: {True: "true", False: "false", None: None}[json.loads(j).get(path[2:])])
    part, whole, unsaid = json.dumps({"national": True}), json.dumps({"national": False}), "{}"

    def lead(*rows):
        con.execute("CREATE TABLE c AS WITH r(registry, study, registration_date, registration_id) AS (VALUES " + ", ".join(["(?, ?, ?, ?)"] * len(rows))
                    + f") SELECT *, {ti.LEAD_CLASS} lead FROM r", [x for reg, s, d in rows for x in (reg, s, d, f"{reg}:1")])
        order = ti.LEAD_ORDER.format(t="c.").replace("DATE'", "'")
        got = [r[0] for r in con.execute(f"SELECT registry FROM c ORDER BY {order}")]
        con.execute("DROP TABLE c")
        return got
    assert lead(("humres", part, "2015-01-01"), ("renis", whole, "2019-01-01")) == ["renis", "humres"]
    assert lead(("humres", part, "2015-01-01"), ("tfda", whole, None)) == ["tfda", "humres"]
    assert lead(("renis", whole, "2010-01-01"), ("drks", unsaid, "2020-01-01"), ("nct", unsaid, "2021-01-01")) == ["nct", "drks", "renis"]
    assert lead(("eclaire", unsaid, None), ("renis", part, "2012-01-01"), ("isrctn", unsaid, None)) == ["isrctn", "renis", "eclaire"]
