"""The any-registry pair rule on made-up records."""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..", "..", "..")
sys.path[:0] = [os.path.join(HERE, ".."), os.path.join(ROOT, "sources", "isrctn"), os.path.join(ROOT, "sources", "common"),
                os.path.join(ROOT, "trial_build", "lib")]
import pair_any as pa  # noqa: E402

TITLE = "Daily walking programme for knee osteoarthritis in older adults"
OTHER = "Inhaled budesonide for moderate asthma in schoolchildren"


def side(registry, number, title=TITLE, cites=None, sponsors=("Example University Hospital",), protocol=(), acronym=None):
    return {"registry": registry, "number": number, "cites": cites or {}, "title": title, "sci": None, "acronym": acronym,
            "sponsors": list(sponsors), "protocol": list(protocol)}


def rows(*sides, **kw):
    return {(r["a"], r["b"]): r for r in pa.decide(list(sides), **kw)}


def test_one_way_citation_with_the_same_title_groups():
    r = rows(side("drks", "DRKS00000001", cites={"nct": ["NCT00000001"]}), side("nct", "NCT00000001"))
    assert r[("drks:DRKS00000001", "nct:NCT00000001")]["decision"] == "group"


def test_a_doubtful_no_to_a_nearly_identical_title_leaves_the_record_waiting():
    for score, said, waits in ((pa.SAME_WORDS + 0.01, "medium", True), (pa.SAME_WORDS + 0.01, "high", False), (pa.SAME_WORDS - 0.01, "medium", False)):
        near = [(*PAIR, score)]
        got = rows(GERMAN, ENGLISH, near=near, verdicts=verdicts(rows(GERMAN, ENGLISH, near=near), {PAIR: ("different", said)})).values()
        assert (PAIR[0] in pa.held_out(got)) == waits and not pa.to_review(got), (score, said)
        assert not pa.held_out(got, known={PAIR[0]})


def test_a_filing_of_an_expanded_access_programme_gets_no_trial():
    filing, programme = "drks:DRKS00000001", "nct:NCT00000001"
    r = rows(side("drks", "DRKS00000001", cites={"nct": ["NCT00000001"]}), side("nct", "NCT00000001")).values()
    assert not pa.held_out(r)
    assert set(pa.held_out(r, no_study={programme})) == {filing}
    assert not pa.held_out(r, known={filing}, no_study={programme})   # one that has a trial keeps it


def test_one_way_citation_of_another_trial_is_held():
    r = rows(side("drks", "DRKS00000001", cites={"nct": ["NCT00000001"]}),
             side("nct", "NCT00000001", title=OTHER, sponsors=["Another Institute"]))
    (got,) = r.values()
    assert (got["decision"], got["hold_reason"]) == ("hold", "no agreement")


def test_shared_eu_number_groups_on_agreement_whatever_the_suffix():
    r = rows(side("omon", "NL-OMON1", cites={"ctis": ["2023-500001-12-00"]}),
             side("nct", "NCT00000001", cites={"ctis": ["2023-500001-12-01"]}))
    (got,) = r.values()
    assert (got["decision"], got["evidence"]) == ("group", "same EU number")


def test_shared_eu_number_of_a_parent_trial_is_held():
    r = rows(side("omon", "NL-OMON1", cites={"eudract": ["2010-018912-24"]}),
             side("nct", "NCT00000001", title=TITLE + ": extension study", cites={"eudract": ["2010-018912-24"]}))
    (got,) = r.values()
    assert got["decision"] == "hold"


def test_protocol_code_and_title_group():
    a = side("healthcanada", "123456", protocol=["ABC-123-301"], sponsors=["EXAMPLE CANADA INC"])
    (got,) = rows(a, side("nct", "NCT00000001", protocol=["ABC 123 301 (WALK 1)"], sponsors=["Example"])).values()
    assert (got["decision"], got["evidence"]) == ("group", "same protocol code")


def test_one_code_on_two_trials_is_held():
    r = rows(side("healthcanada", "123456", protocol=["ABC-123-301"]), side("nct", "NCT00000001", protocol=["ABC-123-301"]),
             side("nct", "NCT00000002", protocol=["ABC-123-301"]))
    assert {x["hold_reason"] for x in r.values()} == {"conflict"} and len(r) == 2


def test_the_same_title_alone_goes_to_the_model():
    (got,) = rows(side("healthcanada", "123456", protocol=["A-1"]), side("nct", "NCT00000001", protocol=["B-2"])).values()
    assert (got["decision"], got["hold_reason"]) == ("candidate", "title only")


def test_a_named_code_joins_only_with_a_like_title():
    a = side("healthcanada", "123456", title=TITLE + " OPTIMISE", protocol=["OPTIMISE"])
    (got,) = rows(a, side("nct", "NCT00000001", protocol=["Optimise"])).values()
    assert got["evidence"] == "same protocol code"
    assert not rows(a, side("nct", "NCT00000001", title=OTHER, protocol=["Optimise"]))


def test_protocol_code_and_sponsor_only_go_to_the_model():
    a = side("healthcanada", "123456", protocol=["ABC-123-301"])
    b = side("nct", "NCT00000001", title=OTHER, protocol=["ABC 123 301"])
    (got,) = rows(a, b).values()
    assert (got["decision"], got["hold_reason"]) == ("candidate", "protocol code only")
    key = (got["a"], got["b"])
    v = {"signature": got["signature"], "verdict": "same", "confidence": "high", "judge": "m"}
    (after,) = rows(a, b, verdicts={key: v}).values()
    assert after["decision"] == "group" and after["evidence"].endswith("model-confirmed")
    (stale,) = rows(a, b, verdicts={key: dict(v, signature="older")}).values()
    assert stale["decision"] == "candidate"


def verdict(row, word="same", sure="high"):
    return {(row["a"], row["b"]): {"signature": row["signature"], "verdict": word, "confidence": sure, "judge": "m"}}


GERMAN = side("drks", "DRKS00000001", title="Bewegungstherapie bei Kniearthrose im hoeheren Alter", sponsors=["Beispielklinik"])
ENGLISH = side("nct", "NCT00000001", title="Exercise therapy for knee osteoarthritis in older adults", sponsors=["Example Clinic"])
PAIR = ("drks:DRKS00000001", "nct:NCT00000001")


def test_titles_that_mean_the_same_are_only_candidates():
    assert not rows(GERMAN, ENGLISH)
    (got,) = rows(GERMAN, ENGLISH, near=[(*PAIR, 0.9)]).values()
    assert (got["decision"], got["hold_reason"], got["evidence"]) == ("candidate", "title only", "similar title")
    (yes,) = rows(GERMAN, ENGLISH, near=[(*PAIR, 0.9)], verdicts=verdict(got)).values()
    assert (yes["decision"], yes["evidence"]) == ("group", "similar title; model-confirmed")
    (no,) = rows(GERMAN, ENGLISH, near=[(*PAIR, 0.9)], verdicts=verdict(got, "different")).values()
    assert no["decision"] == "hold"
    (screened,) = rows(GERMAN, ENGLISH, near=[(*PAIR, 0.9)], verdicts=verdict(got, "different", "low")).values()
    assert screened["decision"] == "candidate" and pa.to_review([screened]) == []   # dropped by the screen: not asked again
    (unsure,) = rows(GERMAN, ENGLISH, near=[(*PAIR, 0.9)], verdicts=verdict(got, "same", "medium")).values()
    assert unsure["decision"] == "candidate"


def test_a_candidate_keeps_nothing_apart_and_a_different_verdict_does():
    a, b = side("humres", "SNCTP000000001", cites={"nct": ["NCT00000001"]}), side("drks", "DRKS00000001", cites={"nct": ["NCT00000001"]})
    three = (a, b, side("nct", "NCT00000001"))
    r = rows(*three)
    weak = r[("drks:DRKS00000001", "humres:SNCTP000000001")]
    assert weak["decision"] == "candidate" and sum(x["decision"] == "group" for x in r.values()) == 2
    r = rows(*three, verdicts=verdict(weak, "different"))
    assert sorted(x["decision"] for x in r.values()) == ["group", "hold", "hold"]


def test_two_confirmed_partners_of_one_registry_settle_nothing():
    other = dict(ENGLISH, number="NCT00000002")
    near = [(*PAIR, 0.9), (PAIR[0], "nct:NCT00000002", 0.85)]
    first = rows(GERMAN, ENGLISH, other, near=near)
    v = {k: x for r in first.values() for k, x in verdict(r).items()}
    assert {x["hold_reason"] for x in rows(GERMAN, ENGLISH, other, near=near, verdicts=v).values()} == {"two confirmed"}


def test_a_title_pair_waits_while_a_twin_is_not_ruled_out():
    other = dict(ENGLISH, number="NCT00000002")
    twin = (PAIR[0], "nct:NCT00000002")
    for score, said, want in ((0.89, ("different", "high"), "group"), (0.89, ("unsure", "medium"), "candidate"), (0.89, None, "candidate"),
                              (0.85, ("unsure", "medium"), "group")):
        near = [(*PAIR, 0.9), (*twin, score)]
        first = rows(GERMAN, ENGLISH, other, near=near)
        v = {**verdict(first[PAIR]), **(verdict(first[twin], *said) if said else {})}
        assert rows(GERMAN, ENGLISH, other, near=near, verdicts=v)[PAIR]["decision"] == want, (score, said)


def verdicts(first, said):
    """said {pair: (word, sure) or (word, sure, judge)} as verdicts on those rows."""
    out = {}
    for k, (word, sure, *judge) in said.items():
        out[k] = {"signature": first[k]["signature"], "verdict": word, "confidence": sure, "judge": (judge or ["m"])[0]}
    return out


def test_either_models_no_rules_out_a_twin_and_an_unread_one_is_read():
    other, twin = dict(ENGLISH, number="NCT00000002"), (PAIR[0], "nct:NCT00000002")
    near = [(*PAIR, 0.9), (*twin, 0.89)]
    first = rows(GERMAN, ENGLISH, other, near=near)
    got = rows(GERMAN, ENGLISH, other, near=near, verdicts=verdicts(first, {PAIR: ("same", "high")}))
    assert got[PAIR]["decision"] == "candidate" and [(r["a"], r["b"]) for r in pa.rivals_left(got.values())] == [twin]
    for said in (("different", "low", "small screen-v1"), ("different", "low", "m"), ("different", "high", "m")):
        got = rows(GERMAN, ENGLISH, other, near=near, verdicts=verdicts(first, {PAIR: ("same", "high"), twin: said}))
        assert got[PAIR]["decision"] == "group" and not pa.rivals_left(got.values()), said
    # read and undecided: the confirmed pair waits, and no one is asked again
    got = rows(GERMAN, ENGLISH, other, near=near, verdicts=verdicts(first, {PAIR: ("same", "high"), twin: ("unsure", "medium")}))
    assert got[PAIR]["decision"] == "candidate" and not pa.rivals_left(got.values())


def test_the_confirmed_pair_with_the_fewest_rivals_is_read_first():
    many = [dict(ENGLISH, number=f"NCT0000001{i}") for i in range(3)]
    german2, one, twin = dict(GERMAN, number="DRKS00000002"), dict(ENGLISH, number="NCT00000021"), dict(ENGLISH, number="NCT00000022")
    key2 = lambda n: ("drks:DRKS00000002", f"nct:{n}")  # noqa: E731
    near = [(*PAIR, 0.9), *((PAIR[0], f"nct:{m['number']}", 0.9) for m in many), (*key2("NCT00000021"), 0.85), (*key2("NCT00000022"), 0.85)]
    sides = (GERMAN, ENGLISH, *many, german2, one, twin)
    first = rows(*sides, near=near)
    got = rows(*sides, near=near, verdicts=verdicts(first, {PAIR: ("same", "high"), key2("NCT00000021"): ("same", "high")}))
    left = [(r["a"], r["b"]) for r in pa.rivals_left(got.values())]
    assert left[0] == key2("NCT00000022") and len(left) == 4


def test_a_second_record_of_one_register_is_read_before_it_starts_a_trial():
    """The German register files the trial twice: the first record cites the American one, the second only has a like title."""
    first, again = dict(GERMAN, title=ENGLISH["title"], cites={"nct": [ENGLISH["number"]]}), dict(GERMAN, number="DRKS00000002", title="Uebungen bei Kniearthrose")
    pair, near = ("drks:DRKS00000002", PAIR[1]), [("drks:DRKS00000002", PAIR[1], 0.9)]
    unread = rows(first, ENGLISH, again, near=near)
    assert unread[PAIR]["decision"] == "group"
    assert [(r["a"], r["b"]) for r in pa.to_review(unread.values())] == [pair] and pair[0] in pa.held_out(unread.values())
    for said, waits in ((("different", "high"), False), (("same", "high"), True)):
        got = rows(first, ENGLISH, again, near=near, verdicts=verdicts(unread, {pair: said}))
        assert (pair[0] in pa.held_out(got.values())) == waits and not pa.to_review(got.values()), said


def test_a_nearly_identical_title_needs_more_than_the_small_models_no():
    no = ("different", "low", "small screen-v1")
    for score, waits in ((pa.READ_NEAREST - 0.01, False), (pa.READ_NEAREST + 0.01, True)):
        first = rows(GERMAN, ENGLISH, near=[(*PAIR, score)])
        got = rows(GERMAN, ENGLISH, near=[(*PAIR, score)], verdicts=verdicts(first, {PAIR: no}))
        assert bool(pa.to_review(got.values())) == (PAIR[0] in pa.held_out(got.values())) == waits
        got = rows(GERMAN, ENGLISH, near=[(*PAIR, score)], verdicts=verdicts(first, {PAIR: ("different", "high")}))
        assert not pa.to_review(got.values()) and not pa.held_out(got.values())
    # only the nearest one: the small model's no to the next stands
    other, next_one, near = dict(ENGLISH, number="NCT00000002"), (PAIR[0], "nct:NCT00000002"), [(*PAIR, 0.92), (PAIR[0], "nct:NCT00000002", 0.91)]
    got = rows(GERMAN, ENGLISH, other, near=near, verdicts=verdicts(rows(GERMAN, ENGLISH, other, near=near), {PAIR: no, next_one: no}))
    assert [(r["a"], r["b"]) for r in pa.to_review(got.values())] == [PAIR]
    near = [(*PAIR, 0.96), (*next_one, 0.95)]   # but every title this near is read
    got = rows(GERMAN, ENGLISH, other, near=near, verdicts=verdicts(rows(GERMAN, ENGLISH, other, near=near), {PAIR: ("different", "high"), next_one: no}))
    assert [(r["a"], r["b"]) for r in pa.to_review(got.values())] == [next_one] and PAIR[0] in pa.held_out(got.values())


def test_a_nearer_title_only_the_small_model_turned_down_is_read_before_a_confirmed_pair_groups():
    other, rival = dict(ENGLISH, number="NCT00000002"), (PAIR[0], "nct:NCT00000002")
    for score, stands in ((0.93, False), (0.90, True)):
        near = [(*PAIR, 0.91), (*rival, score)]
        first = rows(GERMAN, ENGLISH, other, near=near)
        got = rows(GERMAN, ENGLISH, other, near=near, verdicts=verdicts(first, {PAIR: ("same", "high"), rival: ("different", "low", "small screen-v1")}))
        assert (got[PAIR]["decision"] == "group") == stands
        assert [(r["a"], r["b"]) for r in pa.rivals_left(got.values())] == ([] if stands else [rival])
        got = rows(GERMAN, ENGLISH, other, near=near, verdicts=verdicts(first, {PAIR: ("same", "high"), rival: ("different", "high")}))
        assert got[PAIR]["decision"] == "group"


def test_the_small_models_no_does_not_count_once_a_pair_shares_a_code():
    sides = side("tfda", "1010000001", protocol=["ABC-123-301"], sponsors=[]), side("nct", "NCT00000001", title=OTHER, protocol=["ABC-123-301"])
    first = rows(*sides)
    (pair,) = first
    assert pa.to_review(rows(*sides, verdicts=verdicts(first, {pair: ("different", "low", "small screen-v1")})).values())
    got = rows(*sides, verdicts=verdicts(first, {pair: ("different", "low")})).values()   # the judge's doubtful no: the record waits
    assert not pa.to_review(got) and "tfda:1010000001" in pa.held_out(got)


def test_a_citation_of_another_phase_is_read_first():
    sides = [side("drks", "DRKS00000001", title="Phase II trial of drug A in asthma", cites={"nct": ["NCT00000001"]}),
             side("nct", "NCT00000001", title="Phase III trial of drug A in asthma")]
    (got,) = rows(*sides).values()
    assert got["hold_reason"] == "another phase" and pa.to_review([got])


def test_a_doubtful_no_does_not_outweigh_a_shared_title():
    german = dict(GERMAN, title=ENGLISH["title"])
    for other, near, waits in ((german, (), True), (GERMAN, [(*PAIR, 0.9)], False)):
        first = rows(other, ENGLISH, near=near)
        got = rows(other, ENGLISH, near=near, verdicts=verdicts(first, {PAIR: ("different", "low")}))
        assert (PAIR[0] in pa.held_out(got.values())) == waits and not pa.to_review(got.values())


def test_a_rival_with_stronger_evidence_blocks_a_title_pair():
    german = dict(GERMAN, protocol=["ABC-123-301"])
    other = side("nct", "NCT00000002", title="Phase 2 exercise for knee osteoarthritis", protocol=["ABC-123-301"], sponsors=["Beispielklinik"])
    rival = (PAIR[0], "nct:NCT00000002")
    first = rows(german, ENGLISH, other, near=[(*PAIR, 0.9)])
    assert first[rival]["evidence"] == "same protocol code" and first[rival]["decision"] != "group"
    got = rows(german, ENGLISH, other, near=[(*PAIR, 0.9)], verdicts=verdicts(first, {PAIR: ("same", "high"), rival: ("unsure", "medium")}))
    assert got[PAIR]["hold_reason"] == "a twin by title"


def test_two_national_records_with_one_title_both_wait_unless_one_has_the_trial():
    second, pair2 = dict(GERMAN, number="DRKS00000002"), ("drks:DRKS00000002", PAIR[1])
    near = [(*PAIR, 0.9), (*pair2, 0.9)]
    v = verdicts(rows(GERMAN, second, ENGLISH, near=near), {PAIR: ("same", "high"), pair2: ("same", "high")})
    got = rows(GERMAN, second, ENGLISH, near=near, verdicts=v)
    assert {got[PAIR]["decision"], got[pair2]["decision"]} == {"candidate"}
    got = rows(GERMAN, second, ENGLISH, near=near, verdicts=v, known={pair2[0], PAIR[1]})
    assert (got[PAIR]["decision"], got[pair2]["decision"]) == ("candidate", "group")


def test_a_taken_back_pair_does_not_take_the_place_of_a_clean_one():
    second, pair2 = dict(GERMAN, number="DRKS00000002", title="Kniearthrose: Bewegung hilft im Alter"), ("drks:DRKS00000002", PAIR[1])
    other, twin = dict(ENGLISH, number="NCT00000002"), (PAIR[0], "nct:NCT00000002")
    near = [(*PAIR, 0.9), (*twin, 0.9), (*pair2, 0.95)]
    v = verdicts(rows(GERMAN, second, ENGLISH, other, near=near), {PAIR: ("same", "high"), twin: ("unsure", "medium"), pair2: ("same", "high")})
    got = rows(GERMAN, second, ENGLISH, other, near=near, verdicts=v)
    assert (got[PAIR]["decision"], got[pair2]["decision"]) == ("candidate", "group")


def test_a_printed_number_keeps_a_record_out_of_a_whole_group():
    german = dict(GERMAN, cites={"nct": ["NCT00000009"]})
    isrctn = side("isrctn", "ISRCTN00000001", title=ENGLISH["title"], sponsors=ENGLISH["sponsors"])
    pair = (PAIR[0], "isrctn:ISRCTN00000001")
    settled = [("isrctn:ISRCTN00000001", "nct:NCT00000001", "group")]
    first = rows(german, isrctn, ENGLISH, near=[(*pair, 0.9)])
    got = rows(german, isrctn, ENGLISH, near=[(*pair, 0.9)], verdicts=verdicts(first, {pair: ("same", "high")}), settled=settled)
    assert (got[pair]["decision"], got[pair]["hold_reason"]) == ("hold", "group: " + pa.tg.PRINTS)
    got = rows(GERMAN, isrctn, ENGLISH, near=[(*pair, 0.9)], verdicts=verdicts(rows(GERMAN, isrctn, ENGLISH, near=[(*pair, 0.9)]), {pair: ("same", "high")}), settled=settled)
    assert got[pair]["decision"] == "group"


def test_a_shared_part_of_two_longer_codes_is_only_reviewed():
    a, b = side("healthcanada", "123456", protocol=["PROGRAM123 / A01"]), side("nct", "NCT00000001", protocol=["PROGRAM123 / B02"])
    (got,) = [r for r in rows(a, b).values()]
    assert got["decision"] != "group"
    (got,) = rows(a, dict(b, protocol=["PROGRAM123"])).values()
    assert got["decision"] == "group"


def test_of_new_groups_that_may_be_one_trial_only_one_waits():
    d, e, t = side("drks", "DRKS1"), side("eclaire", "E1"), side("tfda", "T1")
    base = {"decision": "candidate", "hold_reason": None, "evidence": "same title", "verdict": "unsure", "confidence": "medium", "prints": {}, "near": 1.0, "elsewhere": False}
    pairs = [dict(base, a="drks:DRKS1", b="tfda:T1", decision="group"), dict(base, a="drks:DRKS1", b="eclaire:E1"), dict(base, a="eclaire:E1", b="tfda:T1")]
    assert set(pa.held_out(pairs)) == {"eclaire:E1"} and d and e and t


def test_a_record_that_prints_another_trials_number_never_joins_on_a_verdict():
    german = dict(GERMAN, cites={"nct": ["NCT00000009"]})   # a number we don't hold
    first = rows(german, ENGLISH, near=[(*PAIR, 0.9)])
    got = rows(german, ENGLISH, near=[(*PAIR, 0.9)], verdicts=verdict(first[PAIR]))[PAIR]
    assert (got["decision"], got["hold_reason"]) == ("candidate", "prints another trial's number")


def test_only_pairs_that_could_still_join_are_reviewed():
    cited = side("humres", "SNCTP000000001", cites={"nct": ["NCT00000001"]})
    trial, sister = side("nct", "NCT00000001"), side("nct", "NCT00000002")
    r = list(rows(cited, trial, sister).values())
    assert len(r) == 2 and pa.to_review(r) == []   # the cited trial is its partner: the one with the same title can't join
    r = list(rows(GERMAN, ENGLISH, near=[(*PAIR, 0.9)]).values())
    assert pa.to_review(r) == r and pa.to_review(r, weakest="same protocol code") == []


def test_a_french_file_number_cites_frances_register():
    ids = json.dumps({"orgStudyIdInfo": {"id": "X1"}, "secondaryIdInfos": [{"id": "2031-A01234-56", "type": "OTHER"}], "briefTitle": TITLE})
    nct = pa.nct_side("NCT00000001", ids, "{}")
    assert nct["cites"] == {"eclaire": ["2031-A01234-56"]}
    (got,) = rows(nct, side("eclaire", "2031-A01234-56")).values()
    assert (got["decision"], got["evidence"]) == ("group", "one cites")


def test_a_swiss_number_among_the_sponsors_codes_cites_the_swiss_register():
    ids = json.dumps({"orgStudyIdInfo": {"id": "X1"}, "secondaryIdInfos": [{"id": "SNCTP 000000001", "type": "OTHER"}], "briefTitle": TITLE})
    nct = pa.nct_side("NCT00000001", ids, "{}")
    assert nct["cites"] == {"humres": ["SNCTP000000001"]} and nct["protocol"] == ["X1"]


def test_a_code_with_another_sponsor_is_no_candidate():
    assert not rows(side("healthcanada", "123456", protocol=["ABC-123-301"]),
                    side("nct", "NCT00000001", title=OTHER, protocol=["ABC-123-301"], sponsors=["Unrelated Pharma"]))


def test_an_identical_code_is_reviewed_when_one_register_names_no_sponsor():
    trial = side("nct", "NCT00000001", title=OTHER, protocol=["ABC-123-301"], sponsors=["Example Pharma"])
    (got,) = rows(side("tfda", "1010000001", protocol=["ABC-123-301"], sponsors=[]), trial).values()
    assert (got["decision"], got["evidence"], got["hold_reason"]) == ("candidate", "same protocol code", "protocol code only") and pa.to_review([got])
    assert not rows(side("tfda", "1010000001", protocol=["Study ABC-123-301 (Taiwan)"], sponsors=[]), trial)   # only part of a longer text


def test_two_records_of_one_registry_citing_one_trial_are_held():
    r = rows(side("omon", "NL-OMON1", cites={"nct": ["NCT00000001"]}), side("omon", "NL-OMON2", cites={"nct": ["NCT00000001"]}),
             side("nct", "NCT00000001"))
    assert {x["hold_reason"] for x in r.values()} == {"conflict"} and len(r) == 2


def test_a_record_citing_two_trials_is_held_even_when_we_hold_one():
    (got,) = rows(side("drks", "DRKS00000001", cites={"nct": ["NCT00000001", "NCT00000002"]}), side("nct", "NCT00000001")).values()
    assert (got["hold_reason"], got["conflicts"]) == ("conflict", ["nct:NCT00000002"])


def test_isrctn_with_clinicaltrials_gov_is_decided_elsewhere():
    assert not rows(side("isrctn", "ISRCTN00000001", cites={"nct": ["NCT00000001"]}), side("nct", "NCT00000001"))


def test_a_group_is_judged_whole():
    """DRKS agrees with both, but the two others are a held pair: the weaker tie is held."""
    r = rows(side("nct", "NCT00000001"), side("isrctn", "ISRCTN00000001"),
             side("drks", "DRKS00000001", cites={"nct": ["NCT00000001"], "isrctn": ["ISRCTN00000001"]}),
             settled=[("isrctn:ISRCTN00000001", "nct:NCT00000001", "hold")])
    assert sorted(x["decision"] for x in r.values()) == ["group", "hold"]


def test_titles_in_other_scripts_and_accents():
    a = side("eclaire", "1", title="Étude de la marche", cites={"nct": ["NCT00000001"]})
    b = side("nct", "NCT00000001", title="Etude de la Marche")
    (got,) = rows(a, b).values()
    assert got["title_sim"] == 1.0
    (none,) = rows(dict(a, title="健走計畫"), b).values()
    assert none["title_sim"] == 0.0


def test_the_clinicaltrials_gov_side_reads_numbers_inside_text():
    s = pa.nct_side("NCT00000001", json.dumps({"orgStudyIdInfo": {"id": "ABC-123-301"}, "briefTitle": TITLE,
                    "secondaryIdInfos": [{"id": "DRKS-ID: DRKS00000001", "type": "REGISTRY"}, {"id": "2010-018912-24", "type": "EUDRACT_NUMBER"}]}),
                    json.dumps({"leadSponsor": {"name": "Example University Hospital"}}))
    assert s["cites"] == {"drks": ["DRKS00000001"], "eudract": ["2010-018912-24"]} and s["protocol"] == ["ABC-123-301"]
    assert "p:ABC123301" in pa.link_keys(s) and "e:2010-018912-24" in pa.link_keys(s)


def test_near_titles_are_asked_for_records_with_no_partner_yet_nearest_first():
    a, b = PAIR
    joined = rows(GERMAN, ENGLISH, near=[(a, b, 0.9)])
    pair = joined[PAIR]
    assert pa.to_review(list(joined.values()))
    # the national record already shares a trial with an ISRCTN one: its near titles wait for no one
    national = a if a.split(":")[0] not in pa.ANCHORS else b
    assert pa.to_review(list(joined.values()), settled=[(national, "isrctn:ISRCTN00000001", "group")]) == []
    near = [dict(pair, b=f"nct:NCT{i:08d}", a=national, near=s) for i, s in enumerate((0.95, 0.94, 0.80))]
    assert [r["near"] for r in pa.nearest(near)] == [0.95, 0.94]
    assert [pa.towards(dict(a=x, b=national)) for x in ("nct:NCT1", "isrctn:ISRCTN1", "renis:IS1")] == [0, 1, 2]


def test_a_record_that_may_be_a_trial_we_hold_waits_until_that_is_settled():
    (first,) = rows(GERMAN, ENGLISH, near=[(*PAIR, 0.9)]).values()
    out = lambda v=None: set(pa.held_out(list(rows(GERMAN, ENGLISH, near=[(*PAIR, 0.9)], verdicts=v).values())))  # noqa: E731
    german = {"drks:DRKS00000001"}   # never the ClinicalTrials.gov record
    assert out() == german and out(verdict(first, "same", "medium")) == german and out(verdict(first, "unsure", "low")) == german
    assert out(verdict(first, "different", "low")) == out(verdict(first)) == set()
    # the one ClinicalTrials.gov trial it could be already holds another German record: a number or the same title still counts
    a = side("drks", "DRKS00000001", cites={"nct": ["NCT00000001"]})
    second = dict(a, number="DRKS00000002")
    waiting = pa.held_out(list(rows(a, second, side("nct", "NCT00000001")).values()))
    assert set(waiting) == {"drks:DRKS00000001", "drks:DRKS00000002"}
    # two records new to us: one of them may found the trial, with everything grouped to the other waiting with it
    x, y = side("humres", "SNCTP000000001"), side("renis", "IS000001")
    assert set(pa.held_out(list(rows(x, y).values()))) == {"renis:IS000001"}
    # ... unless one of them has a trial already: then the other waits, whatever they are called
    assert set(pa.held_out(list(rows(x, y).values()), known={"renis:IS000001"})) == {"humres:SNCTP000000001"}


def test_of_two_filings_of_one_trial_the_earliest_number_joins_and_the_other_waits():
    a, b = (side("healthcanada", n, protocol=["ABC-123-301"]) for n in ("99999", "100001"))
    trial = side("nct", "NCT00000001", protocol=["ABC-123-301"])
    first = rows(a, b, trial)
    v = {k: x for r in first.values() for k, x in verdict(r).items()}
    r = rows(a, b, trial, verdicts=v)
    assert {k[0] for k, x in r.items() if x["decision"] == "group"} == {"healthcanada:99999"}
    assert set(pa.held_out(list(r.values()))) == {"healthcanada:100001"}
    r = rows(a, b, trial, verdicts=v, known={"healthcanada:100001"})   # the later one joined on an earlier night: it stays
    assert {k[0] for k, x in r.items() if x["decision"] == "group"} == {"healthcanada:100001"}


def test_a_shared_code_never_joins_two_phases_by_rule():
    assert pa.phases("A Phase II/III trial", "Phase 1b study") == {"1", "2", "3"} and pa.phases("Multiphase imaging") == set()
    a = side("healthcanada", "99999", title="Phase 2 study of example drug in advanced melanoma patients", protocol=["ABC-123"])
    b = side("nct", "NCT00000001", title="Phase 3 study of example drug in advanced melanoma patients", protocol=["ABC-123"])
    (r,) = rows(a, b).values()
    assert (r["decision"], r["hold_reason"]) == ("candidate", "protocol code only")
    (r,) = rows(a, dict(b, title=a["title"])).values()
    assert r["decision"] == "group"


def test_a_medium_same_groups_only_when_the_second_model_is_sure():
    import pair_judge_any as ja
    v = lambda verdict, confidence: ja.second_opinion({"verdict": verdict, "confidence": confidence, "reason": "x"})  # noqa: E731
    assert (v("same", "high")["verdict"], v("same", "high")["confidence"]) == ("same", "high")
    for other in (("same", "medium"), ("unsure", "high"), ("different", "high")):
        assert (v(*other)["verdict"], v(*other)["confidence"]) == ("same", "medium")   # undecided: never a firm "different"


def test_the_answers_that_leave_a_record_waiting_for_good_go_to_the_full_read():
    near = [(*PAIR, pa.SAME_WORDS + 0.01)]
    for said, sure, read in (("same", "medium", True), ("unsure", "low", True), ("different", "medium", True), ("different", "high", False),
                             ("same", "high", False)):
        got = rows(GERMAN, ENGLISH, near=near, verdicts=verdicts(rows(GERMAN, ENGLISH, near=near), {PAIR: (said, sure)})).values()
        assert [(r["a"], r["b"]) for r in pa.unsettled(got)] == ([PAIR] if read else []), (said, sure)
        assert not pa.unsettled(got, known=set(PAIR))   # both records have a trial: nothing waits on it
    far = [(*PAIR, pa.SAME_WORDS - 0.01)]   # a doubtful no to a title less near leaves nothing waiting
    got = rows(GERMAN, ENGLISH, near=far, verdicts=verdicts(rows(GERMAN, ENGLISH, near=far), {PAIR: ("different", "medium")})).values()
    assert not pa.unsettled(got)
