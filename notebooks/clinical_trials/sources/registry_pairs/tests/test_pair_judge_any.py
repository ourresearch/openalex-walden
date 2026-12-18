import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..")]
import pair_judge_any as ja  # noqa: E402


def test_the_screen_reads_only_a_clear_answer():
    assert ja.parse_screen('{"could_be": "yes", "why": "same drug"}') is True
    assert ja.parse_screen('Here: {"could_be": "No", "why": "children"}') is False
    assert ja.parse_screen("I can't tell") is None and ja.parse_screen(None) is None


def test_a_prompt_holds_the_rubric_and_both_cards_in_order():
    p = ja.prompt("CARD ONE", "CARD TWO", rubric=ja.SCREEN)
    assert p.startswith(ja.SCREEN) and p.index("CARD ONE") < p.index("Registration 2") < p.index("CARD TWO")


def test_the_full_read_shows_both_records_whole_and_the_doubt():
    nct = '{"protocolSection": {"identificationModule": {"nctId": "NCT00000001", "acronym": ""}}, "resultsSection": {"x": 1}}'
    p = ja.full_prompt("drks", '{"title": "Kniearthrose", "empty": null}', "nct", nct,
                       ja.doubt_of(("same", "medium", "Same title."), "second model: different, medium: Other sponsor."))
    assert p.startswith(ja.FULL_HEAD) and "the first said same, medium: Same title. The second said different, medium: Other sponsor." in p
    assert '{"title":"Kniearthrose"}' in p and '{"identificationModule":{"nctId":"NCT00000001"}}' in p and "resultsSection" not in p
    assert p.index("Registration 1 (drks)") < p.index("Registration 2 (nct)") and p.count("Answer with one JSON") == 1
    assert ja.full_text("isrctn", "<a>\n  <b>x</b></a>") == "<a> <b>x</b></a>"
    assert ja.full_text("drks", '{"t": "' + "x" * (ja.FULL_MAX_CHARS + 10) + '"}').endswith(" [cut]")


def test_the_other_family_reads_both_records_on_its_own():
    p = ja.full_prompt_alone("healthcanada", '{"title": "Metformin in early psychosis"}', "nct", '{"protocolSection": {"a": 1}}')
    assert p.startswith(ja.FULL_HEAD) and "earlier readers" not in p and p.count("Answer with one JSON") == 1
    assert p.index("Answer with one JSON") < p.index("Registration 1 (healthcanada)") < p.index("Registration 2 (nct)")


def test_a_sure_full_read_stands_only_when_the_other_family_is_sure_of_the_same():
    same = {"verdict": "same", "confidence": "high", "reason": "Identical title and sponsor."}
    assert ja.confirm_full(same, {"verdict": "same", "confidence": "high", "reason": "x"}) == same
    for other in ({"verdict": "different", "confidence": "medium", "reason": "Protocol numbers differ."},
                  {"verdict": "same", "confidence": "medium", "reason": "y"}, None):
        v = ja.confirm_full(same, other)
        assert (v["verdict"], v["confidence"]) == ("same", "medium") and "other family" in v["reason"]
    unsure = {"verdict": "unsure", "confidence": "medium", "reason": "z"}
    assert ja.confirm_full(unsure, None) == unsure
