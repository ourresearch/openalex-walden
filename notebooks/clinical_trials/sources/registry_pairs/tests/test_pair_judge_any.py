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
