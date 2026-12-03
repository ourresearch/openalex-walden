"""utils/openedition_reader.py (oxjob #2817): the frozen reader's decisions and the guards around them."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))
from utils import openedition_reader as oe  # noqa: E402

BODY = {"d_desc": 0.0, "c_desc": 0.0, "c_other": 0.0, "c_ann": 0.0, "states": 0.01, "summary": 0.02, "background": 0.95, "other_book": 0.01, "notice": 0.0, "ok": True}
DESC = {"d_desc": 0.95, "c_desc": 0.95, "c_other": 0.0, "c_ann": 0.0, "states": 0.97, "summary": 0.9, "background": 0.05, "other_book": 0.01, "notice": 0.0, "ok": True}


def test_body_text_goes_and_a_description_stays():
    for kind, lang in (("book-chapter", "fr"), ("article", "fr"), ("book-review", "fr"), ("article", "en"), ("book-chapter", "it")):
        assert oe.decide(kind, lang, BODY)[1] is True, (kind, lang)
        assert oe.decide(kind, lang, DESC)[1] is False, (kind, lang)


def test_kept_when_the_read_failed_or_the_language_is_uncovered():
    assert oe.decide("article", "fr", {**BODY, "ok": False}) == (None, False)
    assert oe.decide("article", "pl", BODY)[1] is False  # Polish: the bar never covered it
    assert oe.decide("article", None, BODY)[1] is False


def test_answers_needs_every_probability():
    full = {k: {"probabilities": {"yes": 0.1}} for k in oe.YES_NO}
    full["d"] = {"probabilities": {"describes_work": 0.2}}
    full["c"] = {"probabilities": {"describes_work": 0.2, "about_another_work": 0.1, "announcement": 0.1}}
    assert oe.answers({"ok": True, "answers": full})["ok"] is True
    del full["c"]
    assert oe.answers({"ok": True, "answers": full})["ok"] is False
    assert oe.answers({"ok": False})["ok"] is False


def test_the_request_carries_the_three_cards():
    assert list(oe.questions()) == ["d", "c", *oe.YES_NO]
    assert oe.state(None, "book-chapter", "x" * 900)["work"] == {"title": "(no title)", "type": "book chapter", "opening": "x" * 700}
