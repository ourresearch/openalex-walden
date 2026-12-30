"""python3 -m pytest notebooks/review_links/test_review_screen.py: which reviews wait to be read (CreateWorkReviewLinks step 4), and what the model sees."""
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import review_screen as s

SQL = "\n".join("".join(c["source"]) for c in json.load(open(os.path.join(HERE, "../end2end/CreateWorkReviewLinks.ipynb")))["cells"])
FORM = re.search(r"'([^']*come up with new ideas)'", SQL).group(1)
NAMES = re.search(r"concat_ws\(' ', title, byline, words\) RLIKE '([^']+)' AS names_ai", SQL).group(1)
BYLINE = re.search(r"byline RLIKE '([^']+)'", SQL).group(1)
SAYS = re.search(r"OR words RLIKE '([^']+)' AS says_ai", SQL).group(1)


def names(text="", byline="Ada Li", title="Review of X"):
    return bool(re.search(NAMES, " ".join([title, byline, re.sub(FORM, " ", text)])))


def says(text="", byline="Ada Li"):
    return bool(re.search(BYLINE, byline) or re.search(SAYS, re.sub(FORM, " ", text)))


def test_a_review_that_names_no_ai_does_not_wait():
    for verb in ("did not use", "used"):
        form = f"Use of Artificial Intelligence (AI) The authors declare that they {verb} generative AI to come up with new ideas for their review."
        assert not names("Sound methods. " + form) and not says("Sound methods. " + form)
    assert not names("Two anticancer agents were compared. We said the main claims hold.", "Kim Laird", "Review of the AIDS trial")


def test_one_that_names_an_ai_waits():
    assert names(title="R2 Reproducibility Certificate (AI) for: X") and names(byline="A Collective of Synthetic Intelligences")
    for t in ("I used generative AI to write this review.", "I did not use AI to write this review, but GPT checked every figure.",
              "They did not use generative AI to come up with new ideas for their review, Claude drafted it."):
        assert names(t) and says(t), t
    assert says(byline="Ben Scanlan; Chat GPT") and not says("The paper surveys artificial intelligence in medicine.")


def test_ai_is_found_in_other_languages():
    for t in ("本次复验使用AI协助运行检查", "人工智能撰写", "Рецензия написана ИИ", "Avis rédigé par une intelligence artificielle", "Von einer KI verfasst"):
        assert names(t), t
    assert not names("ТЕОРЕТИЧЕСКИЕ ВОПРОСЫ КОМПАНИИ")


def test_the_card_holds_the_review_and_what_it_reviews():
    p = {"title": "Audit", "authors": "Ada Li", "text": "word " * 9000 + "Claude drafted this.", "n_works": 169, "works": [{"title": f"Paper {i}"} for i in range(5)]}
    c = s.card(p)
    assert "169 linked works, 3 shown" in c and "Paper 2" in c and "Paper 3" not in c and len(c) < 14000
    assert "Claude drafted this." in c and "middle left out" in c


def test_the_hash_follows_the_reviews_own_record_only():
    p = {"title": "Audit", "authors": "Ada Li", "text": "a  b", "works": []}
    assert s.card_hash(p) == s.card_hash({**p, "text": "a b", "works": [{"title": "New"}]}) != s.card_hash({**p, "text": "a c"})
    assert s.card_hash(p) != s.card_hash({**p, "agent": True}) != s.card_hash({**p, "feed": True})


def test_who_did_it_is_asked_only_of_reviews_people_signed():
    assert s.needs_who({"agent": False}, "yes") and not s.needs_who({"agent": True}, "yes")
    assert not s.needs_who({}, "no") and not s.needs_who({}, "unsure")
    r = s.who_request({"title": "Audit"})
    assert r["system"] == s.WHO_SYSTEM and r["model"] == s.MODEL and "done_by" in r["output_config"]["format"]["schema"]["properties"]


def test_an_ai_review_waits_for_its_label():
    assert "s.made_by_ai = 'yes' AND coalesce(s.done_by, '') <> 'person' AND s.labeled_at IS NULL THEN 'AI review not labeled yet'" in SQL
    assert "'AI review not labeled yet'" in s.REVIEWS_SQL  # so a changed record is read again while it waits
    assert "done_by STRING" in s.TABLE_SQL and "labeled_at TIMESTAMP" in s.TABLE_SQL
