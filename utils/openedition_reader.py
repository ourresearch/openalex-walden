"""OpenEdition excerpt reader (oxjob #2817): does the cut opening OpenEdition's OAI feed gives as dc:description describe the work?

OpenEdition's OAI records without a resume carry the first 499 characters of the item's text plus "..." as their only dc:description. Jason
(landing-pages charter sec. 6, 2026-11-11 20:19): such an opening is not an abstract unless it says what the work itself does, argues or finds.

Reader oeopen-v1: one Jev request with three cards (label oe-desc-v3: CARD_D is #2162's opening-desc-v1, CARD_C and YES_NO are #2817's), turned
into P(describes) by a logistic model fitted on 1,680 texts judged by Opus 5.5 (card v2). A text is removed when P is under its class's
threshold. Bar (pre-registered, fresh draws; oxjobs #2817 work/BAR.md): among removed texts, Opus called 3 of 150 French chapters, 1 of 150
French articles (second attempt, after 4 of 150 at a looser cut), 2 of 150 French reviews, 0 of 150 French other and 1 of 150 non-French texts an
abstract. After the outside reviews of 2 Dec 2026 (Gemini, GPT) the rules are tighter than the bar's: French chapters 0.05 (was 0.08), a text is removed
only when its DETECTED language (py3langid, normalized probability >= MIN_LANG_PROB) is one of the six, at that language's threshold, and non-French 'other' texts
(blogs) are never removed, because the bar never judged them as a class. Re-fit and re-run the bar before changing a card, the coefficients, a threshold or the Jev
model. Pure Python: no Spark.
"""
from __future__ import annotations

import math
from typing import Any

READER_VERSION = "oeopen-v1"
LABEL_VERSION = "oe-desc-v3"
CLIP = (0.003, 0.997)
FEATURES = ("d_desc", "c_desc", "c_other", "c_ann", "states", "summary", "background", "other_book", "notice")
CLASSES = ('chapter', 'article', 'review', 'other')
COEF = [0.04981192823089045, 0.22633146752888894, -0.24901027898469352, 0.12015329220920104, 0.17335591361226804, 0.5078200307191362, -0.09494488359523014, -0.052656151352235024, -0.0890885809474143, -0.25585556032231316, -0.05180884338741213, 0.22058510835609776, 0.08435883028341336, 0.16468881593978862, -0.01768227080764211, -0.01663620496841888, -0.2114786638504811, -0.021123601736560905, 0.31109406679016116, 0.18504251155909507, 0.05399573619187347, 0.28282321206936023]
INTERCEPT = -2.15900764074462
THRESHOLDS = {'fr': {'chapter': 0.05, 'article': 0.05, 'review': 0.05, 'other': 0.02}, 'nonfr': {'chapter': 0.05, 'article': 0.05, 'review': 0.03, 'other': 0.02}}
MIN_LANG_PROB = 0.9
COVERED = ("fr", "en", "es", "it", "pt", "de")

CARD_D = {"instructions": "The text below is the opening of this work as its publisher shows it, because the work has no separate abstract. A scholarly database will keep it as the work's abstract only if it describes the work. Which is it?", "criteria": {'describes_work': "It says what this work itself does, argues, finds, covers or concludes (for example 'This chapter examines...', 'The object of the present work was...', 'We report...', 'In what follows I...'), or it summarises the work's results, including a numbered summary or one in the third person ('The Author shows...'); a reader would accept it as the work's abstract", 'body_text': "Only the start of the work's own text: background, a topic introduction, a definition, narrative, an anecdote, a quotation, or an argument already under way, never saying what this work itself does", 'not_this_work': 'About something else: another book or work, a notice, an advertisement, a series or site blurb', 'unknown': 'The text cannot decide'}}
CARD_C = {"instructions": "The text below is the first 499 characters of this work's own text, cut off mid-sentence, in any language. The work has no separate abstract. A scholarly database will keep the text as the work's abstract only if it says what THIS work itself does, argues or finds. Which is it?", "criteria": {'describes_work': "It says what this chapter, article or post itself does, studies, argues or finds: 'Ce chapitre examine...', 'Cet article propose...', 'Nous analysons ici...', 'En este trabajo se estudia...', 'Il saggio si propone...', 'Dieser Beitrag untersucht...', 'This paper shows...', or it is plainly a summary of the work's own content", 'topic_opening': "Only the start of the work's text: background, a topic introduction, history, narrative, an anecdote, a quotation, a definition, a question, or an argument already under way, without saying what this work itself does", 'about_another_work': "It describes, summarises or judges another book, thesis, film, exhibition or issue: a book review or reading note telling what the reviewed book or its author does, or a publisher's blurb of an announced book", 'announcement': 'A notice: an event, seminar, programme, call for papers, job, exhibition, publication news, practical details, a table of contents, acknowledgements, credits or a site description'}}
YES_NO = {'states': "Does the text say, in any language, what THIS work itself does, studies, proposes, argues or finds (for example 'Ce chapitre examine', 'Cet article propose', 'Nous analysons ici', 'On se propose d'étudier', 'En este trabajo se estudia', 'Il saggio si propone', 'Dieser Beitrag untersucht', 'This paper shows')?", 'summary': 'Does the text read like a short abstract or summary of the whole work, rather than the first lines of its body?', 'background': 'Is the text only background, narrative, a quotation, a definition, an anecdote or a general introduction to the topic?', 'other_book': 'Is the text a review or reading note telling what another book, thesis, issue, film or exhibition (not this work) contains or does?', 'notice': 'Is the text a notice or announcement: an event, seminar, programme, call for papers, job, exhibition, new publication, or practical details such as date, place and registration?'}


def questions() -> dict:
    qs = {"d": {"type": "choice", **CARD_D}, "c": {"type": "choice", **CARD_C}}
    qs.update({k: {"type": "choice", "instructions": v, "criteria": {"yes": "Yes", "no": "No"}} for k, v in YES_NO.items()})
    return qs


def state(title: str | None, kind: str | None, text: str | None) -> dict:
    return {"work": {"title": (title or "(no title)")[:400], "type": (kind or "work").replace("-", " "), "opening": (text or "")[:700]}}


def answers(resp: dict[str, Any]) -> dict:
    """The nine probabilities from a utils.study_design.JevClient.decide() result, plus ok (every one present)."""
    ans = resp.get("answers", {}) if resp.get("ok") else {}

    def probs(k: str) -> dict:
        a = ans.get(k) or {}
        return a.get("probabilities") or a.get("distribution") or {}

    d, c = probs("d"), probs("c")
    out = {"d_desc": d.get("describes_work"), "c_desc": c.get("describes_work"), "c_other": c.get("about_another_work"), "c_ann": c.get("announcement")}
    out.update({k: probs(k).get("yes") for k in YES_NO})
    out["ok"] = bool(resp.get("ok")) and all(v is not None for v in out.values())
    return out


def _lg(p: float | None) -> float:
    p = min(max(p or 0.0, CLIP[0]), CLIP[1])
    return math.log(p / (1 - p))


def p_describes(cls: str, a: dict) -> float:
    x = [_lg(a[f]) for f in FEATURES]
    v = x + [float(cls == z) for z in CLASSES] + [float(cls == "other") * t for t in x]
    return 1 / (1 + math.exp(-(INTERCEPT + sum(c * t for c, t in zip(COEF, v)))))


def work_class(kind: str | None) -> str:
    return {"book-chapter": "chapter", "article": "article", "book-review": "review", "review": "review"}.get(kind or "", "other")


def language_group(detected: str | None, prob: float | None) -> str | None:
    """'fr' or 'nonfr' from the DETECTED language of the text, None when it is uncovered or unsure (the text stays)."""
    if detected not in COVERED or (prob or 0.0) < MIN_LANG_PROB:
        return None
    return "fr" if detected == "fr" else "nonfr"


def decide(kind: str | None, declared: str | None, detected: str | None, prob: float | None, a: dict) -> tuple[float | None, bool]:
    """(P(describes the work), remove). `declared` is the work's language, `detected` and `prob` are py3langid's on the text (norm_probs=True).
    A failed read, an uncovered or unsure language, a work whose own language is not one of the six (the bar drew only from works labelled with
    one of them), or a non-French 'other' text (declared or detected) keeps the text."""
    if not a.get("ok"):
        return None, False
    cls, grp = work_class(kind), language_group(detected, prob)
    p = p_describes(cls, a)
    if grp is None or declared not in COVERED or (cls == "other" and (grp != "fr" or declared != "fr")):
        return p, False
    return p, p < THRESHOLDS[grp][cls]
