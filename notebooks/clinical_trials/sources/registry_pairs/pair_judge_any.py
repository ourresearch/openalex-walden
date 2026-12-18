"""The model review of held pairs between any two registries (oxjob #3265): rubric any-v1 and its cards.

The rubric is pair_judge.py's v2 (which stays as it is for ISRCTN with ClinicalTrials.gov) with the two registries no
longer named and two facts added that only other registries need: a national register describes one country's part of a
trial, and titles can be in different languages. Cards come from each registration's rendered record, so one function
serves every registry. Change the rubric or the cards only with a new version and a new gate run. Stdlib only.
"""
import json
import re

import pair_judge as pj

RUBRIC_VERSION = "any-v1"
_HEAD = "one in ISRCTN and one in ClinicalTrials.gov, record\nthe SAME trial."
_FACTS = """Weigh: the intervention"""
assert _HEAD in pj.RUBRIC and _FACTS in pj.RUBRIC
RUBRIC = pj.RUBRIC.replace(_HEAD, "from two registries, record\nthe SAME trial.").replace(_FACTS, """A national register may describe only its own country's part of a trial: its dates, status, enrollment and countries
are then that country's, and differing from the whole trial's is no evidence against "same". Titles may be in different
languages or translated: compare their meaning. One sponsor protocol code printed for both records, from the same
sponsor, is strong evidence for "same" unless the records describe different parts of a programme.

Weigh: the intervention""")


def card(record, side, source_name, national=False):
    """One registration's card from its rendered record and its pair side."""
    r, reg = record, record["primary_registration"]
    v = lambda x: "not given" if x is None or x == "" else x  # noqa: E731
    cites = [f"{n} ({k})" for k, ns in sorted(side["cites"].items()) for n in ns]
    rest = [x for x in r["secondary_ids"] if x not in {n for ns in side["cites"].values() for n in ns}]
    here = " (this country's part only)" if national else ""
    design = "; ".join(d["display_name"] for d in r["study_designs"])
    return "\n".join([
        f"Registry: {source_name}, number {reg['registration_number']}, registered {v(reg['registration_date'])}",
        f"Title: {v(r['display_name'])}",
        f"Scientific title: {v(r['scientific_title'])}",
        f"Acronym: {v(r['acronym'])}",
        f"Sponsor's protocol codes: {pj._names(side['protocol'])}",
        f"Sponsors: {pj._names(side['sponsors'])}",
        *([f"Filed by (may be a contract firm, not the sponsor): {side['applicant']}"] if side.get("applicant") else []),
        f"Design: {v(design)}; phases: {pj._names(pj.PHASE_NAME[x] for x in r['phases'])}",
        f"Conditions: {pj._names(r['conditions'])}",
        "Interventions: " + pj._names(i["display_name"] or (i["type"] or {}).get("display_name") for i in r["interventions"]),
        f"Countries: {pj._names(r['countries'])}{here}",
        f"Start{here}: {v(reg['start_date'])}; completion: {v(reg['completion_date'])}",
        f"Enrollment{here}: {v(reg['enrollment'])}",
        f"Status{here}: {v(reg['raw_status'])}",
        f"Numbers this record cites: {pj._names(cites + rest)}",
    ])


def card_of(registry, raw, side, parser):
    """The card of one bronze row, or None when its parser makes no record of it."""
    study, rec, _ = parser.parse(raw)
    return None if rec is None else card(rec, side, rec["primary_registration"]["source"]["display_name"],
                                         national=registry not in ("nct", "isrctn") and bool(study.get("national")))


BETWEEN = ("\n\nRegistration 1\n", "\n\nRegistration 2\n")   # what goes before each card


def prompt(card_a, card_b, rubric=None):
    return (rubric or RUBRIC) + BETWEEN[0] + card_a + BETWEEN[1] + card_b


parse_verdict = pj.parse_verdict

# A "same" the judge gives with medium confidence (often right: a sparse national record, a country one registry leaves out)
# is read again by a model of another family, on the same cards and rubric. The pair groups only when that one says the same
# with high confidence; otherwise it stays medium, and undecided. Measured in #3265 (judge_any.py, phase second).
SECOND = " + "       # in `judge`: both models have read the pair


def second_opinion(v):
    """The pair's verdict once the second model's `v` is in."""
    agreed = (v["verdict"], v["confidence"]) == ("same", "high")
    return {"verdict": "same", "confidence": "high" if agreed else "medium",
            "reason": f"second model: {v['verdict']}, {v['confidence']}: {v['reason']}"}

# The full read: a pair the two readers above left doubtful (an "unsure", a "same" below high, a doubtful "different") leaves its
# record waiting for good, and more reviews of the same cards never settle it. The judge reads it once more with both records whole,
# as the registries publish them, and the doubt named. Piloted in #3265 (work/full_read.py, 18 Dec 2026) on 218 doubtful pairs with
# known answers from six registries, every registry number and protocol code hidden: 147 settled at high confidence (55 same, 92
# different), none wrong. Only a sure answer stands (over every other reader's); an unsure one leaves the pair as it was.
FULL = " full-v1"         # in `judge`: the verdict of this version of the full read
FULL_ANY = " full-"       # any version's
FULL_MAX_CHARS = 60000    # of each record; a longer one is cut (ClinicalTrials.gov sends its protocol section only)
FULL_HEAD, _ANSWER = RUBRIC.split("\n\nAnswer with one JSON")
FULL_DOUBT = "\n\nTwo earlier readers saw only short summaries of these two records and could not settle it: "
FULL_ASK = ("\nBelow are both records in full, as their registries publish them. Read them in full (descriptions, sites, investigators, "
            "contacts, eligibility, arms, dates) and decide.\n\nAnswer with one JSON" + _ANSWER)


def _compact(x):
    """A record without its empty values."""
    if isinstance(x, dict):
        x = {k: _compact(v) for k, v in x.items()}
        return {k: v for k, v in x.items() if v not in (None, "", [], {})}
    if isinstance(x, list):
        return [y for y in (_compact(v) for v in x) if y not in (None, "", [], {})]
    return x


def full_text(registry, raw):
    """One record as the full read shows it: compact JSON without empty values (ClinicalTrials.gov: its protocol section; results,
    documents and derived terms say nothing about which trial it is), or the raw text of a registry that sends XML."""
    try:
        d = json.loads(raw)
        if registry == "nct" and isinstance(d, dict):
            d = d.get("protocolSection", d)
        t = json.dumps(_compact(d), ensure_ascii=False, separators=(",", ":"))
    except (TypeError, ValueError):
        t = " ".join((raw or "").split())
    return t if len(t) <= FULL_MAX_CHARS else t[:FULL_MAX_CHARS] + " [cut]"


def doubt_of(first, second=None):
    """The doubt, in the earlier readers' words: first = the judge's (verdict, confidence, reason), second = the second model's reason
    line as second_opinion stored it ("second model: different, medium: ..."), or None."""
    v, c, why = first
    if second:
        return f"the first said {v}, {c}: {why} The second said {second[len('second model: '):] if second.startswith('second model: ') else second}"
    return f"the first said {v}, {c}: {why}"


def full_prompt(reg_a, raw_a, reg_b, raw_b, doubt):
    return (FULL_HEAD + FULL_DOUBT + doubt + FULL_ASK + f"\n\nRegistration 1 ({reg_a})\n" + full_text(reg_a, raw_a)
            + f"\n\nRegistration 2 ({reg_b})\n" + full_text(reg_b, raw_b))


FULL_ALONE = "\n\nBelow are both records in full, as their registries publish them. Read them in full and decide.\n\nAnswer with one JSON"


def full_prompt_alone(reg_a, raw_a, reg_b, raw_b):
    """The other model family's full read: the same rubric and both whole records, with no earlier reader's answer or doubt."""
    return (FULL_HEAD + FULL_ALONE + _ANSWER + f"\n\nRegistration 1 ({reg_a})\n" + full_text(reg_a, raw_a)
            + f"\n\nRegistration 2 ({reg_b})\n" + full_text(reg_b, raw_b))


def confirm_full(first, other):
    """A sure full read stands only when the other model family, reading the same two records on its own, is sure of the same answer
    (#3265, 18 Dec: alone, the full read called 30 of 264 pairs the same that the other family did not, most of them Health Canada
    pairs whose protocol numbers differ). Otherwise it is kept at medium confidence: read, and changing nothing."""
    if first["confidence"] != "high" or other is not None and (other["verdict"], other["confidence"]) == (first["verdict"], "high"):
        return first
    said = f"{other['verdict']}, {other['confidence']}: {other['reason']}" if other else "no answer"
    return {"verdict": first["verdict"], "confidence": "medium", "reason": f"{first['reason']} | other family: {said}"}

# The screen: a small model reads every pair that shares only a near title and drops the plainly different ones, so the
# reviewer above sees what is left. It can only drop: it never groups two records. Measured in #3265 (judge_any.py, phase screen).
SCREEN_VERSION = "screen-v1"
SCREEN = """You will see two registrations of clinical studies from two registries. Could they record the SAME trial: one study,
with the same participants, registered twice? A careful reviewer checks every pair you let through, so answer "yes"
whenever there is a real chance, and "no" only when a fact on the two cards rules it out.

Rules it out:
- another intervention, or another exposure or question in a study without one;
- another disease, or participants who can't overlap (adults against children, patients against healthy volunteers);
- another sponsor or lead hospital with nothing in common, unless one may be the local branch, partner or contract firm of the other;
- another study of one programme: another phase, another dose question, an extension or follow-up of the other;
- starts more than two years apart.

Does not rule it out: another language or wording; a missing fact; a national register giving only its own country's
sites, participants or dates; dates some months apart; another number of participants.

Answer with one JSON object and nothing else: {"could_be": "yes" | "no", "why": "<at most 12 words>"}"""


def parse_screen(text):
    """True (let it through), False (drop it), or None for an unreadable answer (asked again next run)."""
    mt = re.search(r'"could_be"\s*:\s*"(yes|no)"', text or "", re.I)
    return None if mt is None else mt.group(1).lower() == "yes"
