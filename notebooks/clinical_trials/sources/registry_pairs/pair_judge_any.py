"""The model review of held pairs between any two registries (oxjob #3265): rubric any-v1 and its cards.

The rubric is pair_judge.py's v2 (which stays as it is for ISRCTN with ClinicalTrials.gov) with the two registries no
longer named and two facts added that only other registries need: a national register describes one country's part of a
trial, and titles can be in different languages. Cards come from each registration's rendered record, so one function
serves every registry. Change the rubric or the cards only with a new version and a new gate run. Stdlib only.
"""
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


def prompt(card_a, card_b):
    return RUBRIC + "\n\nRegistration 1\n" + card_a + "\n\nRegistration 2\n" + card_b


parse_verdict = pj.parse_verdict
