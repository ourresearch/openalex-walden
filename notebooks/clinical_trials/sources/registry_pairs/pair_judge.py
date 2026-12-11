"""The model review of held ISRCTN <-> ClinicalTrials.gov pairs (oxjob #3265): rubric v2 and the two record cards.

Copied from the job's work/judge_held.py, where rubric v2 passed its gate on 10 Dec 2026 (a fresh draw of 40 known
same pairs: 40 judged same with high confidence; 50 known different: none). Change the rubric or the cards only with
a new version and a new gate run. Stdlib only (with parse_isrctn beside it).

prompt(raw_isrctn, ctgov_json_text) -> the whole request (rubric, then both cards), for ai_query or the API.
parse_verdict(text) -> {verdict, confidence, reason} or None.
"""
import json
import re

import parse_isrctn as p

RUBRIC_VERSION = "rubric-v2"
RUBRIC = """You decide whether two clinical-trial registrations, one in ISRCTN and one in ClinicalTrials.gov, record
the SAME trial. A wrong "same" merges two trials in a public database; a wrong "different" only leaves a
duplicate. So answer "same" with high confidence only when the facts make it clear.

Same trial: one study protocol registered in two registries. This includes a national registration of the same
protocol (the same trial, its acronym and design, registered again for one country's sites), and records whose titles
differ because one is a lay title, whose dates differ by months because they were registered or updated at
different times, or whose enrollment differs because one gives a target and the other an actual count or one
country's share.

Different trials, even when closely related and even when one cites the other's number: a pilot or feasibility
study and the main trial; a sub-study, ancillary study, process evaluation, cost-effectiveness or qualitative
study of a trial and the trial itself; a national or regional trial with its own name, protocol and analysis that
also feeds a larger collaborative study, and that larger study; an extension, follow-up or long-term follow-up study and the original
trial; a master or umbrella protocol and one of its sub-trials; an earlier or later phase; two trials by the same
group or under the same programme; a trial and the registry, cohort or platform it draws from. Registrants often
list related trials' numbers as secondary IDs, so a cited number alone never makes two records the same.

Weigh: the intervention and comparison, the population and condition, the design, the sponsor and funder, the
sponsor's protocol numbers, the countries, the start and end dates, the enrollment, the acronym, and the titles.
Groups often run parallel trials under one title, so identical titles are not enough: two records that give
different sponsor protocol numbers for the study, or that recruit in countries that don't overlap, are different
trials unless the records explain why. Missing facts are not evidence either way.

Answer with one JSON object and nothing else:
{"verdict": "same" | "different" | "unsure", "confidence": "high" | "medium" | "low", "reason": "<at most 30 words>"}"""


# the phase numbers' names as the v1 record printed them, so the cards (and their cached verdicts) don't change
PHASE_NAME = {0: "Early Phase 1", 1: "Phase 1", 2: "Phase 2", 3: "Phase 3", 4: "Phase 4"}


def _names(xs):
    seen = []
    for x in xs:
        x = " ".join(str(x or "").split())
        if x and x not in seen:
            seen.append(x)
    return "; ".join(seen) or "not given"


def isrctn_card(raw, cites_override=None):
    r = p.render(raw)
    e = p.extras(raw)
    cites = cites_override if cites_override is not None else [f"{s['id']} ({s['type'] or 'untyped'})" for s in e["secondary_ids"]]
    tgt = p.number(p.txt(p._parse(raw)[1], "participants/targetEnrolment"))
    fin = p.number(p.txt(p._parse(raw)[1], "participants/totalFinalEnrolment"))
    return "\n".join([
        f"Registry: ISRCTN, number {r['registration_number']}, registered {r['registration_date']}",
        f"Title: {r['display_name']}",
        f"Scientific title: {r['scientific_title'] or 'not given'}",
        f"Acronym: {r['acronym'] or 'not given'}",
        f"Sponsors: {_names(s['name'] + (' (' + s['type'] + ')' if s['type'] else '') for s in e['sponsors'])}",
        f"Funders: {_names(f['name'] for f in e['funders'])}",
        f"Design: {e['primary_study_design'] or 'not given'}; {e['secondary_study_design'] or ''}; phases: "
        f"{_names(PHASE_NAME[x] for x in r['phases'])}",
        f"Conditions: {_names(r['conditions'])}",
        f"Interventions: {_names((i['type']['display_name'] if i['type'] else '') + (': ' + i['display_name'] if i['display_name'] else '') for i in r['interventions'])}",
        f"Countries: {_names(r['countries'])}",
        f"Recruitment start: {r['start_date'] or 'not given'}; overall end: {r['completion_date'] or 'not given'}",
        f"Enrollment: target {tgt or 'not given'}, final {fin or 'not given'}",
        f"Status: {r['primary_registration']['raw_status'] or 'not given'}",
        f"Numbers this record cites: {_names(cites)}",
    ])


def nct_card(d, cites_override=None):
    ps = d["protocolSection"]
    ident, status, spon = ps["identificationModule"], ps.get("statusModule", {}), ps.get("sponsorCollaboratorsModule", {})
    design, cond = ps.get("designModule", {}), ps.get("conditionsModule", {})
    arms = ps.get("armsInterventionsModule", {})
    locs = ps.get("contactsLocationsModule", {}).get("locations", [])
    enr = design.get("enrollmentInfo", {})
    cites = cites_override if cites_override is not None else [
        f"{s.get('id')} ({s.get('type') or 'untyped'}{', ' + s['domain'] if s.get('domain') else ''})"
        for s in ident.get("secondaryIdInfos") or []]
    countries = sorted({x.get("country") for x in locs if x.get("country")})
    dt_ = lambda k: (status.get(k) or {}).get("date")  # noqa: E731
    return "\n".join([
        f"Registry: ClinicalTrials.gov, number {ident['nctId']}, first submitted {status.get('studyFirstSubmitDate', 'not given')}",
        f"Brief title: {ident.get('briefTitle') or 'not given'}",
        f"Official title: {ident.get('officialTitle') or 'not given'}",
        f"Acronym: {ident.get('acronym') or 'not given'}",
        f"Sponsor's protocol number: {(ident.get('orgStudyIdInfo') or {}).get('id') or 'not given'}",
        f"Lead sponsor: {(spon.get('leadSponsor') or {}).get('name', 'not given')}; collaborators: "
        f"{_names(c.get('name') for c in spon.get('collaborators', []))}",
        f"Design: {design.get('studyType', 'not given')}; allocation {(design.get('designInfo') or {}).get('allocation', 'not given')}; "
        f"phases: {_names(design.get('phases', []))}",
        f"Conditions: {_names(cond.get('conditions', []))}",
        f"Interventions: {_names((i.get('type') or '') + ': ' + (i.get('name') or '') for i in arms.get('interventions', []))}",
        f"Countries: {_names(countries)} ({len(locs)} sites)",
        f"Start: {dt_('startDateStruct') or 'not given'}; primary completion: {dt_('primaryCompletionDateStruct') or 'not given'}; "
        f"completion: {dt_('completionDateStruct') or 'not given'}",
        f"Enrollment: {enr.get('count', 'not given')} ({(enr.get('type') or 'type not given').lower()})",
        f"Status: {status.get('overallStatus', 'not given')}",
        f"Numbers this record cites: {_names(cites)}",
    ])


def prompt(raw_isrctn, ctgov_json_text):
    return (RUBRIC + "\n\nRegistration 1\n" + isrctn_card(raw_isrctn) + "\n\nRegistration 2\n"
            + nct_card(json.loads(ctgov_json_text)))


def parse_verdict(text):
    mt = re.search(r"\{.*\}", text or "", re.S)
    try:
        v = json.loads(mt.group(0)) if mt else None
    except json.JSONDecodeError:
        return None
    if not v or v.get("verdict") not in ("same", "different", "unsure") or v.get("confidence") not in ("high", "medium", "low"):
        return None
    return {"verdict": v["verdict"], "confidence": v["confidence"], "reason": str(v.get("reason", ""))[:300]}
