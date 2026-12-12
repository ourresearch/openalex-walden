"""Which ISRCTN and ClinicalTrials.gov registrations are one trial: the join rule (oxjob #3265; SCHEMA § 11).

Stdlib only (with parse_isrctn beside it), so the nightly can run it on Spark workers and the driver.

A candidate is a pair where either record cites the other's number (registry-pattern numbers only; grant-typed
numbers never count). It groups when no record cites a second record of the other registry (the ISRCTN record cites
no other NCT, the NCT no other ISRCTN, no other ISRCTN cites the NCT, no other NCT cites the ISRCTN) and the records
agree:
- both cite each other: a title pair shares >= 30% of its words, or the acronyms match, or the sponsors do;
- only one cites the other (registrants also cite related trials: a pilot, the parent study, a national trial): the
  acronyms match (with >= 20% title overlap or the same sponsor), or a title pair shares >= 60% of its words, or
  >= 40% with matching sponsors;
- and not one of them alone calls itself a sub-study (process evaluation, substudy, ancillary, extension or
  follow-up study).
Everything else is held; held pairs go to the model review (pair_judge.py), and only its confirmations group.
Thresholds from two hand checks of 100 joins each (10 Dec 2026): 95 and 100 right.
"""
import collections
import json
import re

import parse_isrctn as p

RULE_VERSION = "pairs-v2"
STOP = set("a an and the of in on for with to at by from or vs versus study trial randomised randomized controlled "
           "clinical phase pilot evaluation effect effects efficacy safety patients".split())
NCT = re.compile(r"^NCT\d{8}$")
ISRCTN_IN = re.compile(r"ISRCTN\s*(\d{8})", re.I)
SUBSTUDY = re.compile(r"process evaluation|sub-?study|ancillary stud|extension stud|follow-?up stud", re.I)


def norm(w):
    w = w.replace("ae", "e").replace("oe", "e").replace("isation", "ization")
    if w.endswith("our"):
        w = w[:-3] + "or"
    return w[:-1] if len(w) > 4 and w.endswith("s") else w


def toks(s):
    return {norm(w) for w in re.findall(r"[a-z0-9]+", (s or "").lower()) if w not in STOP and len(w) > 2}


def acr(s):
    a = re.sub(r"[^a-z0-9]", "", (s or "").lower())
    return a if len(a) >= 3 and a not in ("none", "na", "nil") else None


def substudy(*titles):
    return any(SUBSTUDY.search(x or "") for x in titles)


def jac(a, b):
    return len(a & b) / len(a | b) if a and b else 0.0


def isrctn_side(raw):
    """One ISRCTN bronze record -> the facts the rule reads, or None when the entity leaves the record out."""
    r = p.render(raw)
    if r is None:
        return None
    ncts = set()
    for s in p.extras(raw)["secondary_ids"]:
        if p.GRANT_TYPE.search(s["type"] or ""):
            continue
        v = (s["id"] or "").strip().replace(" ", "").upper()
        if NCT.match(v):
            ncts.add(v)
    return {"number": r["registration_number"], "ncts": sorted(ncts),
            "title": r["primary_registration"]["display_name"], "sci": r["scientific_title"], "acronym": r["acronym"],
            # the first-listed sponsor, as the rule has always read it (the record names no lead when there are several)
            "sponsor": r["sponsors"][0]["raw_institution_name"] if r["sponsors"] else None,
            "collabs": [s["raw_institution_name"] for s in r["sponsors"][1:]]}


def nct_side(raw_text):
    """One ClinicalTrials.gov bronze record (raw JSON) -> the facts the rule reads."""
    ps = json.loads(raw_text)["protocolSection"]
    idm = ps["identificationModule"]
    cites = set()
    for v in [x.get("id", "") for x in idm.get("secondaryIdInfos", [])] + [(idm.get("orgStudyIdInfo") or {}).get("id", "")]:
        cites |= {"ISRCTN" + m for m in ISRCTN_IN.findall(v or "")}
    sc = ps.get("sponsorCollaboratorsModule") or {}
    return {"nct": idm["nctId"], "cites": sorted(cites), "title": idm.get("briefTitle"), "sci": idm.get("officialTitle"),
            "acronym": idm.get("acronym"), "sponsor": (sc.get("leadSponsor") or {}).get("name"),
            "collabs": [c.get("name") for c in sc.get("collaborators", [])]}


def decide(isr, ct):
    """isr {ISRCTN number: isrctn_side or None}, ct {NCT number: nct_side} -> one row per candidate pair:
    {isrctn, nct, decision 'group' | 'hold', hold_reason, evidence, conflicts, signature, scores}."""
    cand = set()
    cited_by_isr, cited_by_nct = collections.defaultdict(set), collections.defaultdict(set)
    for i, d in isr.items():
        for n in (d or {}).get("ncts", []):
            cand.add((i, n))
            cited_by_isr[n].add(i)
    for n, c in ct.items():
        for i in c.get("cites") or []:
            cand.add((i, n))
            cited_by_nct[i].add(n)
    rows = []
    for i, n in sorted(cand):
        c, d = ct.get(n), isr.get(i)
        r = {"isrctn": i, "nct": n}
        if not (c and d):
            r.update(decision="hold", hold_reason="record not found", evidence="cited", conflicts=[],
                     signature=f"{i}|{n}|missing:{'isrctn' if not d else 'nct'}")
            rows.append(r)
            continue
        i_cites, n_cites = n in d["ncts"], i in (c.get("cites") or [])
        title_sim = max(jac(toks(x), toks(y)) for x in (d["title"], d["sci"]) for y in (c.get("title"), c.get("sci")))
        acronym_eq = bool(acr(d["acronym"]) and acr(d["acronym"]) == acr(c.get("acronym")))
        sponsor_sim = max([jac(toks(x), toks(y)) for x in [d["sponsor"]] + (d.get("collabs") or [])
                           for y in [c.get("sponsor")] + (c.get("collabs") or []) if x and y] or [0])
        conflicts = (sorted((set(d["ncts"]) | cited_by_nct[i]) - {n})
                     + sorted((set(c.get("cites") or []) | cited_by_isr[n]) - {i}))
        if i_cites and n_cites:
            agree = title_sim >= 0.3 or acronym_eq or sponsor_sim >= 0.5
        else:
            agree = ((acronym_eq and (title_sim >= 0.2 or sponsor_sim >= 0.8)) or title_sim >= 0.6
                     or (title_sim >= 0.4 and sponsor_sim >= 0.5))
        sub = substudy(d["title"], d["sci"]) != substudy(c.get("title"), c.get("sci"))
        ok = agree and not conflicts and not sub
        r.update(decision="group" if ok else "hold",
                 hold_reason=None if ok else "conflict" if conflicts else "sub-study" if sub else "no agreement",
                 evidence="both cite" if i_cites and n_cites else "isrctn cites nct" if i_cites else "nct cites isrctn",
                 conflicts=conflicts, title_sim=round(title_sim, 3), acronym_eq=acronym_eq,
                 sponsor_sim=round(sponsor_sim, 3),
                 # what a model verdict was given on: it stands until either record's cited numbers change
                 signature=f"{i}>{','.join(d['ncts'])}|{n}>{','.join(c.get('cites') or [])}|x:{','.join(conflicts)}")
        rows.append(r)
    return rows


def apply_verdicts(rows, verdicts):
    """Held pairs with a confirming model verdict ({(isrctn, nct): {signature, verdict, confidence, judge}}) group,
    unless a record would then sit in two groups; the rest stay held. Returns the rows, updated."""
    def confirmed(r):
        v = verdicts.get((r["isrctn"], r["nct"]))
        return (r["decision"] == "hold" and r["hold_reason"] != "record not found" and v is not None
                and v["signature"] == r["signature"] and (v["verdict"], v["confidence"]) == ("same", "high"))
    ok = [r for r in rows if confirmed(r)]
    grouped = [r for r in rows if r["decision"] == "group"] + ok
    ci = collections.Counter(r["isrctn"] for r in grouped)
    cn = collections.Counter(r["nct"] for r in grouped)
    for r in rows:
        v = verdicts.get((r["isrctn"], r["nct"]))
        if v is not None and r["decision"] == "hold" and v["signature"] == r["signature"]:
            r["judge"] = v["judge"]
        if r in ok and ci[r["isrctn"]] == 1 and cn[r["nct"]] == 1:
            r.update(decision="group", evidence=r["evidence"] + "; model-confirmed", hold_reason=None)
    return rows
