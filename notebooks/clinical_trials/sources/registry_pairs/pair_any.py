"""Which registrations of any two registries are one trial (oxjob #3265; SCHEMA § 11).

`pair_rule.py` decides ISRCTN with ClinicalTrials.gov and stays as it is; this module applies the same rule and the
same thresholds to every other pair of registries we serve, from one neutral shape per registration (a "side":
`registry_trial.side`, `nct_side`, `isrctn_side`):
  {registry, number, cites {registry: [numbers]}, title, sci, acronym, sponsors [names], protocol [codes]}

A candidate pair comes from different registries and
- one record cites the other's number (both, or one way), or
- both print the same EU trial number (EudraCT or EU CT: one trial application, though a record may also print its
  parent trial's), or
- both print the same sponsor protocol code and name the same sponsor or share most of the title, or
- their titles are the same words (sister trials of one programme often share a title).
The first two group by rule; a shared code groups by rule only when the titles agree too (CODE_TITLE), and a shared
title never does: the model review decides.
A citing or EU-number pair groups when neither record is tied as strongly to a second record of the other registry, neither alone is a
sub-study, and the records agree (pair_rule's thresholds: a looser bar when both cite each other). Everything else is
held for the model review. `decide` then holds any pair whose whole group could not stand (trial_groups.settle).
Stdlib only.
"""
import collections
import hashlib
import itertools
import json
import re
import unicodedata

import pair_rule as pr
import registry_trial as rt
import trial_groups as tg

RULE_VERSION = "pairs-any-v2"
EU = re.compile(r"^(\d{4}-\d{6}-\d{2})(?:-\d{2})?$")   # the EU CT suffix counts resubmissions of one trial
SHARED_CODE_MAX = 6      # a protocol code on more records than this is a generic word ("001-2020"), not a trial's code
CODE_TITLE = 0.6         # share of title words two records with one protocol code must have in common to group by rule
TITLE_WORDS = 5          # fewer distinct words than this is too plain a title to join on
STRENGTH = {"both cite": 0, "one cites": 1, "same EU number": 2, "same protocol code": 3, "same title": 4}
# ClinicalTrials.gov secondary-id types that are money or an agency's file, never the sponsor's protocol code
NOT_A_CODE = re.compile(r"grant|^(?:NIH|FDA|VA|AHRQ|SAMHSA)$", re.I)


def fold(s):
    return "".join(c for c in unicodedata.normalize("NFKD", s or "") if not unicodedata.combining(c)).lower()


def toks(s):
    return pr.toks(fold(s))


def protocol_key(code):
    """A sponsor's protocol code as a join key, or None when it's too short or plain to name one trial."""
    k = re.sub(r"[^A-Z0-9]", "", fold(code).upper())
    return k if len(k) >= 6 and re.search(r"\d", k) and not re.fullmatch(r"(19|20)\d{4,6}", k) else None


def code_keys(side):
    """Join keys of a record's protocol codes: each whole code, and each part of a longer text that reads as a code of
    its own ("EFC16033 (GEMINI 1)"). A code with no digit ("OPTIMISE") is a name: it joins only with a like title."""
    out = set()
    for code in side["protocol"]:
        parts = {x for cut in (r"[(),;/]+", r"[\s(),;/]+") for x in re.split(cut, code)} - {code}
        out |= {protocol_key(code)} | {protocol_key(x) for x in parts if re.search(r"[A-Za-z]", x)}
        name = re.sub(r"[^A-Z]", "", fold(code).upper())
        if len(name) >= 5 and not re.search(r"\d", code):
            out.add("NAME " + name)
    return {k for k in out if k}


def title_keys(side):
    """Join keys of a record's titles: their words, in any order."""
    return {" ".join(sorted(t)) for t in (toks(side["title"]), toks(side["sci"])) if len(t) >= TITLE_WORDS}


def eu_numbers(side):
    out = set()
    for reg in ("eudract", "ctis"):
        for n in side["cites"].get(reg, []) + ([side["number"]] if side["registry"] == reg else []):
            mt = EU.match(n)
            if mt:
                out.add(mt.group(1))
    return out


def link_keys(side):
    """Every value two records of one trial could share: own and cited registry numbers, EU numbers, protocol codes,
    titles. Two records are worth comparing only when they share one."""
    keys = {f"n:{side['registry']}:{side['number']}"}
    keys |= {f"n:{r}:{n}" for r, ns in side["cites"].items() for n in ns if r not in ("eudract", "ctis", "utn")}
    keys |= {f"e:{n}" for n in eu_numbers(side)}
    keys |= {f"p:{k}" for k in code_keys(side)}
    keys |= {"t:" + hashlib.sha256(t.encode()).hexdigest()[:20] for t in title_keys(side)}
    return sorted(keys)


def nct_side(number, identification, sponsors):
    """A ClinicalTrials.gov record's side from two of its modules (JSON text), so the raw record isn't parsed whole."""
    idm, sc = json.loads(identification or "{}"), json.loads(sponsors or "{}")
    org = (idm.get("orgStudyIdInfo") or {}).get("id")
    f = {"registry": "nct", "number": number, "secondary": [{"id": org, "type": "protocol"}] + [
        {"id": x.get("id"), "type": x.get("type")} for x in idm.get("secondaryIdInfos") or []]}
    nums, codes = {}, []
    for v, ty in rt._secondary(f):
        found = [rt.registry_number(part, ty) for part in {v, *re.split(r"[\s;,/()]+", v)}]   # "DRKS-ID DRKS00012345"
        for k, n in found:
            if k and n not in nums.setdefault(k, []):
                nums[k].append(n)
        if not NOT_A_CODE.search(ty or "") and not any(k for k, _ in found):
            codes.append(v)
    names = [(sc.get("leadSponsor") or {}).get("name")] + [c.get("name") for c in sc.get("collaborators") or []]
    return {"registry": "nct", "number": number, "cites": nums, "title": idm.get("briefTitle"),
            "sci": idm.get("officialTitle"), "acronym": idm.get("acronym"), "sponsors": [n for n in names if n],
            "protocol": codes}


def isrctn_side(record, slots):
    """An ISRCTN record's side from its parser's output."""
    nums = {}
    for s in slots["secondary_ids"]:
        k, n = (s["registry"], s["number"]) if s.get("registry") else rt.registry_number(s["id"], s.get("type"))
        if k and n and n not in nums.setdefault(k, []):
            nums[k].append(n)
    return {"registry": "isrctn", "number": record["registration_number"], "cites": nums,
            "title": record["display_name"], "sci": record["scientific_title"], "acronym": record["acronym"],
            "sponsors": [s["raw_institution_name"] for s in record["sponsors"]],
            "protocol": [s["id"] for s in slots["secondary_ids"] if not s.get("registry")]}


def likeness(a, b):
    """(title similarity, same acronym, sponsor similarity), as pair_rule scores them."""
    title = max(pr.jac(toks(x), toks(y)) for x in (a["title"], a["sci"]) for y in (b["title"], b["sci"]))
    acronym = bool(pr.acr(a["acronym"]) and pr.acr(a["acronym"]) == pr.acr(b["acronym"]))
    sponsor = max([pr.jac(toks(x), toks(y)) for x in a["sponsors"] for y in b["sponsors"]] or [0])
    return title, acronym, sponsor


def rid(side):
    return f"{side['registry']}:{side['number']}"


def decide(sides, skip=frozenset([("isrctn", "nct")]), verdicts=None, settled=()):
    """sides: every registration that could pair (served registries). skip: registry pairs decided elsewhere, whose
    grouped and held pairs come in as `settled` [(a, b, 'group' | 'hold')], so whole groups are judged with them.
    verdicts {(a, b): {signature, verdict, confidence, judge}}. One row per candidate pair, a < b by registration id:
    {a, b, decision, hold_reason, evidence, signature, title_sim, sponsor_sim, acronym_eq, conflicts}."""
    by_id = {rid(s): s for s in sides}
    evidence = collections.defaultdict(set)

    def add(x, y, why):
        a, b = sorted((x, y))
        regs = tuple(sorted((tg.registry(a), tg.registry(b))))
        if regs[0] != regs[1] and regs not in skip:
            evidence[(a, b)].add(why if why != "cites" else f"{x} cites")
    shared = collections.defaultdict(set)
    for i, s in by_id.items():
        for reg, nums in s["cites"].items():
            for n in nums:
                if f"{reg}:{n}" in by_id:
                    add(i, f"{reg}:{n}", "cites")
        for n in eu_numbers(s):
            shared[("same EU number", n)].add(i)
        for k in code_keys(s):
            shared[("same protocol code", k)].add(i)
        for k in title_keys(s):
            shared[("same title", k)].add(i)
    for (why, key), ids in shared.items():
        if why != "same EU number" and len(ids) > SHARED_CODE_MAX:
            continue
        for x, y in itertools.combinations(sorted(ids), 2):
            if tg.registry(x) == tg.registry(y):
                continue
            if why == "same protocol code":
                title, _, sponsor = likeness(by_id[x], by_id[y])
                if title < CODE_TITLE and (sponsor < 0.5 or key.startswith("NAME ")):
                    continue
            add(x, y, why)

    def level(pair):
        e = evidence[pair]
        cites = sum(x.endswith(" cites") for x in e)
        return ("both cite" if cites == 2 else "one cites" if cites else
                next(w for w in STRENGTH if w in e))
    # what else of the partner's registry a record is tied to, and how strongly
    ties = collections.defaultdict(dict)
    for a, b in evidence:
        ties[(a, tg.registry(b))][b] = STRENGTH[level((a, b))]
        ties[(b, tg.registry(a))][a] = STRENGTH[level((a, b))]

    def rivals(x, y, own):
        """Other records of y's registry: those tied to x as strongly as y is (any citation counts as strong as another),
        and those x cites by a number we don't hold."""
        reg = tg.registry(y)
        held = {k for k, v in ties[(x, reg)].items() if k != y and v <= max(own, 1)}
        return held | {f"{reg}:{n}" for n in by_id[x]["cites"].get(reg, [])} - {y}
    rows = []
    for (a, b) in sorted(evidence):
        x, y, lv = by_id[a], by_id[b], level((a, b))
        title, acronym, sponsor = likeness(x, y)
        if lv == "both cite":
            agree = title >= 0.3 or acronym or sponsor >= 0.5
        else:
            agree = ((acronym and (title >= 0.2 or sponsor >= 0.8)) or title >= 0.6 or (title >= 0.4 and sponsor >= 0.5))
        own = STRENGTH[lv]
        conflicts = sorted(rivals(a, b, own) | rivals(b, a, own))
        sub = pr.substudy(x["title"], x["sci"]) != pr.substudy(y["title"], y["sci"])
        reason = ("conflict" if conflicts else "sub-study" if sub else "title only" if lv == "same title"
                  else "protocol code only" if lv == "same protocol code" and title < CODE_TITLE
                  else None if agree else "no agreement")
        # what a model verdict was given on: it stands until what either record cites, or its title, changes
        sig = lambda s: f"{rid(s)}>{';'.join(link_keys(s))}|{tg.registry(rid(s))}:{fold(s['title'])[:80]}"  # noqa: E731
        rows.append({"a": a, "b": b, "decision": "hold" if reason else "group", "hold_reason": reason, "evidence": lv,
                     "conflicts": conflicts, "title_sim": round(title, 3), "acronym_eq": acronym,
                     "sponsor_sim": round(sponsor, 3), "signature": f"{sig(x)}||{sig(y)}||x:{','.join(conflicts)}"})
    return finish(rows, verdicts or {}, settled)


def finish(rows, verdicts, settled=()):
    """Model verdicts on held pairs (only same/high groups one), then whole groups: strongest pairs first, a pair
    whose group could not stand is held."""
    for r in rows:
        v = verdicts.get((r["a"], r["b"]))
        r["judge"] = r["verdict"] = r["confidence"] = None
        if v is None or v["signature"] != r["signature"] or r["decision"] != "hold":
            continue
        r.update(judge=v["judge"], verdict=v["verdict"], confidence=v["confidence"])
        if (v["verdict"], v["confidence"]) == ("same", "high"):
            r.update(decision="group", hold_reason=None, evidence=r["evidence"] + "; model-confirmed")
    strength = lambda r: (STRENGTH[r["evidence"].split(";")[0]], "model" in r["evidence"], -r["title_sim"], r["a"], r["b"])  # noqa: E731
    group = [(a, b) for a, b, d in settled if d == "group"] + [
        (r["a"], r["b"]) for r in sorted((r for r in rows if r["decision"] == "group"), key=strength)]
    held = [(a, b) for a, b, d in settled if d == "hold"] + [(r["a"], r["b"]) for r in rows if r["decision"] == "hold"]
    refused = tg.settle(group, held)
    for r in rows:
        if (r["a"], r["b"]) in refused:
            r.update(decision="hold", hold_reason="group: " + refused[(r["a"], r["b"])])
    return rows
