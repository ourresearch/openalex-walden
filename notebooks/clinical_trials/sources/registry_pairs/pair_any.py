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
- their titles are the same words (sister trials of one programme often share a title), or
- their titles mean nearly the same, in any language (`near`, from title_neighbors.py).
The first two group by rule; a shared code groups by rule only when the titles agree too (CODE_TITLE), and titles alone
never do: the model review decides.
A citing or EU-number pair groups when neither record is tied as strongly to a second record of the other registry, neither alone is a
sub-study, and the records agree (pair_rule's thresholds: a looser bar when both cite each other). Everything else is
held for the model review. `decide` then holds any pair whose whole group could not stand (trial_groups.settle).
A pair with nothing in common but a title or a code says nothing against the two sharing a trial until the model calls
them different, so until then its decision is 'candidate', which groups nothing and, unlike 'hold', keeps nothing apart.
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

RULE_VERSION = "pairs-any-v4"
EU = re.compile(r"^(\d{4}-\d{6}-\d{2})(?:-\d{2})?$")   # the EU CT suffix counts resubmissions of one trial
SHARED_CODE_MAX = 6      # a protocol code on more records than this is a generic word ("001-2020"), not a trial's code
# A shared protocol code groups by rule when the two titles share at least CODE_TITLE of their words. Measured in #3265
# against links the registries print: ISRCTN 419 of 426 right, Health Canada 38 of 38 (and 200 of 200 by the model review).
CODE_TITLE = 0.6
PHASE = re.compile(r"\b(?:phase|fase|faz|phas)\s*((?:iv|i{1,3}|[1-4])[ab]?(?:\s*(?:/|-|and|und|et|y)\s*(?:phase\s*)?(?:iv|i{1,3}|[1-4])[ab]?)?)\b")
ROMAN = {"i": "1", "ii": "2", "iii": "3", "iv": "4"}
TITLE_WORDS = 5          # fewer distinct words than this is too plain a title to join on
STRENGTH = {"both cite": 0, "one cites": 1, "same EU number": 2, "same protocol code": 3, "same title": 4, "similar title": 5}
KIND = {"e": "same EU number", "p": "same protocol code", "t": "same title"}   # link_keys' prefixes as evidence
ANCHORS = tg.ANCHORS     # the registers the others are matched against first; `decide` gets their own pairs as settled
# The parts of a side that say which trial it is: a verdict stands until one changes. Showing the model one more fact must
# not go in here, or every saved verdict is asked again. (Its dates, size and status change often and say little.)
SIGNED = ("registry", "number", "cites", "title", "sci", "acronym", "sponsors", "protocol", "applicant")
TWIN = 0.02              # titles this close to each other can't tell two trials of one programme apart
WEAK = 3                 # from this strength on, a pair is only a candidate until the model has judged it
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


def whole_codes(side):
    return {protocol_key(c) for c in side["protocol"]} - {None}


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
        found = [rt.pair_number(part, ty) for part in dict.fromkeys([v, *re.split(r"[\s;,/()]+", v)])]   # "DRKS-ID DRKS00012345"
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
        k, n = (s["registry"], s["number"]) if s.get("registry") else rt.pair_number(s["id"], s.get("type"))
        if k and n and n not in nums.setdefault(k, []):
            nums[k].append(n)
    return {"registry": "isrctn", "number": record["registration_number"], "cites": nums,
            "title": record["display_name"], "sci": record["scientific_title"], "acronym": record["acronym"],
            "sponsors": [s["raw_institution_name"] for s in record["sponsors"]],
            "protocol": [s["id"] for s in slots["secondary_ids"] if not s.get("registry")]}


def side_of(row, parser):
    """The side of one bronze row, or None: ClinicalTrials.gov's from `ident` and `spon` (two modules of its record), any
    other's from its registry's parser module."""
    if row.registry == "nct":
        return nct_side(row.registration_number, row.ident, row.spon)
    study, rec, slots = parser.parse(row.raw)
    return None if rec is None else isrctn_side(rec, slots) if row.registry == "isrctn" else parser.side(study)


def facts(side):
    """What every comparison of a record reads, worked out once: a record is in up to a hundred near-title pairs."""
    signature = hashlib.sha256(json.dumps({k: v for k, v in side.items() if k in SIGNED}).encode()).hexdigest()[:16]
    return {"phases": phases(side["title"], side["sci"]), "titles": [toks(side["title"]), toks(side["sci"])], "acronym": pr.acr(side["acronym"]),
            "sponsors": [toks(x) for x in side["sponsors"]], "codes": whole_codes(side), "substudy": pr.substudy(side["title"], side["sci"]),
            "signature": signature}


def phases(*titles):
    """The trial phases its titles name, as digits: "Phase II/III" is {2, 3}."""
    out = set()
    for t in titles:
        for m in PHASE.finditer(fold(t)):
            out |= {ROMAN.get(x, x) for x in re.findall(r"iv|i{1,3}|[1-4]", m.group(1))}
    return out


def likeness(a, b):
    """(title similarity, same acronym, sponsor similarity) of two records' facts, as pair_rule scores them."""
    title = max(pr.jac(x, y) for x in a["titles"] for y in b["titles"])
    sponsor = max([pr.jac(x, y) for x in a["sponsors"] for y in b["sponsors"]] or [0])
    return title, bool(a["acronym"] and a["acronym"] == b["acronym"]), sponsor


def rid(side):
    return f"{side['registry']}:{side['number']}"


def decide(sides, verdicts=None, settled=(), near=(), known=frozenset()):
    """Every candidate pair with its decision: `candidates`, then `finish`."""
    return finish(candidates(sides, near), verdicts or {}, settled, known)


def candidates(sides, near=()):
    """What the records alone say, before any verdict and before whole groups are judged (`finish`).
    sides: every registration that could pair (served registries); pairs of two ANCHORS are decided by pair_rule.
    near [(a, b, score)]: pairs whose titles mean nearly the same, and how nearly.
    One row per candidate pair, a < b by registration id: {a, b, decision ('group' | 'hold'; `finish` adds 'candidate'),
    hold_reason, evidence, signature, title_sim, sponsor_sim, acronym_eq, near (1 for the same title), conflicts, elsewhere, prints}."""
    by_id = {rid(s): s for s in sides}
    known = {}

    def fact(i):
        if i not in known:
            known[i] = facts(by_id[i])
        return known[i]
    evidence = collections.defaultdict(set)
    whole = set()   # pairs that share a code at least one of them gives as its whole code

    def add(x, y, why):
        a, b = sorted((x, y))
        regs = {tg.registry(a), tg.registry(b)}
        if len(regs) == 2 and regs != set(ANCHORS):
            evidence[(a, b)].add(why if why != "cites" else f"{x} cites")
    shared = collections.defaultdict(set)
    for i, s in by_id.items():
        for reg, nums in s["cites"].items():
            for n in nums:
                if f"{reg}:{n}" in by_id:
                    add(i, f"{reg}:{n}", "cites")
        for k in link_keys(s):
            if k[0] in KIND:
                shared[k].add(i)
    for key, ids in shared.items():
        why = KIND[key[0]]
        if why != "same EU number" and len(ids) > SHARED_CODE_MAX:
            continue
        for x, y in itertools.combinations(sorted(ids), 2):
            if tg.registry(x) == tg.registry(y):
                continue
            if why == "same protocol code":
                title, _, sponsor = likeness(fact(x), fact(y))
                # Taiwan's register names no sponsor, only who applied there: an identical code is then worth a review by itself
                # (of 3,633 such pairs the judge read, it called 3,571 the same trial)
                unnamed = not (fact(x)["sponsors"] and fact(y)["sponsors"]) and key[2:] in fact(x)["codes"] & fact(y)["codes"]
                if title < CODE_TITLE and (sponsor < 0.5 and not unnamed or key.startswith("p:NAME ")):
                    continue
                if key.startswith("p:NAME ") or key[2:] in fact(x)["codes"] | fact(y)["codes"]:
                    whole.add(tuple(sorted((x, y))))
            add(x, y, why)
    score = {}
    for x, y, how_near in near:
        if x in by_id and y in by_id:
            add(x, y, "similar title")
            score[tuple(sorted((x, y)))] = how_near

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

    printed = {}

    def prints(x):
        """{registry: the registration ids of it that x prints}. What ISRCTN and ClinicalTrials.gov print of each other is
        left out: pair_rule has decided those."""
        if x not in printed:
            printed[x] = {reg: {f"{reg}:{n}" for n in nums} for reg, nums in by_id[x]["cites"].items()
                          if nums and reg != tg.registry(x) and reg in registries and not {reg, tg.registry(x)} <= set(ANCHORS)}
        return printed[x]
    registries = {s["registry"] for s in sides}
    rows = []
    for (a, b) in sorted(evidence):
        x, y, lv = fact(a), fact(b), level((a, b))
        title, acronym, sponsor = likeness(x, y)
        if lv == "both cite":
            agree = title >= 0.3 or acronym or sponsor >= 0.5
        else:
            agree = ((acronym and (title >= 0.2 or sponsor >= 0.8)) or title >= 0.6 or (title >= 0.4 and sponsor >= 0.5))
        own = STRENGTH[lv]
        conflicts = [] if own >= STRENGTH["same title"] else sorted(rivals(a, b, own) | rivals(b, a, own))
        sub = x["substudy"] != y["substudy"]
        # sister trials of one programme can share a code stem and every word but the phase
        other_phase = bool(x["phases"] and y["phases"] and not x["phases"] & y["phases"])
        reason = ("conflict" if conflicts else "sub-study" if sub else "title only" if own >= STRENGTH["same title"]
                  else "another phase" if lv == "one cites" and other_phase   # a record may print its sister trial's number
                  else "protocol code only" if lv == "same protocol code" and (title < CODE_TITLE or other_phase or (a, b) not in whole)
                  else None if agree else "no agreement")
        rows.append({"a": a, "b": b, "decision": "hold" if reason else "group", "hold_reason": reason, "evidence": lv,
                     "conflicts": conflicts, "prints": {i: prints(i) for i in (a, b) if prints(i)},
                     # does one print a number of the other's registry that isn't the other's?
                     "elsewhere": any(prints(i).get(tg.registry(o), {o}) != {o} for i, o in ((a, b), (b, a))), "title_sim": round(title, 3), "acronym_eq": acronym, 
                     "near": 1.0 if "same title" in evidence[(a, b)] else score.get((a, b), 0.0),
                     "sponsor_sim": round(sponsor, 3), "signature": f"{x['signature']}|{y['signature']}|{','.join(conflicts)}"})
    return rows


def finish(rows, verdicts, settled=(), known=frozenset()):
    """Model verdicts on held pairs, then whole groups: strongest pairs first, a pair whose group could not stand is held.
    Only same/high groups a pair, and never two records of which one prints the number of another trial in the other's
    registry (often a parent or sister trial's, under this trial's title). known: the records that have a trial already. `rows` (from `candidates`) stay as they are: the answer is new rows."""
    rows = [dict(r) for r in rows]
    strong = lambda r: STRENGTH[r["evidence"].split(";")[0]]  # noqa: E731
    for r in rows:
        v = verdicts.get((r["a"], r["b"]))
        r["judge"] = r["verdict"] = r["confidence"] = None
        # the small model's no counts for near titles only: a pair that has shown more since goes to the judge
        if v is not None and v["signature"] == r["signature"] and r["decision"] == "hold" and (
                strong(r) == STRENGTH["similar title"] or not _screened_out(v)):
            r.update(judge=v["judge"], verdict=v["verdict"], confidence=v["confidence"])
            if (v["verdict"], v["confidence"]) == ("same", "high") and r["elsewhere"]:
                r["hold_reason"] = "prints another trial's number"
            elif (v["verdict"], v["confidence"]) == ("same", "high"):
                r.update(decision="group", hold_reason=None, evidence=r["evidence"] + "; model-confirmed")
        # only a firm "different" keeps two records apart that share no number; the screen's is a low one
        if r["decision"] == "hold" and strong(r) >= WEAK and (r["verdict"] != "different" or r["confidence"] == "low"):
            r["decision"] = "candidate"
    _twins(rows, known)
    # one record confirmed with two records of one registry: the better evidence stands, equal evidence settles nothing,
    # except that a national register may file one trial twice: the record that has a trial already stays, else the
    # earliest number joins, so the choice never flips
    confirmed = collections.defaultdict(list)
    for r in rows:
        if "model" in r["evidence"]:
            for x, y in ((r["a"], r["b"]), (r["b"], r["a"])):
                confirmed[(x, tg.registry(y))].append(r)
    for (x, reg), rs in confirmed.items():
        filed_twice = tg.registry(x) in ANCHORS and reg not in ANCHORS
        if filed_twice:   # a pair just taken back can't win the place
            rs = [r for r in rs if r["decision"] == "group"]
        best = min(map(strong, rs), default=None)
        if len(rs) > 1 and sum(strong(r) == best for r in rs) > 1:
            if filed_twice:
                other = lambda r: r["b"] if r["a"] == x else r["a"]  # noqa: E731
                rs = sorted(rs, key=lambda r: (strong(r), other(r) not in known, len(other(r)), other(r)))[1:]
            for r in rs:
                r.update(decision="hold" if strong(r) < WEAK else "candidate", hold_reason="two confirmed")
    order = lambda r: (strong(r), "model" in r["evidence"], -r["title_sim"], r["a"], r["b"])  # noqa: E731
    group = [(a, b) for a, b, d in settled if d == "group"] + [
        (r["a"], r["b"]) for r in sorted((r for r in rows if r["decision"] == "group"), key=order)]
    held = [(a, b) for a, b, d in settled if d == "hold"] + [(r["a"], r["b"]) for r in rows if r["decision"] == "hold"]
    refused = tg.settle(group, held, {i: p for r in rows for i, p in r["prints"].items()})
    for r in rows:
        if (r["a"], r["b"]) in refused:
            r.update(decision="hold", hold_reason="group: " + refused[(r["a"], r["b"])])
    return rows


def _twins(rows, known):
    """Takes back a confirmed pair that rests on titles alone while a rival is open: another record of either side's partner
    registry with as near a title, or with stronger evidence, that no model has called different. Two trials of one
    programme can share every word of their title. The rivals still to read are marked `rival` (see `rivals_left`).
    The small model's "different" is enough, unless the rival's title is the nearer one: of 6,533 such pairs the judge read as well, it called 11
    the same (#3265).
    Nearness is the best score of any title. Comparing a record's own title and its English ones apart flagged 6,703 more, 3 of them the same trial.
    A pair whose two records have trials already stays when the rival is a new record: trials shouldn't split over it."""
    title = lambda r: STRENGTH[r["evidence"].split(";")[0]] >= STRENGTH["same title"]  # noqa: E731
    tied = collections.defaultdict(list)
    for r in rows:
        tied[(r["a"], tg.registry(r["b"]))].append(r)
        tied[(r["b"], tg.registry(r["a"]))].append(r)
    back = []
    for r in rows:
        if r["decision"] != "group" or "model" not in r["evidence"] or not title(r):
            continue
        stands = r["a"] in known and r["b"] in known
        rivals = [t for x, y in ((r["a"], r["b"]), (r["b"], r["a"])) for t in tied[(x, tg.registry(y))]
                  if t is not r and (t["near"] >= r["near"] - TWIN or not title(t))
                  and (t["verdict"] != "different" or t["near"] > max(r["near"], READ_NEAREST) and _screened_out(t))
                  and not (stands and not (t["a"] in known and t["b"] in known))]
        if rivals:
            back.append(r)
            unread = [t for t in rivals if (t["verdict"] is None or _screened_out(t)) and t["decision"] != "group"]
            for t in unread:
                t["rival"] = min(len(unread), t.get("rival") or len(unread))
    for r in back:
        r.update(decision="candidate", hold_reason="a twin by title")


def rivals_left(rows):
    """The unread pairs that keep a confirmed one from grouping (`_twins`). They are read even when they could not group:
    a "different" is what lets the confirmed pair stand. The confirmed pairs with the fewest come first: one in ten has a
    title so general that it holds four fifths of all rivals."""
    return sorted((r for r in rows if r.get("rival")), key=lambda r: r["rival"])


def _groups(rows, settled):
    g = tg.Groups([(a, b) for a, b, d in settled if d == "hold"] + [(r["a"], r["b"]) for r in rows if r["decision"] == "hold" and r["verdict"]])
    joined = [(a, b) for a, b, d in settled if d == "group"] + [(r["a"], r["b"]) for r in rows if r["decision"] == "group"]
    for x in sorted({x for p in joined for x in p} | {x for r in rows for x in (r["a"], r["b"])}):
        g.add(x, {x})
    for a, b in joined:
        g.join(a, b)
    return g


def _unanchored(g):
    """Is a record, or the group it is in, without a record of the anchor registers: would it be a trial of its own?"""
    return lambda x: not any(tg.registry(m) in ANCHORS for m in g.members[g.group[x]])


# A record's nearest title in a register goes to the judge when it is this near, whatever the small model says of it. On records that would
# start a trial, its "no" to that title was wrong for 6 of 45 at 0.94-0.95, 1 of 60 at 0.92-0.94 and none of 120 at 0.87-0.92, but two more
# at 0.90-0.91 turned up in the duplicate checks (#3265).
READ_NEAREST = 0.90
READ_ALL = 0.94   # and every title this near
SAME_WORDS = 0.92   # titles this near need a firm "different" before the record starts a trial: a doubtful one leaves it waiting


def _screened_out(r):
    return r["verdict"] == "different" and " screen-" in r["judge"]


def _doubtful_no(r):
    """A doubtful no: the record waits, unless it prints another trial's number. A shared number, code or title outweighs only a low one."""
    strength = STRENGTH[r["evidence"].split(";")[0]]
    return not _screened_out(r) and not r["elsewhere"] and (
        r["near"] >= SAME_WORDS and r["confidence"] != "high" or strength < STRENGTH["similar title"] and r["confidence"] == "low")


def unsettled(rows, known=frozenset()):
    """The rows whose model answer leaves a record that has no trial yet waiting for good: an "unsure", a "same" below high
    confidence (the second model didn't firm it up), a doubtful "different". More nightly reviews never settle these; the full read
    (pair_judge_any.full_prompt) is for them. Records without a trial first, then the strongest evidence and the nearest title."""
    out = [r for r in rows if r["verdict"] and r["decision"] != "group" and (r["a"] not in known or r["b"] not in known)
           and (r["verdict"] == "unsure" or r["verdict"] == "same" and r["confidence"] != "high" or r["verdict"] == "different" and _doubtful_no(r))]
    return sorted(out, key=lambda r: (STRENGTH[r["evidence"].split(";")[0]], -r["near"], r["a"], r["b"]))


APART = {tg.HELD, tg.PRINTS, tg.DAMPED}   # why two groups may not join that also says they are two trials


def _open(rows, g, weakest="similar title"):
    """The rows worth a review: unread, or a nearly identical title that only the small model turned down
    (marked `straight`: it goes to the judge without asking the small model). A trial that is full, or that holds a record of this one's register already, can't
    take it in, but may still be its trial: a register may file one trial twice, and the second must not start another."""
    new, best = _unanchored(g), {}
    for r in rows:
        for x, y in ((r["a"], r["b"]), (r["b"], r["a"])):
            best[(x, tg.registry(y))] = max(best.get((x, tg.registry(y)), 0), r["near"])
    for r in rows:
        r["straight"] = r["near"] >= READ_ALL or r["near"] >= READ_NEAREST and any(
            tg.registry(x) not in ANCHORS and r["near"] >= best[(x, tg.registry(y))] for x, y in ((r["a"], r["b"]), (r["b"], r["a"])))

    def worth(r):
        one_new, refusal = new(r["a"]) or new(r["b"]), g.refusal(r["a"], r["b"])
        return (one_new or r["evidence"] != "similar title") and (refusal is None or one_new and refusal not in APART)
    return [r for r in rows if r["decision"] != "group" and (not r["verdict"] or r["straight"] and _screened_out(r)) and not (r["hold_reason"] or "").startswith("group:")
            and STRENGTH[r["evidence"]] <= STRENGTH[weakest] and g.group[r["a"]] != g.group[r["b"]] and worth(r)]


def to_review(rows, settled=(), weakest="similar title"):
    """The rows a model verdict could still group, strongest evidence first: no verdict yet, and the two records'
    groups, as they stand, are different and not known to be two trials. weakest: leave out evidence weaker than this.
    A near title is worth a review only for a record that would otherwise be a trial of its own."""
    return sorted(_open(rows, _groups(rows, settled), weakest),
                  key=lambda r: (STRENGTH[r["evidence"]], -max(r["title_sim"], r["near"]), r["a"], r["b"]))


def held_out(rows, settled=(), known=frozenset(), no_study=frozenset()):
    """{record: why} for the records that may be a trial we hold already, which nothing has settled yet. A build gives
    them no trial of their own (trial_ids.py): a trial missing for now is better than the same trial twice.
    Of two groups of records that are both new, the one whose first id comes later waits for the other; a record that has a trial (known) never waits.
    no_study: registrations we hold that aren't studies (expanded access); a filing of the same programme elsewhere is no trial either."""
    g = _groups(rows, settled)
    new, waiting, out = _unanchored(g), {id(r) for r in _open(rows, g)}, {}
    for r in rows:
        a, b = r["a"], r["b"]
        if r["decision"] == "group" or g.group[a] == g.group[b] or r["verdict"] == "different" and id(r) not in waiting and not _doubtful_no(r):
            continue
        # a near title no one has judged counts only while it waits for a review: many trials have a like title
        if r["verdict"] is None and r["evidence"] == "similar title" and id(r) not in waiting:
            continue
        has_trial = {x: any(m in known for m in g.members[g.group[x]]) or not new(x) for x in (a, b)}
        wait = [x for x in (a, b) if not has_trial[x]]
        if wait:
            for x in sorted(max((g.members[g.group[x]] for x in wait), key=min)):
                out.setdefault(x, f"{r['evidence']}, {r['hold_reason']}: {a} and {b}" + (f", {r['verdict']} {r['confidence']}" if r["verdict"] else ""))
    for members in g.members.values():
        programme = sorted(no_study & members)
        others = members - no_study
        if programme and not any(m in known or tg.registry(m) in ANCHORS for m in others):
            out.update({x: f"not a study: {programme[0]}" for x in others})
    return out


def starting(rows, sides, settled=(), waiting=()):
    """The national records that would start a trial of their own, or be in one without a record of the anchor registers."""
    g = _groups(rows, settled)
    new = _unanchored(g)
    ids = {rid(s) for s in sides if s["registry"] not in ANCHORS}
    return {x for x in ids if x not in waiting and (x not in g.group or new(x))}


def printed_elsewhere(rows, sides, settled=()):
    """National records that print a ClinicalTrials.gov or ISRCTN number, in no group with a record of those registers: by their own
    word the trial is registered there, and the number is mistyped, a sister trial's or not here yet. They wait, with what is grouped with them."""
    g, out = _groups(rows, settled), set()
    for s in sides:
        x = rid(s)
        if s["registry"] not in ANCHORS and any((s["cites"] or {}).get(a) for a in ANCHORS):
            members = g.members[g.group[x]] if x in g.group else {x}
            if not any(tg.registry(m) in ANCHORS for m in members):
                out |= members
    return out


def towards(row):
    """Which registers a near title is looked for in first: 0 ClinicalTrials.gov, 1 ISRCTN, 2 another national register."""
    regs = {tg.registry(row["a"]), tg.registry(row["b"])}
    return next((i for i, r in enumerate(ANCHORS) if r in regs), len(ANCHORS))


def nearest(rows, within=TWIN):
    """Of near-title rows, each record's nearest and any within this much of it: two trials of one programme can have
    almost the same title, and when both are confirmed neither groups."""
    best = {}
    for r in rows:
        for x in (r["a"], r["b"]):
            if tg.registry(x) not in ANCHORS:
                best[x] = max(best.get(x, 0), r["near"])
    return [r for r in rows if any(x in best and r["near"] >= best[x] - within for x in (r["a"], r["b"]))]
