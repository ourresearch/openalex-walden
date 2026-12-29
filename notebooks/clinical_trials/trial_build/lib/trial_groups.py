"""Which registrations share one trial, decided as whole groups (SCHEMA § 11; oxjob #3265).

A trial holds at most MAX_GROUP registrations and at most one per registry, and never two registrations of a held
pair, nor a registration with a trial its record contradicts by printing another number; and a third registry's record never joins a ClinicalTrials.gov trial to an ISRCTN trial that no pair of their own links. `plan` applies that to one run of the ids stage: given the trials that exist, the new registrations and the
grouped pairs, it says which trials merge, which new registrations join a trial, which follow a new lead, and which
pairs it refused and why. `settle` applies the same limits where the pairs are written, so a group that can't stand is
held there, with its reason, before the ids stage reads it. Plain Python on the driver: the pairs are a few tens of thousands.
"""
MAX_GROUP = 5
TOO_BIG = f"the trial would hold more than {MAX_GROUP} registrations"
SAME_REGISTRY = "the trial would hold two registrations of one registry"
HELD = "a held pair would share one trial"
ANCHORS = ("nct", "isrctn")
BRIDGE = "only a third registry's record links a ClinicalTrials.gov trial to an ISRCTN trial"
PRINTS = "a record prints the number of another trial"
DAMPED = "a split separated these registrations recently, or twice"


def registry(reg_id):
    return reg_id.split(":", 1)[0]


class Groups:
    """Sets of registration ids that may join only while the limits hold."""

    def __init__(self, held, damped=(), prints=None):
        """prints {registration id: {registry: the registration ids of it that the record prints}}: it never shares a
        group with a registration of that registry that isn't one of them."""
        self.group, self.members, self.prints = {}, {}, prints or {}
        self.held, self.damped = {}, {}
        for store, pairs in ((self.held, held), (self.damped, damped)):
            for a, b in pairs:
                store.setdefault(a, set()).add(b)
                store.setdefault(b, set()).add(a)

    def add(self, name, regs):
        self.members[name] = set(regs)
        for r in regs:
            if r in self.group:
                raise ValueError(f"{r} is in two groups")
            self.group[r] = name

    def refusal(self, a, b):
        """Why the groups of registrations a and b may not join, or None."""
        ga, gb = self.members[self.group[a]], self.members[self.group[b]]
        if {registry(x) for x in ga} & {registry(x) for x in gb}:
            return SAME_REGISTRY
        if len(ga) + len(gb) > MAX_GROUP:
            return TOO_BIG
        if {registry(a), registry(b)} != set(ANCHORS) and all(any(registry(x) in ANCHORS for x in regs) for regs in (ga, gb)):
            return BRIDGE
        small, large = sorted((ga, gb), key=len)
        if any(self.held.get(x, set()) & large for x in small):
            return HELD
        if any(y not in self.prints[x].get(registry(y), {y}) for one, two in ((ga, gb), (gb, ga)) for x in one if x in self.prints for y in two):
            return PRINTS
        if any(self.damped.get(x, set()) & large for x in small):
            return DAMPED
        return None

    def join(self, a, b):
        """Join b's group into a's; the refusal, or None when they share one group now."""
        na, nb = self.group[a], self.group[b]
        if na == nb:
            return None
        why = self.refusal(a, b)
        if why is None:
            for r in self.members.pop(nb):
                self.group[r] = na
                self.members[na].add(r)
        return why


def settle(pairs, held, prints=None):
    """pairs: [(a, b)] registration ids the rule would group, strongest first; held: pairs that must stay apart; prints: see Groups.
    Returns {pair: reason} for the pairs that would make a group the limits forbid."""
    g = Groups(held, prints=prints)
    for r in sorted({x for p in pairs for x in p}):
        g.add(r, {r})
    out = {}
    for a, b in pairs:
        why = g.join(a, b)
        if why:
            out[(a, b)] = why
    return out


def neighbours(pairs):
    """{registration: the ones it is paired with}."""
    near = {}
    for a, b in pairs:
        near.setdefault(a, set()).add(b)
        near.setdefault(b, set()).add(a)
    return near


def reach(start, near, without=frozenset()):
    """Every registration a chain of pairs ties to `start`, itself included, through none of `without`."""
    seen, todo = set(), [start]
    while todo:
        r = todo.pop()
        if r not in seen:
            seen.add(r)
            todo += near.get(r, set()) - without
    return seen


def leaving(founder, regs, near, different):
    """Which of one trial's registrations leave it, as a set. founder: the registration its ID was born from, which
    stays; near: every grouped pair of the run (`neighbours`), so a chain may go through a registration of another trial
    or of none yet; different: the pairs within the trial that the review found to be different trials.
    A registration found different from the founder leaves. So does a set held together by its own pairs but by no chain
    to the founder, when the review found one of them different from a registration outside it, or when the only thing
    that tied it here leaves. What merely lost its pair stays (pending_split counts it)."""
    if founder not in regs:
        return set()
    apart = neighbours(different)
    out = set(apart.get(founder, ()))
    while True:
        rest, more = set(regs) - out - reach(founder, near, out), set()
        while rest:
            part = reach(min(rest), near, out)
            if any(near.get(r, set()) & out or apart.get(r, set()) - part for r in part):
                more |= part & rest
            rest -= part
        if not more:
            return out
        out |= more


def plan(trials, new, pairs, held, damped=()):
    """trials {stable_id: [registration ids keyed on it]}; new {registration id: lead sort key} for candidates with no key;
    pairs [(a, b)], every registration in `trials` or `new`; held, damped: pairs that must not be brought together.
    Returns {merges: [(loser, survivor, a, b)], joins: [(reg, target id)], follows: [(reg, lead reg)],
    waits: [reg], refused: [(kind, a, b, survivor or target, other or None, reason)]}. A new registration whose group was
    refused a trial it belongs to waits: founding one of its own would give that trial two IDs."""
    g = Groups(held, damped)
    for sid, regs in trials.items():
        g.add(sid, regs)
    for r in new:
        g.add(r, {r})
    trial_of = {r: sid for sid, regs in trials.items() for r in regs}
    # existing trials first (an ID already public keeps its group), then joins to them, then new with new
    order = lambda p: (sum(x in new for x in p), *sorted(p))  # noqa: E731
    pairs = sorted({tuple(sorted(p)) for p in pairs}, key=order)
    why, by = {}, {}
    for a, b in pairs:
        sides = [{trial_of[x] for x in g.members[g.group[r]] if x in trial_of} for r in (a, b)]
        reason = g.join(a, b)
        if reason:
            why[(a, b)] = reason
        elif all(sides):
            for sid in sides[0] | sides[1]:   # the first pair that brought two trials together is the merge's stated reason
                by.setdefault(sid, (a, b))
    waiting = set()   # names of the groups of new registrations that wait
    for a, b in why:
        ga, gb = g.group[a], g.group[b]
        fresh = [x for x in (ga, gb) if not any(r in trial_of for r in g.members[x])]
        if ga != gb and fresh:   # both new: the one that would lead founds the trial, the other waits
            waiting.add(max(fresh, key=lambda x: min(new[r] for r in g.members[x])))
    merges, joins, follows, waits = [], [], [], []
    for name, regs in g.members.items():
        if name in waiting:
            waits += regs
            continue
        sids = sorted({trial_of[r] for r in regs if r in trial_of})
        fresh = sorted((r for r in regs if r in new), key=lambda r: new[r])
        for loser in sids[1:]:
            merges.append((loser, sids[0], *by[loser]))
        if sids:
            joins += [(r, sids[0]) for r in fresh]
        else:
            follows += [(r, fresh[0]) for r in fresh[1:]]
    survivor = {s: sorted({trial_of[r] for r in regs if r in trial_of})[0]
                for regs in g.members.values() for s in {trial_of[r] for r in regs if r in trial_of}}
    home = lambda r: survivor.get(trial_of.get(r))  # noqa: E731
    refused = []
    for (a, b), reason in why.items():
        if g.group[a] == g.group[b]:
            continue   # a later pair brought them together after all
        if a in new and b not in new:
            a, b = b, a
        kind = "merge_refused" if b not in new else "join_refused"
        refused.append((kind, b if kind == "join_refused" else a, a if kind == "join_refused" else b,
                        home(a), home(b) if kind == "merge_refused" else None, reason))
    return {"merges": sorted(merges), "joins": sorted(joins), "follows": sorted(follows), "waits": sorted(waits), "refused": sorted(
        refused, key=lambda r: (r[0], r[1], r[2]))}
