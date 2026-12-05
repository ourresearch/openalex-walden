"""ROR lines on the student's card and on Jev's state, for decider_mode student_v2 (oxjob #2948).

Vendored from oxjobs #1832 work/step4/cardlib.py: `Cards.__init__`, `desc`, `anc`, `name_tokens`, `ranked_names`,
`student_card` and `state_v2` are unchanged; `index_for` (a desk helper) is dropped and `state_v2` takes the
nightly's own Index, whose `jev_card` rows are the ones `index_for` rebuilt. The f1x10 student was trained on
`student_card` and the v2 Jev question certified on `state_v2`, so both must be built exactly this way.

Input: one JSON row per institution with `id`, `display_name`, `works_count`, `lineage` and `assoc` (JSON strings),
as `nightly.INST_ALL_SQL` writes them (`nightly.write_inst_all`).
"""
import collections
import gzip
import json
from functools import lru_cache

from .nightly import jev_card
from .questions_v2 import CHILD_KEY, PARENT_KEY, RELATED_KEY
from .retrieve import tokens

LIST_CAP = 20
GENERIC = set(tokens("university college institute school hospital center centre national medical science technology "
                     "state research faculty department laboratory federal royal academy polytechnic polytechnical "
                     "public central general regional city municipal international higher education studies health "
                     "clinic catholic pontifical free open technical agricultural normal teachers new old north south "
                     "east west northern southern eastern western upper lower graduate"))


class Cards:
    def __init__(self, path):
        self.path = path
        self.name, self.works = {}, {}
        anc0, rel0 = {}, {}
        for line in gzip.open(path, "rt"):
            r = json.loads(line)
            i = int(r["id"])
            self.name[i] = r["display_name"]
            self.works[i] = int(r["works_count"] or 0)
            anc0[i] = {int(x) for x in json.loads(r["lineage"] or "[]")} - {i}
            rel0[i] = {(a["rel"], int(a["id"])) for a in json.loads(r["assoc"] or "[]") if a.get("id")}
        self.PAR, self.CHI, self.RELD = (collections.defaultdict(set) for _ in range(3))
        for i in self.name:  # same order and sorting as #1832 build_items.py
            for a in sorted(anc0[i]):
                self.PAR[i].add(a); self.CHI[a].add(i)
            for t, o in sorted(rel0[i]):
                if t == "parent":
                    self.PAR[i].add(o); self.CHI[o].add(i)
                elif t == "child":
                    self.CHI[i].add(o); self.PAR[o].add(i)
                elif t == "related":
                    self.RELD[i].add(o); self.RELD[o].add(i)
        for i in list(self.RELD):
            self.RELD[i] -= self.PAR[i] | self.CHI[i] | {i}
        del anc0, rel0
        self._tok = {}

    @lru_cache(maxsize=None)
    def desc(self, i):
        out, st = set(), [i]
        while st:
            for c in self.CHI.get(st.pop(), ()):
                if c not in out:
                    out.add(c); st.append(c)
        return frozenset(out)

    @lru_cache(maxsize=None)
    def anc(self, i):
        out, st = set(), [i]
        while st:
            for c in self.PAR.get(st.pop(), ()):
                if c not in out:
                    out.add(c); st.append(c)
        return frozenset(out)

    def name_tokens(self, i):
        t = self._tok.get(i)
        if t is None:
            t = self._tok[i] = frozenset(tokens(self.name[i]))
        return t

    def ranked_names(self, ids, s, cap=LIST_CAP):
        st = set(tokens(s))
        ids = [i for i in ids if i in self.name]
        ids.sort(key=lambda i: (-len(self.name_tokens(i) & st - GENERIC), -self.works[i]))
        return [self.name[i] for i in ids[:cap]]

    def student_card(self, c, s, i, cap=5):
        """#1363's one-line student card c plus the ROR lines, same order as the teacher's lists"""
        segs = [("part of", self.ranked_names(sorted(self.anc(i)), s, cap)),
                ("units with own records", self.ranked_names(sorted(self.desc(i)), s, cap)),
                ("related, not part of it", self.ranked_names(sorted(self.RELD.get(i, set())), s, cap))]
        return c + "".join(f" | {k}: {'; '.join(v)}" for k, v in segs if v)

    def state_v2(self, s, i, ix):
        """Jev state for question v2; None when the nightly has no card for i (withdrawn)"""
        if i not in ix.inst:
            return None
        card = dict(jev_card(ix, i))
        card[PARENT_KEY] = self.ranked_names(sorted(self.anc(i)), s)
        card[CHILD_KEY] = self.ranked_names(sorted(self.desc(i)), s)
        card[RELATED_KEY] = self.ranked_names(sorted(self.RELD.get(i, set())), s)
        return {"affiliation_string": s, "institution": card}
