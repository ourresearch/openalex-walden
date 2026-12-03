"""The funder catalogue in memory, for the matcher (oxjob #2373, round 6; PLAN-V1.md).

Built from the resolver's tables: every listed name of each funder (ours, plus ROR's labels, aliases and acronyms of the funder's
own ROR record and of its renames: funder_resolver_names), the catalogue (country, ROR), the lineage (parents and children) and one
card per funder (display name, other names, ROR name, works). It gives the matcher three things:

- exact(): rules-lite, the name looked up by its keys, strictest first (name key, loose key, word order, letters only);
- overlap(): word-overlap retrieval (IDF over loose words);
- children(): the lineage children of candidates whose own words are in the name;
- card(): one line per candidate for the LLM picker.
"""
import collections
import math

from . import keys as K


class Index:
    def __init__(self, names, funders, lineage):
        """names: [(name_key, raw_key, funder_id)]; funders: [dict(funder_id, display_name, other_names, country_code, ror_key,
        ror_name, works_count)]; lineage: [(funder_id, ancestor_id, depth)] (depth 1 = parent)."""
        self.f = {int(d["funder_id"]): d for d in funders}
        self.by = {k: collections.defaultdict(set) for k in ("name", "loose", "order", "skeleton")}
        self.names_of = collections.defaultdict(set)
        for nk, rk, fid in names:
            fid = int(fid)
            if fid not in self.f or not rk:
                continue
            self.names_of[fid].add(rk)
            if nk:
                self.by["name"][nk].add(fid)
            lk = K.loose_key(rk) or ""
            if lk:
                self.by["loose"][lk].add(fid)
                self.by["order"][K.order_key(lk)].add(fid)
            sk = K.skeleton_key(rk) or ""
            if len(sk) >= 12:   # short skeletons collide (round 5: the encoding rule's guard)
                self.by["skeleton"][sk].add(fid)
        self.parent, self.kids = {}, collections.defaultdict(set)
        for fid, anc, depth in sorted(lineage, key=lambda x: x[2]):
            fid, anc = int(fid), int(anc)
            if fid == anc or depth > 2:
                continue
            if depth == 1:
                self.parent.setdefault(fid, anc)
            self.kids[anc].add(fid)
        # word-overlap retrieval: IDF over the loose words of every name
        self.words = {}
        self.inv = collections.defaultdict(set)
        df = collections.Counter()
        for fid, ns in self.names_of.items():
            seen = set()
            for n in ns:
                t = frozenset((K.loose_key(n) or "").split())
                if t:
                    self.words[(fid, n)] = t
                for w in t:
                    self.inv[w].add(fid)
                seen |= t
            df.update(seen)
        self.n_funders = max(1, len(self.names_of))
        self.df = df

    def country(self, fid):
        return (self.f.get(fid) or {}).get("country_code") or None

    def company(self, fid):
        """Its ROR record is a company (types 'company'): a firm's name means the same firm wherever its authors work."""
        return bool((self.f.get(fid) or {}).get("company"))

    def idf(self, w):
        return math.log(self.n_funders / (1 + self.df.get(w, 0)))

    def owners(self, name):
        """(kind, owners) for the strictest key of the name that some funder holds; (None, set()) when none does."""
        for kind, k in K.keys(name):
            if k and self.by[kind].get(k):
                return kind, set(self.by[kind][k])
        return None, set()

    def exact(self, name, countries):
        """Rules-lite (the bake-off's M1). -> (ids, status, confidence, owners). confidence 'high': the name key itself has one
        owner (the only case the matcher answers without the LLM); 'country': the authors' countries left one of several."""
        kind, own = self.owners(name)
        if not own:
            return [], "none", None, []
        if len(own) == 1:
            return sorted(own), "match", "high" if kind == "name" else kind, sorted(own)
        cc = set(countries or ())
        inc = {f for f in own if not self.country(f) or self.country(f) in cc}
        if len(inc) == 1:
            return sorted(inc), "match", "country", sorted(own)
        return [], "unsure", None, sorted(own)

    def _score(self, q, fid):
        best = 0.0
        sq = sum(self.idf(w) for w in q)
        for n in self.names_of.get(fid, ()):
            t = self.words.get((fid, n), frozenset())
            inter = q & t
            if inter:
                best = max(best, sum(self.idf(w) for w in inter) / math.sqrt(sq * sum(self.idf(w) for w in t) + 1e-9))
        return best

    def overlap(self, name, k=5):
        """Word-overlap retrieval: the funders whose names share the most informative loose words with the name."""
        q = set((K.loose_key(K.repair(name or "")) or "").split())
        if not q:
            return []
        pool = set()
        for w in q:
            if self.idf(w) > 2.0:
                pool |= self.inv.get(w, set())
        sc = sorted(((self._score(q, f), f) for f in pool), key=lambda x: (-x[0], x[1]))
        return [f for s, f in sc[:k] if s > 0]

    def children(self, name, cands, k=6, floor=0.2):
        """Lineage children (and grandchildren) of the candidates whose names share the name's words: a programme of a
        candidate body, named in the string, becomes a candidate itself."""
        q = set((K.loose_key(K.repair(name or "")) or "").split())
        pool = {f for c in cands for f in self.kids.get(c, ())} - set(cands)
        if not q or not pool:
            return []
        sc = sorted(((self._score(q, f), f) for f in pool), key=lambda x: (-x[0], x[1]))
        return [f for s, f in sc[:k] if s > floor]

    def card(self, i, fid):
        d = self.f.get(fid) or {}
        other = [x for x in (d.get("other_names") or []) if x and x.strip()][:4]
        acr = sorted(x for x in self.names_of.get(fid, ()) if len(x) <= 10 and " " not in x)[:2]
        others = list(dict.fromkeys([o.strip() for o in other] + [a.upper() for a in acr]))[:5]
        p = self.parent.get(fid)
        pname = (self.f.get(p) or {}).get("display_name") if p else None
        return (f"{i}. F{fid} | {d.get('display_name') or '-'} | also: {'; '.join(others) if others else '-'}"
                f" | country: {d.get('country_code') or '-'} | ROR: {d.get('ror_name') or '-'} | parent: {pname or '-'}"
                f" | works: {int(d.get('works_count') or 0):,}")
