"""The funder matcher's decisions (oxjob #2373, round 6; the bake-off's M6, BAKEOFF.md).

Per (name, authors' countries):
1. a reviewed hold (name_match_holds.csv) stays a no-answer;
2. the name key alone has one owner (ours or ROR's names): that funder ('exact', no model call);
3. names funders in several countries share: held when Kyle's switches say so; otherwise shared() decides by the owners' works
   and the authors' countries, or sends it to the LLM;
4. everything else: up to `max_cards` candidates (rules-lite owners, v0.5's own answers, embedding neighbours, word overlap, and
   the lineage children of those) go to the LLM picker, which answers match / several / none / not_a_funder / unsure.

Kyle's four open calls are switches (defaults from ~/cos-20261102/updates/BOT-KYLE-PLAN-1123.md, 23 Nov 2026):
  parent_counts       call 1, a parent answer for a named programme counts      default True
  acronym_and_country call 2, the resolver's weak "acronym and country" rule      default False (drop: its answers are not
                      candidates, and acronyms reviewed as generic stay held; PLAN-V1's definition. A bare shared acronym
                      such as "NIH" still goes to the LLM with the authors' countries under call 3: holding every one
                      cost 2.5% of the gold list's references on dev, NIH 628, NSF 337, JSPS 234)
  shared_by_country   call 3, a name two funders share may be decided by country default True (else hold)
  llm_needs_support   not Kyle's: an LLM pick is served only when the rules back it (an owner of the name by one of its keys,
                      or one of v0.5's own answers for it); otherwise it is stored as held_unsupported with the pick kept in
                      llm_ids. Default True. On dev the unbacked picks were 76% right on the fresh blind 200 (21 of 76 LLM
                      answers) and 83% on the gold list, against 96% and 95% for backed ones. Rohan's call
                      (BUILD.md); turning it off later is an UPDATE, with no LLM calls.
  ror_crossref_hints  call 4, ROR's stored Crossref IDs as hints                 default False (test labels only). Not built:
                      the guard test (test_no_crossref_registry_id.py) allows no new Crossref-ID use, and crossref-purge's
                      ORDER.md says such a crosswalk needs a reviewed one-time list, not a rule. Setting it raises.
  list_string         not Kyle's: a paper-text name printed with more words than the catalogue holds ("Taiwanese NSTC") comes
                      with the keep-list string found inside it (funder_mention_context.list_string, the commonest among the
                      name's mentions): that string's owners join the candidates and back the LLM's pick, as the printed name's
                      own owners do. Names with no context row (deposits, PubMed, Europe PMC, grant records) are untouched.
                      Default True.
  sentence_picker     not Kyle's (matcher-max fix-sentence, 30 Nov): a paper-text mention with a funder_mention_context row
                      whose name (or list string) two or more funders own, and whose sentence names what tells them apart
                      (an owner's country, an owner's spelled-out name), is answered from its sentence, cached on (name key,
                      that signature) as context_key 's:...' (sentence.py, nightly.run_sentences, final.py step 1c). No other
                      mention is touched. Default True.
  shared_prior        not Kyle's: refines call 3 (matcher-max, 30 Nov). A name owned in 2+ countries is never decided by the
                      authors' countries alone (they sent "NIH" on Norwegian papers to the Norwegian School of Sport Sciences,
                      "JSPS" to its London office). shared(): owners that are one body (a lineage unit, or the same ROR record)
                      count as the top one; a body with DOMINANT times the works of every other owner is the answer, unless the
                      authors' countries hold only smaller owners it does not outweigh OVERWHELMING times (then the one owner
                      in their country: South Africa's DST on a South African paper); comparable owners go to the LLM, told
                      that the country is a tie-breaker and the works are evidence. Default False (matcher-legs-2, 30 Nov:
                      paper text gets the sentence picker instead; this waits for names with no sentence): off, route and
                      prompt are call 3 exactly as before, and matcher_version is unchanged.
"""
import dataclasses
import json
import re

from . import keys as K

LLM_ENDPOINT = "databricks-claude-haiku-5-5"
PRICE = (0.10, 0.50)        # $ per million tokens in, out (Haiku 5.5 list price)
CHARS_PER_TOKEN = (3.6, 3.2)  # measured on the bake-off's 3,677 prompts and replies (prompts in, replies out)


@dataclasses.dataclass(frozen=True)
class Settings:
    parent_counts: bool = True
    acronym_and_country: bool = False
    shared_by_country: bool = True
    ror_crossref_hints: bool = False
    reviewed_holds: bool = True
    llm_needs_support: bool = True
    shared_prior: bool = False
    list_string: bool = True
    sentence_picker: bool = False   # off until paper text passes a fresh blind (cos, 30 Nov)
    # not Kyle's (#2821's head audit, 2 Dec): a name one funder owns decides alone only at home: an author from the owner's
    # country, or the owner or the authors with no country known. Abroad the LLM decides with the authors' countries, keyed
    # ABROAD + their countries. The UK's SERC (1965-94) went to Singapore's, South Africa's FRD to a Brazilian foundation.
    abroad_single_owner: bool = True
    max_cards: int = 15

    def __post_init__(self):
        if self.ror_crossref_hints:
            raise NotImplementedError("Kyle's call 4 (ROR's stored Crossref IDs as hints) is not built: it would need a reviewed "
                                      "one-time list, and the no-Crossref-ID guard allows no new use")

    def tag(self):
        """Short form for matcher_version: which switches differ from Kyle's defaults."""
        d = Settings()
        diff = [f"{f.name}={getattr(self, f.name)}" for f in dataclasses.fields(self) if getattr(self, f.name) != getattr(d, f.name)]
        return "defaults" if not diff else ",".join(diff)


GENERIC = "reviewed_generic_ambiguity"
ABROAD = "^"   # a single owner's name asked for authors none of whom is from its country: context key prefix, and a marker
               # in owner_countries beside the owner's country (ctx_match: abroad when no author's country is among them)


BIG_AUTHORS = 100   # a paper with more authors names too few of their countries to judge 'abroad' (a CMS paper: 2,359 authors, 3 countries)


def abroad(ix, own, countries):
    """The name's one owner has a country, the authors' countries are known, and none of them is the owner's; never for a
    company (Baxter, Merz, Fresenius are the same firms to authors anywhere)."""
    if len(own) != 1:
        return False
    f = next(iter(own))
    c = ix.country(f)
    return bool(c and countries and c not in set(countries) and not ix.company(f))


def by_country(name, holds, settings):
    """A reviewed 'generic ambiguity' hold ("ministry of education", "department of health") that Kyle's switches send to the
    LLM: its answer depends on who wrote it whatever our catalogue holds, so it is stored per authors' country set."""
    if not settings.reviewed_holds or holds.get(K.name_key(K.repair(name or "")) or "") != GENERIC:
        return False
    return settings.shared_by_country and not (K.is_acronym(name) and not settings.acronym_and_country)


def raw_key(name):
    return " ".join((name or "").lower().split())


def table_answer(table, name, countries):
    """The reviewed name table (funder_name_table.csv: raw name, country or '*', funder; v0.4, two graders each): None when the
    name is not in it; else ([funder], how) for a '*' row or the one funder the authors' countries pick, ([], 'no_country')
    when its rows are per country and the authors' countries pick none or several."""
    rows = (table or {}).get(raw_key(name))
    if not rows:
        return None
    if "*" in rows:
        return [rows["*"]], "*"
    got = {rows[c] for c in set(countries or ()) if c in rows}
    return ([got.pop()], "country") if len(got) == 1 else ([], "no_country")


def context_key(ix, name, countries, holds=None, settings=None, table=None):
    """'*' when the name's owners (by its strictest key) are in at most one country, so the answer cannot depend on who wrote
    it. Otherwise the authors' countries that are also owners' countries, sorted ('' = none of them): the answer is stored per
    that set, so "Ministry of Education" is asked once for Chinese authors and once for Malaysian ones. A name the reviewed
    name table answers per country is keyed by the table's countries; a generic reviewed hold the switches send to the LLM is
    keyed by all the authors' countries (owner_countries ['ALL'] tells readers so)."""
    rows = (table or {}).get(raw_key(name))
    if rows and "*" not in rows:
        tc = set(rows)
        return ",".join(sorted(set(countries or ()) & tc)), sorted(tc)
    if rows:
        return "*", []
    if holds and settings and by_country(name, holds, settings):
        return ",".join(sorted(set(countries or ()))), ["ALL"]
    kind, own = ix.owners(name)
    if getattr(settings, "abroad_single_owner", False) and kind == "name" and abroad(ix, own, countries):
        return ABROAD + ",".join(sorted(set(countries))), sorted([ix.country(next(iter(own))), ABROAD])
    oc = {ix.country(f) for f in own} - {None}
    if len(oc) <= 1:
        return "*", []
    return ",".join(sorted(set(countries or ()) & oc)), sorted(oc)


def owners(ix, name, countries, also=None):
    """The rules-lite owners of the name, and of the list string found inside it (list_string) when it comes with one."""
    return sorted(set(ix.exact(name, countries)[3]) | (set(ix.exact(also, countries)[3]) if also else set()))


def candidates(ix, name, countries, rule_ids, dense_ids, settings, also=None):
    """Up to settings.max_cards funders, in this order: rules-lite owners (6; of the list string too), v0.5's own answers,
    embedding neighbours (10), word overlap (5), then the lineage children of those whose own words are in the name (6)."""
    own = owners(ix, name, countries, also if settings.list_string else None)
    cc = set(countries or ())
    # owners in the authors' countries first, then the biggest: "Ministry of Science" has 8 owners and the Korean one must be
    # among the 6 a Korean paper's prompt shows (review finding 6)
    own = sorted(own, key=lambda f: (ix.country(f) not in cc, -int((ix.f.get(f) or {}).get("works_count") or 0), f))
    base = list(dict.fromkeys([f for f in own[:6]] + [int(f) for f in rule_ids or ()] + [int(f) for f in dense_ids or ()][:10]
                              + ix.overlap(name, 5)))
    base = [f for f in base if f in ix.f]
    head = base[:10]
    kids = ix.children(name, head)
    return list(dict.fromkeys(head + kids + base[10:]))[:settings.max_cards]


def route(ix, name, countries, holds, settings, table=None):
    """-> ('answer', ids, decider) | ('hold', [], decider) | ('llm', None, None). First the reviewed name table (its answer
    stands, as PLAN-V1's 'reviewed' tier: FEDER, MINECO, CSIR for Indian authors). Then holds: {name key: reason} from
    name_match_holds.csv. A hold for a reason other than generic ambiguity (a predecessor programme's scope, an alias that means
    different bodies by country) stays a no-answer. A generic-ambiguity hold predates the answers stored per country, so Kyle's
    switches decide it: an acronym follows call 2 (held by default), any other name call 3 (the LLM with the authors' countries,
    never the exact rule, since one record holding a generic name says nothing about whose it is)."""
    t = table_answer(table, name, countries)
    if t and t[0] and all(f in ix.f for f in t[0]):
        return "answer", t[0], "name_table"
    reason = holds.get(K.name_key(K.repair(name or "")) or "") if settings.reviewed_holds else None
    if reason and reason != GENERIC:
        return "hold", [], "held_reviewed"
    if reason == GENERIC:
        return ("llm", None, None) if by_country(name, holds, settings) else ("hold", [], "held_reviewed")
    ids, st, conf, own = ix.exact(name, countries)
    if conf == "high" and not (settings.abroad_single_owner and abroad(ix, own, countries)):
        return "answer", ids, "exact"
    if len(own) >= 2 and len({ix.country(f) for f in own} - {None}) >= 2:
        if not settings.shared_by_country:
            return "hold", [], "held_shared_name"
        if settings.shared_prior:
            return shared(ix, own, countries)
    return "llm", None, None


DOMINANT, OVERWHELMING = 20, 1000     # works ratios, chosen on the building sets (fix-shared/FIX.md)


def works(ix, f):
    return int((ix.f.get(f) or {}).get("works_count") or 0)


def shared(ix, own, countries):
    """A name owned in 2+ countries (shared_prior): -> route()'s answer. Depends on the authors' countries only through the
    owners' countries among them, so one answer per context_key holds. Owners that are one body count once, as the top one (a
    lineage parent two levels up, or the bigger of two records on one ROR): "Lundbeck" is H. Lundbeck A/S, not Lundbeck USA.
    The biggest body by works wins when it has DOMINANT times the works of every other; unless the authors' countries hold
    only smaller owners and it has less than OVERWHELMING times their works, when the one owner in their countries does
    ("DST" on a South African paper; "NIH" on a Norwegian one stays the US NIH). Anything else goes to the LLM."""
    own = set(own)
    rank = lambda f: (works(ix, f), -f)
    ror = lambda f: (ix.f.get(f) or {}).get("ror_key")
    above = lambda b, f: ((f in ix.kids.get(b, ()) and b not in ix.kids.get(f, ()))
                          or bool(ror(b) and ror(b) == ror(f) and rank(b) > rank(f)))
    top = {f: max([b for b in own if b != f and above(b, f)] or [f], key=rank) for f in own}
    for _ in own:      # a unit's unit counts as the top body too
        top = {f: top[top[f]] for f in own}
    heads = sorted(set(top.values()), key=lambda h: (-works(ix, h), h))
    if len(heads) == 1:
        return "answer", heads, "shared_parent"
    cc = set(countries or ())
    inside = [h for h in heads if any(ix.country(f) in cc for f in own if top[f] == h)]
    big = heads[0]
    if not inside or works(ix, big) < DOMINANT * max(1, works(ix, heads[1])):
        return "llm", None, None
    if big in inside or all(works(ix, big) >= OVERWHELMING * max(1, works(ix, h)) for h in inside):
        return "answer", [big], "shared_dominant"
    if len(inside) == 1:
        return "answer", inside, "shared_country"
    return "llm", None, None


HEAD = """You match a funder name, as printed in a paper's funding information, to records in a funder catalogue.
Pick the record or records the name refers to:
- {programme}
- If the name lists several funders, give each one that is a candidate (status "several").
- If none of the candidates is the organisation the name refers to, answer "none".
- If the name is not a funding body at all (a person, initials, a facility, a host thanked, junk text), answer "not_a_funder".
- {country} If you still cannot tell, answer "unsure".
Reply with JSON only: {{"status": "match" | "several" | "none" | "not_a_funder" | "unsure", "ids": ["F..."], "why": "at most 12 words"}}
"""
PROGRAMME = {True: "If the name names a programme or unit that has its own record among the candidates, pick that record; if the programme has no record, pick the body that runs it.",
             False: "If the name names a programme or unit, pick its own record among the candidates; if it has none, answer \"none\" (do not pick the body that runs it)."}
# shared_prior: how bodies with the same name in different countries are told apart (False: call 3's line as it was)
COUNTRY = {True: "Bodies with the same name in different countries: the one that funds far more work (the cards' works) is the likelier, an internationally known funder above a small body that shares its name or acronym; use the authors' countries to choose between bodies of comparable size.",
           False: "Use the authors' countries to choose between bodies with the same name in different countries."}


def prompt(ix, name, countries, cands, settings):
    head = HEAD.format(programme=PROGRAMME[settings.parent_counts], country=COUNTRY[settings.shared_prior])
    lines = "\n".join(ix.card(i + 1, f) for i, f in enumerate(cands)) if cands else "(none found)"
    return (head + f"\nName: \"{name}\"\nAuthors' countries: {', '.join(countries) if countries else 'unknown'}\n"
            f"Candidates:\n{lines}")


def estimate_usd(prompts, replies_chars=None):
    """Estimated Haiku spend: prompt characters in, reply characters out (about 132 a reply when not given)."""
    cin = sum(len(p) for p in prompts)
    cout = replies_chars if replies_chars is not None else 132 * len(prompts)
    return cin / CHARS_PER_TOKEN[0] * PRICE[0] / 1e6 + cout / CHARS_PER_TOKEN[1] * PRICE[1] / 1e6


STATUSES = ("match", "several", "none", "not_a_funder", "unsure")
_OBJ = re.compile(r"\{[^{}]*\}")


def parse(reply, cands):
    """The model's JSON reply -> (status, ids, why). Lenient: the last flat JSON object with a status wins (Haiku sometimes adds
    a 'correction' after its JSON or leaves a trailing comma: 13 of 3,677 in the bake-off). Ids not among the candidates are
    dropped. ('unparsed', [], '') when the reply can't be read, its status is not one of the five, or a match names no
    candidate: no row is written and the name is asked again (nightly.MAX_ATTEMPTS times at most)."""
    objs = []
    whole = (reply or "").strip()
    # a reply that is one object, with or without a stray ', "}"' or ', "}' at its end (4 of 2,200 on dev)
    for txt in (whole, re.sub(r',\s*"\}"\s*\}\s*$', "}", whole), re.sub(r',\s*"\}\s*$', "}", whole)):
        try:
            o = json.loads(txt)
        except ValueError:
            continue
        if isinstance(o, dict) and "status" in o:
            objs.append(o)
            break
    for chunk in ([] if objs else _OBJ.findall(reply or "")):
        for txt in (chunk, re.sub(r",\s*(\"\}\"\s*)?\}$", "}", chunk), re.sub(r",\s*\}$", "}", chunk)):
            try:
                o = json.loads(txt)
            except ValueError:
                continue
            if isinstance(o, dict) and "status" in o:
                objs.append(o)
            break
    if not objs:
        return "unparsed", [], ""
    o = objs[-1]
    st = str(o.get("status") or "").strip().lower()
    if st not in STATUSES:
        return "unparsed", [], ""            # "matched", "yes": not one of the five, asked again (review finding 4)
    cs = set(cands)
    ids = []
    for x in o.get("ids") or []:
        s = re.sub(r"\s+", "", str(x)).upper().lstrip("F")     # "F 1" as well as "F1"
        if s.isdigit() and int(s) in cs and int(s) not in ids:
            ids.append(int(s))
    if st not in ("match", "several"):
        ids = []
    elif not ids:
        return "unparsed", [], ""            # a match naming no candidate is a slip, not "none": asked again
    return st, ids, str(o.get("why") or "")[:200]


def related(ix, a, b):
    """Lineage parent or child (two levels), or the same ROR record."""
    ra, rb = (ix.f.get(a) or {}).get("ror_key"), (ix.f.get(b) or {}).get("ror_key")
    return b in ix.kids.get(a, ()) or a in ix.kids.get(b, ()) or bool(ra and ra == rb)


def supported(ix, name, countries, rule_ids, ids, also=None):
    """Do the rules back an LLM pick? One of the picked funders owns the name (or the list string found inside it) by one of
    its keys, is one of v0.5's own answers for it, or is a lineage parent or child (or same-ROR record) of one: the rules naming
    "Sichuan Department of Science and Technology" back the LLM's pick of its "Sichuan Science and Technology Program" record
    (rehearsal, 25 Nov)."""
    base = set(owners(ix, name, countries, also)) | set(int(f) for f in rule_ids or ())
    picked = set(int(i) for i in ids)
    return bool(picked & base) or any(related(ix, p, b) for p in picked for b in base)


def collapse(ix, ids):
    """An answer naming a funder and its own unit names the unit: "HHS | NIH | National Cancer Institute" is NCI, not three
    funders (rehearsal: the first id served was HHS). Ids that are a lineage ancestor of another picked id are dropped."""
    ids = [int(i) for i in ids]
    return [i for i in ids if not any(j != i and j in ix.kids.get(i, ()) for j in ids)]
