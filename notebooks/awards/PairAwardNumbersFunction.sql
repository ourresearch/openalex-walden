-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### The PDF reader's clause rule (oxjob #2952)
-- MAGIC
-- MAGIC Written by `scripts/build_pair_award_numbers.py` from `notebooks/awards/pairing/pair_award_numbers.py`. The first task
-- MAGIC of the job that runs TagPdfAwardsIncremental: step 5p gives each grant number to the funder its clause names with it.

-- COMMAND ----------

CREATE OR REPLACE FUNCTION openalex.pdf.pair_award_numbers(section_text STRING, anchors ARRAY<STRUCT<funder_name: STRING, funder_id: BIGINT>>, cands ARRAY<STRUCT<funder_id: BIGINT, funder_award_id: STRING, own: BOOLEAN, fits: BOOLEAN, candidate: BOOLEAN>>, lineage ARRAY<STRUCT<funder_id: BIGINT, ancestor_id: BIGINT>>)
RETURNS ARRAY<STRUCT<funder_id: BIGINT, funder_award_id: STRING, verdict: STRING, why: STRING>>
LANGUAGE PYTHON DETERMINISTIC AS $$
"""Which named funder does a text give each grant number to (oxjob #2952, reader-pairing): the clause rule of TagPdfAwards step 5p.

Step 5 offers every number on file for every funder a text names and links any number printed anywhere in it, so a paper naming
NIH and the American Heart Association files NIH's numbers under AHA too. This rule gives a number to the organisation the text
names nearest before it in the same clause, and lets the funders' own records (a record from the funder's own grant feed, or the
funder's tested number format) settle only what the text cannot: one name pinned to several funders, a run of funders followed
by a run of numbers, a number with no funder in its clause. A record made only from other papers' funding notes is never the
reason a number attaches. The rule only keeps: every pair it does not keep goes to one model check (verdict 'judge'), with its
why: the text gives the number to another body ('other_*'), nothing backs an unplaced number ('orphan_unbacked'), or the rules
cannot place it. Blind-1212 (12 Dec) found the rule's own drops right only 66% and 52% of the time, so it never drops by itself
(cos-1211's ruling). No funder lists: the switches in P are the only knobs, each measured on the 11 Dec run and gold v1
(oxjob #2952 GOLD-REPLAY-1211.md).

Pure Python, no dependencies: the same text is the body of the Unity Catalog function openalex.pdf.pair_award_numbers
(PairAwardNumbersFunction publishes it, scripts/build_pair_award_numbers.py writes that notebook) and is imported by the tests.
So it holds no semicolon, not even in a comment: the SQL warehouse's statement splitter cuts a dollar-quoted body at one.
"""
import re, bisect

P = dict(
    semicolon=False,       # a semicolon ends a clause (off: bracketed lists of numbers stay whole, Neon) -- measured both ways
    newline=True,          # a newline (GROBID paragraph or section join) ends a clause
    after=True,            # no funder before the number in its clause: a funder right after it, joined by from/by/of/...
    after_max=80,
    lists=True,            # funders named in a row, then numbers in a row: split by own records/format, else judge
    ambiguous_span=True,   # one name pinned to several funders: split by own records/format, else judge
    lineage_adjacent=True, # a parent/child named right before the paired funder ("DOE Office of Science") keeps it too
    skip_doi_places=True,  # a place inside a DOI or URL is read only when the number has no other place
    unlisted_org=True,     # a body we don't list stands right before the number: judge, not keep (orphans: acronyms too)
    orphan_own=True,       # no funder in the clause: keep under a named funder whose own records or format hold it
    orphan_sole=True,      # ... or under the text's only named funder
    unlisted_between_asks=True,  # a body we don't list stands between the anchor and the number: ask the anchor too (15 Dec reviews)
    issuer_after=True,     # "n was awarded by Y", "n from Y": an issuer named right after the number is asked against the one before
    recipient=True,        # "support to the X (n)": X received the money, so its number is asked
)

ABBR = {'no', 'nos', 'nr', 'n', 'dr', 'prof', 'inc', 'co', 'ltd', 'corp', 'st', 'jr', 'vs', 'al', 'mr', 'ms', 'mrs', 'fig', 'figs',
        'eq', 'ref', 'refs', 'cf', 'grant', 'contr', 'proj', 'univ', 'dept', 'inst', 'natl', 'sci', 'res', 'found', 'assoc', 'soc',
        'agric', 'med', 'tech', 'technol', 'acad', 'min', 'gov', 'govt', 'dev', 'educ', 'admin', 'mgmt', 'comm', 'coop', 'div',
        'lab', 'hosp', 'ctr', 'cent', 'fed', 'nat', 'am', 'int', 'ser', 'vol', 'suppl', 'sect', 'e.g', 'i.e', 'etc', 'approx',
        'resp', 'ca', 'pp', 'p', 'ph.d', 'm.d', 'u.s', 'u.k', 'e.u', 'esp'}
ORG_WORD = r'(?:Foundation|Fund|Funds|Council|Institute|Institutes|Agency|Program|Programme|Ministry|Society|Association|Trust|' \
           r'Academy|University|Universit[a-zé]+|Center|Centre|Initiative|Office|Department|Commission|Bureau|Administration|' \
           r'Organi[sz]ation|Scholars?|Project|Network|Consortium|Alliance|Board|Authority|Government|Region|Province|Fondation|' \
           r'Fondazione|Fundaç[ãa]o|Fundación|Stiftung|Fonds|Laboratory|Hospital|School|College)'
CONNECT_AFTER = re.compile(r'^[\s)\],:\x3b]*(?:\(\s*)?(?:from|by|of|through|via|awarded by|funded by|provided by|supported by|'
                           r'financed by|granted by)\s+(?:the\s+)?$', re.I)
ISSUER_AFTER = re.compile(r'^[\s)\],:]*(?:\(\s*)?(?:(?:(?:which|that)\s+)?(?:was|were|is|are|has been|have been)\s+)?'
                          r'(?:awarded|funded|provided|granted|financed|sponsored|supported|given|issued)\s+by\s+(?:the\s+)?$'
                          r'|^[\s)\],:]*(?:\(\s*)?from\s+(?:the\s+)?$', re.I)
RECIPIENT = re.compile(r'\b(?:support|funding|funds|grants?|awarded|granted|given|provided)\s+(?:\w+\s+){0,2}?to\s+(?:the\s+)?$', re.I)
THROUGH = re.compile(r'^\s*[)\]]?\s*(?:\([^()]{0,40}\)\s*)?,?\s*(?:through|via|under)\s+(?:the\s+|its\s+)?$', re.I)
FUNDED_BY = re.compile(r'^\s*(?:\([^()]{0,40}\)\s*)?,?\s*(?:\b(?:grant|grants|program|programme|project|projects)\b\s*)?'
                       r'(?:which is |that is |was |is )?(?:funded|supported|financed|sponsored)\s+by\s+(?:the\s+)?$', re.I)
GLUE = re.compile(r'^\s*(?:\([^()]{0,25}\)\s*)?(?:,|\x3b|/|&|\band\b|\bas well as\b|,\s*and\b)\s*(?:the\s+)?$', re.I)
STOP_ACRONYMS = {'PI', 'PIS', 'USA', 'US', 'UK', 'DOI', 'NO', 'NOS', 'ID', 'IDS', 'GRANT', 'GRANTS', 'AND', 'OR', 'THE', 'NR',
                 'II', 'III', 'IV', 'VI', 'PHD', 'MD', 'MSC', 'BSC', 'URL', 'HTTP', 'HTTPS', 'WWW', 'ORCID', 'CO', 'TO', 'FOR', 'BY'}


def boundaries(text, p=P):
    """Clause ends. A sentence ends at '.', '!' or '?' (and a closing bracket or quote after it) followed by space and a capital
    letter, unless the word before the '.' is an abbreviation or an initial (with or without a space: "No ." as "No.").
    A semicolon and a newline end one too when switched on. Returns sorted offsets: a clause is [b_i, b_i+1)."""
    b = {0, len(text)}
    for m in re.finditer(r'[.!?][)\]"”’]?(?=\s+[A-Z])', text):
        if text[m.start()] == '.':
            w = re.search(r'([A-Za-z][A-Za-z.]*)\s?$', text[max(0, m.start() - 12):m.start()])
            if w and (w.group(1).lower().rstrip('.') in ABBR or len(w.group(1)) == 1):
                continue
        b.add(m.end())
    if p['semicolon']:
        b.update(m.end() for m in re.finditer(r'\x3b', text))
    if p['newline']:
        b.update(m.end() for m in re.finditer(r'\n', text))
    return sorted(b)


def clause_of(pos, bounds):
    i = bisect.bisect_right(bounds, pos) - 1
    return bounds[i], bounds[min(i + 1, len(bounds) - 1)]


def name_regex(name):
    esc = re.escape(name)
    if re.fullmatch(r'[A-Z0-9.\-\s]+', name) and len(name) <= 10:
        return re.compile(r'(?<!\w)' + esc + r'(?!\w)')
    return re.compile(r'(?i)(?<!\w)' + esc + r'(?!\w)')


def mentions(text, names):
    """Funder mentions: (start, end, frozenset of fids). A span inside a longer span is not a mention of its own, and one span
    matched by names of several funders is one mention of all of them (an ambiguous name)."""
    spans = {}
    for name, fid in names:
        if not name:
            continue
        for m in name_regex(name).finditer(text):
            spans.setdefault((m.start(), m.end()), set()).add(fid)
    keys = list(spans)
    out = []
    for (s, e) in keys:
        if any(o[0] <= s and o[1] >= e and (o[1] - o[0]) > (e - s) for o in keys):
            continue
        out.append((s, e, frozenset(spans[(s, e)])))
    out.sort()
    res = []
    for m in out:   # overlapping (not nested) spans: keep the longer, touching spans ("CNUH" + "Biomedical Research Institute") join
        if res and m[0] >= res[-1][1] and re.fullmatch(r'[ \-]{0,2}', text[res[-1][1]:m[0]]) and not re.search(r'[,\x3b()]', text[res[-1][1]:m[0]]):
            res[-1] = (res[-1][0], m[1], res[-1][2] | m[2])
            continue
        if res and m[0] < res[-1][1]:
            if (m[1] - m[0]) > (res[-1][1] - res[-1][0]):
                res[-1] = m
            continue
        res.append(m)
    return res


def number_places(text, number):
    return [(m.start(), m.end()) for m in re.finditer(r'\b' + re.escape(number) + r'\b', text)]   # step 5's award_match_pattern


def in_doi_or_url(text, s):
    left = text[max(0, s - 60):s]
    return bool(re.search(r'(?:10\.\d{4,9}/\s?[^\s,\x3b()\[\]]*|https?://\S*|www\.\S*|doi\.org\s?/\S*)$', left))


def unlisted_org_between(text, s, anchor_end, spans):
    """an organisation phrase we don't list stands anywhere between the anchor and the number"""
    for m in re.finditer(r'((?:[A-Z][\w\'’.-]+\s+){0,5}' + ORG_WORD + r'(?:\s+(?:of|for|de|du|di|für)\s+(?:the\s+)?(?:[A-Z][\w\'’.-]+\s?){1,4})?)',
                         text[anchor_end:s]):
        a = anchor_end + m.start(1)
        if not any(sp[0] <= a < sp[1] for sp in spans):
            if m.start(1) < 4 and re.fullmatch(r'[\s\'’s,]*', text[anchor_end:a]):
                continue   # a programme named right after the funder is the funder's
            return True
    return False


def relabel_acronym(text, s, lo, spans, need_glue=False):
    """A label we don't list stands right before the number, set apart by a space or a grant word ("and SFARI 206574"), not
    joined to it ("CNS-1740916" is the number's own prefix) and not an author's initials (two letters). need_glue: it must
    also start a new item of a list after lo (", SFARI", "and SFARI"), not label the anchor's own numbers ("NSF (DMR n)")."""
    m = re.search(r'(?<![\w-])([A-Z][A-Za-z&]*[A-Z][A-Za-z&]*)(?:\s+|\s*[(\[]\s*)(?:(?:grant|grants|award|no\.?|nos\.?|number|project)\s*)*$',
                  text[lo:s])
    if not m or len(m.group(1)) < 3 or m.group(1).upper() in STOP_ACRONYMS:
        return False
    a = lo + m.start(1)
    if need_glue and not re.search(r'(?:,|&|\band\b|\bas well as\b)', text[lo:a]):
        return False
    return not any(sp[0] <= a < sp[1] for sp in spans)


def unlisted_org_before(text, s, anchor_end, spans, acronyms=True):
    """An acronym or an organisation name that is not one of our mentions stands right before the number (after the anchor):
    the text may give the number to a body we don't list ("SFARI 206574")."""
    lo = max(anchor_end, s - 90)
    seg = text[lo:s]
    seg2 = re.sub(r'(?i)(?:\b(?:grant|grants|award|awards|contract|contracts|agreement|project|projects|no|nos|nr|n°|number|numbers|'
                  r'ref|reference|file|code|id)\b[\s.:#°]*|[\s,:\x3b#(\[\]–—-])+$', '', seg)
    m = re.search(r'(\b[A-Z][A-Za-z&]*[A-Z][A-Za-z&]*\b)$', seg2)
    if acronyms and m and m.group(1).upper() not in STOP_ACRONYMS and not any(sp[0] <= lo + m.start(1) < sp[1] for sp in spans):
        return True
    m = re.search(r'((?:[A-Z][\w\'’.-]+\s+){0,5}' + ORG_WORD + r'(?:\s+(?:of|for|de|du|di|für)\s+(?:the\s+)?(?:[A-Z][\w\'’.-]+\s?){1,4})?)$',
                  seg2)
    if m and not any(sp[0] <= lo + m.start(1) < sp[1] for sp in spans):
        # a programme named right after the funder, or "under its ...", is the funder's own ("NSFC Major Program (n)",
        # "Ministry of Education, Singapore, under its Academic Research Fund Tier 2 (n)")
        if lo == anchor_end and re.fullmatch(r'[\s\'’s,]*(?:(?:under|through|via) its\s+)?', text[anchor_end:lo + m.start(1)]):
            return False
        return True
    return False


def decide(text, names, cands, rec, p=P):
    bounds = boundaries(text, p)
    spans = mentions(text, names)
    lin = rec.get('lin', set())
    rel = lambda a, b: a == b or (a, b) in lin
    named = {f for sp in spans for f in sp[2]}
    own = lambda f, n: bool(rec.get((f, n), {}).get('own') or rec.get((f, n), {}).get('fits'))
    offered = {}
    for f, n in cands:
        offered.setdefault(n, set()).add(f)
    nums = {n for _, n in cands}
    allp = sorted((s, e, n) for n in nums for s, e in number_places(text, n))
    outer = [x for x in allp if not any(o[0] <= x[0] and o[1] >= x[1] and (o[1] - o[0]) > (x[1] - x[0]) for o in allp)]

    def pick_from(fids, n):
        b = [f for f in fids if own(f, n)]
        return ({b[0]}, 'records') if len(b) == 1 else (set(fids), 'judge')

    res = {}   # number -> [(funders this place gives it to, why, mode)], mode: pair | judge | blocked | orphan
    for n in nums:
        places = number_places(text, n)
        if p['skip_doi_places']:
            places = [x for x in places if not in_doi_or_url(text, x[0])] or places
        for s, e in places:
            c0, c1 = clause_of(s, bounds)
            inside = [sp for sp in spans if sp[0] == s and sp[1] < e]   # the number starts with a funder's name ("ANR-", "VEGA ")
            if inside and not [sp for sp in spans if sp[1] <= s and sp[0] >= c0]:
                res.setdefault(n, []).append(({f for sp in inside for f in sp[2]}, 'in_number', 'pair'))
                continue
            before = [sp for sp in spans if sp[1] <= s and sp[0] >= c0 and not (sp[0] == s)]
            after = [sp for sp in spans if sp[0] >= e and sp[1] <= c1]
            if before:
                last = before[-1]
                between = [x for x in outer if x[0] >= last[1] and x[1] <= s and not (x[0] <= s < x[1])]
                # an unlisted acronym labels this number after the anchor's own numbers ended ("SNSF (n1) and SFARI n2"), or starts a
                # new item of the list ("SNSF and SFARI (n)"), or a body we don't list stands between: checked before lists, records
                # or chains pick a funder ("NIH and NSF, and by the Simons Foundation ... n" is asked even when NSF's records hold n)
                relabel = relabel_acronym(text, s, max(x[1] for x in between), spans) if between else \
                    relabel_acronym(text, s, last[1], spans, need_glue=True)
                if p['unlisted_org'] and (relabel or unlisted_org_before(text, s, last[1], spans, acronyms=False)):
                    res.setdefault(n, []).append((set(last[2]), 'unlisted_org', 'blocked'))
                    continue
                if p['unlisted_org'] and p['unlisted_between_asks'] and unlisted_org_between(text, s, last[1], spans):
                    res.setdefault(n, []).append((set(last[2]), 'nearest_before_unlisted_between', 'blocked'))
                    continue
                if p['lists']:
                    # a list of funders: mentions joined only by list glue (", ", " and ", " & ", "/") with no number of theirs
                    # between them, then the numbers, bracketed or not ("the NIH and the AHA, grants n1 and n2"): split by
                    # own records, else ask. A funder with its own number before the next ("NIH (n1) and AHA (n2)") ends the run.
                    run = [last]
                    for sp in reversed(before[:-1]):
                        if not GLUE.match(text[sp[1]:run[-1][0]]) or any(sp[1] <= x[0] < run[-1][0] for x in outer):
                            break
                        run.append(sp)
                    fids = []
                    for sp in reversed(run):
                        fids += [f for f in sorted(sp[2]) if f not in fids]
                    if len(fids) >= 2:
                        got, how = pick_from(fids, n)
                        res.setdefault(n, []).append((got, 'list_' + how, 'pair' if how == 'records' else 'judge'))
                        continue
                if len(last[2]) > 1 and p['ambiguous_span'] and not all(rel(a, b) for a in last[2] for b in last[2]):
                    # one printed name, several unrelated funders: the one whose own records hold it, else the model
                    got, how = pick_from(sorted(last[2]), n)
                    res.setdefault(n, []).append((got, 'ambiguous_' + how, 'pair' if how == 'records' else 'judge'))
                    continue
                if p['recipient'] and RECIPIENT.search(text[max(c0, last[0] - 60):last[0]]):
                    # "for the financial support to the LAQV/REQUIMTE (n)": the anchor received it, so ask
                    res.setdefault(n, []).append((set(last[2]), 'recipient', 'blocked'))
                    continue
                if p['issuer_after'] and after and len(text[e:after[0][0]]) <= p['after_max'] and ISSUER_AFTER.match(text[e:after[0][0]]) \
                        and not any(rel(a, b) for a in after[0][2] for b in last[2]):
                    # "Funded by the NIH, grant n was awarded by the AHA": two issuers for one number, ask
                    res.setdefault(n, []).append((set(last[2]) | set(after[0][2]), 'issuer_after', 'judge'))
                    continue
                got = set(last[2])
                if p['lineage_adjacent']:
                    k = len(before) - 1
                    while k > 0 and before[k][0] - before[k - 1][1] <= 3 and any(rel(a, b) for a in before[k - 1][2] for b in got):
                        got |= set(before[k - 1][2])
                        k -= 1
                else:
                    got |= {f for sp in before for f in sp[2] if any(rel(f, g) for g in last[2])}
                if len(before) > 1 and THROUGH.match(text[before[-2][1]:last[0]]):
                    # "X through Y (n)": a parent and its programme ("NKFIH through its OTKA grants") share it. Otherwise either
                    # may be the issuer ("support from the Carolina Population Center through NIH grant n", "the NIH through
                    # the University of Michigan (n)"): the one whose own records hold it, else ask
                    if any(rel(a, b) for a in before[-2][2] for b in last[2]):
                        got |= set(before[-2][2])
                    else:
                        g2, how = pick_from(sorted(set(before[-2][2]) | set(last[2])), n)
                        res.setdefault(n, []).append((g2, 'through_' + how, 'pair' if how == 'records' else 'judge'))
                        continue
                # (a) "X funded by Y (n)": the number may be X's (Korea's NRF funded by its ministry) or Y's: ask
                if len(before) > 1 and FUNDED_BY.match(text[before[-2][1]:last[0]]):
                    res.setdefault(n, []).append((got | set(before[-2][2]), 'funded_by_chain', 'judge'))
                    continue
                if p['unlisted_org'] and unlisted_org_between(text, s, last[1], spans):
                    # (unlisted_between_asks off) a body we don't list stands between: the anchor keeps it, others are asked
                    res.setdefault(n, []).append((got, 'nearest_before_unlisted_between', 'pair_soft'))
                    continue
                res.setdefault(n, []).append((got, 'nearest_before', 'pair'))
                continue
            if after and p['after']:
                first = after[0]
                gap = text[e:first[0]]
                if len(gap) <= p['after_max'] and (CONNECT_AFTER.match(gap) or ISSUER_AFTER.match(gap)):
                    res.setdefault(n, []).append((set(first[2]), 'nearest_after', 'pair'))
                    continue
            blocked = p['unlisted_org'] and unlisted_org_before(text, s, c0, spans, acronyms=True)
            res.setdefault(n, []).append((set(), 'orphan_unlisted' if blocked else 'orphan', 'orphan'))

    out = {}
    for fid, n in cands:
        vs = []
        for got, why, mode in res.get(n, [(set(), 'no_place', 'orphan')]):
            mine = any(rel(fid, g) for g in got)
            if mode == 'pair':
                if mine:
                    vs.append(('keep', why))
                elif own(fid, n) and not any(own(g, n) for g in got):
                    vs.append(('judge', 'disagree'))
                else:
                    vs.append(('drop', 'other_' + why))
            elif mode == 'pair_soft':
                vs.append(('keep', why) if mine else ('judge', why))
            elif mode == 'judge':
                vs.append(('judge', why) if mine else ('drop', 'other_' + why))
            elif mode == 'blocked':      # the text gives it to a body the rules can't place (often our funder by a name variant)
                vs.append(('judge', why))
            elif why == 'orphan_unlisted':   # no funder of ours in the clause, and a body we don't list stands before it
                vs.append(('judge', why))
            else:
                pool = sorted(named | offered.get(n, set()))   # the same holders whichever candidate asks
                held = [f for f in pool if rec.get((f, n), {}).get('own')] or [f for f in pool if own(f, n)]
                if p['orphan_own'] and fid in held and all(rel(a, b) for a in held for b in held) and (fid in named or not named):
                    vs.append(('keep', 'orphan_own'))   # one body (or one family) holds it: own records first, then format
                elif p['orphan_own'] and fid in held:   # several hold it, or the holder is not the body the text names
                    vs.append(('judge', 'orphan_own_shared'))
                elif p['orphan_sole'] and named == {fid} and not held:
                    vs.append(('keep', 'orphan_sole'))
                else:
                    vs.append(('drop', 'orphan_unbacked'))
        for want in ('keep', 'judge', 'drop'):   # several places: kept if any keeps, else asked with the likeliest why
            hit = [v for v in vs if v[0] == want]
            if hit:
                out[(fid, n)] = ('judge', hit[0][1]) if want == 'drop' else hit[0]   # the rule never drops: it asks
                break
    return out


def _get(x, key, i):
    if isinstance(x, dict):
        return x.get(key)
    try:
        return x[key]
    except (KeyError, TypeError, IndexError, ValueError):
        return x[i]


def pair_award_numbers(text, anchors, cands, lineage):
    """The function's entry point.
    text     the section text step 5 read (all_sections: GROBID's tag list at its head ends at a newline, so it is a clause
             with no numbers)
    anchors  [(funder_name, funder_id)] every organisation step 3 named in it, funder or not
    cands    [(funder_id, funder_award_id, own, fits, candidate)] every named funder x every candidate number, with the
             funder's own-record and format flags: candidate marks step 5's own candidates, the rest only inform the rule
             (a named funder whose format fits a number it has no record of)
    lineage  [(funder_id, ancestor_id)] lineage pairs among the named funders
    -> [{funder_id, funder_award_id, verdict: keep | drop | judge, why}] one row per candidate"""
    if not text or not cands:
        return []
    rec = {}
    wanted = set()
    for c in cands:
        f, n = _get(c, 'funder_id', 0), _get(c, 'funder_award_id', 1)
        if _get(c, 'candidate', 4):
            wanted.add((f, n))
        d = rec.setdefault((f, n), {})
        d['own'] = bool(d.get('own')) or bool(_get(c, 'own', 2))
        d['fits'] = bool(d.get('fits')) or bool(_get(c, 'fits', 3))
    lin = set()
    for x in lineage or []:
        a, b = _get(x, 'funder_id', 0), _get(x, 'ancestor_id', 1)
        lin.add((a, b))
        lin.add((b, a))
    rec['lin'] = lin
    names = sorted({(_get(a, 'funder_name', 0), _get(a, 'funder_id', 1)) for a in anchors or [] if _get(a, 'funder_name', 0)})
    out = decide(text, names, sorted(wanted), rec)
    return [{'funder_id': f, 'funder_award_id': n, 'verdict': v, 'why': w} for (f, n), (v, w) in sorted(out.items())]

return pair_award_numbers(section_text, anchors, cands, lineage)
$$
