"""A grant DOI names one grant, the funder's own (oxjob #2373, 4 Dec 2026; cos-1203's go, on Kyle's FWF report path).

FWF moved its grants to DOIs (10.55776/P36672), and papers now cite them that way. On 3 Dec, 1,179 FWF records were a grant DOI
written as a number (7,370 paper links), 3 were a bare prefix ('10.55776', 'DOI 10.55776', 'DOI 10': 2,651), and 607 were
OpenAIRE's copies of FWF's own records. Three rules, for every funder, with no per-funder code or list:

1. DOI ROUTE. A mention-only grant (rank 4, a SHELL) whose number holds one grant DOI ('10.55776/p36672', 'grant-doi
   10.55776/p36672') retires into the funder's own record (rank 1) that carries that DOI itself. A number naming several grant
   DOIs stays a shell (the 6 Dec blind: both graders called one such fold wrong). It goes through the shell rule
   (build_awards.py shell_targets): same funder, one target, the date guard, a redirect. Only the funder's own record counts as
   evidence: a grant-DOI record can sit on the wrong grant (Kyle's audit #2927, 4 Dec: errors at every funder he checked).
2. NOT A GRANT NUMBER. A DOI prefix or a fragment of one is never a grant number (BARE). Nor, by oxjob #2952's rules (NOT_A_GRANT,
   7 Dec), is a funder-registry DOI or id with nothing grant-like left ('MCIN/AEI/501100011033'), one cut after its '10'
   ('AEI/10'), or a programme period ('2014-2020', 'FP7/2007-2013', 'FP7/2007'). Their raw observations and paper observations
   are dropped, so a paper keeps its funder and loses the fake grant, and the fake grant goes (GONE, under GONE_FUSE). Where they
   came from (pdf-leg, 4 Dec): the PDF tagger offers every number on file for a funder, and openalex.common.is_usable_award_id
   passed '10.55776', so one junk record matched inside every FWF grant DOI; that function now holds the same rules. A grant's
   own record (ranks 1-3: the funder's data, an aggregator's copy, a grant DOI) is never dropped by #2952's rules: KAKEN's grant
   13039 is a grant even though papers' '13039' is a registry DOI. A bare period ('2014-2020') is not caught yet: some funders
   number grants that way (Cariplo 2008-2015, with a title and an amount), so it waits for a per-funder rule (Neon review, 9 Dec).
   Scope: config
   grant_doi.bare_funders and grant_doi.not_a_grant, each "all" or a list of funder ids, off when absent (for "all": 61,728 links on
   95 grants, 4 Dec; 1,286,341 served links on 8,094 grants, 7 Dec).
3. AGGREGATOR COPY. An aggregator's copy (rank 3: OpenAIRE, Dimensions, ...) carrying a DOI that the funder's own record carries
   retires into it, through registry_twin.doi_twins: the holds, fuse and redirects of shape 2.

Wider rule 1 (oxjob #3124; Kyle, 8 Dec: match on the DOI, not on the funder in the note; card grant-doi-scope-1208, option A
parts 1-2). Config grant_doi.registered: true.
- The DOI decides the grant, whatever funder the paper filed it under. The target is the one grant carrying the DOI in its own
  record (rank 1) or its registration (rank 2: a Crossref grant or DataCite award record). FRQ, JST, HFSP, ACS and others have no
  feed of their own, so their grants are registration-only and old rule 1 never reached them. A paper that filed FRQ's DOI under
  FRQ-SC, FCT's under an FCT research unit, or JGI's under JGI now reaches FRQ's, FCT's or DOE's grant. The paper's own funder
  claim stays where a funder source carries it (funding_links' funder rows read the paper's sources, never the grant); the
  paper also gains the grant's funder. A funder that reached the paper only as the placeholder's own funder (an award row, no
  funder source) follows the link to the grant's funder: on dev check gd3 vs main, 14 such pairs on fold papers.
- Guard, per DOI; a failing DOI leaves its placeholder for tonight, tried again next night (counts gd_route_held_<reason>,
  observations; gd_route_pass, gd_route_pass_lenient and gd_route_pass_despaced):
  SHARED (a): exactly one grant carries the DOI at the best rank that carries it: the funder's own record over a registration
    (the rank rule of registry_twin and award_source_rank). OSTI's 703 numbers shared by two facilities sit on OSTI's own record
    and on one Crossref record holding both DOIs: OSTI's record is the grant, as old rule 1 had it. Two own records, or two
    registrations and no own record, carrying one DOI: held.
  COPY_ONLY: only an aggregator's copy (rank 3) carries the DOI; a copy is no evidence of the grant.
  OTHER_DOI (b): the grant carries no other DOI (a Crossref record keyed on funder + number can hold two grants: 803 on 8 Dec).
    Where the funder's own record carries the DOI (rank 1), a DOI another grant carries at a better rank doesn't count: it is that
    grant's. So an OSTI grant still passes once the Crossref copy holding its DOI and a second grant's folds into it (#2485 K2).
  NO_FUNDER, NOT_REGISTRANT (c): the DOI's registrant names the grant's funder. A registration is the registrant's own statement
    of the funder, read from the registration record itself (its source funder), not from the grant's assigned funder. Where
    registrations of the DOI name a funder, they decide: all of them must name the grant's funder (registrations that disagree
    hold it). Where none does, the funders' reviewed prefix table (number_twins.prefixes) must name the grant's funder as the
    prefix's one owner, every row of the prefix mapped. A grant with no funder (14,672 under 10.82286 on 8 Dec) never passes.
    An EU grant whose registration names another EU funder waits.
  TARGET_MANIFEST: the grant retires tonight by the migration manifest (the fold would chain).
  FUNDER_COUNTRY, per observation: the paper's funder and the grant's funder are in different countries (both known). The
    folds this rule is for stay inside one country (FCT units -> FCT, FRQ sub-funds -> FRQ, JGI -> DOE); across countries the
    grant record's funder is in doubt: Australia's Research Training Program DOI (10.82133/c42f-k220, a DataCite record naming
    no funder; ~2,000 paper links filed under Australian funders) is a grant OpenAlex's name matcher gave to New Jersey's
    Department of Education (11 Dec).
  FUNDER_UNCONFIRMED, per observation: a cross-funder fold needs the grant's funder from a Crossref grant record (the funder
    deposits it, naming itself; CreateCrossrefAwards reads that ROR, though an earlier answer, the prefix table or the name
    matcher can stand in) or the reviewed prefix table's one owner. A DataCite record names no funder of its own for most grants:
    its funder is OpenAlex's reading (CreateDataCiteAwards: a published value, a ROR, or the name matcher), so alone it confirms
    nothing: an Australian paper filing the RTP DOI under "Commonwealth Fund" (US) is held, not folded into New Jersey's grant.
    A same-funder fold needs no more than the guard above.
  The date guard (d) holds a fold like any shell rule retirement (build_awards.date_guard).
- The number is read leniently: Unicode hyphens as '-', an HTML-escaped slash as '/', brackets end a DOI ('[10.47379/LS20065]');
  if the DOI as written is carried by no grant, the DOI with every space taken out is tried ('10.54499/uidb/ 04674/2020').
- RETIREMENT_SAME_FUNDER exempts these pairs (cross_funder_exempt). GD_ROUTE_FUSE stops the night above grant_doi.route_fuse.
Wider rule 2 (part 3). Config grant_doi.fragments: true, in bare_funders' scope. A whole number that, spaces out and any 'doi'
word or doi.org link off, is a bare prefix ('https://doi.org/10.69777') is no grant; nor is a grant DOI cut short: the prefix and
a suffix of 1 to 5 letters and digits that starts a DOI some grant carries and is no grant's DOI ('10.55776/p3715', '10.55776/p',
'10.54499/uidb/'). A grant's own record (ranks 1-3) is never dropped this way. A number with more in it ('uid/04138/2025 (doi:
https://doi.org/10.54499/') is left as it is. The paper keeps its funder.

Off unless config grant_doi; with it absent every statement renders as before, and so does each wider rule without its key.
"""
from stable_award_ids import literal, norm_doi_sql
import award_source_rank

# lower(trim(number)) of a bare prefix or fragment: '10.55776', '10.13039/', 'doi 10.55776', 'doi: 10.37807', 'doi 10',
# 'grant-doi 10.54499'. Not '10.13' or '10.02' (a 4-9 digit prefix is needed without a 'doi' word): those can be real numbers.
# A DOI registrant code never starts with 0, so '10.0030' (Latvian Council of Science) and '10.002946' (Swiss FOPH) are grant
# numbers, not prefixes: both were retired as prefixes on 9 Dec and come back ACTIVE (build_awards state_changes).
BARE = "^((grant[- ]?)?doi[: ]*10([.][1-9][0-9]{3,8})?|(grant[- ]?)?10[.][1-9][0-9]{3,8})/?$"
# The grant DOI inside a number, lower case, trailing punctuation off: 'grant-doi 10.55776/p36672.' -> '10.55776/p36672'. A number
# naming two or more grant DOIs ('10.55776/p36812 and 10.55776/p25703', 45 of 715 on 5 Dec) names no single grant: NULL.
DOI_IN = "'(10[.][0-9]{{4,9}}/[^ ,;]*[^ ,;.)])'"
IN_NUMBER = ("CASE WHEN cardinality(array_distinct(regexp_extract_all(lower({k})," + DOI_IN + ",1)))=1 "
             "THEN regexp_extract(lower({k})," + DOI_IN + ",1) END")

# Rule 2's sub-rules from oxjob #2952 (rules.json v1, 7 Dec), in order: the first true names the one that caught a number.
# Java regex (Spark RLIKE) that Python re reads the same, except \s on Unicode spaces. No quote or semicolon inside (\x27 \x22 \x3B).
NOT_A_GRANT = ('A_registry_doi', 'A_registry_id', 'B_year_span_wrapped', 'B_year_span_glued', 'B_programme_start_year',
               'A_agency_truncated')
# A: a registry DOI or registry id (5011 + 8 digits). Caught when the number, A_STRIP made a space, upper case, A_WORDS taken out,
# leaves no digit or under 4 characters (A_LEFT; A_WORDS leaves only A-Z and 0-9). 13039 is a registry DOI only as one: after
# '.' or '10.' ('MCIN/AEI/10.13039', '.13039/5011...'), before a registry id ('13039/501100011033'), or the whole number. In a
# real number it is not: 23K13039 (JSPS), MC_PC_13039 (MRC), HL-13039, 13039X10, 01/13039-5 (Neon review, 9 Dec), nor before
# a 1000 that starts no 9-digit registry id (01/13039/1000; GPT review, 9 Dec).
A_REGISTRY_DOI = r'(?<![A-Za-z0-9_])(1?0\s*)?[.,]\s*13039(?![0-9])|^\s*13039\s*$|(?<![A-Za-z0-9_])13039\s*[/.,]?\s*(5011|1000[0-9]{5}(?![0-9]))'
A_REGISTRY_ID = r'(?<![0-9])5011[0-9]{8}(?![0-9])'
# A_STRIP takes 13039 only where A_REGISTRY_DOI reads it as one: after '10.' not after a digit ('AEI10.13039' goes, '2020.13039'
# stays), after a '.' at a word's edge, before
# a registry id ('13039/5011...'; glued or after a space, only a whole one: '130395011' stays), or the whole number. So a real number beside a
# registry DOI stays ('10.13039/501100011033, HL-13039'). The id after it goes too. After a '/' or '.': a whole registry id
# (A_ID: 5011 + 8 digits, 1000 + 5) and no more, else one run of digits or at most 12 digits split by spaces or single commas
# ('501 100 011 033', '501,100,011,033'). After only spaces or commas, glued or none: only a whole registry id. So a grant number
# after it stays ('10.13039/501100011033, 123456', '10.13039, 4321', '10.13039/100000001 12 345'; GPT review, 9 Dec).
A_ID = r'(5011[0-9]{8}|1000[0-9]{5})(?![0-9])'
A_STRIP = (r'(?i)((https?://)?(dx\.)?(doi\.org/)?'
           r'((?<![0-9])1?0\s*[.,]\s*13039(?![0-9])|(?<![A-Za-z0-9_])[.,]\s*13039(?![0-9])|^\s*13039\s*$'
           r'|(?<![A-Za-z0-9_])13039(?=\s*[/.,]\s*(5011|1000[0-9]{5}(?![0-9]))|\s*' + A_ID + r'))'
           r'(\s*[/.][\s/.]*(' + A_ID + r'|[0-9]((,|\s+)?[0-9]){0,11}(?![0-9])|[0-9]+)|[\s,]*' + A_ID + r')?)'
           r'|(?<![0-9])5011[0-9]{8}(?![0-9])')
A_WORDS = (r'\b(MCIN|MICINN|MICIN|MICIU|MINECO|MCIU|MEC|MECD|MICIIN|MINCIENCIAS|AEI|FEDER|ERDF|UE|EU|NEXTGENERATIONEU|NEXT|'
           r'GENERATION|PRTR|FSE|ESF|DOI|HTTPS|HTTP|ORG|DX|AND|Y|E|UNION|EUROPEA|EUROPEAN|UNIÓN|FUNDING|FUNDED|BY|GRANT|ISCIII|CDTI|'
           r'FONDOS|FONDO|A|WAY|OF|MAKING|EUROPE|CROSSREF|FUNDER|ID|FUNDREF|REGISTRY)\b|[^A-Z0-9]')
A_LEFT = r'^([A-Z]*|.{0,3})$'
# B: a programme's label and its period, the whole number, y1 < y2 <= y1 + MAX_SPAN. B_WRAPPED the label, separators, a Unicode
# dash or trailing punctuation, years in groups 2 and 5; with no group 5 it is B_programme_start_year ('FP7/2007'). B_GLUED the
# label and two glued years, groups 2 and 4. The label is required: a bare period may be a grant number (see rule 2 above).
MAX_SPAN = 15
B_WRAPPED = (r'(?i)^\s*(FP7|FP|NSRF|FEDER|ERDF|ESF|FSE|POR|PO|ESPA|EEA)[\s/:._-]*((19|20)[0-9]{2})'
             r'(\s*[-‐‑‒–—−/ ]\s*((19|20)[0-9]{2}))?\s*[’‘\x27\x22`.,\x3B:)\]/]*\s*$')
B_GLUED = (r'(?i)^\s*(FP7|FP|NSRF|FEDER|ERDF|ESF|FSE|POR|PO|ESPA|EEA)[\s/:._-]*((19|20)[0-9]{2})((19|20)[0-9]{2})'
           r'\s*[’‘\x27\x22`.,\x3B:)\]/]*\s*$')
# A_agency_truncated: agency words and a bare 10 at the end ('AEI/10', 'MCIN/AEI/10.'), a registry DOI cut after its 10.
A_AGENCY = r'\b(MCIN|MICINN|MICIN|MICIU|MINECO|MCIU|MEC|AEI|FEDER|ERDF|UE|EU|DOI)\b'
A_ENDS_10 = r'(?<![0-9])10\s*[.,/]?\s*$'


def on(c):
    return bool(c.config.get('grant_doi'))


def scope(c, key):
    """config grant_doi.<key>: 'all', a tuple of funder ids, or None (off)."""
    cfg = c.config.get('grant_doi') or {}
    funders = cfg.get(key)
    if not funders:
        return None
    if funders == 'all':
        return 'all'
    return tuple(int(f) for f in funders)


def not_a_grant(k, rule=None):
    """Spark SQL: number k is no grant by sub-rule `rule` of NOT_A_GRANT, or by any of them when rule is None (NULL: not caught).
    IsUsableAwardId.sql holds each sub-rule for k = funder_award_id as a CASE branch, in NOT_A_GRANT's order."""
    def q(rx):   # a regex as a Spark SQL literal
        return "'" + rx.replace('\\', '\\\\') + "'"

    def span(rx, i1, i2):
        y1, y2 = (f"try_cast(regexp_extract({k},{q(rx)},{i}) AS INT)" for i in (i1, i2))
        return f"{k} RLIKE {q(rx)} AND {y2}-{y1} BETWEEN 1 AND {MAX_SPAN}"

    left = f"regexp_replace(upper(regexp_replace({k},{q(A_STRIP)},' ')),{q(A_WORDS)},'') RLIKE {q(A_LEFT)}"
    sql = dict(zip(NOT_A_GRANT, (
        f"{k} RLIKE {q(A_REGISTRY_DOI)} AND {left}",
        f"{k} RLIKE {q(A_REGISTRY_ID)} AND {left}",
        span(B_WRAPPED, 2, 5),
        span(B_GLUED, 2, 4),
        f"{k} RLIKE {q(B_WRAPPED)} AND regexp_extract({k},{q(B_WRAPPED)},5)=''",
        f"{k} RLIKE {q(A_ENDS_10)} AND upper({k}) RLIKE {q(A_AGENCY)} AND regexp_replace(upper({k}),{q(A_WORDS)},'')='10'")))
    return sql[rule] if rule else '(' + ' OR '.join(f'({s})' for s in sql.values()) + ')'


# The shared allowlist (openalex.common.funder_award_id_allowlist), bound as extra input award_id_allowlist: a number on it is never
# dropped by rule 2, as is_usable_award_id checks the allowlist before these rules (Neon review item 7, 8 Dec 2026). One uncorrelated
# scalar subquery, evaluated once; legal inside NOT/OR, where an IN-subquery is not.
ALLOWLIST = 'award_id_allowlist'
ALLOWED = "array_contains(coalesce((SELECT collect_set(lower(trim(funder_award_id))) FROM award_id_allowlist_v),array()),lower(trim({k})))"


def keep_number(c, number, funder, direct=None, cut_short_only=False):
    """Rule 2: AND clauses that drop a bare prefix (bare_funders) and a number #2952's rules call no grant (not_a_grant), or ''.
    With extra input award_id_allowlist, an allowlisted number is kept; so is a grant's own record (direct: SQL true for one) from
    #2952's rules. cut_short_only: the clauses that keep only what cut_short drops and no other rule here does (cut_short on)."""
    clauses = ''
    allow = ALLOWLIST in (c.config.get('extra_inputs') or {})
    # (config scope, drop, a grant's own record kept): never dropped by #2952's rules, as a fragment or as cut short
    rules = {'bare': ('bare_funders', f"lower(trim({number})) RLIKE '{BARE}'", False), 'not_a_grant': ('not_a_grant', not_a_grant(number), True)}
    if fragments(c):
        rules['fragments'] = ('bare_funders', fragment_sql(c, number), True)   # wider rule 2: in bare_funders' scope
    if _key(c, 'cut_short'):
        own = f"array_contains(coalesce((SELECT collect_set(d) FROM {c.r}{OWN_SHORT}),array()),{stem_sql(number)})"
        rules['cut_short'] = ('bare_funders', f"{cut_short_sql(number)} AND NOT {own}", True)
    for rule, (key, drop, keep_direct) in rules.items():
        funders = scope(c, key)
        if funders is None:
            continue
        drop = f"coalesce({drop},false)"
        if funders != 'all':
            drop += f" AND coalesce({funder} IN ({','.join(str(f) for f in funders)}),false)"   # a NULL funder is in no list
        if direct and keep_direct:
            drop += f" AND NOT coalesce({direct},false)"
        if allow:
            drop += " AND NOT " + ALLOWED.format(k=number)
        clauses += f" AND ({drop})" if cut_short_only and rule == 'cut_short' else f" AND NOT ({drop})"
    return clauses


# The paper rows cut_short drops, kept for their funder: the PDF reader's numbers have no funder leg of their own, so on 14 Dec two
# papers would have lost FRQNT with 'https://doi.org/10.69777'. Every one, whatever another module's rule says of it (one_grant.py keeps
# its own table, without these rows), except a row FWF's guide drops (fwf_ids.py: FWF didn't fund it).
CUT_SHORT_CLAIMS = 'gd_cut_short_claims'


def keeps_funder(c):
    """True when cut_short drops numbers tonight, so their papers' funders need keeping."""
    return bool(_key(c, 'cut_short')) and scope(c, 'bare_funders') is not None


def funder_claims(c):
    """funding_links' leg (work_id, funder_id, leg, evidence): a paper that named F with a DOI cut short still says F funded it."""
    return f"\n      UNION ALL SELECT work_id,source_funder_id,source,award_key FROM {c.r}{CUT_SHORT_CLAIMS}" if keeps_funder(c) else ''


def in_number(expr):
    return IN_NUMBER.format(k=expr)


def own_dois(c):
    """Rule 1's targets: (stable_id, funder_id, doi) of every DOI a funder's own record (rank 1) carries, or None when off."""
    if not on(c):
        return None
    r = c.r
    ndoi = norm_doi_sql('b.payload.doi')
    return c.artifact('gd_own_dois', f"""SELECT DISTINCT b.stable_id,e.funder_id,{ndoi} doi FROM {r}bindings b
      JOIN {r}ownership_plan e USING(stable_id) WHERE b.source_rank=1 AND {ndoi} IS NOT NULL AND e.funder_id IS NOT NULL""")


def doi_route(c, shells, resolved=None):
    """Rule 1 as shell_targets' third route: (observation_key, n, target_id), or None when off. A shell's observation proposes the
    one own record of its funder carrying the DOI in its number; two records carrying it propose nothing. With config
    grant_doi.registered, the wider rule above (resolved: the relation the shells CTE reads)."""
    if registered(c):
        return registered_route(c, resolved)
    own = own_dois(c)
    if own is None:
        return None
    return f"""SELECT s.observation_key,count(DISTINCT d.stable_id) n,min(d.stable_id) target_id FROM {shells} s
        JOIN {own} d ON s.funder_id=d.funder_id AND {in_number('s.award_key')}=d.doi GROUP BY s.observation_key"""


def aggregator_sides(c, r, best):
    """Rule 3: doi_twins' extra loser side, a grant whose best observation is an aggregator copy (rank 3) with a DOI, or ''."""
    if not on(c):
        return ''
    ndoi = norm_doi_sql('b.payload.doi')
    return f"""
      UNION SELECT DISTINCT 'L' side,b.stable_id,{ndoi} doi FROM {r}bindings b JOIN {best} x USING(stable_id)
        WHERE b.source_rank=3 AND x.best=3 AND {ndoi} IS NOT NULL"""


# ---- wider rule 1 (config grant_doi.registered) and wider rule 2 (config grant_doi.fragments), oxjob #3124 ----

HYPHENS = '\u2010\u2011\u2012\u2013\u2014\u2212'   # Unicode hyphens and dashes papers write inside DOIs ('10.46540/4260\u201000050B')
INVISIBLE = '\u200b\u200c\u200d\u2060\ufeff\u202a\u202b\u202c\u202d\u202e\u00ad'   # zero-width and direction marks, soft hyphen: taken out
ESCAPES = r"&#x?[0-9a-f]+\\x3B|&[a-z]+\\x3B|%[0-9a-f]{2}|\\\\(u[0-9a-f]{4}|[nrt])"   # a character spelled out: '&#47;', '&nbsp;', '%2f' and the like
WORDS = "^(grant-?)?((doi[:#]?)?(https?://)?(dx[.])?doi[.]org/|doi[:#]?)?"   # what may precede a whole number's DOI once spaces are out
FRAGMENT_SHAPE = "^10[.][1-9][0-9]{3,8}/[a-z0-9._/-]{1,15}$"
ROUTE_FUSE = 10000   # a bug, not a size limit: about 3,300 placeholders resolve on the first night (8 Dec sizes)
ROUTE_HOLDS = ('SHARED', 'COPY_ONLY', 'OTHER_DOI', 'NO_FUNDER', 'NOT_REGISTRANT', 'TARGET_MANIFEST', 'FUNDER_COUNTRY',
               'FUNDER_UNCONFIRMED')
CROSSREF = 'crossref_work'   # a Crossref grant record's provenance (award_source_rank.GRANT_DOI): the one rank-2 record that states a funder


def _key(c, name):
    return on(c) and bool((c.config.get('grant_doi') or {}).get(name))


def registered(c):
    return _key(c, 'registered')


def fragments(c):
    return _key(c, 'fragments')


def lenient(k, despace=False):
    """lower(k) read leniently: Unicode hyphens as '-', Unicode spaces as ' ', invisible characters out, characters spelled out as
    themselves where a DOI has them ('\\u2010', '&#8211;', '%2f', also escaped twice) and as a space elsewhere, brackets as commas (a DOI
    ends there); with despace, every space out too."""
    x = f"translate(lower({k}),'{HYPHENS}{INVISIBLE}','{'-' * len(HYPHENS)}')"
    for a, b in (('&amp;', '&'), ('%25', '%'), ('&#x5c;', '\\\\'), ('&#92;', '\\\\'), ('%5c', '\\\\')):   # escaped twice
        x = f"replace({x},'{a}','{b}')"
    x = (f"regexp_replace({x},'\\\\\\\\u(201[0-5]|2212|002d)|&#x0*(201[0-5]|2212|2d)\\\\x3B|&#0*(820[89]|821[0-3]|8722|45)\\\\x3B|&(hyphen|[nm]dash|minus)\\\\x3B|%2d|%e2%80%9[0-5]','-')")
    x = f"regexp_replace({x},'&#(x2f|47)\\\\x3B|%2f|\\\\\\\\(u002f|/)','/')"
    x = f"translate(regexp_replace({x},'{ESCAPES}|\\\\p{{Z}}',' '),'[]\\\\',',,')"   # \\s and ' ' miss U+00A0
    return f"regexp_replace({x},'\\\\s+','')" if despace else x


def loose(expr):
    """Number expr as letters, digits and dots, every run of anything else a '|': spaces of any kind, brackets, slashes, and escapes
    spelled out ('&#47;', '&nbsp;', '%2f', '\\u202f', '\\n'). Full-width digits and other dots become plain ones first."""
    x = f"regexp_replace(translate(lower({expr}),'０１２３４５６７８９．․。·','0123456789....'),'&#(x2e|0*46)\\\\x3B?|%2e|\\\\\\\\u002e','.')"
    x = f"regexp_replace({x},'{ESCAPES}','|')"
    return f"regexp_replace({x},'[^0-9a-z.]+','|')"


def loose_starts(expr):
    """How many DOI prefixes ('10.' and four digits) number expr holds, whatever stands between their characters (loose) or before
    them ('2010.55776'), with or without a slash after. Only a guard: it never says what a DOI is. Four digits exactly, so one prefix
    can't run on into the next; the first is 1-9, so FAPERJ's 'e-26/010.000983/2019' is none."""
    return f"cardinality(regexp_extract_all({loose(expr)},'1[|]*0[|]*[.][|]*[1-9]([|]*[0-9]){{3}}',0))"


def registrant_starts(expr, one):
    """How many times number expr holds the prefix of DOI one, whole or damaged: its registrant number after a dot, a '10' or a 'doi.org/'. Not in a
    longer number ('369777 https://doi.org/10.69777/369777' holds it once)."""
    return f"cardinality(regexp_extract_all(replace({loose(expr)},'|',''),concat('([.]|10|org)',regexp_extract({one},'^10[.]([0-9]+)/',1)),0))"


def bare(expr):
    """Text expr as lower-case letters and digits only: '10.55776/coe1' gives '1055776coe1'."""
    return f"regexp_replace({expr},'[^0-9a-z]+','')"


def doi_rest(k, one):
    """What follows DOI one in number k, bare: '10.55776/COE1 2 (COE12)' gives '2coe12' (gd_split_dois)."""
    return bare(f"substr({k},instr({k},{one})+length({one}))")


def doi_starts(expr):
    """How many DOIs number expr starts, spaces allowed anywhere in the prefix ('10 . 55776/', '1 0.37807/', '10.55 776/'). A start
    must not follow a digit ('2010.2166/' inside a suffix is not one); a prefix embedded right after another's '/' is consumed
    with it, so OSTI's '10.46936/10.25585/60008299' counts one (matches don't overlap)."""
    return f"cardinality(regexp_extract_all({lenient(expr)},'(^|[^0-9])1\\\\s*0\\\\s*[.]\\\\s*[1-9]\\\\s*([0-9]\\\\s*){{3,8}}/',0))"


def in_number_lenient(expr, despace=False):
    """The one DOI in number expr read leniently, or NULL. A fold is permanent, so a number that could name two grant DOIs names none:
    - doi_starts counts those set apart ('10 . 55776/P1; 10.55776/P2', though only the second reads as a DOI);
    - every prefix the number holds must lie inside the DOI read (loose_starts): '2010.55776/P1; 10.55776/ P2' holds two, the DOI read
      one; so does '10.55776/P1 2, 10.55776/P1 4', read as P1 twice;
    - its prefix stands nowhere else, damaged ones included (registrant_starts: '10.55776/TCS128 and 0.55776/T1157', a real deposit).
    With despace, the DOI with the spaces out (taking them out of two DOIs would glue them into one). A second grant named by its number
    alone isn't seen ('10.54499/JPND/0001/2022; JPND/0002/2022'): the fold goes to a grant the paper names, the other gets no link."""
    k = lenient(expr, despace)
    one = IN_NUMBER.format(k=k).replace(f"lower({k})", k)
    return (f"CASE WHEN {doi_starts(expr)}<=1 AND {loose_starts(expr)}={loose_starts(one)} "
            f"AND {registrant_starts(expr, one)}={registrant_starts(one, one)} THEN {one} END")


def whole_sql(k):
    """A whole number as a DOI-like string: read leniently, spaces out, a leading 'grant', 'doi' word or doi.org link off."""
    return f"regexp_replace({lenient(k, True)},'{WORDS}','')"


def fragment_key(k):
    """The join key of number k against gd_fragments: its whole form when it could be one (has a '.'), else NULL."""
    return f"CASE WHEN instr({k},'.')>0 THEN {whole_sql(k)} END"


def fragment_join(c, k, r=None):
    """Wider rule 2's lookup, for the caller's FROM: gdf.f is set when number k is a grant DOI cut short. A hash join: an array
    lookup would scan every fragment for every row. Empty unless config grant_doi.fragments."""
    return f" LEFT JOIN {r or c.r}gd_fragments gdf ON gdf.f={fragment_key(k)}" if fragments(c) else ''


def stem_sql(k):
    """whole_sql without its trailing slashes, dots and other punctuation: the form cut_short judges."""
    return f"regexp_replace({whole_sql(k)},'[/.,:)\\\\x3B]+$','')"


def cut_short_sql(k):
    """#3124 follow-up 2: number k is a bare prefix in any dress or a DOI cut short by its shape alone, a suffix of 1 to 4
    characters with no digit ('10.55776/p', '10.55776/coe', '10.54499/la/p/', 'https://doi.org/10.55776'). No grant DOI is that
    short and digitless (a DataCite suffix is 8 characters); the four-digit stems ('10.55776/p3504') stay."""
    return (f"(instr({k},'.')>0 AND {stem_sql(k)} "
            "RLIKE '^10[.][1-9][0-9]{3,8}(/[^0-9]{1,4})?$')")


def fragment_sql(c, k):
    """Wider rule 2: number k is a bare prefix in any dress, or a grant DOI cut short (matched by fragment_join)."""
    return f"(instr({k},'.')>0 AND {whole_sql(k)} RLIKE '^10[.][1-9][0-9]{{3,8}}/?$' OR gdf.f IS NOT NULL)"


# Every identifier of cut_short's shape, past its prefix, that a grant's own record or registration (ranks 1-2) carries as its number
# or DOI: a paper naming it names that grant (Kyle, 17 Nov: never drop a number we can confirm is a real grant's). Empty on 14 Dec:
# none of the 8.9M records has one. An aggregator's copy is no evidence: it may copy the very fragment.
OWN_SHORT = 'gd_own_short'


def own_short(c, owner_joins='', not_own=None):
    """owner_joins, not_own: award_source_rank.owner_join_sql's, as raw_observations ranks: a source's row for another funder is a copy."""
    c.artifact(OWN_SHORT, f"""SELECT DISTINCT {stem_sql('t.k')} d FROM (SELECT x.funder_award_id,x.doi FROM raw_v x{owner_joins} WHERE {award_source_rank.rank_sql('x', not_own)} IN (1,2)) o
      LATERAL VIEW explode(array(o.funder_award_id,o.doi)) t AS k WHERE {cut_short_sql('t.k')} AND instr({stem_sql('t.k')},'/')>0""")
    c.count(OWN_SHORT, c.r + OWN_SHORT)


def prepare_fragments(c, owner_joins='', not_own=None):
    """gd_fragments: every start of a DOI some grant's own record, registration or copy carries (raw_v, ranks 1-3), cut after
    1 to 5 letters and digits of its suffix, that is no grant's DOI itself. Built before raw_observations (rule 2 joins it there and
    in work_awards, fragment_join). No-op unless config grant_doi.fragments. With cut_short, its own lookup too (OWN_SHORT)."""
    if _key(c, 'cut_short'):
        own_short(c, owner_joins, not_own)
    if not fragments(c):
        return None
    ndoi = norm_doi_sql('x.doi')
    sfx = "substr(t.f,length(regexp_extract(t.f,'^(10[.][0-9]+/)',1))+1)"
    return c.artifact('gd_fragments', f"""WITH h AS (SELECT DISTINCT {ndoi} d FROM raw_v x WHERE {award_source_rank.is_direct_sql('x')} AND {ndoi} IS NOT NULL),
      s AS (SELECT d,length(regexp_extract(d,'^(10[.][0-9]+/)',1)) p FROM h WHERE d RLIKE '^10[.][0-9]+/'),
      t AS (SELECT DISTINCT substr(s.d,1,s.p+e.i) f FROM s LATERAL VIEW explode(sequence(1,least(length(s.d)-s.p-1,15))) e AS i
        WHERE length(s.d)-s.p>1)
      SELECT t.f FROM t LEFT ANTI JOIN h ON h.d=t.f
      WHERE length(regexp_replace({sfx},'[^a-z0-9]','')) BETWEEN 1 AND 5 AND t.f RLIKE '{FRAGMENT_SHAPE}'""")


def route_targets(c):
    """gd_targets: per DOI a grant carries in a direct record (ranks 1-3), the grant at the best rank carrying it (the funder's own
    record, else its registration, else an aggregator's copy; min id) and why the guard holds it, or NULL when it passes.
    gd_carriers: (stable_id, doi, source_rank); gd_best: (doi, best, carriers, target_id)."""
    r = c.r
    ndoi = norm_doi_sql('b.payload.doi')
    # registrant: the funder a registration (rank 2) names itself, from its own record, not the grant's assigned funder;
    # stated: a registration whose funder is the registrant's statement, not OpenAlex's reading (a DataCite record's is ours)
    c.artifact('gd_carriers', f"""SELECT DISTINCT b.stable_id,{ndoi} doi,b.source_rank,
        CASE WHEN b.source_rank=2 THEN coalesce(f.canonical_funder_id,b.source_funder_id) END registrant,
        b.source_rank=2 AND coalesce(b.payload.provenance='{CROSSREF}',false) stated FROM {r}bindings b
      LEFT JOIN {r}funder_canon f ON f.funder_id=b.source_funder_id
      WHERE b.source_rank<{award_source_rank.LOWEST} AND {ndoi} IS NOT NULL""")
    c.artifact('gd_best', f"""WITH best AS (SELECT doi,min(source_rank) best FROM {r}gd_carriers GROUP BY doi)
      SELECT x.doi,b.best,count(DISTINCT x.stable_id) carriers,min(x.stable_id) target_id FROM {r}gd_carriers x
      JOIN best b ON b.doi=x.doi AND b.best=x.source_rank GROUP BY x.doi,b.best""")
    prefixes = (c.config.get('number_twins') or {}).get('prefixes')
    owner_join, owner_ok = '', 'false'
    if prefixes:
        c.bind('gd_grant_doi_prefixes', prefixes)
        c.artifact('gd_prefix_owners', f"""SELECT p.prefix,max(f.canonical_funder_id) owner FROM gd_grant_doi_prefixes_v p
          LEFT JOIN {r}funder_canon f ON f.funder_id=p.funder_id GROUP BY p.prefix
          HAVING count(DISTINCT f.canonical_funder_id)=1 AND count(f.canonical_funder_id)=count(*)""")   # every row mapped, one owner
        owner_join = f" LEFT JOIN {r}gd_prefix_owners po ON po.prefix=regexp_extract(t.doi,'^(10[.][0-9]+)/',1)"
        owner_ok = 'coalesce(po.owner=t.funder_id,false)'
    manifest = c.has_extra('migration_manifest')
    in_manifest = " WHEN m.loser_id IS NOT NULL THEN 'TARGET_MANIFEST'" if manifest else ''
    manifest_join = " LEFT JOIN (SELECT DISTINCT loser_id FROM migration_manifest_v) m ON m.loser_id=t.target_id" if manifest else ''
    # each join reads t and one relation only (build_awards op21)
    return c.artifact('gd_targets', f"""WITH dois AS (SELECT c.stable_id,count(DISTINCT c.doi) n,count(DISTINCT CASE WHEN c.source_rank=b.best THEN c.doi END) n_best
          FROM {r}gd_carriers c JOIN {r}gd_best b ON b.doi=c.doi GROUP BY c.stable_id),
        reg AS (SELECT doi,count(DISTINCT registrant) n,max(registrant) registrant,bool_or(stated) stated FROM {r}gd_carriers
          WHERE source_rank=2 AND registrant IS NOT NULL GROUP BY doi),
        t AS (SELECT d.*,o.funder_id FROM {r}gd_best d LEFT JOIN {r}ownership_plan o ON o.stable_id=d.target_id)
      SELECT t.doi,t.target_id,t.funder_id,t.best,coalesce(g.stated,false) OR {owner_ok} confirmed,
        CASE WHEN t.best=3 THEN 'COPY_ONLY' WHEN t.carriers<>1 THEN 'SHARED' WHEN CASE WHEN t.best=1 THEN n.n_best ELSE n.n END<>1 THEN 'OTHER_DOI'
          WHEN t.funder_id IS NULL THEN 'NO_FUNDER'
          WHEN g.doi IS NOT NULL AND NOT (g.n=1 AND g.registrant=t.funder_id) THEN 'NOT_REGISTRANT'
          WHEN g.doi IS NULL AND NOT {owner_ok} THEN 'NOT_REGISTRANT'{in_manifest} END hold
      FROM t JOIN dois n ON n.stable_id=t.target_id LEFT JOIN reg g ON g.doi=t.doi{owner_join}{manifest_join}""")


def registered_route(c, resolved):
    """Wider rule 1 as shell_targets' DOI route: (observation_key, n, target_id) for every paper-side observation whose number
    names a DOI the guard passes; resolved: the observations relation the shell rule reads."""
    r = c.r
    targets = route_targets(c)
    c.artifact('gd_shell_dois', f"""SELECT observation_key,funder_id,{in_number('award_key')} strict,{in_number_lenient('award_key')} doi,{in_number_lenient('award_key', True)} doi_ns,
        {doi_rest(lenient('award_key'), in_number_lenient('award_key'))} rest,
        {doi_rest(lenient('award_key', True), in_number_lenient('award_key', True))} rest_ns,
        award_key RLIKE '[&%\\\\\\\\]' OR regexp_replace(award_key,'[ -~]+','') RLIKE '\\\\p{{N}}' escaped
      FROM {resolved} WHERE NOT is_direct AND {lenient('award_key', True)} RLIKE '10[.][0-9]{{4,9}}/'
        AND stable_id IN (SELECT stable_id FROM {r}ownership_plan WHERE entity_kind='SHELL')""")
    # a DOI split by a space: the number reads as one grant, as written or with the spaces out, but what follows holds the rest of a longer DOI of another, by letters and
    # digits only: right after it, or anywhere if the rest has 5 or more ('10.55776/COE1 2. (COE12)', '10.54499/2023.16007.ICDT -LISBOA2030FEDER.VRE').
    # It could be either, so it names none. Nor does it if any character is spelled out, or a digit isn't plain: no decoding knows every way
    # ('10.55776/COE1%26%238203%3B2'). Only for a DOI that starts a longer one (638 of 273,567 on 16 Dec)
    c.artifact('gd_longer_dois', f"""SELECT DISTINCT a.doi,substr({bare('l.doi')},length({bare('a.doi')})+1) rest
      FROM (SELECT doi,target_id,explode(sequence(instr(doi,'/')+1,length(doi)-1)) i FROM {targets} WHERE length(doi)>instr(doi,'/')+1) l
      JOIN {targets} a ON a.doi=substr(l.doi,1,l.i) AND a.target_id<>l.target_id""")
    c.artifact('gd_split_dois', f"""SELECT DISTINCT s.observation_key
      FROM (SELECT observation_key,escaped,doi,rest FROM {r}gd_shell_dois UNION ALL SELECT observation_key,escaped,doi_ns,rest_ns FROM {r}gd_shell_dois) s
      JOIN {r}gd_longer_dois l ON l.doi=s.doi
      WHERE s.escaped OR startswith(s.rest,l.rest) OR (length(l.rest)>=5 AND instr(s.rest,l.rest)>0)""")
    # repair: how the DOI was read when not as written, LENIENT (hyphens, escapes, brackets) or DESPACED (spaces out); counted,
    # and each graded on its own
    # x.funder_id: the paper's funder, canonical. country_held: FUNDER_COUNTRY, a cross-funder match whose two funders are in
    # different countries (both known); unconfirmed_held: FUNDER_UNCONFIRMED, a cross-funder fold (or the paper's funder unknown)
    # into a grant whose funder neither a Crossref grant record nor the prefix table gives
    c.artifact('gd_route_dois', f"""SELECT x.observation_key,x.doi,x.repair IS NOT NULL repaired,x.repair,
        coalesce(x.funder_id<>t.funder_id AND fo.country_code<>ft.country_code,false) country_held,
        coalesce((x.funder_id IS NULL OR x.funder_id<>t.funder_id) AND NOT t.confirmed,false) unconfirmed_held
      FROM (
        SELECT observation_key,funder_id,doi,CASE WHEN doi IS NULL OR coalesce(doi=strict,false) THEN NULL
          WHEN coalesce(doi=lenient,false) THEN 'LENIENT' ELSE 'DESPACED' END repair FROM (
        SELECT s.observation_key,coalesce(fc.canonical_funder_id,s.funder_id) funder_id,s.strict,s.doi lenient,
          CASE WHEN z.observation_key IS NOT NULL THEN NULL WHEN a.doi IS NOT NULL THEN s.doi ELSE s.doi_ns END doi
        FROM {r}gd_shell_dois s LEFT JOIN {targets} a ON a.doi=s.doi LEFT JOIN {r}gd_split_dois z ON z.observation_key=s.observation_key LEFT JOIN {r}funder_canon fc ON fc.funder_id=s.funder_id)) x
      LEFT JOIN {targets} t ON t.doi=x.doi LEFT JOIN funders_v fo ON fo.funder_id=x.funder_id LEFT JOIN funders_v ft ON ft.funder_id=t.funder_id""")
    for k in ['held_' + h.lower() for h in ROUTE_HOLDS] + ['pass', 'pass_lenient', 'pass_despaced']:
        c.counts['gd_route_' + k] = 0
    # observations, before a number match takes precedence (shell_targets): not the placeholders finally held
    for row in c.sql(f"""SELECT coalesce(t.hold,CASE WHEN x.country_held THEN 'FUNDER_COUNTRY'
          WHEN x.unconfirmed_held THEN 'FUNDER_UNCONFIRMED' END,'PASS') hold,count(DISTINCT x.observation_key) n,
          count(DISTINCT CASE WHEN x.repair='LENIENT' THEN x.observation_key END) lenient,
          count(DISTINCT CASE WHEN x.repair='DESPACED' THEN x.observation_key END) despaced
        FROM {r}gd_route_dois x JOIN {targets} t ON t.doi=x.doi GROUP BY 1""").collect():
        if row.hold == 'PASS':
            c.counts.update(gd_route_pass=int(row.n), gd_route_pass_lenient=int(row.lenient), gd_route_pass_despaced=int(row.despaced))
        else:
            c.counts['gd_route_held_' + row.hold.lower()] = int(row.n)
    return f"""SELECT x.observation_key,count(DISTINCT t.target_id) n,min(t.target_id) target_id FROM {r}gd_route_dois x
        JOIN {targets} t ON t.doi=x.doi AND t.hold IS NULL WHERE NOT x.country_held AND NOT x.unconfirmed_held GROUP BY x.observation_key"""


def route_pairs(c):
    """After the date guard: the shell rule's retirements tonight that the DOI route proposed (no number match came first), for
    RETIREMENT_SAME_FUNDER's exemption, the fuse and the undo: a shell every observation of which proposes the one target, and
    not date-held, so a pair the rule won't make is never in it. None unless config grant_doi.registered."""
    if not registered(c):
        return None
    r = c.r
    pairs = c.artifact('gd_route_pairs', f"""SELECT DISTINCT p.old_id,p.canonical_id FROM {r}retirements_rule p
      WHERE EXISTS (SELECT 1 FROM {r}shell_targets s WHERE s.shell_id=p.old_id AND s.proposed_target=p.canonical_id
        AND s.generic_targets=0 AND s.sharp_targets=0 AND s.doi_targets=1)""")
    c.count('gd_route_pairs', pairs)
    fuse = int((c.config.get('grant_doi') or {}).get('route_fuse', ROUTE_FUSE))
    c.zero('GD_ROUTE_FUSE', f"SELECT count(*) n FROM {pairs} HAVING n>{fuse}")
    return pairs


def cross_funder_exempt(c, alias):
    """RETIREMENT_SAME_FUNDER's exemption for a DOI-route fold into another funder's grant: the guard checked the grant's funder
    against the DOI's registrant. Empty unless config grant_doi.registered."""
    if not registered(c):
        return ''
    return f" AND NOT EXISTS (SELECT 1 FROM {c.r}gd_route_pairs n WHERE n.old_id={alias}.old_id AND n.canonical_id={alias}.canonical_id)"


MENTIONS = 'grant_doi_mentions'   # extra input: openalex.pdf.grant_doi_mentions, the DOIs of our grants that papers' texts cite
CITED_FUSE = 50000   # a bug, not a size limit: pairs no number gives, about 8,000 with the PDF backlog, then about 40 a night


def cited_rows(c):
    """#3124 part 4, for work_awards.run's work_matches: a paper whose PDF text cites a grant's own DOI (TagPdfAwardsIncremental step
    5e) links to the grant carrying it, under the folds' per-DOI holds, and only where the registration or the prefix table confirms
    the grant's funder: the text need not name one. A grant a manifest retires tonight is followed to its target (TARGET_MANIFEST only
    stops folds into it). The rows join work_matches, so every reader of tonight's matches sees them. They are in no observation
    table, so they make no placeholder and propose no fold. '' without the input or grant_doi.registered."""
    if not (registered(c) and c.has_extra(MENTIONS)):
        return ''
    r = c.r
    c.artifact('gd_cited', f"""SELECT DISTINCT m.work_id,m.doi,t.funder_id,x.stable_id,CASE WHEN t.doi IS NULL THEN 'NO_GRANT'
          WHEN t.hold<>'TARGET_MANIFEST' THEN t.hold WHEN NOT t.confirmed THEN 'FUNDER_UNCONFIRMED' WHEN x.stable_id IS NULL THEN 'NOT_ACTIVE' END hold
      FROM {MENTIONS}_v m LEFT JOIN {r}gd_targets t ON t.doi=m.doi LEFT JOIN {r}resolve_candidate x ON x.owner_id=t.target_id AND x.status='ACTIVE'
      LEFT ANTI JOIN {r}crossref_test_works w ON w.work_id=m.work_id WHERE m.work_id IS NOT NULL AND NOT m.held""")
    for row in c.sql(f"SELECT coalesce(hold,'PASS') hold,count(*) pairs FROM {r}gd_cited GROUP BY 1").collect():
        c.counts['gd_cited_' + ('pass' if row.hold == 'PASS' else 'held_' + row.hold.lower())] = int(row.pairs)
    return f"""
      UNION ALL SELECT '{MENTIONS}',work_id,CAST(NULL AS BIGINT),doi,false,false,funder_id,CAST(NULL AS STRING),CAST(NULL AS STRING),stable_id,'d',CAST(NULL AS INT),0,0
      FROM {r}gd_cited WHERE hold IS NULL"""


def cited_fuse(c):
    """After work_matches: stops a night whose cited DOIs add too many pairs. Most are on papers whose number links the grant already."""
    if not (registered(c) and c.has_extra(MENTIONS)):
        return
    m = f'{c.r}work_matches'
    adds = f"""(SELECT DISTINCT d.work_id,d.stable_id FROM {m} d LEFT ANTI JOIN {m} n
      ON n.source<>'{MENTIONS}' AND n.work_id=d.work_id AND n.stable_id=d.stable_id WHERE d.source='{MENTIONS}') x"""
    c.count('gd_cited_adds', adds)
    c.zero('GD_CITED_FUSE', f"SELECT count(*) n FROM {adds} HAVING n>{CITED_FUSE}")
