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

Off unless config grant_doi; with it absent every statement renders as before.
"""
from stable_award_ids import norm_doi_sql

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
ALLOWED = "array_contains(coalesce((SELECT collect_set(funder_award_id) FROM award_id_allowlist_v),array()),trim({k}))"


def keep_number(c, number, funder, direct=None):
    """Rule 2: AND clauses that drop a bare prefix (bare_funders) and a number #2952's rules call no grant (not_a_grant), or ''.
    With extra input award_id_allowlist, an allowlisted number is kept; so is a grant's own record (direct: SQL true for one) from
    #2952's rules."""
    clauses = ''
    allow = ALLOWLIST in (c.config.get('extra_inputs') or {})
    for key, drop in (('bare_funders', f"lower(trim({number})) RLIKE '{BARE}'"), ('not_a_grant', not_a_grant(number))):
        funders = scope(c, key)
        if funders is None:
            continue
        drop = f"coalesce({drop},false)"
        if funders != 'all':
            drop += f" AND coalesce({funder} IN ({','.join(str(f) for f in funders)}),false)"   # a NULL funder is in no list
        if direct and key == 'not_a_grant':
            drop += f" AND NOT coalesce({direct},false)"
        if allow:
            drop += " AND NOT " + ALLOWED.format(k=number)
        clauses += f" AND NOT ({drop})"
    return clauses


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


def doi_route(c, shells):
    """Rule 1 as shell_targets' third route: (observation_key, n, target_id), or None when off. A shell's observation proposes the
    one own record of its funder carrying the DOI in its number; two records carrying it propose nothing."""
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
