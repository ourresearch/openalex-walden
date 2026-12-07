"""A grant DOI names one grant, the funder's own (oxjob #2373, 4 Dec 2026; cos-1203's go, on Kyle's FWF report path).

FWF moved its grants to DOIs (10.55776/P36672), and papers now cite them that way. On 3 Dec, 1,179 FWF records were a grant DOI
written as a number (7,370 paper links), 3 were a bare prefix ('10.55776', 'DOI 10.55776', 'DOI 10': 2,651), and 607 were
OpenAIRE's copies of FWF's own records. Three rules, for every funder, with no per-funder code or list:

1. DOI ROUTE. A mention-only grant (rank 4, a SHELL) whose number holds one grant DOI ('10.55776/p36672', 'grant-doi
   10.55776/p36672') retires into the funder's own record (rank 1) that carries that DOI itself. A number naming several grant
   DOIs stays a shell (the 6 Dec blind: both graders called one such fold wrong). It goes through the shell rule
   (build_awards.py shell_targets): same funder, one target, the date guard, a redirect. Only the funder's own record counts as
   evidence: a grant-DOI record can sit on the wrong grant (Kyle's audit #2927, 4 Dec: errors at every funder he checked).
2. NO BARE PREFIX. A DOI prefix or a fragment of one is never a grant number. Its raw observations and its paper observations are
   dropped, so a paper keeps its funder and loses the fake grant, and the fake grant goes (GONE, under GONE_FUSE). Where they came
   from (pdf-leg, 4 Dec): the PDF tagger offers every number on file for a funder, and openalex.common.is_usable_award_id passed
   '10.55776', so one junk record matched inside every FWF grant DOI. Scope: config grant_doi.bare_funders, "all" or a list of
   funder ids (61,728 links on 95 grants for "all", 4 Dec: over the 10K line, so Rohan decides).
3. AGGREGATOR COPY. An aggregator's copy (rank 3: OpenAIRE, Dimensions, ...) carrying a DOI that the funder's own record carries
   retires into it, through registry_twin.doi_twins: the holds, fuse and redirects of shape 2.

Off unless config grant_doi; with it absent every statement renders as before.
"""
from stable_award_ids import norm_doi_sql

# lower(trim(number)) of a bare prefix or fragment: '10.55776', '10.13039/', 'doi 10.55776', 'doi: 10.37807', 'doi 10',
# 'grant-doi 10.54499'. Not '10.13' or '10.02' (a 4-9 digit prefix is needed without a 'doi' word): those can be real numbers.
BARE = "^((grant[- ]?)?doi[: ]*10([.][0-9]{4,9})?|(grant[- ]?)?10[.][0-9]{4,9})/?$"
# The grant DOI inside a number, lower case, trailing punctuation off: 'grant-doi 10.55776/p36672.' -> '10.55776/p36672'. A number
# naming two or more grant DOIs ('10.55776/p36812 and 10.55776/p25703', 45 of 715 on 5 Dec) names no single grant: NULL.
DOI_IN = "'(10[.][0-9]{{4,9}}/[^ ,;]*[^ ,;.)])'"
IN_NUMBER = ("CASE WHEN cardinality(array_distinct(regexp_extract_all(lower({k})," + DOI_IN + ",1)))=1 "
             "THEN regexp_extract(lower({k})," + DOI_IN + ",1) END")


def on(c):
    return bool(c.config.get('grant_doi'))


def bare_scope(c):
    """'all', a tuple of funder ids, or None (rule 2 off)."""
    cfg = c.config.get('grant_doi') or {}
    scope = cfg.get('bare_funders')
    if not scope:
        return None
    if scope == 'all':
        return 'all'
    return tuple(int(f) for f in scope)


def keep_number(c, number, funder):
    """Rule 2: an AND clause that drops a bare prefix as a number, or '' when off."""
    scope = bare_scope(c)
    if scope is None:
        return ''
    bare = f"coalesce(lower(trim({number})) RLIKE '{BARE}',false)"
    if scope != 'all':
        bare += f" AND {funder} IN ({','.join(str(f) for f in scope)})"
    return f" AND NOT ({bare})"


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
