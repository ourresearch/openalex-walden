"""A paper-side grant under another funder retires into the funder's own record of the same number (oxjob #3301).

Papers credit one grant to several funders: Spain's AEI grants appear under the ministries that ran its calls and under the EU's
regional fund, each a mention-only grant of its own. Once the funder's own list is loaded, those copies are the same grant served
again. The same-funder rules (shell_targets) never join across funders, and funder_moved needs a paper already linked to the new
record. This route does it only for the pairs in config cross_funder_shell.funders: {the funder: [the funders whose copies fold]},
each funder added after its own blind. For AEI, the ministries and state offices that ran its calls. A co-funder (the EU's funds, a
region) is not listed: it is a funder of its own, so its copy stays.

A mention-only grant S (a listed funder F) retires into record T when:
  - T is the funder's own data (rank 1) and the number, letters and digits only, is at least MIN_KEY long with both;
  - T's call is of config cross_funder_shell.first_year or later for that funder (AEI: 2016. It began operating on 20 Jun 2016, so the
    grants of earlier calls were the ministry's; whose they are now is not decided). T's year is its start year, or, when T has a
    start date, the year in its number if the start is at most two years after it: a grant of the 2015 call can start in 2016;
  - T is the only record of a grant, under any funder, with that number (a second one, or F's own record of it, stops it);
  - PROOF, any of three: a paper that credits S's number to F also credits a grant to T's funder; the number's leading letters are
    T's funder's (at least PREFIX_MIN grants of its own and PREFIX_SHARE of all direct grants that start so); or the number is a
    scheme's letters, T's year (above), and a serial (RTI2018-095756-B-I00, DI-16-08971), where other funders use the
    letters too.
It is the last route: the same-funder rules win. The builder's other rules apply unchanged: every mention of S must agree on T,
S must hold no record of its own, nor be the id a manifest pair points at, and the date guard holds a number whose papers predate T.
CROSS_FUNDER_SHELL_FUSE stops the night above config cross_funder_shell.fuse retirements. Off (every statement renders as before) without funders.

A paper keeps every funder it names: its link now reads T's funder, so claims_sql gives the mention's own funder as a funder claim
(funding_links.py), every night. Without it, 692 papers whose only word of the ministry was the number lost it (12 Dec 2026).
It keeps its link too: a pinned SUPPRESS list named in config cross_funder_shell.wrong_funder_lists took T's link off a paper
because F's copy was the paper's grant. Now that they are one grant, such a row no longer applies where the paper's mention under F
finds T (keep_links): 1,258 papers would have lost their only link to the grant (12 Dec 2026). A person's removal always applies.
"""
from list_legs import F_ID
from stable_award_ids import generic_sql, literal

MIN_KEY, PREFIX_MIN, PREFIX_SHARE, FUSE = 8, 100, 0.95, 10000
STRONG = f"length({{0}})>={MIN_KEY} AND {{0}} RLIKE '[a-z]' AND {{0}} RLIKE '[0-9]'"
PREFIX = "regexp_extract({},'^([a-z]+)[0-9]',1)"
NUMBER_YEAR = "{0} RLIKE concat('^[a-z]+(',CAST({1} AS STRING),'[0-9]{{4,}}|',right(CAST({1} AS STRING),2),'[0-9]{{5,}})')"
NUMBER_CALL = "try_cast(regexp_extract({0},'^[a-z]+(20[0-9]{{2}})[0-9]{{4}}',1) AS INT)"
CALL_YEAR = ("CASE WHEN {1}.start_date IS NOT NULL AND " + NUMBER_CALL + " BETWEEN {1}.start_year-2 AND {1}.start_year"
             " THEN " + NUMBER_CALL + " ELSE {1}.start_year END")


def pairs(c):
    """((the funder, a funder whose copies fold), ...), sorted; empty when off."""
    listed = (c.config.get('cross_funder_shell') or {}).get('funders') or {}
    return tuple(sorted((int(t), int(f)) for t, fs in listed.items() for f in fs))


def targets(c):
    return tuple(sorted({t for t, _ in pairs(c)}))


def first_years(c):
    """{funder: the first start year whose records take copies}, from config cross_funder_shell.first_year; no limit if absent."""
    return {int(k): int(v) for k, v in ((c.config.get('cross_funder_shell') or {}).get('first_year') or {}).items()}


def pair_sql(c, target, source):
    return f"({target},{source}) IN ({','.join(f'({t},{f})' for t, f in pairs(c))})"


def binding_funder(c, b, e, f):
    """SQL: the funder binding b gives its entity e (f: funder_canon on b's source funder). A folded copy's mention stays bound to the
    funder's own record under the funder the paper named; it never moves that record, on a night the record itself isn't bound either."""
    own = f"{f}.canonical_funder_id"
    if not targets(c):
        return own
    return (f"CASE WHEN NOT {b}.is_direct AND {e}.entity_kind='DIRECT' AND {pair_sql(c, f'{e}.funder_id', own)}"
            f" THEN {e}.funder_id ELSE {own} END")


def entity_join(c, b, e):
    """The join binding_funder needs where the statement has no entity. Empty when off."""
    return f" JOIN {c.r}entities_allocated {e} ON {e}.stable_id={b}.stable_id" if targets(c) else ""


def route(c, obs):
    """Relation (observation_key, n, target_id) for shell_targets, or None when off. obs: the unpinned resolved observations."""
    ids = targets(c)
    if not ids:
        return None
    r, listed = c.r, ','.join(map(str, ids))
    year = CALL_YEAR.format('o.nk', 'b.payload')
    late = ''.join(f" AND NOT (o.funder_id={f} AND NOT COALESCE({year}>={y},false))" for f, y in sorted(first_years(c).items()))
    # an id a manifest pair points at stays: retired, it would fail that pair's MIGRATION_APPLIED_MISMATCH the next night
    kept = ' LEFT ANTI JOIN migration_manifest_v m ON m.target_id=s.stable_id' if c.has_extra('migration_manifest') else ''
    c.artifact('xfs_targets', f"""WITH own AS (SELECT DISTINCT o.nk,o.stable_id,o.funder_id,{year} start_year FROM {obs} o
        JOIN {r}bindings b USING(observation_key)
        WHERE o.is_direct AND o.source_rank=1 AND o.funder_id IN ({listed}) AND {STRONG.format('o.nk')}{late})
      SELECT t.nk,min(t.stable_id) target_id,min(t.funder_id) target_funder,{PREFIX.format('t.nk')} prefix,min(t.start_year) start_year
      FROM own t JOIN {obs} o ON o.nk=t.nk WHERE o.is_direct GROUP BY t.nk HAVING count(DISTINCT o.stable_id)=1""")
    c.artifact('xfs_prefixes', f"""WITH n AS (SELECT {PREFIX.format('nk')} prefix,funder_id,count(DISTINCT stable_id) grants
        FROM {obs} WHERE is_direct AND {STRONG.format('nk')} GROUP BY 1,2)
      SELECT prefix,funder_id FROM (SELECT *,sum(grants) OVER (PARTITION BY prefix) total FROM n WHERE prefix<>'') x
      WHERE funder_id IN ({listed}) AND grants>={PREFIX_MIN} AND grants>={PREFIX_SHARE}*total""")
    c.artifact('xfs_shells', f"""SELECT s.observation_key,s.funder_id,s.nk,t.target_id,t.target_funder,t.prefix,t.start_year FROM {obs} s
      JOIN {r}xfs_targets t ON t.nk=s.nk{kept} WHERE NOT s.is_direct AND {pair_sql(c, 't.target_funder', 's.funder_id')}""")
    c.artifact('xfs_papers', f"""SELECT DISTINCT w.work_id,f.canonical_funder_id funder_id,{generic_sql('w.award_key')} nk
      FROM work_observations_in_v w JOIN {r}funder_canon f ON f.funder_id=w.source_funder_id WHERE w.work_id IS NOT NULL
        AND f.canonical_funder_id IN (SELECT funder_id FROM {r}xfs_shells UNION SELECT target_funder FROM {r}xfs_shells)""")
    c.artifact('xfs_cocited', f"""SELECT DISTINCT s.funder_id,s.nk,s.target_funder FROM
        (SELECT DISTINCT funder_id,nk,target_funder FROM {r}xfs_shells) s
      JOIN {r}xfs_papers p ON p.funder_id=s.funder_id AND p.nk=s.nk
      JOIN (SELECT DISTINCT work_id,funder_id FROM {r}xfs_papers) q ON q.work_id=p.work_id AND q.funder_id=s.target_funder""")
    return c.artifact('xfs_proven', f"""SELECT s.observation_key,1 n,s.target_id,
        CASE WHEN k.nk IS NOT NULL THEN 'PAPER_CREDITS_BOTH' WHEN x.prefix IS NOT NULL THEN 'NUMBER_PREFIX' ELSE 'NUMBER_YEAR' END proof FROM {r}xfs_shells s
      LEFT JOIN {r}xfs_cocited k ON k.funder_id=s.funder_id AND k.nk=s.nk AND k.target_funder=s.target_funder
      LEFT JOIN {r}xfs_prefixes x ON x.prefix=s.prefix AND x.funder_id=s.target_funder
      WHERE k.nk IS NOT NULL OR x.prefix IS NOT NULL OR {NUMBER_YEAR.format('s.nk', 's.start_year')}""")


def retired(c):
    """After the date guard: tonight's retirements through this route, counted and fused."""
    if not targets(c):
        return
    r = c.r
    c.artifact('retirements_cross_funder', f"""SELECT DISTINCT t.old_id,t.canonical_id FROM {r}retirements_rule t
      JOIN {r}shell_targets s ON s.shell_id=t.old_id AND s.proposed_target=t.canonical_id WHERE s.cross_funder""")
    c.count('retirements_cross_funder', r + 'retirements_cross_funder')
    fuse = int(c.config['cross_funder_shell'].get('fuse', FUSE))
    c.zero('CROSS_FUNDER_SHELL_FUSE', f"SELECT count(*) n FROM {r}retirements_cross_funder HAVING n>{fuse}")


def retirement_exempt(c, alias):
    """RETIREMENT_SAME_FUNDER's exemption for tonight's retirements through this route. Empty when off."""
    if not targets(c):
        return ""
    return (f" AND NOT EXISTS (SELECT 1 FROM {c.r}retirements_cross_funder x WHERE x.old_id={alias}.old_id"
            f" AND x.canonical_id={alias}.canonical_id)")


def links(c):
    """xfs_links: tonight's mentions under a listed funder that find another funder's record, read by keep_links and claims_sql. Right
    after work_matches. Nothing when off."""
    if not targets(c):
        return
    r, funders = c.r, ','.join(str(f) for f in sorted({f for _, f in pairs(c)}))
    c.artifact('xfs_links', f"""SELECT w.work_id,w.stable_id,w.funder_id,w.source,w.award_key FROM {r}work_matches w
      JOIN {r}awards_candidate a ON a.id=w.stable_id WHERE w.funder_id IN ({funders}) AND {pair_sql(c, F_ID.format('a.funder.id'), 'w.funder_id')}""")


def keep_links(c, survivors, on):
    """The join that leaves a wrong_funder_lists row out of list_legs.suppress_keyed_sql where the paper's mention under the listed
    funder finds the grant the row names (such a row is not in list_audit either). Empty when off or no list is named."""
    names = (c.config.get('cross_funder_shell') or {}).get('wrong_funder_lists') or []
    if not (targets(c) and names):
        return ""
    return (f" LEFT ANTI JOIN (SELECT DISTINCT coalesce(km.survivor_work_id,w.work_id) work_id,w.stable_id FROM {c.r}xfs_links w"
            f" LEFT JOIN {survivors} km ON {on} AND km.loser_work_id=w.work_id) keep ON keep.work_id=coalesce(m.survivor_work_id,s.work_id)"
            f" AND keep.stable_id=s.award_id AND s.list_name IN ({','.join(map(literal, names))})")


def claims_sql(c):
    """Funder claims for funding_links.rows_sql's legs: the funder a paper named beside a number that now links to another funder's
    grant (listed pairs only). Empty when off."""
    return f"\n      UNION ALL SELECT work_id,funder_id,source,award_key FROM {c.r}xfs_links" if targets(c) else ""
