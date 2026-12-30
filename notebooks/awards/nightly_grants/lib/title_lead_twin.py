"""PUBLIC_DIRECT_TITLE_LEAD_TWIN: a funder's call-result record retires into the full record of the same project (oxjob #2014,
IAMHRF item 4).

NCN (Narodowe Centrum Nauki) is served from two of its own lists. Its ranking lists (feed ncn_ranking_lists: per call, the
funded projects with a title, lead, panel and amount, under made-up ids such as 39_OPUS_20796, no papers linked) and Poland's
POLON registry (feed polon_ncn: the same projects under their registration number, 2020/39/B/NZ1/01234, with summaries,
dates and the numbers papers cite). The two share no number, so a project on both is served twice. A frozen, reviewed list
(extra input migration_manifest, one row per ranking-list record) retires the ranking-list record into the registry record:
the registry id stays, the ranking-list id redirects to it. From the next night the ranking-list observation binds to the
registry id and joins its election, where it loses on rank (award_source_rank.COPIES_FOR_FUNDER ranks ncn_ranking_lists 3
for NCN), so the record shown is the registry's.

The list is built once from the full registry (both title languages): same title, same lead family name, exactly one record
on each side, the call and panel agreeing (twins kit, ncn-loader-1203/twins). A row names its rule and carries what was
matched: {"rule": "ncn_ranking_list", "number": "2020/39/B/NZ1/01234", "title": "<title key>", "family": "<family key>"}
(keys: lower case, letters and digits only). What each side's call and panel are lives in TITLE_LEAD_RULES.

Each pending pair is re-proved every night on yesterday's served rows (awards_v) and tonight's identity build. A pair that
fails is HELD (not retired tonight, counted by reason, re-proved next night); TITLE_LEAD_TWIN_HELD_FUSE stops the run above
max(100, 1% of the listed pairs):
  LOSER_FEED        the loser is served from the rule's loser feed under the rule's funder;
  LOSER_TITLE       its served title still reads as the listed title;
  TARGET_FEED       the target is served from the rule's target feed under the rule's funder, with the listed number;
  LEAD              both ends' served lead family name is the listed one;
  CALL_PANEL        both ends name the same call and panel (loser: key and scheme; target: its number);
  FUNDER            both ends are planned under the rule's funder tonight;
  TARGET_NOT_UNIQUE the target is the one entity whose direct observations of that funder carry the number;
  LOSER_SHARED      the loser has no observation but its one ranking-list row (no other source's data rides the redirect);
  LOSER_NATIVE      the loser has no NATIVE key;
  LOSER_IS_TARGET, LOSER_RULE_RETIRING, LOSER_RULE_TARGET, TARGET_RETIRING   no chain with tonight's other retirements;
  NOT_BOUND, NOT_ACTIVE   both ends bound tonight and ACTIVE.
The target's title is not re-read: under the language switch of sources/polon_ncn.sql it may be the other language of the
same title, or none. A list row the class cannot mean (an unknown rule, a number of the wrong shape, an empty title or family,
a target or number listed twice) stops the run. With no pair of the class listed, every statement renders exactly as before
(one probe aside). Link gates (TITLE_LEAD_TWIN_*) are registry_twin's strict ones, as funder_twin.py's.
"""
import unpublished_merges
from stable_award_ids import literal

TITLE_LEAD_TWIN_CLASS = 'PUBLIC_DIRECT_TITLE_LEAD_TWIN'
HELD_REASONS = ('LOSER_FEED', 'LOSER_TITLE', 'TARGET_FEED', 'LEAD', 'CALL_PANEL', 'FUNDER', 'TARGET_NOT_UNIQUE', 'LOSER_SHARED',
                'LOSER_NATIVE', 'LOSER_IS_TARGET', 'LOSER_RULE_RETIRING', 'LOSER_RULE_TARGET', 'TARGET_RETIRING', 'NOT_BOUND',
                'NOT_ACTIVE')

# lower case, letters and digits only, in any script (Polish titles and names keep their letters). Spark reads '\\p' in a
# string literal as \p; the list builder applies the same expressions, so list and proof read alike.
TITLE_KEY = "lower(regexp_replace({}, '[^\\\\p{{L}}\\\\p{{N}}]', ''))"
FAMILY_KEY = "lower(regexp_replace({}, '[^\\\\p{{L}}]', ''))"

TITLE_LEAD_RULES = {
    # NCN (F4320322511). Ranking-list key '<call>_<SCHEME>_<serial>' (39_OPUS_20796), scheme 'OPUS - NZ1'; registry
    # number year/call/type/panel/serial (2020/39/B/NZ1/01234), the shape polon_ncn_to_s3.py keeps. Calls compare as numbers
    # (ranking list '3_OPUS_2016', registry '2011/03/B/HS3/01453').
    'ncn_ranking_list': {
        'funder_id': 4320322511,
        'loser_feed': 'ncn_ranking_lists',
        'target_feed': 'polon_ncn',
        'number': '^20[0-9]{2}/[0-9]{2}/[A-Z]{1,2}/[A-Z]{2,3}[0-9]{1,2}/[0-9]{5}$',
        'loser_call': "CAST(nullif(regexp_extract({a}.funder_award_id,'^([0-9]+)_',1),'') AS INT)",
        'loser_panel': "nullif(regexp_extract({a}.funder_scheme,' - ([A-Z]{{2,3}}[0-9]{{1,2}})$',1),'')",
        'target_call': "CAST(nullif(regexp_extract({a}.funder_award_id,'^[0-9]{{4}}/([0-9]{{2}})/',1),'') AS INT)",
        'target_panel': "nullif(regexp_extract({a}.funder_award_id,'^[0-9]{{4}}/[0-9]{{2}}/[A-Z]{{1,2}}/([A-Z]{{2,3}}[0-9]{{1,2}})/',1),'')",
    },
}


def on(c):
    """True when the list holds a pair of the class (applied ones included); probed once per run."""
    v = getattr(c, 'title_lead_twin_on', None)
    if v is True or v is False:
        return v
    v = c.has_extra('migration_manifest') and bool(c.sql(
        f"SELECT 1 FROM migration_manifest_v WHERE evidence_class={literal(TITLE_LEAD_TWIN_CLASS)} LIMIT 1").collect())
    c.title_lead_twin_on = v
    return v


def with_class(c, base):
    """The public twin classes, this one appended when it is listed (unchanged otherwise: a byte-identical build)."""
    return tuple(base) + ((TITLE_LEAD_TWIN_CLASS,) if on(c) else ())


def rule_sql(field, alias, rule_col='rule'):
    """CASE over a row's rule: that rule's SQL extractor `field` (loser_call, loser_panel, target_call, target_panel) applied
    to the served row `alias`; NULL for a rule not in TITLE_LEAD_RULES. Also used by the list builder."""
    whens = " ".join(f"WHEN {literal(name)} THEN {rule[field].format(a=alias)}" for name, rule in TITLE_LEAD_RULES.items())
    return f"CASE {rule_col} {whens} END"


def filter(c, mm):
    """Runs after funder_twin.filter; returns mm without tonight's held pairs of this class."""
    if not on(c):
        return mm
    r, p = c.r, c.p
    cls = literal(TITLE_LEAD_TWIN_CLASS)
    ev = lambda f, a='': f"get_json_object({a}evidence_json,'$.{f}')"
    c.artifact('tl_rules', "SELECT * FROM VALUES " + ",".join(
        f"({literal(name)},{int(rule['funder_id'])},{literal(rule['loser_feed'])},{literal(rule['target_feed'])},{literal(rule['number'])})"
        for name, rule in TITLE_LEAD_RULES.items()) + " AS t(rule,funder_id,loser_feed,target_feed,number_shape)")
    c.artifact('tl_listed', f"""SELECT loser_id,target_id,{ev('rule')} rule,{ev('number')} number,{ev('title')} title,{ev('family')} family
        FROM migration_manifest_v WHERE evidence_class={cls}""")
    c.zero('TITLE_LEAD_TWIN_LISTED_SHAPE', f"""SELECT l.* FROM {r}tl_listed l LEFT JOIN {r}tl_rules u ON u.rule=l.rule
      WHERE NOT COALESCE(l.number RLIKE u.number_shape AND length(l.title)>=20 AND length(l.family)>=2,false)""")
    c.zero('TITLE_LEAD_TWIN_ONE_TO_ONE', f"""SELECT target_id FROM {r}tl_listed GROUP BY target_id HAVING count(*)<>1
      UNION ALL SELECT min(target_id) FROM {r}tl_listed GROUP BY lower(number) HAVING count(*)<>1""")
    c.artifact('tl_pairs', f"""SELECT m.loser_id,m.target_id,{ev('rule', 'm.')} rule,{ev('number', 'm.')} number,
        {ev('title', 'm.')} title,{ev('family', 'm.')} family FROM {mm} m WHERE m.evidence_class={cls}""")
    c.artifact('tl_served', f"""SELECT p.*,u.funder_id rule_funder_id,u.loser_feed,u.target_feed,
        lo.funder_id loser_funder_id,lo.provenance loser_provenance,{TITLE_KEY.format('lo.display_name')} loser_title,
        {FAMILY_KEY.format('lo.lead_investigator.family_name')} loser_family,{rule_sql('loser_call', 'lo', 'p.rule')} loser_call,
        {rule_sql('loser_panel', 'lo', 'p.rule')} loser_panel,
        ta.funder_id target_funder_id,ta.provenance target_provenance,ta.funder_award_id target_number,
        {FAMILY_KEY.format('ta.lead_investigator.family_name')} target_family,{rule_sql('target_call', 'ta', 'p.rule')} target_call,
        {rule_sql('target_panel', 'ta', 'p.rule')} target_panel,
        pl.funder_id loser_plan_funder_id,pt.funder_id target_plan_funder_id
      FROM {r}tl_pairs p LEFT JOIN {r}tl_rules u ON u.rule=p.rule
      LEFT JOIN awards_v lo ON lo.id=p.loser_id LEFT JOIN awards_v ta ON ta.id=p.target_id
      LEFT JOIN {r}ownership_plan pl ON pl.stable_id=p.loser_id LEFT JOIN {r}ownership_plan pt ON pt.stable_id=p.target_id""")
    # tonight's entities with a direct observation of the rule's funder whose key is a listed number
    c.artifact('tl_number_owners', f"""WITH q AS (SELECT DISTINCT p.loser_id,lower(p.number) k,u.funder_id FROM {r}tl_pairs p JOIN {r}tl_rules u ON u.rule=p.rule)
      SELECT q.loser_id,count(DISTINCT o.stable_id) owners,min(o.stable_id) owner_id FROM q
        JOIN {r}resolved_observations o ON o.is_direct AND o.funder_id=q.funder_id AND o.award_key=q.k GROUP BY q.loser_id""")
    c.artifact('tl_held', f"""SELECT DISTINCT loser_id,reason FROM (
        SELECT loser_id,'LOSER_FEED' reason FROM {r}tl_served WHERE NOT COALESCE(loser_provenance=loser_feed AND loser_funder_id=rule_funder_id,false)
        UNION ALL SELECT loser_id,'LOSER_TITLE' FROM {r}tl_served WHERE NOT COALESCE(loser_title=title,false)
        UNION ALL SELECT loser_id,'TARGET_FEED' FROM {r}tl_served WHERE NOT COALESCE(target_provenance=target_feed
          AND target_funder_id=rule_funder_id AND lower(target_number)=lower(number),false)
        UNION ALL SELECT loser_id,'LEAD' FROM {r}tl_served WHERE NOT COALESCE(loser_family=family AND target_family=family,false)
        UNION ALL SELECT loser_id,'CALL_PANEL' FROM {r}tl_served WHERE NOT COALESCE(loser_call=target_call AND loser_panel=target_panel,false)
        UNION ALL SELECT loser_id,'FUNDER' FROM {r}tl_served WHERE NOT COALESCE(loser_plan_funder_id=rule_funder_id
          AND target_plan_funder_id=rule_funder_id,false)
        UNION ALL SELECT p.loser_id,'TARGET_NOT_UNIQUE' FROM {r}tl_pairs p LEFT JOIN {r}tl_number_owners n ON n.loser_id=p.loser_id
          WHERE NOT COALESCE(n.owners=1 AND n.owner_id=p.target_id,false)
        UNION ALL SELECT p.loser_id,'LOSER_SHARED' FROM {r}tl_pairs p JOIN {r}resolved_observations o ON o.stable_id=p.loser_id
          GROUP BY p.loser_id HAVING count(*)<>1 OR NOT every(o.is_direct)
        UNION ALL SELECT p.loser_id,'LOSER_NATIVE' FROM {r}tl_pairs p JOIN {p}award_keys k ON k.stable_id=p.loser_id AND k.key_type='NATIVE'
        UNION ALL SELECT p.loser_id,'LOSER_IS_TARGET' FROM {r}tl_pairs p JOIN {r}migration_pending x ON x.target_id=p.loser_id
        UNION ALL SELECT p.loser_id,'LOSER_RULE_RETIRING' FROM {r}tl_pairs p JOIN {r}retirements_rule_proposed t ON t.old_id=p.loser_id
        UNION ALL SELECT p.loser_id,'LOSER_RULE_TARGET' FROM {r}tl_pairs p JOIN {r}retirements_rule t ON t.canonical_id=p.loser_id
        UNION ALL SELECT p.loser_id,'TARGET_RETIRING' FROM {r}tl_pairs p JOIN {r}retirements_rule t ON t.old_id=p.target_id
        UNION ALL SELECT p.loser_id,'NOT_BOUND' FROM {r}tl_pairs p
          WHERE NOT EXISTS (SELECT 1 FROM {r}bindings b WHERE b.stable_id=p.loser_id)
            OR NOT EXISTS (SELECT 1 FROM {r}bindings b WHERE b.stable_id=p.target_id)
        UNION ALL SELECT p.loser_id,'NOT_ACTIVE' FROM {r}tl_pairs p LEFT JOIN {r}entities_allocated l ON l.stable_id=p.loser_id
          LEFT JOIN {r}entities_allocated t ON t.stable_id=p.target_id WHERE NOT COALESCE(l.status='ACTIVE' AND t.status='ACTIVE',false))""")
    c.count('tl_pending_pairs', r + 'tl_pairs')
    c.count('tl_held', f"(SELECT DISTINCT loser_id FROM {r}tl_held) x")
    for row in c.sql(f"SELECT reason,count(DISTINCT loser_id) n FROM {r}tl_held GROUP BY 1").collect():
        c.counts['tl_held_' + row.reason.lower()] = int(row.n)
    listed = c.count('tl_listed_pairs', r + 'tl_listed')
    c.zero('TITLE_LEAD_TWIN_HELD_FUSE', f"SELECT count(DISTINCT loser_id) n FROM {r}tl_held HAVING n>greatest(100,0.01*{listed})")
    return c.artifact('migration_proven_tl', f"SELECT m.* FROM {mm} m LEFT ANTI JOIN {r}tl_held h ON h.loser_id=m.loser_id")


def link_conservation(c):
    """Tonight's retirements of the class, strict (a one-off list): no candidate link is left on a ranking-list record, every
    link it had moves to its target, every link the target had stays (registry_twin._conserve). The ranking-list records had
    no paper links when the list was built (0 of 23,765 on 3 Dec 2026), so this guards against one appearing since."""
    if on(c) or unpublished_merges.left(c, TITLE_LEAD_TWIN_CLASS):
        conserve_class(c, TITLE_LEAD_TWIN_CLASS, 'tl', 'TITLE_LEAD_TWIN')


def conserve_class(c, cls, x, gate):
    """registry_twin._conserve, strict, over tonight's retirements of one class (feed_twin.py's too), and those a failed run of
    tonight left. x: its artifact prefix."""
    conserve_pairs(c, f"SELECT old_id loser_id,canonical_id target_id FROM {c.r}retirements_manifest WHERE evidence_class={literal(cls)}" + unpublished_merges.listed(c, cls), x, gate)


def conserve_pairs(c, pairs, x, gate, strict=True):
    """conserve_class over any (loser_id, target_id) query (unpublished_merges.py's too)."""
    import award_relations
    import list_legs
    import registry_twin
    r = c.r
    G = "concat('https://openalex.org/G',{})"
    c.artifact(x + '_applied', award_relations.to_top(c, pairs, 'target_id'))   # a target that is a part: its top-level award
    ids = award_relations.with_parts(c, f"""SELECT {G.format('loser_id')} award_id FROM {r}{x}_applied
      UNION ALL SELECT {G.format('target_id')} FROM {r}{x}_applied""", r + x + '_applied')   # and, with parts on, the targets' parts
    c.artifact(x + '_award_ids', f"SELECT DISTINCT award_id FROM ({ids})")
    c.artifact(x + '_links_all_before', award_relations.to_top(c, f"""SELECT DISTINCT coalesce(sv.survivor_work_id,w.work_id) work_id,w.award.id award_id
      FROM {c.outputs['work_awards']} w JOIN {r}{x}_award_ids i ON i.award_id=w.award.id LEFT JOIN {r}work_survivors sv ON sv.loser_work_id=w.work_id
      EXCEPT SELECT * FROM {list_legs.dropped_curation_pairs(c)}""", url='award_id'))   # as registry_twin: a person's add that no longer applies; parts on the top-level award
    c.artifact(x + '_edges_all', f"""SELECT DISTINCT w.work_id,w.award.id award_id FROM {r}work_awards_candidate w
      JOIN {r}{x}_award_ids i ON i.award_id=w.award.id""")
    registry_twin._conserve(c, x, gate, strict=strict, before=x + '_links_all_before', edges=x + '_edges_all', every_link=not strict)
