"""PUBLIC_SHELL_FUNDER_TWIN: a paper-side copy of a grant retires into the funder's own record of that grant (oxjob #1501, IAMHRF).

Some funders' own records are keyed by an id the papers never write. The Research Council of Norway's Project Bank records are
keyed `rcn-foriss-223254`; papers write `223254`, `NFR 223254`, `223254/F20` ... Each spelling became a paper-only record (a SHELL:
no direct observation), and the shell rule never joins it to the funder's record because the keys differ. So a paper that cites
the grant links to a title-less copy, not to the funder's record. A frozen, reviewed list (extra input migration_manifest, one row
per copy) retires each copy into the funder's record: the funder's id stays, the copy's id redirects to it, and the copy's paper
links follow (link gates FUNDER_TWIN_*). Several copies may retire into one record; a copy has one target.

What the number is, per funder, lives in FUNDER_RULES; a row names its rule: {"rule": "rcn_project_bank", "number": "223254"}.
A rule gives the funder, the feed that serves its records, the shape of a number, and two SQL extractors over a lower-cased award
key: the number a copy writes (one number, else NULL: a list of numbers is not a copy of one grant) and the number in the funder's
record key. Another funder's copies (PCORI, oxjob #1501) are one more rule; the proof, holds and link gates below are shared.

Each pending pair is re-proved every night on yesterday's served rows (awards_v) and tonight's identity build. A pair that fails
is HELD (not retired tonight, counted by reason, re-proved next night); FUNDER_TWIN_HELD_FUSE stops the run above max(100, 1% of
the listed pairs):
  NUMBER            every observation of the copy writes the listed number, and so does the target's served number;
  FUNDER            both ends are served under the rule's funder, and both are planned under it tonight;
  TARGET_NOT_FEED   the target serves the rule's feed record;
  TARGET_NOT_UNIQUE the target is the one entity whose direct observations of that funder carry the number;
  LOSER_DIRECT, LOSER_NATIVE   the copy is paper-side (no direct observation, no NATIVE key), so the funder's row still wins
                    the election once the copy's observations bind to the target;
  LOSER_IS_TARGET, LOSER_RULE_RETIRING, LOSER_RULE_TARGET, TARGET_RETIRING   no chain with tonight's other retirements, and a
                    copy the shell rule retires elsewhere stays with the rule (the generic gates would stop the run);
  NOT_BOUND, NOT_ACTIVE   both ends bound tonight and ACTIVE.
A list row the class cannot mean (an unknown rule, a number of the wrong shape, two numbers for one target) stops the run.
With no pair of the class listed, every statement renders exactly as before (one probe aside).
"""
from stable_award_ids import literal

FUNDER_TWIN_CLASS = 'PUBLIC_SHELL_FUNDER_TWIN'
HELD_REASONS = ('NUMBER', 'FUNDER', 'TARGET_NOT_FEED', 'TARGET_NOT_UNIQUE', 'LOSER_DIRECT', 'LOSER_NATIVE', 'LOSER_IS_TARGET',
                'LOSER_RULE_RETIRING', 'LOSER_RULE_TARGET', 'TARGET_RETIRING', 'NOT_BOUND', 'NOT_ACTIVE')

# The digit runs of 5 or more digits in a key: a copy names one grant when they are all the same run.
_RUNS5 = "filter(regexp_extract_all({k},'([0-9]+)',1),x->length(x)>=5)"
FUNDER_RULES = {
    # Research Council of Norway (F4320323299). Project Bank numbers are 5-6 digits (rcn-foriss-40123 ... rcn-foriss-36xxxx);
    # papers add a programme or budget code ('223254/F20', '223254/O10'), a prefix ('NFR 223254', 'RCN#276730') or nothing.
    'rcn_project_bank': {
        'funder_id': 4320323299,
        'feed': 'research_council_norway_project_bank',
        'number': '^[0-9]{5,6}$',
        'loser': f"CASE WHEN size(array_distinct({_RUNS5}))=1 THEN array_min({_RUNS5}) END",
        'target': "nullif(regexp_extract({k},'^rcn-foriss-([0-9]{{5,6}})$',1),'')",
    },
}


def on(c):
    """True when the list holds a pair of the class (applied ones included); probed once per run."""
    v = getattr(c, 'funder_twin_on', None)
    if v is True or v is False:
        return v
    v = c.has_extra('migration_manifest') and bool(c.sql(
        f"SELECT 1 FROM migration_manifest_v WHERE evidence_class={literal(FUNDER_TWIN_CLASS)} LIMIT 1").collect())
    c.funder_twin_on = v
    return v


def with_class(c, base):
    """The public twin classes, this one appended when it is listed (unchanged otherwise: a byte-identical build)."""
    return tuple(base) + ((FUNDER_TWIN_CLASS,) if on(c) else ())


def rule_sql(field, key, rule_col='rule'):
    """CASE over a row's rule: that rule's SQL extractor `field` ('loser' or 'target') applied to `key` (a lower-cased award
    key); NULL for a rule not in FUNDER_RULES. Also used by the list builder, so the list and the nightly proof read alike."""
    whens = " ".join(f"WHEN {literal(name)} THEN {rule[field].format(k=key)}" for name, rule in FUNDER_RULES.items())
    return f"CASE {rule_col} {whens} END"


def filter(c, mm):
    """Runs after registry_twin.filter; returns mm without tonight's held pairs of this class."""
    if not on(c):
        return mm
    r, p = c.r, c.p
    cls = literal(FUNDER_TWIN_CLASS)
    c.artifact('ft_rules', "SELECT * FROM VALUES " + ",".join(
        f"({literal(name)},{int(rule['funder_id'])},{literal(rule['feed'])},{literal(rule['number'])})"
        for name, rule in FUNDER_RULES.items()) + " AS t(rule,funder_id,feed,number_shape)")
    c.artifact('ft_listed', f"""SELECT loser_id,target_id,get_json_object(evidence_json,'$.rule') rule,
        get_json_object(evidence_json,'$.number') number FROM migration_manifest_v WHERE evidence_class={cls}""")
    c.zero('FUNDER_TWIN_LISTED_SHAPE', f"""SELECT l.* FROM {r}ft_listed l LEFT JOIN {r}ft_rules u ON u.rule=l.rule
      WHERE NOT COALESCE(l.number RLIKE u.number_shape,false)""")
    c.zero('FUNDER_TWIN_ONE_NUMBER_PER_TARGET', f"""SELECT target_id FROM {r}ft_listed GROUP BY target_id
      HAVING count(DISTINCT number)<>1 OR count(DISTINCT rule)<>1""")
    c.artifact('ft_pairs', f"""SELECT m.loser_id,m.target_id,get_json_object(m.evidence_json,'$.rule') rule,
        get_json_object(m.evidence_json,'$.number') number FROM {mm} m WHERE m.evidence_class={cls}""")
    # every observation of the copy, read through its pair's rule: the one number it writes, or NULL
    c.artifact('ft_loser_numbers', f"""SELECT p.loser_id,{rule_sql('loser', 'o.award_key', 'p.rule')} wrote
      FROM {r}ft_pairs p JOIN {r}resolved_observations o ON o.stable_id=p.loser_id""")
    c.artifact('ft_served', f"""SELECT p.*,u.funder_id rule_funder_id,u.feed,lo.funder_id loser_funder_id,ta.funder_id target_funder_id,
        ta.provenance target_provenance,{rule_sql('target', 'lower(ta.funder_award_id)', 'p.rule')} target_number,
        pl.funder_id loser_plan_funder_id,pt.funder_id target_plan_funder_id
      FROM {r}ft_pairs p LEFT JOIN {r}ft_rules u ON u.rule=p.rule
      LEFT JOIN awards_v lo ON lo.id=p.loser_id LEFT JOIN awards_v ta ON ta.id=p.target_id
      LEFT JOIN {r}ownership_plan pl ON pl.stable_id=p.loser_id LEFT JOIN {r}ownership_plan pt ON pt.stable_id=p.target_id""")
    # tonight's entities with a direct observation of the rule's funder whose key carries a listed number (read by that rule)
    c.artifact('ft_number_owners', f"""WITH q AS (SELECT DISTINCT p.rule,p.number,u.funder_id FROM {r}ft_pairs p JOIN {r}ft_rules u ON u.rule=p.rule),
        d AS (SELECT DISTINCT q.rule,q.number,o.stable_id FROM q JOIN {r}resolved_observations o ON o.is_direct AND o.funder_id=q.funder_id
          WHERE {rule_sql('target', 'o.award_key', 'q.rule')}=q.number)
      SELECT p.loser_id,count(DISTINCT d.stable_id) owners,min(d.stable_id) owner_id FROM {r}ft_pairs p
        JOIN d ON d.rule=p.rule AND d.number=p.number GROUP BY p.loser_id""")
    c.artifact('ft_held', f"""SELECT DISTINCT loser_id,reason FROM (
        SELECT s.loser_id,'NUMBER' reason FROM {r}ft_served s WHERE NOT COALESCE(s.target_number=s.number,false)
        UNION ALL SELECT p.loser_id,'NUMBER' FROM {r}ft_pairs p JOIN {r}ft_loser_numbers n ON n.loser_id=p.loser_id
          WHERE NOT COALESCE(n.wrote=p.number,false)
        UNION ALL SELECT loser_id,'FUNDER' FROM {r}ft_served WHERE NOT COALESCE(loser_funder_id=rule_funder_id
          AND target_funder_id=rule_funder_id AND loser_plan_funder_id=rule_funder_id AND target_plan_funder_id=rule_funder_id,false)
        UNION ALL SELECT loser_id,'TARGET_NOT_FEED' FROM {r}ft_served WHERE NOT COALESCE(target_provenance=feed,false)
        UNION ALL SELECT p.loser_id,'TARGET_NOT_UNIQUE' FROM {r}ft_pairs p LEFT JOIN {r}ft_number_owners n ON n.loser_id=p.loser_id
          WHERE NOT COALESCE(n.owners=1 AND n.owner_id=p.target_id,false)
        UNION ALL SELECT p.loser_id,'LOSER_DIRECT' FROM {r}ft_pairs p JOIN {r}resolved_observations o ON o.stable_id=p.loser_id AND o.is_direct
        UNION ALL SELECT p.loser_id,'LOSER_NATIVE' FROM {r}ft_pairs p JOIN {p}award_keys k ON k.stable_id=p.loser_id AND k.key_type='NATIVE'
        UNION ALL SELECT p.loser_id,'LOSER_IS_TARGET' FROM {r}ft_pairs p JOIN {r}migration_pending x ON x.target_id=p.loser_id
        UNION ALL SELECT p.loser_id,'LOSER_RULE_RETIRING' FROM {r}ft_pairs p JOIN {r}retirements_rule_proposed t ON t.old_id=p.loser_id
        UNION ALL SELECT p.loser_id,'LOSER_RULE_TARGET' FROM {r}ft_pairs p JOIN {r}retirements_rule t ON t.canonical_id=p.loser_id
        UNION ALL SELECT p.loser_id,'TARGET_RETIRING' FROM {r}ft_pairs p JOIN {r}retirements_rule t ON t.old_id=p.target_id
        UNION ALL SELECT p.loser_id,'NOT_BOUND' FROM {r}ft_pairs p
          WHERE NOT EXISTS (SELECT 1 FROM {r}bindings b WHERE b.stable_id=p.loser_id)
            OR NOT EXISTS (SELECT 1 FROM {r}bindings b WHERE b.stable_id=p.target_id)
        UNION ALL SELECT p.loser_id,'NOT_ACTIVE' FROM {r}ft_pairs p LEFT JOIN {r}entities_allocated l ON l.stable_id=p.loser_id
          LEFT JOIN {r}entities_allocated t ON t.stable_id=p.target_id WHERE NOT COALESCE(l.status='ACTIVE' AND t.status='ACTIVE',false))""")
    c.count('ft_pending_pairs', r + 'ft_pairs')
    c.count('ft_held', f"(SELECT DISTINCT loser_id FROM {r}ft_held) x")
    for row in c.sql(f"SELECT reason,count(DISTINCT loser_id) n FROM {r}ft_held GROUP BY 1").collect():
        c.counts['ft_held_' + row.reason.lower()] = int(row.n)
    listed = c.count('ft_listed_pairs', r + 'ft_listed')
    c.zero('FUNDER_TWIN_HELD_FUSE', f"SELECT count(DISTINCT loser_id) n FROM {r}ft_held HAVING n>greatest(100,0.01*{listed})")
    return c.artifact('migration_proven_ft', f"SELECT m.* FROM {mm} m LEFT ANTI JOIN {r}ft_held h ON h.loser_id=m.loser_id")


def link_conservation(c):
    """Tonight's retirements of the class, strict (a one-off list): no candidate link is left on a copy, every link a copy had
    moves to its target (unless a pinned SUPPRESS row removes it, or it was only a person's add that no longer applies), every
    link the target had stays (registry_twin._conserve)."""
    if not on(c):
        return
    import list_legs
    import registry_twin
    r = c.r
    G = "concat('https://openalex.org/G',{})"
    c.artifact('ft_applied', f"SELECT old_id loser_id,canonical_id target_id FROM {r}retirements_manifest WHERE evidence_class={literal(FUNDER_TWIN_CLASS)}")
    # equality joins on the class's own award ids (an IN(a,b) join against every link runs as a near cross product)
    c.artifact('ft_award_ids', f"""SELECT DISTINCT award_id FROM (SELECT {G.format('loser_id')} award_id FROM {r}ft_applied
      UNION ALL SELECT {G.format('target_id')} FROM {r}ft_applied)""")
    c.artifact('ft_links_all_before', f"""SELECT DISTINCT coalesce(sv.survivor_work_id,w.work_id) work_id,w.award.id award_id
      FROM {c.outputs['work_awards']} w JOIN {r}ft_award_ids i ON i.award_id=w.award.id LEFT JOIN {r}work_survivors sv ON sv.loser_work_id=w.work_id
      EXCEPT SELECT * FROM {list_legs.dropped_curation_pairs(c)}""")   # as registry_twin: a person's add that no longer applies
    c.artifact('ft_edges_all', f"""SELECT DISTINCT w.work_id,w.award.id award_id FROM {r}work_awards_candidate w
      JOIN {r}ft_award_ids i ON i.award_id=w.award.id""")
    registry_twin._conserve(c, 'ft', 'FUNDER_TWIN', strict=True, before='ft_links_all_before', edges='ft_edges_all')


def alternate_ids(c):
    """alternate_funder_award_ids for each record the class's copies retire into: the numbers its copies served ("251112",
    "NFR 251112/F20") and any other spelling bound to it, so the API's funder_award_id filter still finds the funder's record by
    them (IAMHRF). The NIH projects' rule and SQL; built when create_api asks nih_fold.alternate_ids_relation for the lists.
    Returns [the list] when config alternate_ids is on and the class is listed, else []."""
    import nih_fold
    if not (nih_fold.alternate_ids_on(c) and on(c)):
        return []
    targets = f"(SELECT DISTINCT target_id stable_id FROM migration_manifest_v WHERE evidence_class={literal(FUNDER_TWIN_CLASS)})"
    nih_fold.alternate_ids_list(c, "ft_alternate_ids", targets, "records")
    return [c.r + "ft_alternate_ids"]
