"""Funder moved by the one matcher (oxjob #2373): a paper-side grant whose papers now carry its number under another funder.

The one funder name matcher re-files a source's paper-funder pairs (Europe PMC first: NIH -> the institute a paper names, CDC
work the old matcher filed under NIH). With the grant numbers left as served, the number moves with its pair, so the old funder's
shell (F, n) loses every paper and the new funder's (G, n) gains them. Without this class the old record goes GONE; with it, the
old id redirects to the new funder's record of the same number and keeps every link. Cross-funder by definition, so a frozen,
reviewed manifest lists the pairs (evidence_json: from_funder, to_funder, number, works), built after the night the targets are
minted (the reader's old_shells=keep: no old shell is deleted that night, so every loser is still bound when it retires).

Proof, re-run every night for pending pairs (public_shell_filter's, with the funder move in place of the same funder). A pair that
fails is HELD for the night, counted, never a stop; FUNDER_MOVED_HELD_FUSE stops the run above max(100, 1%) held:
  NOT_SHELL       the loser is a shell: SHELL in the plan, no direct observation (a funder's own record never moves this way);
  NOT_SERVED      both ends are served today (awards_v);
  NUMBER          every observation of the loser carries ONE normalized number (letters+digits, lowercase), >= 4 characters,
                  a digit, not weak for its funder (the target, often a registry record, may carry several spellings of it);
  FUNDERS         tonight's plan has the loser under from_funder and the target under to_funder, two different funders;
  MOVED           the matcher moved it: a listed paper links to the target in the live links (the night the targets were minted);
  TARGET_UNIQUE   the target carries the number under to_funder, and no other funder's-own (direct) record there does (other
                  paper-side copies of it are the target's own duplicates, not another grant);
  TARGET_RETIRING the rule does not propose to retire the target.
A list that disagrees with itself (FUNDER_MOVED_LISTED_SHAPE) stops the run. link_conservation: every paper that linked to a
loser links to its target tonight. Off (every statement renders as before) unless the manifest lists the class.
"""
import nih_fold
from stable_award_ids import literal

FUNDER_MOVED_CLASS = 'FUNDER_MOVED_SAME_NUMBER'
HELD_REASONS = ('NOT_SHELL', 'NOT_SERVED', 'NUMBER', 'FUNDERS', 'MOVED', 'TARGET_UNIQUE', 'TARGET_RETIRING')
EV = "get_json_object({}.evidence_json,'$.{}')"


def enabled(c):
    """Probed once per run (vars(): the runtime context answers unknown attributes)."""
    if '_funder_moved' not in vars(c):
        c._funder_moved = c.has_extra('migration_manifest') and bool(c.sql(
            f"SELECT 1 FROM migration_manifest_v WHERE evidence_class={literal(FUNDER_MOVED_CLASS)} LIMIT 1").collect())
    return c._funder_moved


def classes(c):
    """The class for the generic gates' class lists: empty when none is listed (byte-identical build)."""
    return (FUNDER_MOVED_CLASS,) if enabled(c) else ()


def exempt_pairs(c, where, alias):
    """MIGRATION_SAME_FUNDER's WHERE narrowed to other classes: the class moves a grant to another funder by definition.
    Unchanged when off."""
    return f"({where}) AND {alias}.evidence_class<>{literal(FUNDER_MOVED_CLASS)}" if enabled(c) else where


def retirement_exempt(c, alias):
    """RETIREMENT_SAME_FUNDER's exemption for tonight's pairs of the class. Empty when off."""
    if not enabled(c):
        return ""
    return (f" AND NOT EXISTS (SELECT 1 FROM {c.r}retirements_manifest s WHERE s.old_id={alias}.old_id"
            f" AND s.canonical_id={alias}.canonical_id AND s.evidence_class={literal(FUNDER_MOVED_CLASS)})")


def filter(c, mm):
    """Runs after registry_twin.filter; returns mm without held pairs of the class."""
    if not enabled(c):
        return mm
    r, cls = c.r, literal(FUNDER_MOVED_CLASS)
    ev = lambda a, k: EV.format(a, k)
    c.zero('FUNDER_MOVED_LISTED_SHAPE', f"""SELECT * FROM migration_manifest_v m WHERE m.evidence_class={cls} AND NOT COALESCE(
        try_cast({ev('m', 'from_funder')} AS BIGINT)<>try_cast({ev('m', 'to_funder')} AS BIGINT)
        AND length({ev('m', 'number')})>0 AND size(from_json({ev('m', 'works')},'array<bigint>'))>0,false)""")
    c.artifact('fm_pairs', f"""SELECT m.loser_id,m.target_id,CAST({ev('m', 'from_funder')} AS BIGINT) from_funder,
        CAST({ev('m', 'to_funder')} AS BIGINT) to_funder,from_json({ev('m', 'works')},'array<bigint>') works
      FROM {mm} m WHERE m.evidence_class={cls}""")
    c.artifact('fm_members', f"SELECT loser_id,loser_id member_id FROM {r}fm_pairs UNION SELECT loser_id,target_id FROM {r}fm_pairs")
    c.artifact('fm_numbers', f"""SELECT p.loser_id,count(DISTINCT o.nk) keys,min(o.nk) nk,bool_or(coalesce(n.is_weak,true)) any_weak
      FROM {r}fm_pairs p JOIN {nih_fold.unpinned(c, 'resolved_observations')} o ON o.stable_id=p.loser_id
      LEFT JOIN {r}normalization_lookup n ON n.funder_id<=>o.funder_id AND n.award_key<=>o.award_key AND n.is_direct=o.is_direct
      GROUP BY p.loser_id""")
    # tonight's records carrying a pair's number under its new funder (equality join on the number, one funder at a time)
    c.artifact('fm_number_owners', f"""SELECT p.loser_id,bool_or(o.stable_id=p.target_id) has_target,
        count(DISTINCT CASE WHEN o.stable_id<>p.target_id AND o.is_direct THEN o.stable_id END) other_direct FROM {r}fm_pairs p
      JOIN {r}fm_numbers n USING(loser_id) JOIN {nih_fold.unpinned(c, 'resolved_observations')} o ON o.funder_id=p.to_funder AND o.nk=n.nk
      GROUP BY p.loser_id""")
    g = "concat('https://openalex.org/G',{})"
    c.artifact('fm_live', f"""SELECT DISTINCT p.loser_id FROM (SELECT x.loser_id,x.target_id,t.work_id FROM {r}fm_pairs x
        LATERAL VIEW explode(x.works) t AS work_id) p
      JOIN {c.outputs['work_awards']} w ON w.work_id=p.work_id AND w.award.id={g.format('p.target_id')}""")
    plan = nih_fold.plan_for_matching(c)
    c.artifact('fm_held', f"""SELECT DISTINCT loser_id,reason FROM (
        SELECT p.loser_id,'NOT_SHELL' reason FROM {r}fm_pairs p LEFT JOIN {r}ownership_plan o ON o.stable_id=p.loser_id
          WHERE NOT COALESCE(o.entity_kind='SHELL',false)
            OR EXISTS (SELECT 1 FROM {r}resolved_observations d WHERE d.stable_id=p.loser_id AND d.is_direct)
        UNION ALL SELECT x.loser_id,'NOT_SERVED' FROM {r}fm_members x LEFT ANTI JOIN awards_v a ON a.id=x.member_id
        UNION ALL SELECT p.loser_id,'NUMBER' FROM {r}fm_pairs p LEFT JOIN {r}fm_numbers n USING(loser_id)
          WHERE NOT COALESCE(n.keys=1 AND length(n.nk)>=4 AND n.nk RLIKE '[0-9]' AND NOT n.any_weak,false)
        UNION ALL SELECT p.loser_id,'FUNDERS' FROM {r}fm_pairs p LEFT JOIN {plan} a ON a.stable_id=p.loser_id
          LEFT JOIN {plan} b ON b.stable_id=p.target_id
          WHERE NOT COALESCE(a.funder_id=p.from_funder AND b.funder_id=p.to_funder AND p.from_funder<>p.to_funder,false)
        UNION ALL SELECT p.loser_id,'MOVED' FROM {r}fm_pairs p LEFT ANTI JOIN {r}fm_live l USING(loser_id)
        UNION ALL SELECT p.loser_id,'TARGET_UNIQUE' FROM {r}fm_pairs p LEFT JOIN {r}fm_number_owners o USING(loser_id)
          WHERE NOT COALESCE(o.has_target AND o.other_direct=0,false)
        UNION ALL SELECT p.loser_id,'TARGET_RETIRING' FROM {r}fm_pairs p JOIN {r}retirements_rule_proposed t ON t.old_id=p.target_id)""")
    pairs = c.count('fm_pairs', r + 'fm_pairs')
    c.count('fm_held', f"(SELECT DISTINCT loser_id FROM {r}fm_held) x")
    for row in c.sql(f"SELECT reason,count(DISTINCT loser_id) n FROM {r}fm_held GROUP BY 1").collect():
        c.counts['fm_held_' + row.reason.lower()] = int(row.n)
    c.zero('FUNDER_MOVED_HELD_FUSE', f"SELECT count(DISTINCT loser_id) n FROM {r}fm_held HAVING n>greatest(100,0.01*{pairs})")
    return c.artifact('migration_proven_fm', f"SELECT m.* FROM {mm} m LEFT ANTI JOIN {r}fm_held h ON h.loser_id=m.loser_id")


def link_conservation(c):
    """Tonight's retirements of the class: no paper keeps a link to a retired record, and every paper that linked to one links to
    its target (nih_fold's per-class contract, artifacts fm_*, gates FUNDER_MOVED_*). No-op when off."""
    if enabled(c):
        nih_fold._link_conservation(c, FUNDER_MOVED_CLASS, "fm_", "FUNDER_MOVED_")
