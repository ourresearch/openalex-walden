"""PUBLIC_DIRECT_FEED_TWIN: a grant listed twice for one funder, in two lists under two numbers, is served once (oxjob #3301).

Spain's AEI is served from its own list (aei_finder: the reference papers cite, title, summary, institution) and from the national
subsidy database (bdns_aei: a payment code such as SB96934233, the call's legal name as title, no papers). The numbers share
nothing, so a grant on both is served twice. A frozen, reviewed list (extra input feed_twins: rule, loser_number, target_number)
pairs them by grant number, not by OpenAlex id, because the funder's record may be created tonight: the mapping
(sources/aei_finder.sql) holds back a reference with a BDNS copy until the list names it. This is what title_lead_twin.py's
id-keyed list can't do; the pairs then go through the same retirement gates.

The copy's id redirects to the funder's record. Its raw row stays: from the next night it binds to that record, where it loses the
election on rank (award_source_rank.COPIES_FOR_FUNDER). A pair is:
  applied   both numbers already belong to one grant;
  waiting   either row is not loaded tonight: nothing is served twice, nothing is done (counted);
  held      its proof fails: both stay served tonight, counted by reason, tried again next night. FEED_TWIN_HELD_FUSE stops the
            run above max(100, 1% of the listed pairs). Rows are only added to the list: taking an applied one off would make the
            mapping hold the reference again while its copy stays redirected. The reasons:
    NOT_UNIQUE       a number belongs to more than one grant of its feed;
    AMOUNT           the two rows don't give the same amount and currency (rules with amounts_agree);
    FUNDER           either end is planned under another funder tonight;
    LOSER_SHARED     the copy has another observation (a paper, another source), whose data would ride the redirect;
    LOSER_NATIVE     the copy has a NATIVE key;
    LOSER_RETIRING   the copy already retires tonight by another rule or list;
    LOSER_IS_TARGET, TARGET_RETIRING   a chain with tonight's other retirements;
    MANIFEST_TARGET  an earlier manifest pair points at the copy (retired, it would fail that pair's check the next night);
    NOT_ACTIVE       either end is not an ACTIVE grant.
The copy then fills what the funder's own list leaves out (fill()): the start date, and that the award is a loan.
Without the input, every statement renders as before.
"""
import title_lead_twin
import unpublished_merges
from stable_award_ids import literal

FEED_TWIN_CLASS = 'PUBLIC_DIRECT_FEED_TWIN'
HELD_REASONS = ('NOT_UNIQUE', 'AMOUNT', 'FUNDER', 'LOSER_SHARED', 'LOSER_NATIVE', 'LOSER_RETIRING', 'LOSER_IS_TARGET', 'TARGET_RETIRING', 'NOT_ACTIVE')
# amounts_agree: False where the list pairs two records another way, because the copy has no amount or another one. Europe PMC's lists
# carry the funder's own grant numbers; our older copies of the same grants, from these funders' websites, carry made-up ones and have
# no papers (oxjob #1357). Paired on title and lead surname, one record on each side; ZonMw's on the number inside our old id.
# NIHR's are our own copy's numbers that a spreadsheet read as dates (15/01/2019 is the trial 15/01/19); the British Heart Foundation's are
# seven that our copy of its printed reports has wrong (FFS/CRTF/24/24624).
FEED_TWIN_RULES = {
    'aei_bdns': {'funder_id': 4320335598, 'loser_feed': 'bdns_aei', 'target_feed': 'aei_finder'},
    **{f'{feed}_epmc': {'funder_id': funder, 'loser_feed': feed, 'target_feed': 'europepmc_grants', 'amounts_agree': False} for feed, funder in (
        ('telethon', 4320321179), ('zonmw_projects_jsonapi', 4320321007), ('acmedsci', 4320320241), ('cruk', 4320319985),
        ('mq_mental_health', 4320324911), ('rnid', 4320320250), ('marie_curie', 4320320217), ('versus_arthritis', 4320327444),
        ('breast_cancer_now', 4320311542), ('blood_cancer_uk', 4320329013), ('nihr', 4320319990), ('bhf_annual_reports', 4320319992))},
}


def on(c):
    return c.has_extra('migration_manifest') and c.has_extra('feed_twins')   # the pairs join the manifest's set


def with_class(c, base):
    """The public twin classes, this one appended when the list is given."""
    return tuple(base) + ((FEED_TWIN_CLASS,) if on(c) else ())


def add(c, mm):
    """Runs after the manifest's own filters; returns mm plus tonight's proven pairs of this class."""
    if not on(c):
        return mm
    r, p = c.r, c.p
    c.artifact('fd_rules', "SELECT * FROM VALUES " + ",".join(
        f"({literal(name)},{int(x['funder_id'])},{literal(x['loser_feed'])},{literal(x['target_feed'])},{str(x.get('amounts_agree', True)).lower()})"
        for name, x in FEED_TWIN_RULES.items()) + " AS t(rule,funder_id,loser_feed,target_feed,amounts_agree)")
    c.artifact('fd_listed', "SELECT rule,lower(trim(loser_number)) loser_key,lower(trim(target_number)) target_key FROM feed_twins_v")
    c.zero('FEED_TWIN_LISTED_SHAPE', f"""SELECT l.* FROM {r}fd_listed l LEFT JOIN {r}fd_rules u ON u.rule=l.rule
      WHERE u.rule IS NULL OR NOT COALESCE(l.loser_key<>'' AND l.target_key<>'' AND l.loser_key<>l.target_key,false)""")
    c.zero('FEED_TWIN_ONE_TO_ONE', f"""SELECT rule,loser_key k FROM {r}fd_listed GROUP BY 1,2 HAVING count(*)<>1
      UNION ALL SELECT rule,target_key FROM {r}fd_listed GROUP BY 1,2 HAVING count(*)<>1""")
    # tonight's rows of the two feeds, by number: the grant each is bound to (a new record's id exists from this night's allocation)
    c.artifact('fd_rows', f"""SELECT u.rule,CASE WHEN b.payload.provenance=u.loser_feed THEN 'LOSER' ELSE 'TARGET' END side,b.award_key k,
        count(DISTINCT b.stable_id) grants,min(b.stable_id) stable_id,count(DISTINCT b.payload.amount) amounts,
        min(b.payload.amount) amount,min(b.payload.currency) currency
      FROM {r}bindings b JOIN {r}funder_canon f ON f.funder_id=b.source_funder_id
      JOIN {r}fd_rules u ON u.funder_id=f.canonical_funder_id AND b.payload.provenance IN (u.loser_feed,u.target_feed)
      WHERE b.is_direct GROUP BY 1,2,3""")
    c.artifact('fd_found', f"""SELECT l.rule,l.loser_key,l.target_key,lo.stable_id loser_id,ta.stable_id target_id,u.funder_id rule_funder_id,
        lo.grants=1 AND ta.grants=1 one_grant_each,
        NOT u.amounts_agree OR lo.amounts=1 AND ta.amounts=1 AND round(lo.amount,2)=round(ta.amount,2) AND lo.currency=ta.currency same_amount
      FROM {r}fd_listed l JOIN {r}fd_rules u ON u.rule=l.rule
      JOIN {r}fd_rows lo ON lo.rule=l.rule AND lo.side='LOSER' AND lo.k=l.loser_key
      JOIN {r}fd_rows ta ON ta.rule=l.rule AND ta.side='TARGET' AND ta.k=l.target_key""")
    c.artifact('fd_pairs', f"SELECT * FROM {r}fd_found WHERE loser_id<>target_id")
    retiring = f"SELECT old_id FROM {r}retirements_rule UNION SELECT loser_id FROM {mm}"
    kept = f"SELECT canonical_id FROM {r}retirements_rule UNION SELECT target_id FROM {mm}"
    c.artifact('fd_held', f"""SELECT DISTINCT loser_id,reason FROM (
        SELECT loser_id,'NOT_UNIQUE' reason FROM {r}fd_pairs WHERE NOT COALESCE(one_grant_each,false)
        UNION ALL SELECT loser_id,'AMOUNT' FROM {r}fd_pairs WHERE NOT COALESCE(same_amount,false)
        UNION ALL SELECT p.loser_id,'FUNDER' FROM {r}fd_pairs p LEFT JOIN {r}ownership_plan a ON a.stable_id=p.loser_id
          LEFT JOIN {r}ownership_plan b ON b.stable_id=p.target_id
          WHERE NOT COALESCE(a.funder_id=p.rule_funder_id AND b.funder_id=p.rule_funder_id,false)
        UNION ALL SELECT p.loser_id,'LOSER_SHARED' FROM {r}fd_pairs p JOIN {r}bindings b ON b.stable_id=p.loser_id
          GROUP BY p.loser_id HAVING count(*)<>1
        UNION ALL SELECT p.loser_id,'LOSER_NATIVE' FROM {r}fd_pairs p JOIN {p}award_keys k ON k.stable_id=p.loser_id AND k.key_type='NATIVE'
        UNION ALL SELECT p.loser_id,'LOSER_RETIRING' FROM {r}fd_pairs p JOIN ({retiring}) t ON t.old_id=p.loser_id
        UNION ALL SELECT p.loser_id,'LOSER_IS_TARGET' FROM {r}fd_pairs p JOIN ({kept}) t ON t.canonical_id=p.loser_id
        UNION ALL SELECT p.loser_id,'MANIFEST_TARGET' FROM {r}fd_pairs p JOIN migration_manifest_v m ON m.target_id=p.loser_id
        UNION ALL SELECT p.loser_id,'TARGET_RETIRING' FROM {r}fd_pairs p JOIN ({retiring}) t ON t.old_id=p.target_id
        UNION ALL SELECT p.loser_id,'NOT_ACTIVE' FROM {r}fd_pairs p LEFT JOIN {r}entities_allocated l ON l.stable_id=p.loser_id
          LEFT JOIN {r}entities_allocated t ON t.stable_id=p.target_id WHERE NOT COALESCE(l.status='ACTIVE' AND t.status='ACTIVE',false))""")
    listed, found = c.count('fd_listed_pairs', r + 'fd_listed'), c.count('fd_found_pairs', r + 'fd_found')
    c.counts['fd_waiting'] = listed - found
    c.counts['fd_applied'] = found - c.count('fd_pending_pairs', r + 'fd_pairs')
    c.count('fd_held', f"(SELECT DISTINCT loser_id FROM {r}fd_held) x")
    for row in c.sql(f"SELECT reason,count(DISTINCT loser_id) n FROM {r}fd_held GROUP BY 1").collect():
        c.counts['fd_held_' + row.reason.lower()] = int(row.n)
    c.zero('FEED_TWIN_HELD_FUSE', f"SELECT count(DISTINCT loser_id) n FROM {r}fd_held HAVING n>greatest(100,0.01*{listed})")
    return c.artifact('migration_with_feed_twins', f"""SELECT loser_id,target_id,evidence_class,evidence_json FROM {mm}
      UNION ALL SELECT p.loser_id,p.target_id,{literal(FEED_TWIN_CLASS)},to_json(named_struct('rule',p.rule,'loser_number',p.loser_key,'target_number',p.target_key))
      FROM {r}fd_pairs p LEFT ANTI JOIN {r}fd_held h ON h.loser_id=p.loser_id""")


def fill(c, metadata):
    """The copy's row, now bound to the funder's record, gives the two facts the funder's list doesn't publish:
      start date   where the record has none; start_year becomes its year (AEI's list gives only the call's year, usually one
                   year early). BDNS's date is the day the award was granted;
      loan         where the record says only 'grant' or 'infrastructure' (AEI's list doesn't say which awards are loans).
    amount_usd follows from the date (award_usd.py). Field order is kept."""
    if not on(c):
        return metadata
    r = c.r
    c.artifact('fd_donors', f"""SELECT b.stable_id target_id,u.target_feed,b.payload.start_date,b.payload.funding_type
      FROM {r}bindings_final b JOIN {r}funder_canon f ON f.funder_id=b.source_funder_id
      JOIN {r}fd_rules u ON u.funder_id=f.canonical_funder_id AND b.payload.provenance=u.loser_feed WHERE b.is_direct
      QUALIFY row_number() OVER(PARTITION BY b.stable_id ORDER BY b.payload.updated_date DESC NULLS LAST,b.observation_key)=1""")
    c.artifact('fd_fills', f"""SELECT d.target_id,CASE WHEN m.payload.start_date IS NULL THEN d.start_date END start_date,
        CASE WHEN d.funding_type='loan' AND m.payload.funding_type IN ('grant','infrastructure') THEN 'loan' END funding_type
      FROM {r}fd_donors d JOIN {metadata} m ON m.stable_id=d.target_id AND m.payload.provenance=d.target_feed""")
    c.count('fd_start_date_fills', f"(SELECT 1 x FROM {r}fd_fills WHERE start_date IS NOT NULL) x")
    c.count('fd_loan_fills', f"(SELECT 1 x FROM {r}fd_fills WHERE funding_type IS NOT NULL) x")
    new = {'start_date': 'coalesce(d.start_date,m.payload.start_date)', 'start_year': 'coalesce(year(d.start_date),m.payload.start_year)',
           'funding_type': 'coalesce(d.funding_type,m.payload.funding_type)'}
    fields = c.spark.table(metadata).schema['payload'].dataType.fieldNames()
    cols = ",".join(f"{new.get(f, f'm.payload.`{f}`')} AS `{f}`" for f in fields)
    return c.artifact('award_metadata_fd_filled', f"""SELECT m.* EXCEPT(payload),struct({cols}) payload
      FROM {metadata} m LEFT JOIN {r}fd_fills d ON d.target_id=m.stable_id""")


def link_conservation(c):
    """Tonight's retirements of the class, strict: no link is left on a copy, every link it had moves, the target keeps its own.
    AEI's BDNS copies had no paper links when the list was built (12 Dec 2026)."""
    if on(c) or unpublished_merges.left(c, FEED_TWIN_CLASS):
        title_lead_twin.conserve_class(c, FEED_TWIN_CLASS, 'fd', 'FEED_TWIN')
