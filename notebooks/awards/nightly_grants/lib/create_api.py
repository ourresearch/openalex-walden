"""API hydration ported from deployed stableid-r1-prod lib/create_api.py; content-hash expression preserved verbatim."""
import re
from pathlib import Path
from stable_award_ids import ident
import award_country
import award_investigators
import award_proposals
import award_research_scope
import nih_fold
import number_years
import org_id_rors

EMPTY_ANSWERS='SELECT CAST(NULL AS STRING) raw_affiliation_string,CAST(NULL AS ARRAY<BIGINT>) institution_ids WHERE false'
LINK_COLUMNS=('parent_awards_full','sub_awards_full')                          # sub-award links (award_relations.py, 10-01)
FLOW_COLUMNS=('amount_usd','amount_usd_basis','recipient_countries_full','recipient_regions_full','research_scope')   # funding-flows release (oxjob #1570)
FLOW_PRESENT=("amount_usd IS NOT NULL","size(recipient_countries_full)>0","size(recipient_regions_full)>0","research_scope IS NOT NULL")
FLOW_TEXT={'amount_usd':'CAST(amount_usd AS STRING)','amount_usd_basis':'amount_usd_basis','recipient_countries_full':'to_json(recipient_countries_full)',
           'recipient_regions_full':'to_json(recipient_regions_full)','research_scope':'to_json(research_scope)'}


def legacy_flow_hash_expression(base,cols):
    """The content hash over the columns a table has. Sub-award links: an award with none hashes exactly as before (10-01).
    Funding-flows fields: an award with none of them hashes exactly as it did with links alone, so the 9.3M awards known only
    from paper metadata (no amount, no recipient, no research scope) never move; yesterday's table may predate any of the columns."""
    links=set(LINK_COLUMNS)<=cols
    flows=[x for x in FLOW_COLUMNS if x in cols]
    no_links="coalesce(size(parent_awards_full),0)=0 AND coalesce(size(sub_awards_full),0)=0" if links else "true"
    with_links=(f"xxhash64(concat_ws('|',CAST({base} AS STRING),to_json(parent_awards_full),to_json(sub_awards_full)))" if links else base)
    if not flows:
        return f"CASE WHEN {no_links} THEN {base} ELSE {with_links} END" if links else base
    present=" OR ".join(p for p in FLOW_PRESENT if any(p.startswith(x) or x in p for x in flows)) or "false"
    parts=[f"CAST({base} AS STRING)","to_json(parent_awards_full)" if links else "''","to_json(sub_awards_full)" if links else "''"]
    parts+=[FLOW_TEXT[x] if x in flows else "''" for x in FLOW_COLUMNS]
    with_flows=f"xxhash64(concat_ws('|',{','.join(parts)}))"
    return (f"CASE WHEN {no_links} AND NOT ({present}) THEN {base} WHEN NOT ({present}) THEN {with_links} ELSE {with_flows} END")


ENRICH_COLUMNS=('keywords','sustainable_development_goals')   # AwardTopics (oxjob #2125)


BY_YEAR_COLUMN='amounts_by_year'   # amounts by year (nih_fold.by_year_relation, oxjob #2326 decision 6)
BASIS_COLUMN='start_year_basis'   # number_years.py with "mark": 'grant_number' where the start year was read from the number
YEAR_ANCHOR='oa.start_year, oa.end_year,'
ALTERNATE_IDS_COLUMN=nih_fold.ALTERNATE_IDS   # an NIH project's old numbers (nih_fold.alternate_ids_relation, oxjob #2326, IAMHRF ask 3)
PROPOSALS_COLUMN=award_proposals.FIELD   # funded proposals' public text (proposals/award_proposals.csv, oxjob #2933)


def hash_expression(base, cols):
    """Empty recipients preserve the prior release hash exactly, including its flow wrapper; so do empty keywords and SDGs, and
    an empty amounts_by_year (every award but the NIH projects that gain a list keeps its hash and its updated_date)."""
    old = legacy_flow_hash_expression(base, cols)
    if 'recipients_full' in cols:
        old = (f"CASE WHEN coalesce(size(recipients_full),0)=0 THEN {old} "
               f"ELSE xxhash64(concat_ws('|',CAST(({old}) AS STRING),to_json(recipients_full))) END")
    if set(ENRICH_COLUMNS) <= cols:
        old = (f"CASE WHEN coalesce(size(keywords),0)=0 AND coalesce(size(sustainable_development_goals),0)=0 THEN {old} "
               f"ELSE xxhash64(concat_ws('|',CAST(({old}) AS STRING),to_json(keywords),to_json(sustainable_development_goals))) END")
    if BY_YEAR_COLUMN in cols:
        old = (f"CASE WHEN coalesce(size({BY_YEAR_COLUMN}),0)=0 THEN {old} "
               f"ELSE xxhash64(concat_ws('|',CAST(({old}) AS STRING),to_json({BY_YEAR_COLUMN}))) END")
    if BASIS_COLUMN in cols:   # an award with no basis hashes as before, so turning the mark on or off re-sends only the awards it marks
        old = f"CASE WHEN {BASIS_COLUMN} IS NULL THEN {old} ELSE xxhash64(concat_ws('|',CAST(({old}) AS STRING),{BASIS_COLUMN})) END"
    if ALTERNATE_IDS_COLUMN in cols:   # likewise an empty list of old numbers: only the NIH projects that gain one are resent
        old = (f"CASE WHEN coalesce(size({ALTERNATE_IDS_COLUMN}),0)=0 THEN {old} "
               f"ELSE xxhash64(concat_ws('|',CAST(({old}) AS STRING),to_json({ALTERNATE_IDS_COLUMN}))) END")
    if PROPOSALS_COLUMN in cols:   # likewise no proposal: only the awards that gain a link are resent (oxjob #2933)
        old = (f"CASE WHEN coalesce(size({PROPOSALS_COLUMN}),0)=0 THEN {old} "
               f"ELSE xxhash64(concat_ws('|',CAST(({old}) AS STRING),to_json({PROPOSALS_COLUMN}))) END")
    return old


def with_alternate_ids(payload,relation):
    """The payload, each NIH project's old numbers ([] for every other award; oxjob #2326, IAMHRF ask 3) and the release id."""
    alt=ALTERNATE_IDS_COLUMN
    return (f'SELECT a.*,COALESCE(alt.{alt},ARRAY()) {alt},:rid release_id FROM ({payload}) a '
            f'LEFT JOIN {relation} alt ON alt.id=a.id')


SORTED_ON_READ=('institution_awarded','institution_awarded_full')


def previous_sorted(prev,cols):
    """Yesterday's table with institution_awarded(_full) sorted as api_payload.sql now builds them (pa1014-det). Before that patch the
    arrays were stored in shuffle order; hashing yesterday as stored would re-stamp ~115k awards (10-14 replay: 114,787) whose
    institutions did not change. Sorting is idempotent, so this stays harmless once every stored array is sorted."""
    if not set(SORTED_ON_READ)<=set(cols):
        return prev
    return (f"(SELECT * EXCEPT({','.join(SORTED_ON_READ)}),"+",".join(f"array_sort({x}) {x}" for x in SORTED_ON_READ)+f" FROM {prev}) p")


def answers_relation(c):
    """The affiliation matcher's answers (optional input `affiliation_answers`, oxjob #1386): a string it has answered takes its
    institution ids, every other string stays on the legacy lookup. Not configured = every string on the legacy lookup."""
    if c.has_extra('affiliation_answers'):
        c.zero('MATCHER_ANSWERS_UNIQUE','SELECT raw_affiliation_string FROM affiliation_answers_v GROUP BY raw_affiliation_string HAVING count(*)<>1')
        return 'affiliation_answers_v'
    return c.artifact('affiliation_answers_empty',EMPTY_ANSWERS)


def lead_organisation_sources(c):
    """The sources whose matched lead organisation is the institution of a grant that names a person and has no other (config
    `lead_organisation_sources`, a list of provenances; oxjob #2032). Absent or [] = none: every grant keeps the institutions its
    affiliation names give."""
    sources=c.config.get('lead_organisation_sources',[])
    c.require(isinstance(sources,list) and all(isinstance(s,str) and re.fullmatch('[a-z0-9_.]+',s) for s in sources),'LEAD_ORGANISATION_SOURCES_INVALID')
    return ','.join(f"'{s}'" for s in sources) or 'NULL'


def run(c):
    c.guard(); r=c.r
    c.zero('API_INPUT_RESOLUTION',f"SELECT a.* FROM {r}awards_candidate a LEFT ANTI JOIN {r}resolve_candidate e ON e.owner_id=a.id AND e.stable_id=a.id AND e.status='ACTIVE'")
    c.zero('API_INPUT_RELEASE',f'SELECT * FROM {r}awards_candidate WHERE release_id<>:rid OR release_id IS NULL')
    c.zero('INSTITUTION_LOOKUP_UNIQUE','SELECT raw_affiliation_string FROM affiliation_lookup_v GROUP BY raw_affiliation_string HAVING count(*)<>1')
    c.zero('INSTITUTION_API_UNIQUE','SELECT id FROM institutions_api_v GROUP BY id HAVING count(*)<>1')
    template=(Path(c.config['package_root'])/'sql/api_payload.sql').read_text()
    template=template.replace('{AWARDS}',r+'awards_candidate').replace('{ANSWERS}',answers_relation(c))
    template=template.replace('{COUNTRY_LOOKUP}',award_country.lookup_relation_sql(c.config['package_root']))   # country/award_country_lookup.csv, validated
    template=template.replace('{INVESTIGATOR_LINKS}',award_investigators.links_relation(c))   # oxjob #1847: author on each investigator (optional input)
    template=template.replace('{ORG_ID_RORS}',org_id_rors.relation(c))   # oxjob #123.5: RNSR lab code -> ROR (optional config key)
    template=template.replace('{AMOUNTS_BY_YEAR}',nih_fold.by_year_relation(c))   # oxjob #2326 decision 6: NIH project years, else []
    template=template.replace('{LEAD_ORGANISATION_SOURCES}',lead_organisation_sources(c))
    basis=number_years.marked(c)
    if basis:   # the mark (number_years.py) rides next to the year it explains
        c.require(template.count(YEAR_ANCHOR)==1,'API_PAYLOAD_YEAR_ANCHOR')
        template=template.replace(YEAR_ANCHOR,YEAR_ANCHOR+' oa.'+BASIS_COLUMN+',')
    template=award_proposals.attach(template,award_proposals.relation(c))   # oxjob #2933: the reviewed crosswalk while switched on, else []
    c.artifact('api_payload',with_alternate_ids(template,nih_fold.alternate_ids_relation(c)))
    award_research_scope.run(c,'api_payload')          # research flag reads the matched institutions (Kyle's 10-08 rule): after the payload
    prev='previous_api_v'   # yesterday's published awards_api, bound at run start (was the release's api_final pin)
    # The country guard only removes matches. A broken lookup or institutions table would remove most of them: stop instead.
    fuse=float(c.config.get('institution_drop_fuse',0.10))
    c.zero('INSTITUTION_AWARDED_DROP_FUSE',f"""SELECT now_n,prev_n FROM (SELECT (SELECT count(*) FROM {r}api_payload WHERE size(institution_awarded)>0) now_n,
      (SELECT count(*) FROM {prev} WHERE size(institution_awarded)>0) prev_n) WHERE now_n<(1-{fuse})*prev_n""")
    base=(Path(c.config['package_root'])/'sql/api_hash_expression.sql').read_text().strip()
    prev_cols=set(c.sql(f'SELECT * FROM {prev} LIMIT 0').columns)
    c.artifact('previous_api_hash',f'SELECT id,updated_date,{hash_expression(base,prev_cols)} content_hash FROM {previous_sorted(prev,prev_cols)}')
    c.zero('PREVIOUS_API_HASH_UNIQUE',f'SELECT id FROM {r}previous_api_hash GROUP BY id HAVING count(*)<>1')
    cols=prev_cols-{BASIS_COLUMN}|({BASIS_COLUMN} if basis else set())   # tonight's payload has the basis only while marked
    expression=hash_expression(base,cols|set(LINK_COLUMNS)|set(FLOW_COLUMNS)|{'recipients_full'}|set(ENRICH_COLUMNS)|{BY_YEAR_COLUMN,ALTERNATE_IDS_COLUMN,PROPOSALS_COLUMN})
    c.artifact('new_api_hash',f'SELECT id,{expression} content_hash FROM {r}api_payload')
    c.artifact('api_candidate',f"""SELECT a.* EXCEPT(updated_date),
      CASE WHEN p.id IS NULL OR NOT(n.content_hash <=> p.content_hash) THEN date_trunc('SECOND',CAST(:ts AS TIMESTAMP)) ELSE p.updated_date END updated_date
      FROM {r}api_payload a JOIN {r}new_api_hash n USING(id) LEFT JOIN {r}previous_api_hash p USING(id)""")
    c.zero('API_UNIQUE',f'SELECT id FROM {r}api_candidate GROUP BY id HAVING count(*)<>1 OR id IS NULL')
    c.zero('API_SET_EQUAL',f'(SELECT id FROM {r}api_candidate EXCEPT SELECT id FROM {r}awards_candidate) UNION ALL (SELECT id FROM {r}awards_candidate EXCEPT SELECT id FROM {r}api_candidate)')
    c.zero('API_UPDATED_DATE',f'SELECT id FROM {r}api_candidate WHERE updated_date IS NULL')
    c.zero('API_UNCHANGED_DATES',f'SELECT a.id FROM {r}api_candidate a JOIN {r}new_api_hash n USING(id) JOIN {r}previous_api_hash p USING(id) WHERE n.content_hash=p.content_hash AND NOT(a.updated_date <=> p.updated_date)')
    c.count('api',r+'api_candidate')
