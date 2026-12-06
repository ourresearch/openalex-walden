"""Funder exports (oxjob #3033): what a funder's Data health tab, inbox and link-source view read, rebuilt every night.

Published where users-api already reads walden's curation output (the curation receipts, oxjob #2007): Delta tables in
`openalex.curations`, read through the Databricks SQL Statement API. users-api pulls the rows whose `changed_run_date` is the
last run's (as it pulls receipts), keeps them in Postgres and serves them; `funder_export_runs` gets a row once a run is complete.
  funder_exports       (funder_id, kind, payload JSON, content_hash, changed_run_date, updated_at)
                       kind 'data_health': the public Data health tab (GET /funders/<F>/data-health)
                       kind 'suggested_claims': grants and unresolved numbers that look like this funder's (inbox)
  funder_link_sources  (funder_id, work_id, target, award_id, source, status): every funding claim on the funder, with the source
                       that made it (GET /funders/<F>/link-sources?award=|work=); private to the funder and staff
  funder_export_runs   (run_date, published_at, funders, changed)

Inputs are the night's served tables: openalex.awards.awards_api (the grants as served), work_funding_links (every claim with
its source), the funder name matcher's answers and numbers, openalex.funders.funders, and the Funder Curations job's formats,
names and outcomes."""
from funder_curations import number_shape_sql

TABLES = dict(
    awards="openalex.awards.awards_api",
    links="openalex.awards.work_funding_links",
    funders="openalex.funders.funders",
    resolution="openalex.funders.funder_mention_resolution",
    number_resolution="openalex.funders.funder_mention_number_resolution",
    mentions="openalex.funders.funder_mentions",
    mention_numbers="openalex.funders.funder_mention_numbers",
    patterns="openalex.funders.funder_curated_number_patterns",
    names="openalex.funders.funder_curated_names",
    outcomes="openalex.funders.funder_curation_outcomes",
    exports="openalex.curations.funder_exports",
    link_sources="openalex.curations.funder_link_sources",
    runs="openalex.curations.funder_export_runs",
)
DDL = {
    "exports": "(funder_id BIGINT, kind STRING, payload STRING, content_hash BIGINT, changed_run_date DATE, updated_at TIMESTAMP)",
    "link_sources": "(funder_id BIGINT, work_id BIGINT, target STRING, award_id BIGINT, source STRING, status STRING)",
    "runs": "(run_date DATE, published_at TIMESTAMP, funders BIGINT, changed BIGINT)",
}
# the field-completeness panel (the scoping doc's 15 fields), in order
FIELDS = ("title", "description", "amount", "currency", "start_date", "end_date", "funder_scheme", "funding_type",
          "lead_investigator", "investigator_orcid", "investigator_author", "institution", "institution_ror", "doi", "landing_page_url")
TOP = 100
# the paper-side provenances, as nightly_grants/lib/work_awards.DEPOSITED lists them (a test keeps every copy equal);
# crossref_work is a grant DOI, decided first
DEPOSITED = "('crossref_work_funders','crossref_work.grants','crossref_work','europepmc_work_funders','datacite_work_funders','pubmed_work_funders')"
NK = "lower(regexp_replace(coalesce({},''),'[^A-Za-z0-9]',''))"   # a grant number's letters and digits


def source_bucket_sql(col):
    """Where a grant record came from, for the 'counts by source' panel (provenance stays in the payload too)."""
    return (f"CASE WHEN {col}='funder_upload' THEN 'funder_upload' WHEN {col}='researcher' THEN 'researcher'"
            f" WHEN {col} IN ('crossref_work','datacite') THEN 'grant_doi'"
            f" WHEN {col} IN {DEPOSITED} THEN 'paper_metadata'"
            f" WHEN {col} LIKE 'usaspending%' OR {col} LIKE 'iati%' OR {col} LIKE '%_iati' OR {col} LIKE 'openaire_%'"
            f" OR {col} LIKE 'dimensions_%' THEN 'aggregator' ELSE 'funder_data' END")


def flags_sql(t=TABLES):
    """One row per served grant with a funder: the completeness flags and what the panels group by."""
    some = lambda arr, cond: f"size(filter(coalesce({arr},array()),x -> {cond}))>0"
    return f"""SELECT funder_id,id,funder_award_id,display_name,start_year,date_format(created_date,'yyyy-MM') created_month,provenance,
        {source_bucket_sql('provenance')} source,
        coalesce(trim(display_name),'')<>'' f_title,coalesce(trim(description),'')<>'' f_description,amount IS NOT NULL f_amount,
        coalesce(trim(currency),'')<>'' f_currency,(start_date IS NOT NULL OR start_year IS NOT NULL) f_start_date,
        (end_date IS NOT NULL OR end_year IS NOT NULL) f_end_date,coalesce(trim(funder_scheme),'')<>'' f_funder_scheme,
        coalesce(trim(funding_type),'')<>'' f_funding_type,lead_investigator IS NOT NULL f_lead_investigator,
        {some('investigators_full', "coalesce(x.orcid,'')<>''")} f_investigator_orcid,
        {some('investigators_full', 'x.author.id IS NOT NULL')} f_investigator_author,
        ({some('institution_awarded', 'x.id IS NOT NULL')} OR {some('investigators_full', "coalesce(x.affiliation.name,'')<>''")}) f_institution,
        ({some('institution_awarded', 'x.ror IS NOT NULL')} OR {some('investigators_full', "size(filter(coalesce(x.affiliation.ids,array()),i -> upper(i.type)='ROR'))>0")}) f_institution_ror,
        coalesce(trim(doi),'')<>'' f_doi,coalesce(trim(landing_page_url),'')<>'' f_landing_page_url,
        coalesce(funded_outputs_count,0)>0 has_output
      FROM {t['awards']} WHERE funder_id IS NOT NULL"""


def data_health_sql(flags, t=TABLES, run_date="current_date()"):
    """(funder_id, payload) for every funder with a grant or a served work, or with duplicate records."""
    nk = NK.format
    served = "funder_id IS NOT NULL AND (status='served' OR (target='award' AND status='suppressed'))"   # funding_links.SERVED
    completeness = ",".join(f"'{f}',round(count_if(f_{f})/count(*),4)" for f in FIELDS)
    counts = ",".join(f"'{f}',count_if(f_{f})" for f in FIELDS)
    return f"""WITH f AS (SELECT * FROM {flags}),
      totals AS (SELECT funder_id,count(*) records,named_struct({completeness}) completeness,named_struct({counts}) completeness_counts
        FROM f GROUP BY funder_id),
      by_year AS (SELECT funder_id,array_sort(collect_list(named_struct('year',start_year,'records',n,'with_output',w,
          'share_with_output',round(w/n,4)))) by_start_year
        FROM (SELECT funder_id,start_year,count(*) n,count_if(has_output) w FROM f WHERE start_year IS NOT NULL GROUP BY 1,2) y GROUP BY funder_id),
      by_month AS (SELECT funder_id,array_sort(collect_list(named_struct('month',created_month,'records',n))) by_created_month
        FROM (SELECT funder_id,created_month,count(*) n FROM f WHERE created_month IS NOT NULL GROUP BY 1,2) m GROUP BY funder_id),
      by_prov AS (SELECT funder_id,array_sort(collect_list(named_struct('source',source,'provenance',provenance,'records',n))) by_provenance
        FROM (SELECT funder_id,source,provenance,count(*) n FROM f GROUP BY 1,2,3) p GROUP BY funder_id),
      wf AS (SELECT DISTINCT work_id,funder_id FROM {t['links']} WHERE {served}),
      wn AS (SELECT DISTINCT work_id,funder_id FROM {t['links']} WHERE target='award' AND status='served' AND funder_id IS NOT NULL),
      works AS (SELECT wf.funder_id,count(*) works,count(wn.work_id) with_number FROM wf LEFT JOIN wn ON wn.work_id=wf.work_id
        AND wn.funder_id=wf.funder_id GROUP BY wf.funder_id),
      an AS (SELECT DISTINCT funder_id,{nk('funder_award_id')} nk FROM f WHERE funder_award_id IS NOT NULL),
      mn AS (SELECT r.funder_id,{nk('r.award_id')} nk,min(r.award_id) number,count(DISTINCT m.work_id) works
        FROM {t['number_resolution']} r JOIN {t['mentions']} m ON m.mention_id=r.mention_id
        WHERE r.kept AND r.funder_id IS NOT NULL GROUP BY 1,2),
      unres AS (SELECT mn.funder_id,count(*) n,transform(slice(array_sort(collect_list(named_struct('neg',-mn.works,'number',mn.number,
          'works',mn.works))),1,{TOP}),x -> named_struct('number',x.number,'works',x.works)) top
        FROM mn LEFT ANTI JOIN an ON an.funder_id=mn.funder_id AND an.nk=mn.nk WHERE mn.nk<>'' GROUP BY mn.funder_id),
      dup_groups AS (
        SELECT funder_id,'same_number' reason,array_sort(collect_set(concat('https://openalex.org/G',CAST(id AS STRING)))) ids
          FROM f WHERE funder_award_id IS NOT NULL AND {nk('funder_award_id')}<>'' GROUP BY funder_id,{nk('funder_award_id')} HAVING count(DISTINCT id)>1
        UNION ALL
        SELECT funder_id,'same_title_and_year',array_sort(collect_set(concat('https://openalex.org/G',CAST(id AS STRING))))
          FROM f WHERE length(trim(display_name))>=20 AND start_year IS NOT NULL GROUP BY funder_id,lower(trim(display_name)),start_year
          HAVING count(DISTINCT id)>1),
      dups AS (SELECT funder_id,count(*) n,slice(array_sort(collect_list(named_struct('ids',ids,'reason',reason))),1,{TOP}) groups
        FROM dup_groups GROUP BY funder_id),
      fit AS (SELECT f.funder_id,f.id,f.funder_award_id,bool_or(regexp_like(upper(trim(f.funder_award_id)),p.regex)) ok
        FROM f JOIN {t['patterns']} p ON p.funder_id=f.funder_id WHERE f.funder_award_id IS NOT NULL GROUP BY 1,2,3),
      misfit AS (SELECT funder_id,count_if(NOT ok) n,count(*) checked,slice(array_sort(collect_list(CASE WHEN NOT ok THEN named_struct(
          'award',concat('https://openalex.org/G',CAST(id AS STRING)),'number',funder_award_id) END)),1,20) sample FROM fit GROUP BY funder_id),
      live AS (SELECT funder_id,display_name,lower(regexp_extract(coalesce(ror_id,''),'([0-9a-z]{{9}})$',1)) rk,lower(trim(display_name)) dn
        FROM {t['funders']} WHERE merge_into_id IS NULL),
      dupf_rows AS (SELECT x.funder_id,y.funder_id other_id,y.display_name,
          CASE WHEN x.rk<>'' AND x.rk=y.rk THEN 'same_ror' ELSE 'same_name' END reason
        FROM live x JOIN live y ON x.funder_id<>y.funder_id AND ((x.rk<>'' AND x.rk=y.rk) OR x.dn=y.dn)
        UNION ALL SELECT o.funder_id,try_cast(regexp_extract(o.detail,'([0-9]+)$',1) AS BIGINT),fl.display_name,'merge_requested'
        FROM {t['outcomes']} o LEFT JOIN {t['funders']} fl ON fl.funder_id=try_cast(regexp_extract(o.detail,'([0-9]+)$',1) AS BIGINT)
        WHERE o.property='merge_into' AND o.outcome='held_unchecked'),
      dupf AS (SELECT funder_id,array_sort(collect_list(named_struct('id',concat('https://openalex.org/F',CAST(other_id AS STRING)),
          'display_name',display_name,'reason',reason))) records FROM dupf_rows GROUP BY funder_id),
      ids AS (SELECT funder_id FROM totals UNION SELECT funder_id FROM works UNION SELECT funder_id FROM dupf)
      SELECT i.funder_id,to_json(named_struct(
        'funder',concat('https://openalex.org/F',CAST(i.funder_id AS STRING)),'as_of',CAST({run_date} AS STRING),
        'records',named_struct('total',coalesce(t.records,0),'by_start_year',coalesce(y.by_start_year,array()),
          'by_created_month',coalesce(m.by_created_month,array())),
        'by_provenance',coalesce(p.by_provenance,array()),
        'completeness',t.completeness,'completeness_counts',t.completeness_counts,
        'works_naming_funder',named_struct('works',coalesce(w.works,0),'with_number',coalesce(w.with_number,0),
          'share_with_number',CASE WHEN coalesce(w.works,0)>0 THEN round(w.with_number/w.works,4) END),
        'issues',named_struct(
          'unresolved_numbers',named_struct('count',coalesce(u.n,0),'top',coalesce(u.top,array())),
          'likely_duplicates',named_struct('count',coalesce(d.n,0),'groups',coalesce(d.groups,array())),
          'numbers_not_fitting_formats',named_struct('count',coalesce(mf.n,0),'checked',coalesce(mf.checked,0),'sample',coalesce(mf.sample,array())),
          'duplicate_funder_records',coalesce(df.records,array())))) payload
      FROM ids i LEFT JOIN totals t ON t.funder_id=i.funder_id LEFT JOIN by_year y ON y.funder_id=i.funder_id
      LEFT JOIN by_month m ON m.funder_id=i.funder_id LEFT JOIN by_prov p ON p.funder_id=i.funder_id
      LEFT JOIN works w ON w.funder_id=i.funder_id LEFT JOIN unres u ON u.funder_id=i.funder_id
      LEFT JOIN dups d ON d.funder_id=i.funder_id LEFT JOIN misfit mf ON mf.funder_id=i.funder_id
      LEFT JOIN dupf df ON df.funder_id=i.funder_id"""


def suggested_claims_sql(t=TABLES):
    """(funder_id, payload) for every funder with a curated format or name: grants served under another funder (or none) whose
    number has the shape of one of its example formats, and numbers on unresolved funder names that are its curated names or have
    that shape. Shapes join by equality (a regex format is used for checks, not for this scan of every grant)."""
    shape = number_shape_sql
    return f"""WITH p AS (SELECT DISTINCT funder_id,shape FROM {t['patterns']} WHERE shape IS NOT NULL AND shape<>''),
      ash AS (SELECT id,funder_id,funder_award_id,display_name,coalesce(funded_outputs_count,0) outputs,{shape('funder_award_id')} shape
        FROM {t['awards']} WHERE funder_award_id IS NOT NULL),
      grants AS (SELECT p.funder_id,a.id,a.funder_award_id,a.funder_id current_funder,a.display_name,a.outputs FROM p JOIN ash a ON a.shape=p.shape
        WHERE a.funder_id IS NULL OR a.funder_id<>p.funder_id),
      g AS (SELECT funder_id,count(*) n,transform(slice(array_sort(collect_list(named_struct('neg',-outputs,'id',id,'number',funder_award_id,
          'current_funder',current_funder,'title',display_name,'outputs',outputs))),1,{TOP * 5}),x -> named_struct(
          'award',concat('https://openalex.org/G',CAST(x.id AS STRING)),'number',x.number,
          'current_funder',CASE WHEN x.current_funder IS NOT NULL THEN concat('https://openalex.org/F',CAST(x.current_funder AS STRING)) END,
          'title',x.title,'outputs',x.outputs,'reason','fits_format')) top FROM grants GROUP BY funder_id),
      open_numbers AS (SELECT m.work_id,m.name_key,n.award_id number,{shape('n.award_id')} shape FROM {t['resolution']} r
        JOIN {t['mentions']} m ON m.mention_id=r.mention_id JOIN {t['mention_numbers']} n ON n.mention_id=r.mention_id WHERE r.funder_id IS NULL),
      nm AS (SELECT DISTINCT funder_id,name_key FROM {t['names']} WHERE rule='alternate'),
      hits AS (SELECT p.funder_id,o.number,o.work_id,'fits_format' reason FROM open_numbers o JOIN p ON p.shape=o.shape
        UNION ALL SELECT nm.funder_id,o.number,o.work_id,'curated_name' FROM open_numbers o JOIN nm ON nm.name_key=o.name_key),
      u AS (SELECT funder_id,count(DISTINCT number) n,transform(slice(array_sort(collect_list(named_struct('neg',-works,'number',number,
          'works',works,'reason',reason))),1,{TOP}),x -> named_struct('number',x.number,'works',x.works,'reason',x.reason)) top
        FROM (SELECT funder_id,number,min(reason) reason,count(DISTINCT work_id) works FROM hits GROUP BY 1,2) h GROUP BY funder_id),
      ids AS (SELECT funder_id FROM p UNION SELECT funder_id FROM nm)
      SELECT i.funder_id,to_json(named_struct('funder',concat('https://openalex.org/F',CAST(i.funder_id AS STRING)),
        'grants',named_struct('count',coalesce(g.n,0),'top',coalesce(g.top,array())),
        'unresolved_numbers',named_struct('count',coalesce(u.n,0),'top',coalesce(u.top,array())))) payload
      FROM ids i LEFT JOIN g ON g.funder_id=i.funder_id LEFT JOIN u ON u.funder_id=i.funder_id"""


def link_sources_sql(t=TABLES):
    return f"""SELECT funder_id,work_id,target,award_id,source,status FROM {t['links']} WHERE funder_id IS NOT NULL AND work_id IS NOT NULL"""


def merge_exports_sql(tonight, t=TABLES, run_date="current_date()"):
    """Only a payload that changed moves changed_run_date (users-api's pull key); a funder or kind gone tonight is deleted."""
    return f"""MERGE INTO {t['exports']} x USING (SELECT funder_id,kind,payload,xxhash64(payload) content_hash FROM {tonight}) s
      ON x.funder_id=s.funder_id AND x.kind=s.kind
      WHEN MATCHED AND NOT (x.content_hash <=> s.content_hash) THEN UPDATE SET x.payload=s.payload,x.content_hash=s.content_hash,
        x.changed_run_date={run_date},x.updated_at=current_timestamp()
      WHEN NOT MATCHED THEN INSERT (funder_id,kind,payload,content_hash,changed_run_date,updated_at)
        VALUES (s.funder_id,s.kind,s.payload,s.content_hash,{run_date},current_timestamp())
      WHEN NOT MATCHED BY SOURCE THEN DELETE"""
