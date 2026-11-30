"""Funding links (oxjob #2014, LINKS-DESIGN.md): one table with every claim that a paper is funded by a funder or a grant, and
the source that made it. End 2 End's funders step (CreateWorksEnriched cell 19) unions six legs and drops each claim's source at
its GROUP BY; here each claim stays a row, and the view openalex.awards.work_funders gives exactly the pairs that step serves.

Columns: work_id, target ('funder' | 'award'), funder_id (after funder merges; on a grant row the grant's funder), award_id (grant
rows), source (who said it), evidence (a pointer: the number as the source wrote it, the list's name, the matched name, the GtR
record), status ('served' | 'suppressed'), status_reason (the SUPPRESS list), release_id.
  - Grant rows: work_awards' own links before its final dedupe (work_links_moved, so links of merged works are already moved), one
    row per (work, grant, source, evidence). The 'served' ones are exactly tonight's work_awards (FUNDING_LINKS_AWARDS_EQUAL); the
    'suppressed' ones are the links a pinned SUPPRESS list took out, whose funder stays on the work (ce1014), as today.
  - Funder rows: the other five legs cell 19 reads, each with the work id the leg has (End 2 End still applies tonight's work
    redirects): legacy mid.work_funder, paper text through the keep list, GtR, Crossref deposits, and the funder-reported union
    with each row's own provenance as its source.
The view (sql/NIGHTLY-DDL.sql) adds the serving rules for a funder: its name and ROR come from the registry, and a funder the
registry doesn't hold, or has withdrawn, is never served. A row whose funder id can't be read (or no work) is kept and counted, not
served, and never stops the night. End 2 End's funders step reads the view; NightlyGrants.py builds this right after work_awards,
gated before any state change, and publishes it in the same swap as work_awards."""
import list_legs

# the leg (work_awards.LEGS view, 'gtr') or union provenance -> the source that made the claim; a pinned list keeps its own source
SOURCE = {'work_funder': 'legacy', 'grobid': 'fulltext', 'crossref_work_funders': 'crossref_deposit',
          'datacite_work_funders': 'datacite_deposit', 'europepmc_work_funders': 'europepmc', 'pubmed_work_funders': 'pubmed',
          'funder_reported_links': 'funder_list', 'kaken_work_funders': 'funder_list:kaken', 'anr_work_funders': 'funder_list:anr_opendata',
          'hakai_publications': 'funder_list:hakai_publications', 'relink': 'nih_relink', list_legs.NUMBER_LEG: 'pinned_list', 'gtr': 'gtr'}
F_ID = "try_cast(regexp_extract({},'^https://openalex.org/F([0-9]+)$',1) AS BIGINT)"   # a served funder URL -> its id


def source_sql(col):
    return "CASE " + " ".join(f"WHEN {col}='{k}' THEN '{v}'" for k, v in SOURCE.items()) + f" ELSE {col} END"


def rows_sql(r):
    """Every claim, funder ids projected one merge hop onto the live registry, as cell 19's funder_projection does."""
    return f"""WITH legs AS (
      SELECT paper_id AS work_id,funder_id,'work_funder' AS leg,CAST(NULL AS STRING) AS evidence FROM work_funder_v
      UNION ALL SELECT t.work_id,{F_ID.format('t.funder_id')},'fulltext',t.funder_name FROM fulltext_work_funders_v t
        JOIN funder_names_keep_v k ON k.name=t.funder_name
      UNION ALL SELECT work_id,{F_ID.format('funder.id')},'gtr',CAST(id AS STRING) FROM gtr_v WHERE work_id IS NOT NULL
      UNION ALL SELECT work_id,funder_id,'crossref_work_funders',NULL FROM crossref_work_funders_v
      UNION ALL SELECT work_id,funder_id,provenance,NULL FROM funder_reported_work_funders_v),
    funder_rows AS (
      SELECT DISTINCT l.work_id,'funder' AS target,coalesce(f.merge_into_id,l.funder_id) AS funder_id,CAST(NULL AS BIGINT) AS award_id,
        {source_sql('l.leg')} AS source,l.evidence,'served' AS status,CAST(NULL AS STRING) AS status_reason
      FROM legs l LEFT JOIN live_funders_v f ON f.funder_id=l.funder_id),
    suppressed AS (SELECT served_work_id,award_id,min(list_name) AS list_name FROM {r}list_suppress_keyed GROUP BY 1,2),
    award_rows AS (
      SELECT l.work_id,'award' AS target,coalesce(f.merge_into_id,a.funder_id) AS funder_id,l.stable_id AS award_id,
        {source_sql('l.source')} AS source,l.evidence,CASE WHEN s.list_name IS NULL THEN 'served' ELSE 'suppressed' END AS status,
        s.list_name AS status_reason
      FROM (SELECT DISTINCT work_id,stable_id,source,evidence FROM {r}work_links_moved) l
      JOIN (SELECT id,{F_ID.format('funder.id')} AS funder_id FROM {r}awards_candidate) a ON a.id=l.stable_id
      LEFT JOIN live_funders_v f ON f.funder_id=a.funder_id
      LEFT JOIN suppressed s ON s.served_work_id=l.work_id AND s.award_id=l.stable_id)
    SELECT *,:rid AS release_id FROM funder_rows UNION ALL SELECT *,:rid FROM award_rows"""


# the rows whose funder the view work_funders serves (sql/NIGHTLY-DDL.sql holds this text too; a test keeps them equal): every served
# row, and the funder of a grant link a SUPPRESS list took out (its funder stays, ce1014)
SERVED = "funder_id IS NOT NULL AND (status = 'served' OR (target = 'award' AND status = 'suppressed'))"
PAIRS = "SELECT DISTINCT work_id,funder_id FROM {} WHERE " + SERVED


def run(c):
    """Builds and gates tonight's table; returns it for the night's swap."""
    cfg = c.config["funding_links"]
    for view, relation in cfg["inputs"].items():               # fulltext_work_funders, funder_names_keep, funder_reported_work_funders
        c.bind(view, relation)
    r = c.r
    links = c.artifact('funding_links', rows_sql(r))
    c.count('funding_links_rows_without_ids', f"(SELECT * FROM {links} WHERE work_id IS NULL OR funder_id IS NULL)")   # kept, not served
    # grant rows that are served are exactly tonight's work_awards, both ways
    c.zero('FUNDING_LINKS_AWARDS_EQUAL', f"""(SELECT work_id,concat('https://openalex.org/G',award_id) award FROM {links} WHERE target='award' AND status='served'
        EXCEPT SELECT work_id,award.id FROM {r}work_awards_candidate)
      UNION ALL (SELECT work_id,award.id FROM {r}work_awards_candidate
        EXCEPT SELECT work_id,concat('https://openalex.org/G',award_id) FROM {links} WHERE target='award' AND status='served')""")
    c.artifact('funding_links_report', f"SELECT target,source,status,count(*) n FROM {links} GROUP BY 1,2,3")
    for row in c.sql(f"SELECT * FROM {r}funding_links_report ORDER BY 1,2,3").collect():
        c.counts[f"funding_links_{row.target}_{row.source}_{row.status}"] = int(row.n)
    pairs = c.count('funding_links_served_pairs', f"({PAIRS.format(links)})")
    try:                                                         # last published table: served pairs may not drop past the ratio
        before = int(c.sql(f"SELECT count(*) n FROM ({PAIRS.format(cfg['output'])})").collect()[0].n)
    except Exception as exc:
        if "TABLE_OR_VIEW_NOT_FOUND" not in str(exc):
            raise
        before = 0
    c.counts['funding_links_served_pairs_before'] = before
    ratio = float(cfg.get("min_ratio", 0.98))
    c.require(pairs >= ratio * before, f"FUNDING_LINKS_PAIRS_DROP: {before} -> {pairs} (ratio {ratio})")
    return links
