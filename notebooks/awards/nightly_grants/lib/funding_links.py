"""Funding links (oxjob #2014, LINKS-DESIGN.md): one table with every claim that a paper is funded by a funder or a grant, and
the source that made it. End 2 End's funders step (CreateWorksEnriched cell 19) unions six legs and drops each claim's source at
its GROUP BY; here each claim stays a row, and the view openalex.awards.work_funders gives exactly the pairs that step serves.

Columns: work_id, target ('funder' | 'award'), funder_id (after funder merges; on a grant row the grant's funder), award_id (grant
rows), source (who said it), evidence (a pointer: the number as the source wrote it, the list's name, the matched name, the GtR
record), status ('served' | 'suppressed' | 'removed'), status_reason (the SUPPRESS list, or 'person'), release_id.
  - A person's curation (oxjob #2652; list_legs.resolve_curations, funder_curations_keyed): a funder add is one more claim, source
    'person', evidence the curation id; a funder remove sets every row of that (surviving work, funder) to 'removed', and its
    grants on the paper, which list_legs.apply took out as reason 'funder_removed', are 'removed' too, so the funder doesn't stay.
    A grant remove is a SUPPRESS row like a pinned list's: 'suppressed', and the funder stays. 'removed' is never served.
  - Grant rows: work_awards' own links before its final dedupe (work_links_moved, so links of merged works are already moved), one
    row per (work, grant, source, evidence). The 'served' ones are exactly tonight's work_awards (FUNDING_LINKS_AWARDS_EQUAL); the
    'suppressed' ones are the links a pinned SUPPRESS list took out, whose funder stays on the work (ce1014), as today.
  - Funder rows: the other five legs cell 19 reads, each with the work id the leg has (End 2 End still applies tonight's work
    redirects): legacy mid.work_funder, paper text through the keep list, GtR, Crossref deposits, and the funder-reported union
    with each row's own provenance as its source.
  - A number one_grant.py drops makes no grant row; its paper still names the funder, so the claim is a funder row (same source,
    evidence the string), whichever reader gave it.
  - A paper-side reader named in config funding_links.direct_claims (PAPER_READERS) gives its funder claims from its own table as
    tonight's night binds it, not from the union's copy: the union only adds (10 Aug rule), so a pair its source dropped or moved
    stayed served (Casey's review, 3 Dec: 30,964 such links). The union's rows of that provenance are not read. DataCite is not
    listed: some repositories blanked their funding field (the British Library's, 15 Sep 2026), which is no correction (16 Dec).
The view (sql/NIGHTLY-DDL.sql) adds the serving rules for a funder: its name and ROR come from the registry, and a funder the
registry doesn't hold, or has withdrawn, is never served. A row whose funder id can't be read (or no work) is kept and counted, not
served, and never stops the night. End 2 End's funders step reads the view; NightlyGrants.py builds this right after work_awards,
gated before any state change, and publishes it in the same swap as work_awards."""
import cross_funder_shell
import grant_doi
import list_legs
import one_grant

# the leg (work_awards.LEGS view, 'gtr') or union provenance -> the source that made the claim; a pinned list keeps its own source
SOURCE = {'work_funder': 'legacy', 'grobid': 'fulltext', 'crossref_work_funders': 'crossref_deposit',
          'datacite_work_funders': 'datacite_deposit', 'europepmc_work_funders': 'europepmc', 'pubmed_work_funders': 'pubmed', 'grant_doi_mentions': 'fulltext',
          'funder_reported_links': 'funder_list', 'kaken_work_funders': 'funder_list:kaken', 'anr_work_funders': 'funder_list:anr_opendata',
          'hakai_publications': 'funder_list:hakai_publications', 'relink': 'nih_relink', list_legs.NUMBER_LEG: 'pinned_list', 'gtr': 'gtr'}
F_ID = list_legs.F_ID   # a served funder URL -> its id (one expression: list_legs matches a person's funder remove with it)
# the paper-side readers whose own table the night binds (nightly_runtime.REQUIRED_INPUTS) and the union also copies, by provenance
PAPER_READERS = ('europepmc_work_funders', 'datacite_work_funders', 'pubmed_work_funders')


def source_sql(col):
    return "CASE " + " ".join(f"WHEN {col}='{k}' THEN '{v}'" for k, v in SOURCE.items()) + f" ELSE {col} END"


def rows_sql(r, direct=(), claims=''):
    """Every claim, funder ids projected one merge hop onto the live registry, as cell 19's funder_projection does. A reader in
    direct (config funding_links.direct_claims) is read from its own table; the union's copy of it is skipped. claims: more legs, the
    funder a paper named where its grant link now reads another funder (cross_funder_shell.claims_sql), or beside a DOI cut short
    (grant_doi.funder_claims) or another number that makes no grant (one_grant.funder_claims)."""
    union = "SELECT work_id,funder_id,provenance,NULL FROM funder_reported_work_funders_v"
    if direct:
        union += " WHERE provenance NOT IN (" + ",".join(f"'{d}'" for d in direct) + ")"
    own = "".join(f"\n      UNION ALL SELECT work_id,funder_id,'{d}',NULL FROM {d}_v" for d in direct)
    return f"""WITH legs AS (
      SELECT paper_id AS work_id,funder_id,'work_funder' AS leg,CAST(NULL AS STRING) AS evidence FROM work_funder_v
      UNION ALL SELECT t.work_id,{F_ID.format('t.funder_id')},'fulltext',t.funder_name FROM fulltext_work_funders_v t
        JOIN funder_names_keep_v k ON k.name=t.funder_name
      UNION ALL SELECT work_id,{F_ID.format('funder.id')},'gtr',CAST(id AS STRING) FROM gtr_v WHERE work_id IS NOT NULL
      UNION ALL SELECT work_id,funder_id,'crossref_work_funders',NULL FROM crossref_work_funders_v
      UNION ALL {union}{own}{claims}
      UNION ALL SELECT served_work_id,funder_stable_id,'person',CAST(curation_id AS STRING) FROM {r}funder_curations_keyed
        WHERE not_applied IS NULL AND action='ADD'),
    -- a removed (work, funder) on the served work and on every work merged into it: a handful of rows, so the legs never join work_survivors
    removed AS (SELECT served_work_id AS work_id,funder_stable_id FROM {r}funder_curations_keyed WHERE not_applied IS NULL AND action='REMOVE'
      UNION SELECT m.loser_work_id,x.funder_stable_id FROM {r}funder_curations_keyed x JOIN {r}work_survivors m ON m.survivor_work_id=x.served_work_id
        WHERE x.not_applied IS NULL AND x.action='REMOVE'),
    funder_rows AS (
      SELECT DISTINCT l.work_id,'funder' AS target,coalesce(f.merge_into_id,l.funder_id) AS funder_id,CAST(NULL AS BIGINT) AS award_id,
        {source_sql('l.leg')} AS source,l.evidence,CASE WHEN x.work_id IS NULL THEN 'served' ELSE 'removed' END AS status,
        CASE WHEN x.work_id IS NOT NULL THEN 'person' END AS status_reason
      FROM legs l LEFT JOIN live_funders_v f ON f.funder_id=l.funder_id
      LEFT JOIN removed x ON x.work_id=l.work_id AND x.funder_stable_id=coalesce(f.merge_into_id,l.funder_id)),
    suppressed AS (SELECT served_work_id,award_id,min(list_name) AS list_name,max(reason='funder_removed') AS funder_removed
      FROM {r}list_suppress_keyed GROUP BY 1,2),
    award_rows AS (
      SELECT l.work_id,'award' AS target,coalesce(f.merge_into_id,a.funder_id) AS funder_id,l.stable_id AS award_id,
        l.source,l.evidence,
        CASE WHEN s.list_name IS NULL THEN 'served' WHEN s.funder_removed THEN 'removed' ELSE 'suppressed' END AS status,
        CASE WHEN s.funder_removed THEN 'person' ELSE s.list_name END AS status_reason
      FROM (SELECT DISTINCT work_id,stable_id,{source_sql('source')} AS source,evidence FROM {r}work_links_moved) l
      JOIN (SELECT id,{F_ID.format('funder.id')} AS funder_id FROM {r}awards_candidate) a ON a.id=l.stable_id
      LEFT JOIN live_funders_v f ON f.funder_id=a.funder_id
      LEFT JOIN suppressed s ON s.served_work_id=l.work_id AND s.award_id=l.stable_id)
    SELECT *,:rid AS release_id FROM funder_rows UNION ALL SELECT *,:rid FROM award_rows"""


# the rows whose funder the view work_funders serves (sql/NIGHTLY-DDL.sql holds this text too; a test keeps them equal): every served
# row, and the funder of a grant link a SUPPRESS list took out (its funder stays, ce1014)
SERVED = "funder_id IS NOT NULL AND (status = 'served' OR (target = 'award' AND status = 'suppressed'))"
PAIRS = "SELECT DISTINCT work_id,funder_id FROM {} WHERE " + SERVED


def audit_funder_curations(c, links):
    """Each funder curation's own row in list_legs' audit (list 'curations', detail 'funder', source the curation id), in the grant
    rows' words, once this table says what it did: a remove is REMOVED when it set rows of the paper's funder 'removed', NOT_SERVED
    when the paper doesn't carry that funder; an add is ALREADY_LINKED when another source serves the funder on the paper, else
    ADDED; a row that doesn't apply reads its reason. The grant rows a remove took off are list_legs.apply's (reason
    'funder_removed'). Tonight's rows on the curated works only, losers merged into them included: a handful."""
    r = c.r
    rel = c.artifact('funder_curation_audit', f"""WITH w AS (SELECT served_work_id AS work_id,served_work_id FROM {r}funder_curations_keyed
        UNION SELECT m.loser_work_id,m.survivor_work_id FROM {r}work_survivors m
          JOIN {r}funder_curations_keyed x ON x.served_work_id=m.survivor_work_id),
      h AS (SELECT w.served_work_id,l.funder_id,max(l.status='removed') AS removed,max({SERVED} AND l.source<>'person') AS other
        FROM {links} l JOIN w ON w.work_id=l.work_id GROUP BY 1,2)
      SELECT CASE x.action WHEN 'ADD' THEN 'ADD' ELSE 'SUPPRESS' END AS action,'curations' AS list_name,CAST(NULL AS BIGINT) AS list_version,
        CAST(x.curation_id AS STRING) AS source,x.work_id,x.served_work_id,concat('F',CAST(x.funder_id AS STRING)) AS list_award,
        CAST(NULL AS BIGINT) AS award_stable_id,
        coalesce(x.not_applied,CASE WHEN x.action='REMOVE' THEN CASE WHEN h.removed THEN 'REMOVED' ELSE 'NOT_SERVED' END
                                    WHEN h.other THEN 'ALREADY_LINKED' ELSE 'ADDED' END) AS status,
        'funder' AS detail,CAST(NULL AS STRING) AS reason,:rid AS release_id
      FROM {r}funder_curations_keyed x LEFT JOIN h ON h.served_work_id=x.served_work_id AND h.funder_id=x.funder_stable_id""")
    c.write(f"""INSERT INTO {r}list_audit SELECT action,list_name,list_version,source,work_id,served_work_id,list_award,award_stable_id,
      status,detail,reason,NULL,release_id FROM {rel}""")   # award: a grant's, none here
    for row in c.sql(f"SELECT status,count(*) n FROM {rel} GROUP BY 1").collect():
        c.counts[f"funder_curations_{row.status.lower()}"] = int(row.n)


def reader_drops(c, links, direct):
    """A reader read from its own table has no add-only copy behind it, so a half-written or wrong run would take its links off the
    papers. Two stops against last night's table (config funding_links.reader_drop): the reader's funder links fall below
    source_min_ratio, or one funder's links from that reader, funder_min_pairs or more last night, fall below funder_min_ratio.
    reviewed gives, by source, a funder whose drop someone checked its own floor instead (a number of links, so a further fall still
    stops the night); a funder merged tonight is counted under its survivor."""
    cfg = c.config["funding_links"]
    fuse = cfg["reader_drop"]
    names = ",".join(f"'{SOURCE[d]}'" for d in direct)
    side = ("(SELECT l.source,coalesce(f.merge_into_id,l.funder_id) AS funder_id,count(DISTINCT l.work_id) AS n FROM (SELECT source,funder_id,work_id"
            f" FROM {{}} WHERE target='funder' AND status='served' AND funder_id IS NOT NULL AND work_id IS NOT NULL AND source IN ({names})) l LEFT JOIN live_funders_v f ON f.funder_id=l.funder_id GROUP BY 1,2)")
    rows = c.sql(f"""SELECT coalesce(b.source,t.source) AS source,coalesce(b.funder_id,t.funder_id) AS funder_id,coalesce(b.n,0) AS was,coalesce(t.n,0) AS now
      FROM {side.format(cfg['output'])} b FULL JOIN {side.format(links)} t ON t.source=b.source AND t.funder_id=b.funder_id""").collect()
    for source in (SOURCE[d] for d in direct):
        mine = [x for x in rows if x.source == source]
        was, now = sum(int(x.was) for x in mine), sum(int(x.now) for x in mine)
        c.counts[f'funding_links_{source}_pairs_before'], c.counts[f'funding_links_{source}_pairs'] = was, now
        c.require(now >= fuse["source_min_ratio"] * was, f"FUNDING_LINKS_SOURCE_DROP: {source} {was} -> {now}")
        floor = fuse["reviewed"].get(source, {})
        lost = sorted((int(x.now) - int(x.was), x.funder_id, int(x.was), int(x.now)) for x in mine if int(x.was) >= fuse["funder_min_pairs"]
                      and int(x.now) < floor.get(str(x.funder_id), fuse["funder_min_ratio"] * int(x.was)))
        c.require(not lost, f"FUNDING_LINKS_FUNDER_DROP: {source} " + ", ".join(f"F{f} {w} -> {n}" for _, f, w, n in lost[:5]))


def run(c):
    """Builds and gates tonight's table; returns it for the night's swap."""
    cfg = c.config["funding_links"]
    for view, relation in cfg["inputs"].items():               # fulltext_work_funders, funder_names_keep, funder_reported_work_funders
        c.bind(view, relation)
    direct = list(cfg.get("direct_claims", []))                # bound with the night's inputs, the version the grant legs read
    c.require(set(direct) <= set(PAPER_READERS) and len(set(direct)) == len(direct), f"FUNDING_LINKS_DIRECT_CLAIMS: {direct}")
    r = c.r
    links = c.artifact('funding_links', rows_sql(r, direct, cross_funder_shell.claims_sql(c) + grant_doi.funder_claims(c)
                                                 + one_grant.funder_claims(c)))
    c.count('funding_links_rows_without_ids', f"(SELECT * FROM {links} WHERE work_id IS NULL OR funder_id IS NULL)")   # kept, not served
    audit_funder_curations(c, links)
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
    if direct and before:
        reader_drops(c, links, direct)
    return links
