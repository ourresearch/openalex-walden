"""Merges an unfinished run left in the registry (oxjob #2488, finding 3 of 16 Dec 2026): this run checks them too.

A night writes its redirects to the registry, then swaps the public tables. When it fails between the two, Databricks restarts it
within seconds. The restart finds those merges done, so every check that reads tonight's retirements looks at nothing, and it is the
restart that publishes them. On 12 Dec 2026 run 21f39183 left 214 merges this way, and two restarts followed.

The journal names the merges: those logged by a run that started after the last finished night. The registry confirms them, because
the journal is written first and a crash between the two leaves rows that never happened. The public tables can't tell: all 214 of
12 Dec were records that run had made itself, never served. After a finished night there are none, and only the run log is read.

What a check must know about a merge it didn't see made is written down by the run that makes it (record), because every run
rewrites its own tables: the one-off list it came from, and whether a copy gave way to a grant DOI.

Read by registry_twin.conserve_fields (a title, DOI, date or amount lost), by each one-off list's own link gate (listed) and, for every
rule's merges, by link_conservation() below. The switch is config check_unpublished_merges; overrides_json
{"check_unpublished_merges": false} lets one run through."""
from stable_award_ids import literal

RESTART = 'UNPUBLISHED'          # the source conserve_fields shows for these pairs
REASONS = 'award_nightly_merge_reasons'


def runs_since(p):
    """The runs that started after the last finished night (run_id, started_at), this one included. A check run (CHECKED) applies nothing."""
    runs = f"{p}award_nightly_runs"
    return f"""SELECT run_id,started_at FROM {runs} WHERE status<>'CHECKED'
      AND started_at>coalesce((SELECT max(started_at) FROM {runs} WHERE status LIKE 'SUCCEEDED%'),TIMESTAMP'1970-01-01')"""


def transitions(p):
    """What those runs logged and did. A run can log a move and die before the registry step; a later one that logs the same id then still
    saw another status, and the row is left out. A last row nothing follows is true only if the registry shows it."""
    later = "OVER (PARTITION BY t.stable_id ORDER BY n.started_at ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING)"
    return f"""SELECT t.*,n.started_at run_started_at FROM state_transitions_v t JOIN ({runs_since(p)}) n ON n.run_id=t.run_id
      QUALIFY coalesce(min(t.old_status) {later},t.status)=t.status AND coalesce(max(t.old_status) {later},t.status)=t.status"""


def record(c):
    """Tonight's merges whose reason a restart needs, one row per merge and list. Before the journal and the registry are written."""
    p, r = c.p, c.r
    c.write(f"CREATE TABLE IF NOT EXISTS {p}{REASONS} (run_id STRING,stable_id BIGINT,evidence_class STRING,copy_gave_way BOOLEAN) USING DELTA")
    none = f"SELECT old_id,CAST(NULL AS STRING) evidence_class FROM {r}retirement_sources WHERE false"
    lists = f"SELECT DISTINCT old_id,evidence_class FROM {r}retirements_manifest" if c.has_extra('migration_manifest') else none
    copies = f"""SELECT DISTINCT d.old_id FROM {r}retirement_sources d JOIN {r}sn_candidates s ON s.loser_id=d.old_id AND s.target_id=d.canonical_id
      WHERE d.source='DOI_TWIN' AND s.loser_is_copy""" if c.config.get('same_number_twins') else none
    c.write(f"""INSERT INTO {p}{REASONS} (run_id,stable_id,evidence_class,copy_gave_way)
      SELECT :rid,coalesce(m.old_id,n.old_id),m.evidence_class,n.old_id IS NOT NULL FROM ({lists}) m FULL JOIN ({copies}) n ON n.old_id=m.old_id""")


def find(c):
    """um_pairs, one row per merge: canonical_id is tonight's target, through any later redirect (a target withdrawn tonight on complete
    receipts has nothing to keep). Returns how many. Runs after resolve_candidate.
      published      the run that made it got as far as swapping the public grants: its fields were checked, and they show it
      copy_gave_way  a copy that gave way to a grant DOI: its amount may go (conserve_fields)
      lists          the one-off lists it came from, if that run was this same night. A later day's papers change on their own, as
                     after any merge, and one of them would stop every run at a strict gate."""
    c.counts['unpublished_merges'] = 0
    if not c.config.get('check_unpublished_merges') or not c.sql(f"SELECT 1 FROM ({runs_since(c.p)}) WHERE run_id<>:rid LIMIT 1").collect():
        return 0
    r, runs, reasons = c.r, f"{c.p}award_nightly_runs", c.p + REASONS
    if not c.spark.catalog.tableExists(reasons):              # no run with this code has reached the registry step yet
        reasons = "(SELECT '' run_id,CAST(0 AS BIGINT) stable_id,'' evidence_class,false copy_gave_way WHERE false)"
    c.artifact('um_pairs', f"""WITH merged AS (SELECT stable_id,max(run_started_at) started,max_by(run_id,run_started_at) run_id
        FROM ({transitions(c.p)}) WHERE status='REDIRECTED' AND NOT(old_status<=>'REDIRECTED') GROUP BY stable_id),
      shown AS (SELECT max(started_at) started FROM {runs} WHERE run_id IN (SELECT max(release_id) FROM awards_v)),
      reasons AS (SELECT run_id,stable_id,bool_or(copy_gave_way) copy_gave_way,array_agg(DISTINCT evidence_class) lists FROM {reasons} x GROUP BY run_id,stable_id)
      SELECT e.stable_id old_id,x.stable_id canonical_id,coalesce(t.started<=s.started,false) published,coalesce(w.copy_gave_way,false) copy_gave_way,
        CASE WHEN t.started>CAST(:ts AS TIMESTAMP)-INTERVAL 12 HOURS THEN w.lists END lists
      FROM merged t CROSS JOIN shown s JOIN {r}entities_before e ON e.stable_id=t.stable_id AND e.status='REDIRECTED'
      JOIN {r}resolve_candidate x ON x.owner_id=e.stable_id AND x.status='ACTIVE' LEFT JOIN reasons w ON w.run_id=t.run_id AND w.stable_id=t.stable_id""")
    return c.count('unpublished_merges', r + 'um_pairs')


def field_pairs(c):
    """conserve_fields' leg: (old_id, canonical_id, sources, by_doi_twins, copy_gave_way). Never one of tonight's own: those were ACTIVE before."""
    return f" UNION ALL SELECT old_id,canonical_id,'{RESTART}',false,copy_gave_way FROM {c.r}um_pairs WHERE NOT published" if c.counts.get('unpublished_merges') else ''


def listed(c, cls):
    """A one-off list's own link gate reads these with tonight's retirements of its class."""
    return f" UNION SELECT old_id,canonical_id FROM {c.r}um_pairs WHERE array_contains(lists,{literal(cls)})" if c.counts.get('unpublished_merges') else ''


def left(c, cls):
    """Whether a failed run of tonight merged by this list: its link gate then runs, even if the list has left tonight's inputs."""
    return bool(c.counts.get('unpublished_merges')) and c.has_extra('migration_manifest') and bool(
        c.sql(f"SELECT 1 FROM {c.r}um_pairs WHERE array_contains(lists,{literal(cls)}) LIMIT 1").collect())


def link_conservation(c):
    """No link on a merged record, every link it had that tonight's producers still make is on its target, every link of the target stays
    (registry_twin._conserve, not strict). For every rule's merges."""
    if c.counts.get('unpublished_merges'):
        import title_lead_twin
        title_lead_twin.conserve_pairs(c, f"SELECT old_id loser_id,canonical_id target_id FROM {c.r}um_pairs", 'um', 'UNPUBLISHED_MERGE', strict=False)
