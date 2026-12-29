"""Grant curations from users-api (oxjob #3033): funders and researchers fix grant records, and grants enter from them.

Config "curations" (absent, or enabled not true = every step below is off: the night runs the same SQL as main):
  enabled                 the master switch (false in prod until a check run passes; docs/funding/FUNDER-CURATIONS-ROLLOUT.md)
  award_field_curations   Delta mirror of users-api's view award_field_curations (Funder Curations job, SyncFunderCurations;
                          users-api migration 140): curation_id, award_id, property, action, value, previous_value, user_id,
                          decided_by, created, watch_reason
  author_award_curations  mirror of author_award_curations: curation_id, author_id, property ('awards' | 'reported_awards' |
                          'award_reviews'), action, value, award_id, reported_funder_id, reported_number, reported_title, ...
  researcher_award_checks the Funder Curations job's decision on each reported award (FunderCurations: checked | held | ...)
  curated_awards_raw      grant rows in the raw awards contract with provenance 'funder_upload' (old number 3, rank 1: the
                          funder's own data) or 'researcher' (old number 0, rank 4: a grant known from a person, like a
                          paper's mention); written by the Funder Curations job
  audit_output            where the night publishes award_curation_audit (one row per curation it read), for CurationReceipts
  new_records             true: curated_awards_raw joins the raw rows (new grant records). Off until a check run passes.
  apply_merges            true: an award merge_into curation retires the merged record into the kept one. Off until a check
                          run passes. max_merges caps a night (default 100); the rest wait, oldest first.
Every relation is read by name (user_id never reaches scratch). A relation that is missing or unreadable is an empty one.

What is applied, and where (the last curation wins per slot; a curation beats every source):
  - Facts and the funder (award_field_curations, action 'replace'): one slot per (award, property). The winner is the newest
    (created, then curation_id); rows made on the award itself before rows carried over by a merge or redirect, as link
    curations (list_legs.LOSES). apply() lays the winners over awards_candidate after work_awards.run, so paper links are
    built on the grant's registry identity and only the served record moves: the id stays (a claim never renumbers a grant).
    funder: an F id claims the grant for that funder (followed through funder merges); '' or null releases it (no funder).
    amount, currency, title (display_name), description, start_date / end_date (and their years), funder_scheme,
    funding_type, lead_investigator (an A id: the profile's name and ORCID, linked to the profile; or JSON
    {given_name, family_name, orcid}; someone already in investigators[] changes role: the replaced lead takes their slot,
    _lead_swaps). '' or 'null' clears a field. A value that can't be read (amount not a number >= 0, currency not
    three letters, a date that isn't one, an unknown funder or author) is INVALID and never enters the slot.
    work_awards' award struct (display name, funder) is rebuilt for the grants whose funder or title moved, so works agree.
  - merge_into (award_field_curations): merge_retirements() adds the pair to tonight's retirements (registry REDIRECTED, as a
    rule or manifest retirement), only when it passes every retirement gate first: both ACTIVE and bound tonight, the same
    registry funder, a kept record with its own funder record (direct observation), neither retiring otherwise, no chain.
    A pair that fails is HELD with the reason, never a stop. Already merged reads ALREADY_MERGED.
  - authors.awards (author_award_curations): one slot per (author, award). An add links the profile to the investigator slot
    whose ORCID or family name (and first initial) is the profile's, else appends the person to investigators[]; a remove
    takes the profile off the award (the Award Investigator Authors job's link too). award_investigators.links_relation
    reads curated_links / curated_link_removals.
  - reported_awards: the Funder Curations job writes a checked report as a 'researcher' row of curated_awards_raw; once
    served, the reporter is linked like an authors.awards add. NOT_SERVED: checked but no served grant holds it tonight.
One audit row per curation read (award_curation_audit); CurationReceipts turns them into receipts.

Guarded: bind() and apply() catch every error, record it in counts (award_curations_error) and leave the night as it would be
without curations; nothing here writes a check row (c.checks), so a failure here can never stop the night. The two identity
steps (new_records, apply_merges) change what the night's own gates see, so they are off by default."""
from stable_award_ids import literal

FACTS = ('amount', 'currency', 'title', 'description', 'start_date', 'end_date', 'funder_scheme', 'funding_type', 'lead_investigator')
FIELD_PROPERTIES = FACTS + ('funder',)
STRING_FACTS = {'title': 'display_name', 'description': 'description', 'funder_scheme': 'funder_scheme', 'funding_type': 'funding_type'}
PRIORITY = {'funder_upload': 3, 'researcher': 0}      # curated provenance -> its old number (award_source_rank: 3 = rank 1, 0 = rank 4)
FAMILIES = tuple(PRIORITY)
ORCID = "'([0-9]{4}-[0-9]{4}-[0-9]{4}-[0-9]{3}[0-9X])'"
AFFILIATION = "STRUCT<name:STRING,country:STRING,ids:ARRAY<STRUCT<id:STRING,type:STRING,asserted_by:STRING>>>"
CURATION_COLUMNS = "curation_id,{key},property,action,value,created"   # read by name: user_id never enters scratch
CLEARED = "(coalesce({v},'')='' OR lower({v})='null')"   # users-api stores a release (and a cleared field) as 'null' or ''
EMPTY = {
    'award_field_curations': "SELECT CAST(NULL AS STRING) curation_id,CAST(NULL AS BIGINT) award_id,CAST(NULL AS STRING) property,"
                             "CAST(NULL AS STRING) action,CAST(NULL AS STRING) value,CAST(NULL AS TIMESTAMP) created WHERE false",
    'author_award_curations': "SELECT CAST(NULL AS STRING) curation_id,CAST(NULL AS BIGINT) author_id,CAST(NULL AS STRING) property,"
                              "CAST(NULL AS STRING) action,CAST(NULL AS STRING) value,CAST(NULL AS BIGINT) award_id,"
                              "CAST(NULL AS TIMESTAMP) created WHERE false",
    'researcher_award_checks': "SELECT CAST(NULL AS STRING) curation_id,CAST(NULL AS BIGINT) author_id,CAST(NULL AS BIGINT) funder_id,"
                               "CAST(NULL AS STRING) number,CAST(NULL AS BIGINT) raw_id,CAST(NULL AS STRING) status,"
                               "CAST(NULL AS STRING) checked_by,CAST(NULL AS TIMESTAMP) created WHERE false",
}
AUDIT_COLUMNS = ("curation_id", "kind", "property", "award_id", "stable_id", "status", "reason", "detail", "release_id")
# the newest row decides a slot; rows made on the record itself before rows a merge or redirect carried over (list_legs.LOSES)
WINNER = "row_number() OVER (PARTITION BY {key} ORDER BY {moved},created DESC,curation_id DESC)"


def cfg(c):
    """The curations config, or {} unless curations.enabled is true: off, this file does nothing and the night runs as on main."""
    conf = c.config.get("curations") or {}
    return conf if conf.get("enabled") is True else {}


def enabled(c):
    return bool(cfg(c))


def _error(c, step, exc):
    c.counts["award_curations_error_" + step] = f"{type(exc).__name__}: {exc}"[:1000]


def _soft_bind(c, view, relation, empty):
    """Bind like every input (one version for the whole run); a missing or unreadable relation is the typed empty one."""
    if relation:
        try:
            c.bind(view, relation)
            return True
        except Exception as exc:                          # missing table, no grant, not yet created: an empty input tonight
            c.counts["curations_unbound_" + view] = f"{type(exc).__name__}: {exc}"[:300]
    if empty:
        c.view(view, c.artifact("cur_empty_" + view, empty))
    return False


# ---------------------------------------------------------------------------------------------------------------------
# bind: from nightly_runtime.derive_inputs, after add_new_funders and before the normalization reads raw_v

def bind(c):
    c.curated_families = FAMILIES                         # nightly_runtime.family_receipts always counts them (rollback-safe)
    c.award_curations_ok = False
    c.curated_raw_joined = None
    conf = cfg(c)
    if not conf:
        return
    for view in ("award_field_curations", "author_award_curations", "researcher_award_checks"):
        _soft_bind(c, view, conf.get(view), EMPTY[view])
    if conf.get("new_records") and conf.get("curated_awards_raw"):
        try:
            raw_union(c, conf["curated_awards_raw"])
        except Exception as exc:
            _error(c, "raw", exc)


def raw_union(c, relation):
    """raw_v becomes the bound raw rows plus tonight's curated grant rows (a temp view: nothing is copied). Only the two curated
    provenances at their own old number, with an id, a known funder and a number; columns taken by name in raw's order."""
    if not _soft_bind(c, "curated_awards_raw", relation, None):
        return
    v = c.versions.get("raw") or {}
    base = f"{v['relation']} VERSION AS OF {int(v['version'])}" if "version" in v else v.get("copied_to")
    if not base:
        return
    shape = c.sql("SELECT * FROM raw_v LIMIT 0")
    cols = list(shape.columns)
    have = set(c.sql("SELECT * FROM curated_awards_raw_v LIMIT 0").columns)
    # a raw column the curated rows don't carry (one a loader added) is a typed NULL; one whose type we can't read skips the union
    types = {f.name: f.dataType.simpleString() for f in shape.schema.fields} if hasattr(shape, "schema") else {}
    missing = [x for x in cols if x not in have]
    if [x for x in missing if x not in types]:
        c.counts["curated_raw_skipped"] = "columns missing: " + ",".join(missing)
        return
    c.counts["curated_raw_null_columns"] = missing
    pick = ",".join(x if x in have else f"CAST(NULL AS {types[x]}) {x}" for x in cols)
    fam = " OR ".join(f"(provenance={literal(p)} AND priority={n})" for p, n in PRIORITY.items())
    rows = c.artifact("curated_raw_rows", f"""SELECT {pick} FROM curated_awards_raw_v
      WHERE ({fam}) AND id IS NOT NULL AND funder_id IS NOT NULL AND nullif(trim(funder_award_id),'') IS NOT NULL
        AND funder_id IN (SELECT funder_id FROM funders_v)""")
    n = c.count("curated_raw_rows", rows)
    if n:
        c.sql(f"SELECT {','.join(cols)} FROM {base} UNION ALL SELECT * FROM {rows}").createOrReplaceTempView("raw_v")
        c.curated_raw_joined = rows                       # the audit says which curated families tonight's grants read


# ---------------------------------------------------------------------------------------------------------------------
# merges: from build_awards.plan, before retirement_sources

def merge_retirements(c, twins):
    """Returns the relation of admitted (old_id, canonical_id) pairs for retirement_sources, or None. Writes curated_merge_audit."""
    c.curated_merge_audit = None
    conf = cfg(c)
    if not conf:
        return None
    try:
        return _merges(c, twins, bool(conf.get("apply_merges")), int(conf.get("max_merges", 100)))
    except Exception as exc:
        _error(c, "merges", exc)
        return None


def _merges(c, twins, on, cap):
    r = c.r
    others = [f"SELECT old_id,canonical_id FROM {r}retirements_rule", f"SELECT old_id,canonical_id FROM {twins}"]
    if c.has_extra("migration_manifest"):
        others.append(f"SELECT old_id,canonical_id FROM {r}retirements_manifest")
    c.artifact("curated_merge_others", " UNION ".join(others))
    c.artifact("curated_merge_rows", f"""WITH x AS (
        SELECT curation_id,award_id,created,
          CASE WHEN NOT {CLEARED.format(v='value')} THEN try_cast(regexp_extract(value,'([0-9]+)$',1) AS BIGINT) END target_raw
        FROM award_field_curations_v WHERE property='merge_into' AND action='replace'),
      k AS (SELECT x.*,lb.stable_id loser_id,lb.status loser_status,tb.stable_id target_id,tb.status target_status FROM x
        LEFT JOIN {r}resolve_before lb ON lb.owner_id=x.award_id LEFT JOIN {r}resolve_before tb ON tb.owner_id=x.target_raw)
      SELECT k.*,{WINNER.format(key='coalesce(k.loser_id,k.award_id)', moved='(k.loser_id<>k.award_id)')} rn FROM k""")
    c.artifact("curated_merge_cand", f"""SELECT m.* FROM {r}curated_merge_rows m
      WHERE m.rn=1 AND m.target_raw IS NOT NULL AND m.loser_status='ACTIVE' AND m.target_status='ACTIVE' AND m.loser_id<>m.target_id""")
    # each candidate's first failing retirement gate (plain joins: one row per candidate). Chains are judged among the requests
    # that pass every other gate: one whose kept record is itself merging waits a night (it then resolves to the chain's end);
    # the others never wait for it.
    c.artifact("curated_merge_held", f"""WITH cand AS (SELECT * FROM {r}curated_merge_cand),
      act AS (SELECT DISTINCT stable_id FROM {r}entities_allocated WHERE status='ACTIVE'),
      bound AS (SELECT DISTINCT stable_id FROM {r}bindings),
      direct AS (SELECT DISTINCT stable_id FROM {r}resolved_observations WHERE is_direct),
      old AS (SELECT DISTINCT old_id id FROM {r}curated_merge_others),
      kept AS (SELECT DISTINCT canonical_id id FROM {r}curated_merge_others),
      g AS (SELECT m.curation_id,m.loser_id,m.target_id,
          CASE WHEN la.stable_id IS NULL OR lb.stable_id IS NULL THEN 'merged_record_not_active'
               WHEN ta.stable_id IS NULL OR tb.stable_id IS NULL THEN 'kept_record_not_active'
               WHEN o1.id IS NOT NULL THEN 'already_retiring' WHEN o2.id IS NOT NULL THEN 'kept_record_retiring'
               WHEN k1.id IS NOT NULL THEN 'other_records_merge_into_it'
               WHEN a.funder_id IS NULL OR NOT (a.funder_id <=> b.funder_id) THEN 'different_funder'
               WHEN d.stable_id IS NULL THEN 'kept_record_not_a_funder_record' END reason
        FROM cand m
        LEFT JOIN act la ON la.stable_id=m.loser_id LEFT JOIN bound lb ON lb.stable_id=m.loser_id
        LEFT JOIN act ta ON ta.stable_id=m.target_id LEFT JOIN bound tb ON tb.stable_id=m.target_id
        LEFT JOIN old o1 ON o1.id=m.loser_id LEFT JOIN old o2 ON o2.id=m.target_id LEFT JOIN kept k1 ON k1.id=m.loser_id
        LEFT JOIN {r}ownership_plan a ON a.stable_id=m.loser_id LEFT JOIN {r}ownership_plan b ON b.stable_id=m.target_id
        LEFT JOIN direct d ON d.stable_id=m.target_id),
      passing AS (SELECT * FROM g WHERE reason IS NULL),
      chained AS (SELECT p.curation_id,'kept_record_retiring' reason FROM passing p WHERE p.target_id IN (SELECT loser_id FROM passing))
      SELECT curation_id,reason FROM g WHERE reason IS NOT NULL UNION ALL SELECT curation_id,reason FROM chained""")
    # the oldest requests first; a held one never takes a place under the cap
    c.artifact("curated_merges_ranked", f"""SELECT m.*,h.reason held_reason,
        CASE WHEN h.reason IS NULL THEN {'NULL' if on else "'merges_off'"} END off_reason,
        row_number() OVER (PARTITION BY h.reason IS NULL ORDER BY m.created,m.curation_id) k
      FROM {r}curated_merge_cand m LEFT JOIN {r}curated_merge_held h ON h.curation_id=m.curation_id""")
    admitted = c.artifact("curated_merges", f"""SELECT DISTINCT loser_id old_id,target_id canonical_id FROM {r}curated_merges_ranked
      WHERE held_reason IS NULL AND off_reason IS NULL AND k<={int(cap)}""")
    held = f"coalesce(k.held_reason,k.off_reason,CASE WHEN k.k>{int(cap)} THEN 'merge_fuse' END)"
    c.curated_merge_audit = c.artifact("curated_merge_audit", f"""SELECT m.curation_id,'award_merge' kind,'merge_into' property,
        m.award_id,coalesce(m.target_id,m.target_raw) stable_id,
        CASE WHEN m.rn>1 THEN 'SUPERSEDED' WHEN m.target_raw IS NULL THEN 'CANCELLED'
             WHEN m.loser_status IS NULL OR m.loser_status<>'ACTIVE' THEN 'UNRESOLVED'
             WHEN m.target_status IS NULL OR m.target_status<>'ACTIVE' THEN 'TARGET_UNRESOLVED'
             WHEN m.loser_id=m.target_id AND m.loser_id<>m.award_id THEN 'ALREADY_MERGED'
             WHEN m.loser_id=m.target_id THEN 'SAME_AWARD'
             WHEN {held} IS NOT NULL THEN 'HELD'
             ELSE 'MERGED' END status,
        CASE WHEN m.rn>1 OR k.curation_id IS NULL THEN NULL ELSE {held} END reason,
        CASE WHEN m.rn>1 THEN w.curation_id END detail
      FROM {r}curated_merge_rows m LEFT JOIN {r}curated_merges_ranked k ON k.curation_id=m.curation_id
      LEFT JOIN (SELECT curation_id,coalesce(loser_id,award_id) slot FROM {r}curated_merge_rows WHERE rn=1) w
        ON m.rn>1 AND w.slot=coalesce(m.loser_id,m.award_id)""")
    for row in c.sql(f"SELECT status,count(*) n FROM {r}curated_merge_audit GROUP BY 1").collect():
        c.counts["award_merges_" + str(row.status).lower()] = int(row.n)
    return admitted if on else None


# ---------------------------------------------------------------------------------------------------------------------
# apply: from NightlyGrants.py, after work_awards.run (links built on the registry identity) and before funding_links.run

def apply(c):
    c.award_curations_ok = False
    if not cfg(c):
        return
    try:
        _apply(c)
        c.award_curations_ok = True
    except Exception as exc:
        _error(c, "apply", exc)


def _profiles(c):
    """investigator_profiles_v (openalex_authors: id, display_name, orcid) with the name split as a grant prints it."""
    if not c.has_extra("investigator_profiles"):
        return ("(SELECT CAST(NULL AS BIGINT) id,CAST(NULL AS STRING) display_name,CAST(NULL AS STRING) orcid,"
                "CAST(NULL AS STRING) given,CAST(NULL AS STRING) family WHERE false)")
    return ("(SELECT id,display_name,orcid,"
            "CASE WHEN instr(trim(display_name),' ')>0 THEN trim(substring(trim(display_name),1,"
            "length(trim(display_name))-length(element_at(split(trim(display_name),' '),-1))-1)) END given,"
            "element_at(split(trim(display_name),' '),-1) family FROM investigator_profiles_v)")


def _apply(c):
    r = c.r
    p = _profiles(c)
    # 1. the fact and funder rows, on tonight's ACTIVE award (redirects and folds followed), typed and checked
    c.artifact("award_field_keyed", f"""WITH x AS (SELECT {CURATION_COLUMNS.format(key='award_id')} FROM award_field_curations_v
        WHERE property IN ({','.join(literal(x) for x in FIELD_PROPERTIES)}) AND action='replace'),
      k AS (SELECT x.*,trim(x.value) v,rc.stable_id,a.id IS NOT NULL has_document FROM x
        LEFT JOIN {r}resolve_candidate rc ON rc.owner_id=x.award_id AND rc.status='ACTIVE'
        LEFT JOIN (SELECT id FROM {r}awards_candidate) a ON a.id=rc.stable_id),
      t AS (SELECT k.*,{CLEARED.format(v='k.v')} cleared,
          CASE WHEN k.property='amount' THEN try_cast(k.v AS DOUBLE) END amount_v,
          CASE WHEN k.property IN ('start_date','end_date') THEN try_cast(k.v AS DATE) END date_v,
          CASE WHEN k.property='funder' THEN try_cast(regexp_extract(k.v,'^(https?://openalex[.]org/)?[Ff]?([0-9]+)$',2) AS BIGINT) END funder_raw,
          CASE WHEN k.property='lead_investigator' AND regexp_like(k.v,'^(https?://openalex[.]org/)?[Aa][0-9]+$')
               THEN try_cast(regexp_extract(k.v,'([0-9]+)$',1) AS BIGINT) END lead_author,
          CASE WHEN k.property='lead_investigator' AND k.v LIKE '{{%' THEN nullif(trim(get_json_object(k.v,'$.given_name')),'') END j_given,
          CASE WHEN k.property='lead_investigator' AND k.v LIKE '{{%' THEN nullif(trim(get_json_object(k.v,'$.family_name')),'') END j_family,
          CASE WHEN k.property='lead_investigator' AND k.v LIKE '{{%' THEN nullif(trim(get_json_object(k.v,'$.orcid')),'') END j_orcid
        FROM k),
      u AS (SELECT t.*,fm.canonical_funder_id funder_v,pr.id profile_id,pr.given p_given,pr.family p_family,pr.orcid p_orcid,
          CASE WHEN t.cleared THEN NULL
               WHEN t.property='amount' AND (t.amount_v IS NULL OR t.amount_v<0) THEN 'invalid_amount'
               WHEN t.property='currency' AND NOT regexp_like(upper(t.v),'^[A-Z][A-Z][A-Z]$') THEN 'invalid_currency'
               WHEN t.property IN ('start_date','end_date') AND t.date_v IS NULL THEN 'invalid_date'
               WHEN t.property='funder' AND fm.canonical_funder_id IS NULL THEN 'funder_not_found'
               WHEN t.property='lead_investigator' AND t.lead_author IS NOT NULL AND pr.id IS NULL THEN 'author_not_found'
               WHEN t.property='lead_investigator' AND t.lead_author IS NULL AND t.j_given IS NULL AND t.j_family IS NULL THEN 'invalid_person'
          END invalid
        FROM t LEFT JOIN funder_map_v fm ON fm.source_funder_id=t.funder_raw
        LEFT JOIN {p} pr ON pr.id=t.lead_author)
      SELECT u.*,{WINNER.format(key='u.stable_id,u.property,(u.invalid IS NULL AND u.has_document)', moved='(u.stable_id<>u.award_id)')} rn
      FROM u""")
    c.artifact("award_field_status", f"""SELECT k.*,CASE WHEN k.stable_id IS NULL THEN 'UNRESOLVED' WHEN NOT k.has_document THEN 'NO_DOCUMENT'
        WHEN k.invalid IS NOT NULL THEN 'INVALID' WHEN k.rn>1 THEN 'SUPERSEDED' END not_applied FROM {r}award_field_keyed k""")
    # 2. one row per curated award: the winning value of each property
    has = lambda prop: f"bool_or(property={literal(prop)}) has_{prop}"
    pick = lambda prop, expr, name: f"max(CASE WHEN property={literal(prop)} THEN {expr} END) {name}"
    text_v = "CASE WHEN NOT cleared THEN v END"
    cols = [has(x) for x in FIELD_PROPERTIES] + [
        pick('funder', 'funder_v', 'funder_v'),
        pick('amount', 'amount_v', 'amount_v'),
        pick('currency', f"upper({text_v})", 'currency_v'),
        pick('start_date', 'date_v', 'start_date_v'),
        pick('end_date', 'date_v', 'end_date_v'),
        *[pick(x, text_v, x + '_v') for x in STRING_FACTS],
        "bool_or(property='lead_investigator' AND cleared) lead_clear",
        pick('lead_investigator', 'coalesce(p_given,j_given)', 'lead_given'),
        pick('lead_investigator', 'coalesce(p_family,j_family)', 'lead_family'),
        pick('lead_investigator', 'coalesce(p_orcid,j_orcid)', 'lead_orcid'),
        pick('lead_investigator', 'profile_id', 'lead_author'),
    ]
    c.artifact("award_overlay", f"SELECT stable_id id,{','.join(cols)} FROM {r}award_field_status WHERE not_applied IS NULL GROUP BY stable_id")
    n_overlay = c.count("award_curation_overlay", r + "award_overlay")
    # 3. the facts laid over awards_candidate (only the curated awards change)
    columns = list(c.sql(f"SELECT * FROM {r}awards_candidate LIMIT 0").columns)
    lead = ("CASE WHEN o.has_lead_investigator THEN CASE WHEN o.lead_clear THEN NULL ELSE named_struct('given_name',o.lead_given,"
            "'family_name',o.lead_family,'orcid',o.lead_orcid,'role_start',a.lead_investigator.role_start,'affiliation',"
            "a.lead_investigator.affiliation) END ELSE a.lead_investigator END")
    fill = {
        'funder_id': "CASE WHEN o.has_funder THEN o.funder_v ELSE a.funder_id END",
        'funder': ("CASE WHEN o.has_funder THEN CASE WHEN o.funder_v IS NULL THEN NULL ELSE named_struct('id',"
                   "concat('https://openalex.org/F',CAST(o.funder_v AS STRING)),'display_name',f.display_name,'ror_id',f.ror_id,"
                   "'doi',f.doi) END ELSE a.funder END"),
        'amount': "CASE WHEN o.has_amount THEN o.amount_v ELSE a.amount END",
        'currency': "CASE WHEN o.has_currency THEN o.currency_v ELSE a.currency END",
        'start_date': "CASE WHEN o.has_start_date THEN o.start_date_v ELSE a.start_date END",
        'start_year': "CASE WHEN o.has_start_date THEN year(o.start_date_v) ELSE a.start_year END",
        'end_date': "CASE WHEN o.has_end_date THEN o.end_date_v ELSE a.end_date END",
        'end_year': "CASE WHEN o.has_end_date THEN year(o.end_date_v) ELSE a.end_year END",
        **{col: f"CASE WHEN o.has_{prop} THEN o.{prop}_v ELSE a.{col} END" for prop, col in STRING_FACTS.items()},
        'lead_investigator': lead,
    }
    joins = (f"FROM {r}awards_candidate a LEFT JOIN {r}award_overlay o ON o.id=a.id "
             "LEFT JOIN funders_v f ON f.funder_id=o.funder_v")
    lead_ok = _probe(c, f"SELECT {lead} lead_investigator {joins} LIMIT 0")
    if not lead_ok:
        fill.pop('lead_investigator')
        c.counts["award_curations_lead_unsupported"] = True
    elif 'investigators' in columns:
        swapped = _lead_swaps(c, r)
        if swapped is not None:
            joins += f" LEFT JOIN {r}lead_swaps sw ON sw.award_id=a.id"
            fill['investigators'] = swapped
    c.artifact("awards_candidate_facts", "SELECT " + ",".join(f"{fill[k]} {k}" if k in fill else "a." + k for k in columns) + " " + joins)
    # 4. a person's add / remove on a grant, and the reporters of served reported grants
    _author_links(c, p)
    # 5. the appended investigators, then commit both tables at once (every step above only built scratch artifacts)
    inv = (f"CASE WHEN ap.award_id IS NOT NULL THEN concat(coalesce(a.investigators,array()),ap.persons) ELSE a.investigators END")
    app_join = f"FROM {r}awards_candidate_facts a LEFT JOIN {r}investigator_appends ap ON ap.award_id=a.id"
    n_append = c.count("award_curation_appends", r + "investigator_appends")
    if n_append and not _probe(c, f"SELECT {inv} investigators {app_join} LIMIT 0"):
        c.counts["award_curations_append_unsupported"] = True
        c.artifact("investigator_appends", "SELECT * FROM " + r + "investigator_appends WHERE false")
        c.artifact("curated_links", f"SELECT * FROM {r}curated_links WHERE NOT appended")
        n_append = 0
    c.artifact("awards_candidate_curated", "SELECT " + ",".join(f"{inv} investigators" if k == "investigators" else "a." + k for k in columns)
               + " " + app_join)
    before, after = c.count("awards_before_curations", r + "awards_candidate"), c.count("awards_after_curations", r + "awards_candidate_curated")
    c.require(before == after, f"AWARD_CURATIONS_SAME_ROWS: {before} -> {after}")
    _audit(c)
    if n_overlay or n_append:
        moved = f"(SELECT id FROM {r}award_overlay WHERE has_funder OR has_title)"
        wcols = list(c.sql(f"SELECT * FROM {r}work_awards_candidate LIMIT 0").columns)
        struct = ("CASE WHEN x.id IS NOT NULL THEN named_struct('id',w.award.id,'display_name',x.display_name,'funder_award_id',"
                  "x.funder_award_id,'funder_id',x.funder.id,'funder_display_name',x.funder.display_name) ELSE w.award END")
        c.artifact("work_awards_curated", "SELECT " + ",".join(f"{struct} award" if k == "award" else "w." + k for k in wcols)
                   + f""" FROM {r}work_awards_candidate w LEFT JOIN (SELECT a.id,concat('https://openalex.org/G',CAST(a.id AS STRING)) url,
                      a.display_name,a.funder_award_id,a.funder FROM {r}awards_candidate_curated a WHERE a.id IN {moved}) x ON x.url=w.award.id""")
        wb, wa = c.count("work_awards_before_curations", r + "work_awards_candidate"), c.count("work_awards_after_curations", r + "work_awards_curated")
        c.require(wb == wa, f"AWARD_CURATIONS_WORK_SAME_ROWS: {wb} -> {wa}")
        c.artifact("awards_candidate", f"SELECT * FROM {r}awards_candidate_curated")
        c.artifact("work_awards_candidate", f"SELECT * FROM {r}work_awards_curated")


def _probe(c, statement):
    """Does Spark accept this expression on tonight's column types? (a struct shape we don't expect turns a step off, not the night)"""
    try:
        c.sql(statement).collect()
        return True
    except Exception as exc:
        c.counts.setdefault("award_curations_probe_errors", []).append(f"{type(exc).__name__}: {exc}"[:300])
        return False


def _lead_swaps(c, r):
    """A lead curation naming someone the award already lists in investigators[] is a change of role, not a second copy of them
    (oxjob #2652, ZD 30416: NIH's contact PI listed among a multi-PI award's investigators). Matched as an authors.awards add
    matches a slot: same ORCID, else the same family name and first initial; the first such slot, an ORCID match before a name
    match. That slot takes the replaced lead's name and ORCID and keeps its own role_start and affiliation (as the new lead keeps
    the lead slot's); with no lead before, the slot is dropped (the person moved up). A lead curation naming someone the award
    doesn't list replaces the lead as before, and nobody else moves. Returns the investigators expression over lead_swaps (alias
    sw), or None when Spark refuses it on tonight's types (the lead is then laid over as before)."""
    norm = lambda v: f"coalesce(regexp_extract(upper(coalesce({v},'')),{ORCID},1),'')"
    c.artifact("lead_swaps", f"""SELECT award_id,hit FROM (SELECT s.id award_id,s.pos hit,row_number() OVER (PARTITION BY s.id ORDER BY
          CASE WHEN {norm('s.lead_orcid')}<>'' AND {norm('s.p.orcid')}={norm('s.lead_orcid')} THEN 0 ELSE 1 END,s.pos) k
        FROM (SELECT j.id,j.lead_given,j.lead_family,j.lead_orcid,pos,p FROM
          (SELECT a.id,a.investigators,o.lead_given,o.lead_family,o.lead_orcid FROM {r}awards_candidate a
           JOIN {r}award_overlay o ON o.id=a.id AND o.has_lead_investigator AND NOT o.lead_clear) j
          LATERAL VIEW posexplode(j.investigators) t AS pos,p) s
        WHERE ({norm('s.lead_orcid')}<>'' AND {norm('s.p.orcid')}={norm('s.lead_orcid')})
           OR (coalesce(s.lead_family,'')<>'' AND lower(trim(coalesce(s.p.family_name,'')))=lower(trim(s.lead_family))
               AND (coalesce(trim(s.p.given_name),'')='' OR coalesce(trim(s.lead_given),'')=''
                    OR lower(substr(trim(s.p.given_name),1,1))=lower(substr(trim(s.lead_given),1,1))))) m WHERE k=1""")
    at = "element_at(a.investigators,i+1)"
    moved = (f"named_struct('given_name',a.lead_investigator.given_name,'family_name',a.lead_investigator.family_name,"
             f"'orcid',a.lead_investigator.orcid,'role_start',{at}.role_start,'affiliation',{at}.affiliation)")
    expr = (f"CASE WHEN sw.hit IS NULL THEN a.investigators "
            f"WHEN a.lead_investigator IS NULL AND size(a.investigators)=1 THEN NULL "
            f"WHEN a.lead_investigator IS NULL THEN transform(filter(sequence(0,size(a.investigators)-1),i -> i<>sw.hit),i -> {at}) "
            f"ELSE transform(sequence(0,size(a.investigators)-1),i -> IF(i=sw.hit,{moved},{at})) END")
    probe = (f"SELECT {expr} investigators FROM {r}awards_candidate a LEFT JOIN {r}award_overlay o ON o.id=a.id "
             f"LEFT JOIN {r}lead_swaps sw ON sw.award_id=a.id LIMIT 0")
    if not _probe(c, probe):
        c.counts["award_curations_lead_swap_unsupported"] = True
        return None
    c.count("award_curation_lead_swaps", r + "lead_swaps")
    return expr


def _author_links(c, p):
    """curated_links (the rows award_investigators adds), curated_link_removals and investigator_appends, plus author_award_status."""
    r = c.r
    import award_investigators
    job = award_investigators.base_links(c)
    c.artifact("author_award_keyed", f"""WITH x AS (
        SELECT curation_id,author_id,'author_award' kind,CASE action WHEN 'add' THEN 'ADD' ELSE 'REMOVE' END action,created,
          coalesce(award_id,try_cast(regexp_extract(coalesce(value,''),'([0-9]+)$',1) AS BIGINT)) award_id
        FROM (SELECT {CURATION_COLUMNS.format(key='author_id')},award_id FROM author_award_curations_v) s
        WHERE property='awards' AND action IN ('add','remove')
        UNION ALL
        SELECT k.curation_id,k.author_id,'reported_award','ADD',k.created,ks.stable_id
        FROM researcher_award_checks_v k LEFT JOIN {r}keys_candidate ks ON ks.key_type='STAGING' AND ks.staging_id=k.raw_id
          AND ks.funder_id <=> k.funder_id AND ks.award_key=lower(trim(k.number))
        WHERE k.status='checked'),
      y AS (SELECT x.*,rc.stable_id,a.id IS NOT NULL has_document,pr.id IS NOT NULL has_profile FROM x
        LEFT JOIN {r}resolve_candidate rc ON rc.owner_id=x.award_id AND rc.status='ACTIVE'
        LEFT JOIN (SELECT id FROM {r}awards_candidate_facts) a ON a.id=rc.stable_id
        LEFT JOIN {p} pr ON pr.id=x.author_id)
      SELECT y.*,{WINNER.format(key='y.author_id,y.stable_id,(y.has_document AND y.has_profile)', moved='(y.stable_id<>y.award_id)')} rn
      FROM y""")
    c.artifact("author_award_status", f"""SELECT k.*,CASE WHEN k.stable_id IS NULL THEN 'UNRESOLVED' WHEN NOT k.has_document THEN 'NO_DOCUMENT'
        WHEN NOT k.has_profile THEN 'NO_PROFILE' WHEN k.rn>1 THEN 'SUPERSEDED' END not_applied FROM {r}author_award_keyed k""")
    c.artifact("curated_link_removals", f"""SELECT DISTINCT stable_id award_id,concat('https://openalex.org/A',CAST(author_id AS STRING)) author_id
      FROM {r}author_award_status WHERE not_applied IS NULL AND action='REMOVE'""")
    adds = f"""(SELECT k.curation_id,k.author_id,k.stable_id,pr.given,pr.family,pr.display_name,pr.orcid,
        coalesce(regexp_extract(upper(coalesce(pr.orcid,'')),{ORCID},1),'') orcid_n
      FROM {r}author_award_status k JOIN {p} pr ON pr.id=k.author_id WHERE k.not_applied IS NULL AND k.action='ADD')"""
    c.artifact("author_award_adds", adds)
    # the award's printed people, as api_payload keys them: slot, position (Spark's 0-based index), names and ORCID as printed
    c.artifact("curated_award_slots", f"""SELECT id award_id,'lead_investigator' slot,0 position,lead_investigator.given_name given_name,
        lead_investigator.family_name family_name,lead_investigator.orcid orcid,0 ord
      FROM {r}awards_candidate_facts WHERE lead_investigator IS NOT NULL AND id IN (SELECT stable_id FROM {r}author_award_adds)
      UNION ALL SELECT id,'co_lead_investigator',0,co_lead_investigator.given_name,co_lead_investigator.family_name,
        co_lead_investigator.orcid,1 FROM {r}awards_candidate_facts
      WHERE co_lead_investigator IS NOT NULL AND id IN (SELECT stable_id FROM {r}author_award_adds)
      UNION ALL SELECT id,'investigators',pos,p.given_name,p.family_name,p.orcid,2+pos FROM
        (SELECT id,investigators FROM {r}awards_candidate_facts WHERE id IN (SELECT stable_id FROM {r}author_award_adds)) s
        LATERAL VIEW posexplode(investigators) t AS pos,p""")
    c.artifact("author_award_matches", f"""SELECT * FROM (SELECT d.curation_id,d.author_id,d.stable_id,s.slot,s.position,s.given_name,s.family_name,
        s.orcid,row_number() OVER (PARTITION BY d.curation_id ORDER BY CASE WHEN d.orcid_n<>'' AND
          coalesce(regexp_extract(upper(coalesce(s.orcid,'')),{ORCID},1),'')=d.orcid_n THEN 0 ELSE 1 END,s.ord) k
      FROM {r}author_award_adds d JOIN {r}curated_award_slots s ON s.award_id=d.stable_id
      WHERE (d.orcid_n<>'' AND coalesce(regexp_extract(upper(coalesce(s.orcid,'')),{ORCID},1),'')=d.orcid_n)
         OR (coalesce(d.family,'')<>'' AND lower(trim(coalesce(s.family_name,'')))=lower(trim(d.family))
             AND (coalesce(trim(s.given_name),'')='' OR coalesce(trim(d.given),'')=''
                  OR lower(substr(trim(s.given_name),1,1))=lower(substr(trim(d.given),1,1))))) m WHERE k=1""")
    c.artifact("author_award_linked", f"""SELECT DISTINCT d.curation_id FROM {r}author_award_adds d
      JOIN ({job}) j ON j.award_id=d.stable_id AND j.author_id=concat('https://openalex.org/A',CAST(d.author_id AS STRING))""")
    c.artifact("investigator_append_rows", f"""SELECT d.*,coalesce(size(a.investigators),0)
        + row_number() OVER (PARTITION BY d.stable_id ORDER BY d.author_id,d.curation_id) - 1 position
      FROM {r}author_award_adds d JOIN {r}awards_candidate_facts a ON a.id=d.stable_id
      WHERE d.curation_id NOT IN (SELECT curation_id FROM {r}author_award_matches)
        AND d.curation_id NOT IN (SELECT curation_id FROM {r}author_award_linked)""")
    # in position order (collect_list has none): sorted on (position, names), then shaped as the award's people
    c.artifact("investigator_appends", f"""SELECT stable_id award_id,transform(array_sort(collect_list(named_struct('position',position,
        'given',given,'family',family,'orcid',orcid))),x -> named_struct('given_name',x.given,'family_name',x.family,'orcid',x.orcid,
        'role_start',CAST(NULL AS DATE),'affiliation',CAST(NULL AS {AFFILIATION}))) persons
      FROM {r}investigator_append_rows GROUP BY stable_id""")
    lead = f"""SELECT o.id award_id,'lead_investigator' slot,0 position,o.lead_given given_name,o.lead_family family_name,
        concat('https://openalex.org/A',CAST(o.lead_author AS STRING)) author_id,pr.display_name,pr.orcid author_orcid,
        regexp_extract(upper(coalesce(o.lead_orcid,'')),{ORCID},1) grant_orcid,false appended
      FROM {r}award_overlay o JOIN {p} pr ON pr.id=o.lead_author WHERE o.has_lead_investigator AND NOT o.lead_clear"""
    if c.counts.get("award_curations_lead_unsupported"):
        lead = lead + " AND false"
    c.artifact("curated_links", f"""SELECT m.stable_id award_id,m.slot,m.position,m.given_name,m.family_name,
        concat('https://openalex.org/A',CAST(m.author_id AS STRING)) author_id,d.display_name,d.orcid author_orcid,
        regexp_extract(upper(coalesce(m.orcid,'')),{ORCID},1) grant_orcid,false appended
      FROM {r}author_award_matches m JOIN {r}author_award_adds d ON d.curation_id=m.curation_id
      WHERE m.curation_id NOT IN (SELECT curation_id FROM {r}author_award_linked)
      UNION ALL SELECT stable_id,'investigators',position,given,family,concat('https://openalex.org/A',CAST(author_id AS STRING)),
        display_name,orcid,regexp_extract(upper(coalesce(orcid,'')),{ORCID},1),true FROM {r}investigator_append_rows
      UNION ALL {lead}""")


def _audit(c):
    """award_curation_audit: one row per curation the night read (fields, merges, a person on a grant, reported grants)."""
    r = c.r
    rows = [f"""SELECT curation_id,'award_field' kind,property,award_id,stable_id,coalesce(not_applied,'APPLIED') status,invalid reason,
        CAST(NULL AS STRING) detail FROM {r}award_field_status""",
            f"""SELECT k.curation_id,k.kind,CASE k.kind WHEN 'author_award' THEN 'awards' ELSE 'reported_awards' END,k.award_id,k.stable_id,
        CASE WHEN k.not_applied IS NOT NULL AND k.kind='reported_award' AND k.not_applied<>'SUPERSEDED' THEN 'NOT_SERVED'
             WHEN k.not_applied IS NOT NULL THEN k.not_applied
             WHEN k.action='REMOVE' THEN 'REMOVED'
             WHEN l.curation_id IS NOT NULL THEN 'ALREADY_LINKED'
             WHEN ap.curation_id IS NOT NULL THEN 'APPENDED'
             WHEN k.kind='reported_award' THEN 'SERVED' ELSE 'APPLIED' END,
        CASE WHEN k.not_applied IS NOT NULL THEN lower(k.not_applied) END,CAST(NULL AS STRING)
      FROM {r}author_award_status k LEFT JOIN {r}author_award_linked l ON l.curation_id=k.curation_id
      LEFT JOIN {r}investigator_append_rows ap ON ap.curation_id=k.curation_id"""]
    # the winner each SUPERSEDED field row lost to, for the receipt's detail
    winners = f"""(SELECT stable_id,property,curation_id winner FROM {r}award_field_status WHERE not_applied IS NULL)"""
    if getattr(c, "curated_raw_joined", None):          # one row per curated family read tonight (CurationReceipts: an upload is loaded)
        rows.append(f"""SELECT concat('curated_raw:',provenance),'curated_rows',provenance,CAST(NULL AS BIGINT),count(*),'JOINED',
            CAST(NULL AS STRING),CAST(NULL AS STRING) FROM {c.curated_raw_joined} GROUP BY provenance""")
    body = " UNION ALL ".join(rows)
    if getattr(c, "curated_merge_audit", None):
        body += f" UNION ALL SELECT curation_id,kind,property,award_id,stable_id,status,reason,detail FROM {c.curated_merge_audit}"
    c.artifact("award_curation_audit", f"""SELECT a.curation_id,a.kind,a.property,a.award_id,a.stable_id,a.status,a.reason,
        CASE WHEN a.status='SUPERSEDED' AND a.kind='award_field' THEN w.winner ELSE a.detail END detail,:rid release_id
      FROM ({body}) a LEFT JOIN {winners} w ON a.kind='award_field' AND w.stable_id=a.stable_id AND w.property=a.property""")
    for row in c.sql(f"SELECT kind,status,count(*) n FROM {r}award_curation_audit GROUP BY 1,2").collect():
        c.counts[f"award_curations_{row.kind}_{str(row.status).lower()}"] = int(row.n)


# ---------------------------------------------------------------------------------------------------------------------
# read by award_investigators.links_relation and NightlyGrants.py

def links_parts(c):
    """(curated link rows, removed (award_id, author_id) pairs) for award_investigators, or None when apply() did not finish."""
    if not getattr(c, "award_curations_ok", False):
        return None
    r = c.r
    return (f"SELECT award_id,slot,position,given_name,family_name,author_id,display_name,author_orcid,grant_orcid FROM {r}curated_links",
            f"{r}curated_link_removals")


def outputs(c):
    """{audit table: tonight's audit} for the night's swap, when configured and apply() finished."""
    out = cfg(c).get("audit_output")
    if out and getattr(c, "award_curations_ok", False):
        return {out: c.r + "award_curation_audit"}
    return {}
