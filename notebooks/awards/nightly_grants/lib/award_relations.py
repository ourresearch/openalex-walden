"""Sub-award links: typed award->award relations, resolved to stable ids every night and projected onto the award document.

Input (optional extra input `award_relations_raw`): one row per source assertion, keyed by source-native ids plus the producer
STAGING triple (never a G id), so links follow merges and redirects. Output: `relations_candidate` (one row per child, parent, type)
and extra columns on awards_candidate: parent_awards, sub_awards (first 100), sub_awards_count, and uncapped *_full siblings for
search filters. Relations never create work links or ids.

Parts (config `parts`, Kyle's rule of 7 Dec 2026: an NIH grant is one top-level award and its parts roll up into it, as a chapter
sits under its book; works' parthood names, #2724):
- `link_type` (bool): each parent_awards / sub_awards entry carries link_type ('component', or 'sub-award' for a pass-through
  sub-award) beside relationship. Off until the awards index maps it (notebooks/elastic/PatchAwardLinkTypeMapping.py).
- `roll_up_sources` (list of relation sources, e.g. nih_exporter_components): a component from one of these sources with exactly one
  component parent is a part of that parent. work_awards binds its paper links to the parent instead (the top-level award gets
  every citation), and the part takes the parent's funder (a curated funder stays). Amounts never move: a part keeps its own
  (blank for NIH sub-projects), so a sum counts each dollar once. Empty list: nothing rolls up.
resolve() builds relations_candidate and the roll-up map; it runs before work_awards. run() projects onto the award documents.

Failure policy (the grants nightly must not stop because one award went away):
- stops the run: malformed or duplicate input rows, a source key bridging to two records, a key that resolves inconsistently,
  a cycle, two relationship types on one pair, or more links dropped tonight than the fuse allows;
- dropped and counted: links whose end is no longer an active served award, or whose two ends were merged into one id.
"""

import award_keys

RELATION_TYPES = ("component", "sub_award")

EMPTY_RAW = """SELECT CAST(NULL AS STRING) source,CAST(NULL AS STRING) relation_type,
  CAST(NULL AS STRING) child_ns,CAST(NULL AS STRING) child_key,CAST(NULL AS STRING) parent_ns,CAST(NULL AS STRING) parent_key,
  CAST(NULL AS BIGINT) child_staging_id,CAST(NULL AS BIGINT) child_funder_id,CAST(NULL AS STRING) child_award_key,
  CAST(NULL AS BIGINT) parent_staging_id,CAST(NULL AS BIGINT) parent_funder_id,CAST(NULL AS STRING) parent_award_key,
  CAST(NULL AS STRING) evidence_uri,CAST(NULL AS STRING) evidence_json,CAST(NULL AS STRING) confidence,
  CAST(NULL AS STRING) asserted_by,CAST(NULL AS STRING) adapter_version,CAST(NULL AS STRING) batch_id,
  CAST(NULL AS TIMESTAMP) asserted_at WHERE false"""

LINK = """named_struct('id',concat('https://openalex.org/G',a.id),'display_name',a.display_name,
  'funder',named_struct('id',a.funder.id,'display_name',a.funder.display_name),
  'relationship',n.relation_type,'asserted_by',n.asserted_by)"""
LINK_TYPES = {"component": "component", "sub_award": "sub-award"}   # relation_type -> the link type served (works' /link-types names)


def parts(c):
    conf = c.config.get("parts") or {}
    return bool(conf.get("link_type")), [str(s) for s in conf.get("roll_up_sources") or []]


G = "concat('https://openalex.org/G',{})"


def to_top(c, sql, col=None, url=None, keep=None):
    """With parts on, `sql`'s rows with the award in column `col` (an id) and/or `url` (its https://openalex.org/G URL) moved
    from a part to its top-level award (relations_roll_up), where work_awards puts the part's paper links. Joined on `col`
    when given, else on `url`; `keep` names an extra column holding `col` as it was. Parts off: `sql` itself."""
    if not parts(c)[1]:
        return sql
    on = f"p.child_id=k.{col}" if col else f"{G.format('p.child_id')}=k.{url}"
    out = ([f"coalesce(p.parent_id,k.{col}) {col}"] if col else []) + (
        [f"CASE WHEN p.parent_id IS NULL THEN k.{url} ELSE {G.format('p.parent_id')} END {url}"] if url else []) + (
        [f"k.{col} {keep}"] if keep else [])
    return (f"SELECT k.* EXCEPT ({','.join(x for x in (col, url) if x)}),{','.join(out)} "
            f"FROM ({sql}) k LEFT JOIN {c.r}relations_roll_up p ON {on}")


def top_relation(c, rel, col="stable_id"):
    """A table to read after FROM: with parts on, `rel` with its award id `col` on the top-level award (to_top); else `rel`."""
    return f"({to_top(c, f'SELECT * FROM {rel}', col)})" if parts(c)[1] else rel


def with_parts(c, urls, rel, col="target_id"):
    """`urls` (a SELECT of award URLs) and, with parts on, the URL of every part whose top-level award is `rel`.`col`: last
    night's links on those parts are on that award tonight, so a gate that reads last night's links by award reads theirs too.
    Parts off: `urls` itself."""
    if not parts(c)[1]:
        return urls
    return f"{urls}\n      UNION ALL SELECT {G.format('p.child_id')} FROM {rel} m JOIN {c.r}relations_roll_up p ON p.parent_id=m.{col}"


def link_sql(c):
    if not parts(c)[0]:
        return LINK
    case = "CASE n.relation_type " + " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in LINK_TYPES.items()) + " END"
    return LINK[:-1] + f",'link_type',{case})"


def raw_input(c):
    if c.has_extra("award_relations_raw"):
        return "award_relations_raw_v"
    # No input configured: allowed only while nothing is linked yet, so links can never vanish silently.
    if "sub_awards_count" in award_keys.columns(c, "previous_api_v"):
        c.zero("RELATION_INPUT_REQUIRED", "SELECT id FROM previous_api_v WHERE sub_awards_count>0 OR size(parent_awards)>0")
    return c.artifact("relations_raw_empty", EMPTY_RAW)


def resolve(c):
    """relations_candidate (one row per child, parent, type) and relations_roll_up (part -> its top-level award), gated. Reads
    awards_candidate only to see which ends are served; the steps between here and run() keep its rows (each has a SAME_ROWS gate)."""
    if getattr(c, "relations_resolved", False):
        return
    c.guard(); r = c.r
    raw = raw_input(c)
    types = ",".join(f"'{t}'" for t in RELATION_TYPES)
    c.zero("RELATION_RAW_SHAPE", f"""SELECT * FROM {raw} WHERE NOT coalesce(relation_type IN ({types})
      AND length(source)>0 AND length(child_ns)>0 AND length(child_key)>0 AND length(parent_ns)>0 AND length(parent_key)>0
      AND length(evidence_uri)>0 AND length(evidence_json)>0 AND confidence IN ('high','medium') AND asserted_by IN ('funder','curated')
      AND length(adapter_version)>0 AND length(batch_id)>0 AND asserted_at IS NOT NULL,false)""")
    c.zero("RELATION_RAW_UNIQUE", f"SELECT source,relation_type,child_ns,child_key,parent_ns,parent_key FROM {raw} GROUP BY ALL HAVING count(*)<>1")
    c.artifact("relation_endpoints", f"""SELECT child_ns namespace,child_key source_record_id,child_staging_id staging_id,
        child_funder_id funder_id,child_award_key award_key FROM {raw}
      UNION SELECT parent_ns,parent_key,parent_staging_id,parent_funder_id,parent_award_key FROM {raw}""")
    lookup = award_keys.endpoint_lookup(c, "RELATION", f"{r}relation_endpoints", "relation_endpoint_lookup")
    c.artifact("relations_resolved", f"""SELECT a.*,ch.stable_id child_id,pa.stable_id parent_id,
        CASE WHEN ch.stable_id IS NULL OR pa.stable_id IS NULL THEN 'UNRESOLVED'
             WHEN ch.status<>'ACTIVE' OR pa.status<>'ACTIVE' OR dc.id IS NULL OR dp.id IS NULL THEN 'NOT_SERVED'
             WHEN ch.stable_id=pa.stable_id THEN 'MERGED_TO_ONE' END dropped
      FROM {raw} a
      JOIN {r}relation_endpoint_lookup ch ON ch.namespace=a.child_ns AND ch.source_record_id=a.child_key
      JOIN {r}relation_endpoint_lookup pa ON pa.namespace=a.parent_ns AND pa.source_record_id=a.parent_key
      LEFT JOIN {r}awards_candidate dc ON dc.id=ch.stable_id LEFT JOIN {r}awards_candidate dp ON dp.id=pa.stable_id""")
    c.zero("RELATION_NO_LOSS", f"SELECT 1 WHERE (SELECT count(*) FROM {raw})<>(SELECT count(*) FROM {r}relations_resolved)")
    for reason in ("UNRESOLVED", "NOT_SERVED", "MERGED_TO_ONE"):
        c.counts["relations_dropped_" + reason.lower()] = int(c.sql(f"SELECT count(*) n FROM {r}relations_resolved WHERE dropped='{reason}'").collect()[0].n)
    fuse = float(c.config.get("relations_drop_fuse", 0.01))
    c.zero("RELATION_DROP_FUSE", f"""SELECT count_if(dropped IS NOT NULL) dropped,count(*) total FROM {r}relations_resolved
      HAVING count_if(dropped IS NOT NULL) > greatest(10, {fuse}*count(*))""")
    # One edge may carry several source assertions: keep every source, collapse to one row per (child, parent, type).
    c.artifact("relations_candidate", f"""SELECT child_id,parent_id,relation_type,
        concat_ws(',',sort_array(collect_set(asserted_by))) asserted_by,sort_array(collect_set(source)) sources,:rid release_id
      FROM {r}relations_resolved WHERE dropped IS NULL GROUP BY child_id,parent_id,relation_type""")
    c.zero("RELATION_TYPE_CONFLICT", f"SELECT child_id,parent_id FROM {r}relations_candidate GROUP BY ALL HAVING count(*)<>1")
    # Cycle check over the multi-parent graph: repeatedly drop edges whose parent is not itself a child; a cycle never empties.
    remaining = c.artifact("relation_cycle_0", f"SELECT DISTINCT child_id,parent_id FROM {r}relations_candidate")
    for depth in range(101):
        if not c.sql(f"SELECT 1 FROM {remaining} LIMIT 1").collect():
            break
        c.require(depth < 100, "RELATION_DEPTH_FUSE")
        nxt = c.artifact(f"relation_cycle_{depth+1}", f"""SELECT e.* FROM {remaining} e
          LEFT SEMI JOIN (SELECT DISTINCT child_id FROM {remaining}) n ON e.parent_id=n.child_id""")
        c.zero(f"RELATION_CYCLE_{depth}", f"SELECT 1 WHERE (SELECT count(*) FROM {nxt})=(SELECT count(*) FROM {remaining})")
        remaining = nxt
    for row in c.sql(f"""SELECT relation_type,count(*) n FROM {r}relations_candidate GROUP BY 1""").collect():
        c.counts["relations_" + row.relation_type] = int(row.n)
    # Against last night's published links: catches rows deleted from the input, which the drop fuse above cannot see.
    published = c.outputs.get("relations")
    if published:
        try:
            before = {row.relation_type: int(row.n) for row in c.sql(f"SELECT relation_type,count(*) n FROM {published} GROUP BY 1").collect()}
        except Exception as exc:                          # first night: the output table does not exist yet
            if "TABLE_OR_VIEW_NOT_FOUND" not in str(exc):
                raise
            before = {}
        for kind, n in sorted(before.items()):
            now = c.counts.get("relations_" + kind, 0)
            name = "RELATION_COUNT_DROP_" + kind
            c.checks[name] = now >= n - max(10, fuse * n)
            c.require(c.checks[name], f"{name}: {n} -> {now}")
    if parts(c)[1]:
        roll_up(c)
    c.relations_resolved = True


def roll_up(c):
    """relations_roll_up (child_id, parent_id): parts whose paper links and funder go to their top-level award. A component from a
    listed source with exactly one component parent, where that parent is not itself a component (one level, as NIH centres are).
    Parents are counted only within the listed sources: a component link from another source does not make a second parent (0 such
    children on 7 Dec). The parent-is-a-part test reads every source.
    Counted, never stopping the night: parts left in place because they have 2+ parents or a parent that is itself a part."""
    r = c.r
    src = ",".join("'" + s.replace("'", "") + "'" for s in parts(c)[1])
    c.artifact("relations_roll_up_all", f"""SELECT child_id,count(DISTINCT parent_id) parents,min(parent_id) parent_id
      FROM {r}relations_candidate WHERE relation_type='component' AND arrays_overlap(sources,array({src})) GROUP BY child_id""")
    c.artifact("relations_roll_up", f"""SELECT u.child_id,u.parent_id FROM {r}relations_roll_up_all u
      LEFT ANTI JOIN (SELECT DISTINCT child_id FROM {r}relations_candidate WHERE relation_type='component') p ON p.child_id=u.parent_id
      WHERE u.parents=1""")
    c.count("parts_rolled_up", r + "relations_roll_up")
    c.count("parts_left_in_place", f"(SELECT child_id FROM {r}relations_roll_up_all EXCEPT SELECT child_id FROM {r}relations_roll_up) x")
    c.zero("PARTS_ROLL_UP_ONE_PARENT", f"SELECT child_id FROM {r}relations_roll_up GROUP BY child_id HAVING count(*)<>1")


def part_funder(c):
    """awards_candidate with each part on its top-level award's funder (P01CA087497's sub-projects: NCI, not the NIH umbrella),
    unless a curation set the part's funder. Same rows; only funder_id and funder change."""
    r = c.r
    curated = (f"LEFT ANTI JOIN (SELECT id FROM {r}award_overlay WHERE has_funder) cu ON cu.id=u.child_id"
               if getattr(c, "award_curations_ok", False) else "")
    c.artifact("parts_funder", f"""SELECT u.child_id id,p.funder_id,p.funder FROM {r}relations_roll_up u
      JOIN {r}awards_candidate p ON p.id=u.parent_id JOIN {r}awards_candidate ch ON ch.id=u.child_id {curated}
      WHERE NOT (ch.funder_id <=> p.funder_id)""")
    c.count("parts_funder_changed", r + "parts_funder")
    columns = list(c.sql(f"SELECT * FROM {r}awards_candidate LIMIT 0").columns)
    c.require({"funder_id", "funder"} <= set(columns), "PARTS_FUNDER_COLUMNS")
    pick = {k: f"CASE WHEN f.id IS NOT NULL THEN f.{k} ELSE a.{k} END {k}" for k in ("funder_id", "funder")}
    return f"""SELECT {','.join(pick.get(k, 'a.' + k) for k in columns)}
      FROM {r}awards_candidate a LEFT JOIN {r}parts_funder f ON f.id=a.id"""


def run(c):
    resolve(c)
    r = c.r
    # Project onto the award document: same rows as before, extra columns only (and a part's funder, with parts on).
    c.artifact("awards_candidate_before_relations", part_funder(c) if parts(c)[1] else f"SELECT * FROM {r}awards_candidate")
    c.artifact("relation_neighbors", f"""SELECT child_id id,parent_id neighbor_id,'parent' direction,relation_type,asserted_by FROM {r}relations_candidate
      UNION ALL SELECT parent_id,child_id,'sub',relation_type,asserted_by FROM {r}relations_candidate""")
    c.artifact("relation_arrays", f"""SELECT n.id,n.direction,sort_array(collect_list({link_sql(c)})) links
      FROM {r}relation_neighbors n JOIN {r}awards_candidate_before_relations a ON a.id=n.neighbor_id GROUP BY n.id,n.direction""")
    c.artifact("awards_candidate", f"""SELECT a.*,
        coalesce(p.links,array()) parent_awards,
        slice(coalesce(s.links,array()),1,100) sub_awards,
        CAST(size(coalesce(s.links,array())) AS BIGINT) sub_awards_count,
        coalesce(p.links,array()) parent_awards_full,
        coalesce(s.links,array()) sub_awards_full
      FROM {r}awards_candidate_before_relations a
      LEFT JOIN {r}relation_arrays p ON p.id=a.id AND p.direction='parent'
      LEFT JOIN {r}relation_arrays s ON s.id=a.id AND s.direction='sub'""")
    c.zero("RELATION_AWARDS_SAME_ROWS", f"""(SELECT id FROM {r}awards_candidate EXCEPT ALL SELECT id FROM {r}awards_candidate_before_relations)
      UNION ALL (SELECT id FROM {r}awards_candidate_before_relations EXCEPT ALL SELECT id FROM {r}awards_candidate)""")
    c.count("awards_with_parent", f"(SELECT id FROM {r}awards_candidate WHERE size(parent_awards)>0) x")
    c.count("awards_with_sub_awards", f"(SELECT id FROM {r}awards_candidate WHERE sub_awards_count>0) x")
