"""R IDs for clinical trials, minted the awards way (oxjob #3257; SCHEMA § 2.2-2.3; rules and both outside reviews
in the job's work/ID-RULES.md).

Each live registration (served, in the entity, not removed by its registry more than GRACE_DAYS ago) belongs to one
trial. A trial is born from one registration (birth key `nct:NCT01131676`); registrations #3265's `registry_pairs`
groups (decision 'group', SCHEMA § 11) share one trial (work/GROUPING.md):
- a trial holds at most five registrations, at most one per registry, and never a held pair (`trial_groups.py` decides
  whole groups; #3265). A new registration whose partner already has a trial joins it as MEMBER; when all are new, the
  lead (LEAD_ORDER) founds it and the others join;
- two existing trials found to be one MERGE: the older R ID survives, the younger becomes REDIRECTED and its keys move;
- a registration #3265's model check finds to be a different trial (hold, different, high) from its trial's founder, or
  from a member when no chain of grouped pairs ties it to the founder, SPLITS off with whatever only it tied there
  (`trial_groups.leaving`): it takes the ID born from it (one it founded before a merge, or one a crash left), else a new one (a durable plan in
  `trial_splits` finishes a split a crash interrupted); the pair is not merged again by itself for SPLIT_DAMP_DAYS, nor
  ever after SPLIT_MAX splits; a grouping
  that goes away with no such verdict stays together (pending_split rows count it until the model check settles it);
- a new registration that may be a trial we have already gets no ID until a later run settles it: one #3265's pairs hold
  out (`held_out`), one those pairs never looked at (`registry_pairs_seen`: their job failed, or its title has no vector
  yet), and one whose trial could not take it (a refused join). One that has an ID keeps it;
- a partner that is not served (rights not cleared) gets no ID: its number resolves to the trial (`trial_lookup`
  kind 'grouped') and gold shows it in `ids` only.

- `trial_entities`: one row per R ID ever minted (GENERATED ALWAYS identity: never reissued; rows never deleted).
- `trial_keys`: each registration's membership: `stable_id` is the trial it belongs to now (moves on a merge or
  split), `origin_id` the trial it founded or first joined (a split resets it to the new trial), `role` FOUNDING or MEMBER.
- `trial_id_events`: MINT, ATTACH, MERGE, SPLIT, RETIRE, RETURN.
- `trial_members`: the live registrations of every ACTIVE trial, one marked `is_primary` (the lead rule); gold reads
  this, so ids and gold agree.
- `trial_id_aliases`: merged-away ID -> the ID its chain ends at (ACTIVE or GONE).
- `trial_lookup`: (registry, number) -> trial. A number a trial holds always resolves to that trial (with its
  status, GONE included); an old number the registry merged into a record (kind 'alias', ClinicalTrials.gov
  nctIdAliases) and a number trials only cite (kind 'cited') name a trial when exactly one live trial has it.

Retry-safe: minting is a MERGE on the birth key, attaching a MERGE on the registration key, events are written after
the state they record and only once, and projections are built and checked before they replace the published ones.
Never RESTORE `trial_entities` to an older version: its identity high-water mark would go back and reissue IDs.
"""
import re

import trial_groups

FIRST_ID = 1_000_000_000      # R IDs start at ten digits (SCHEMA's example R1234567890); clients must not assume a length
STEADY_FLOOR = 2_000          # new trials a registry may add in one run: max(this, 1% of its trials)
GONE_SHARE = 0.01             # share of a registry's (and of all) ACTIVE trials one run may retire
GRACE_DAYS = 8                # a registration removed by its registry stays live this long (the weekly full confirms)
ALIAS_DEPTH = 20
MERGE_FLOOR = 100             # trials one run may merge away: max(this, MERGE_SHARE of ACTIVE trials)
MERGE_SHARE = 0.001
SPLIT_FLOOR = 100             # registrations one run may split off: max(this, SPLIT_SHARE of ACTIVE trials)
SPLIT_SHARE = 0.001
SPLIT_DAMP_DAYS = 30          # a pair a split separated is not merged again by itself for this long,
SPLIT_MAX = 2                 # and never once splits have separated it this many times (a merge_refused row says so)
# The lead registration of a group (SCHEMA "Which registration leads"): ClinicalTrials.gov, then the registries whose
# records describe the whole trial, then national notices (one country's status, dates and size); within each, the
# earliest registration date, then the registration id. One ordering, for a new group's founder and for trial_members'
# is_primary.
NATIONAL = ("eclaire", "healthcanada", "humres", "renis", "repec", "tfda")
LEAD_ORDER = ("CASE WHEN {t}registry = 'nct' THEN 0 WHEN {t}registry IN (" + ", ".join(f"'{r}'" for r in NATIONAL)
              + ") THEN 2 ELSE 1 END, coalesce({t}registration_date, DATE'9999-12-31'), "
              "{t}registration_id")

DDL = """
CREATE TABLE IF NOT EXISTS {S}trial_entities (
  stable_id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH {first} INCREMENT BY 1),
  birth_key STRING NOT NULL, status STRING NOT NULL, redirect_to BIGINT, status_reason STRING,
  created_run STRING NOT NULL, created_at TIMESTAMP NOT NULL, updated_run STRING, updated_at TIMESTAMP NOT NULL)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
CREATE TABLE IF NOT EXISTS {S}trial_keys (
  registry STRING NOT NULL, registration_number STRING NOT NULL, registration_id STRING NOT NULL,
  stable_id BIGINT NOT NULL, origin_id BIGINT NOT NULL, role STRING NOT NULL,
  attached_run STRING NOT NULL, attached_at TIMESTAMP NOT NULL, split_from BIGINT)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
CREATE TABLE IF NOT EXISTS {S}trial_id_events (
  run_id STRING NOT NULL, at TIMESTAMP NOT NULL, event STRING NOT NULL, stable_id BIGINT NOT NULL,
  other_id BIGINT, registration_id STRING, reason STRING);
CREATE TABLE IF NOT EXISTS {S}trial_splits (
  run_id STRING NOT NULL, at TIMESTAMP NOT NULL, registry STRING NOT NULL, registration_number STRING NOT NULL,
  registration_id STRING NOT NULL, from_id BIGINT NOT NULL, existing BIGINT, done BOOLEAN NOT NULL)
COMMENT 'Splits the ids stage decided (oxjob #3257, work/GROUPING.md): written before any split write and finished by
the next run if a crash interrupts one, so a decided split completes even if the verdict changes meanwhile.';
CREATE TABLE IF NOT EXISTS {S}trial_group_review (
  run_id STRING NOT NULL, at TIMESTAMP NOT NULL, kind STRING NOT NULL, registration_id STRING, partner_id STRING,
  stable_id BIGINT, other_id BIGINT, reason STRING)
COMMENT 'Groupings the ids stage would not make on its own (oxjob #3257, work/GROUPING.md): a merge or join that would
put more than five registrations, or two of one registry, in a trial or bring a held pair together, and groups whose pair went away.'
"""
CHECKS = [("trial_entities", "status_known", "status IN ('ACTIVE', 'REDIRECTED', 'GONE')"),
          ("trial_entities", "redirect_iff_redirected", "(status = 'REDIRECTED') = (redirect_to IS NOT NULL)"),
          ("trial_keys", "role_known", "role IN ('FOUNDING', 'MEMBER')")]


def _mat(spark, S, name, sql):
    """A scratch table for this run: a view would re-read tables the run changes (ids_new empties after attaching)."""
    spark.sql(f"CREATE OR REPLACE TABLE {S}ids_tmp_{name} AS {sql}")
    return f"{S}ids_tmp_{name}"


def _rows(spark, S, name, rows, schema):
    """_mat for rows decided on the driver."""
    spark.createDataFrame(rows, schema).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S}ids_tmp_{name}")
    return f"{S}ids_tmp_{name}"


def _one(spark, sql):
    return spark.sql(sql).first()


def _zero(spark, name, sql):
    n = spark.sql(f"SELECT count(*) n FROM ({sql})").first().n
    if n:
        raise RuntimeError(f"{name}: {n} rows ({' '.join(sql.split())[:300]})")


def run(spark, S, run_id, bootstrap_registry="", bootstrap_max=0):
    """bootstrap_registry (one, or several with commas) + bootstrap_max lift those registries' new-trial fuse for their
    first mint only: refused once a build has succeeded since a named registry's first key was attached, so a parameter
    left on fails loud the next night. No other fuse moves."""
    bootstrap = [x.strip() for x in bootstrap_registry.split(",") if x.strip()]
    if (not re.fullmatch(r"[A-Za-z0-9_]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]*", S) or not re.fullmatch(r"[A-Za-z0-9_-]+", run_id)
            or not all(re.fullmatch(r"[a-z0-9_]+", x) for x in bootstrap)):
        raise ValueError(f"bad schema prefix or run id: {S!r} {run_id!r}")
    for stmt in DDL.format(S=S, first=FIRST_ID).split(";"):
        if stmt.strip():
            spark.sql(stmt)
    for table, name, expr in CHECKS:  # Delta takes CHECK constraints only by ALTER TABLE
        props = {r.key for r in spark.sql(f"SHOW TBLPROPERTIES {S}{table}").collect()}
        if f"delta.constraints.{name}" not in props:
            spark.sql(f"ALTER TABLE {S}{table} ADD CONSTRAINT {name} CHECK ({expr})")
    if "split_from" not in {c.name for c in spark.table(f"{S}trial_keys").schema}:  # tables made before splits
        spark.sql(f"ALTER TABLE {S}trial_keys ADD COLUMNS (split_from BIGINT COMMENT 'the trial this registration last split from')")

    def record_events():
        """Every event derived from the state it records, so a crash between a write and its event loses nothing. Runs
        before the run's first write too: a transition a crash left without its event is recorded before any later
        write can overwrite the state it was read from."""
        spark.sql(f"""INSERT INTO {S}trial_id_events SELECT e.created_run, e.created_at, 'MINT', e.stable_id, NULL, e.birth_key,
          e.status_reason FROM {S}trial_entities e
          LEFT ANTI JOIN (SELECT stable_id FROM {S}trial_id_events WHERE event = 'MINT') v USING (stable_id)""")
        spark.sql(f"""INSERT INTO {S}trial_id_events SELECT k.attached_run, k.attached_at, 'ATTACH', k.origin_id, NULL,
          k.registration_id, 'grouped with a registration of this trial'
          FROM {S}trial_keys k JOIN {S}trial_entities o ON o.stable_id = k.origin_id
          WHERE o.birth_key <> k.registration_id AND NOT EXISTS (SELECT 1 FROM {S}trial_id_events v
            WHERE v.event = 'ATTACH' AND v.registration_id = k.registration_id AND v.at >= k.attached_at)""")
        spark.sql(f"""INSERT INTO {S}trial_id_events SELECT coalesce(e.updated_run, '{run_id}'), e.updated_at, 'MERGE',
          e.stable_id, e.redirect_to, NULL, e.status_reason FROM {S}trial_entities e WHERE e.status = 'REDIRECTED'
          AND NOT EXISTS (SELECT 1 FROM {S}trial_id_events v WHERE v.event = 'MERGE' AND v.stable_id = e.stable_id
            AND v.other_id = e.redirect_to AND v.at >= e.updated_at)""")
        spark.sql(f"""INSERT INTO {S}trial_id_events SELECT k.attached_run, k.attached_at, 'SPLIT', k.split_from, k.stable_id,
          k.registration_id, 'the pair review found a different trial' FROM {S}trial_keys k WHERE k.split_from IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM {S}trial_id_events v WHERE v.event = 'SPLIT' AND v.registration_id = k.registration_id
            AND v.at >= k.attached_at)""")
        # RETIRE / RETURN wherever an entity's status disagrees with its latest status event
        spark.sql(f"""INSERT INTO {S}trial_id_events
          WITH last AS (SELECT stable_id, max_by(event, struct(at, event <> 'MINT')) event FROM {S}trial_id_events
            WHERE event IN ('MINT', 'RETIRE', 'RETURN') GROUP BY stable_id)
          SELECT coalesce(e.updated_run, '{run_id}'), e.updated_at, CASE e.status WHEN 'GONE' THEN 'RETIRE' ELSE 'RETURN' END,
            e.stable_id, NULL, NULL, e.status_reason
          FROM {S}trial_entities e JOIN last l USING (stable_id)
          WHERE (e.status = 'GONE' AND l.event <> 'RETIRE') OR (e.status = 'ACTIVE' AND l.event = 'RETIRE')""")
    record_events()
    spark.sql(f"DELETE FROM {S}trial_group_review WHERE run_id = '{run_id}'")  # a retry of this run writes its rows afresh

    # 0. pre-flight, before anything permanent: the candidates are well formed and unique
    CAND = _mat(spark, S, "candidates", f"""SELECT registry, registration_number, registration_id, registration_date
      FROM {S}registrations
      WHERE in_entity AND (source_removed_at IS NULL OR source_removed_at > current_timestamp() - INTERVAL {GRACE_DAYS} DAYS)""")
    _zero(spark, "CANDIDATE_KEYS_WELL_FORMED", f"""SELECT 1 FROM {CAND} WHERE registry IS NULL OR registration_number IS NULL
      OR registration_id IS DISTINCT FROM concat(registry, ':', registration_number) OR trim(registration_number) <> registration_number
      OR registration_number = ''""")
    _zero(spark, "CANDIDATE_KEYS_UNIQUE", f"SELECT registry, registration_number FROM {CAND} GROUP BY 1, 2 HAVING count(*) > 1")
    # pairs: #3265's decisions, required (a missing or empty table would mint duplicates: fail closed)
    if not spark.catalog.tableExists(f"{S}registry_pairs"):
        raise RuntimeError(f"PAIRS_MISSING: {S}registry_pairs does not exist (#3265's BuildRegistryPairs runs first)")
    PAIRS = _mat(spark, S, "pairs", f"SELECT * FROM {S}registry_pairs")  # one generation for the whole run
    pcols = {c.name for c in spark.table(PAIRS).schema}
    has_verdict = {"verdict", "confidence"} <= pcols
    _zero(spark, "PAIR_ROWS_UNIQUE", f"""SELECT 1 FROM {PAIRS} GROUP BY registry, registration_number, partner_registry, partner_number
      HAVING count(*) > 1""")
    agree = " AND r.verdict <=> p.verdict AND r.confidence <=> p.confidence" if has_verdict else ""
    _zero(spark, "PAIR_BOTH_WAYS_AGREE", f"""SELECT 1 FROM {PAIRS} p LEFT ANTI JOIN {PAIRS} r ON r.registry = p.partner_registry
      AND r.registration_number = p.partner_number AND r.partner_registry = p.registry AND r.partner_number = p.registration_number
      AND r.decision = p.decision{agree}""")
    if has_verdict:
        _zero(spark, "PAIR_VERDICT_KNOWN", f"""SELECT 1 FROM {PAIRS} WHERE (verdict IS NOT NULL AND verdict NOT IN ('same', 'different', 'unsure'))
          OR (confidence IS NOT NULL AND confidence NOT IN ('high', 'medium', 'low'))""")
    _zero(spark, "PAIR_DECISION_KNOWN", f"SELECT 1 FROM {PAIRS} WHERE decision IS NULL OR decision NOT IN ('group', 'hold', 'candidate')")
    _zero(spark, "PAIR_KEYS_WELL_FORMED", f"""SELECT 1 FROM {PAIRS} WHERE coalesce(registry, '') = '' OR coalesce(partner_registry, '') = ''
      OR coalesce(registration_number, '') = '' OR coalesce(partner_number, '') = ''
      OR trim(registration_number) <> registration_number OR trim(partner_number) <> partner_number""")
    _zero(spark, "PAIR_ONE_DECISION", f"""SELECT 1 FROM {PAIRS} GROUP BY registry, registration_number, partner_registry, partner_number
      HAVING count(DISTINCT decision) > 1""")
    THIRD = "registry NOT IN (" + ", ".join(f"'{r}'" for r in trial_groups.ANCHORS) + ")"   # the registries pair_any decides
    waiting = {"held_out": 0, "not_seen": 0, "refused": 0}
    if _one(spark, f"SELECT count(*) n FROM {CAND} WHERE {THIRD}").n:
        if "held_out" not in pcols or not spark.catalog.tableExists(f"{S}registry_pairs_seen"):
            raise RuntimeError(f"PAIRS_SEEN_MISSING: {S}registry_pairs was written before a third registry was served")
        WAIT = _mat(spark, S, "waiting", f"""SELECT c.registry, c.registration_number, h.registry IS NOT NULL held FROM {CAND} c
          LEFT ANTI JOIN {S}trial_keys k USING (registry, registration_number)
          LEFT JOIN (SELECT DISTINCT registry, registration_number FROM {PAIRS} WHERE held_out IS NOT NULL) h USING (registry, registration_number)
          LEFT JOIN {S}registry_pairs_seen s USING (registry, registration_number)
          WHERE c.{THIRD} AND (h.registry IS NOT NULL OR s.registry IS NULL)""")
        w = _one(spark, f"SELECT count_if(held) held, count_if(NOT held) not_seen FROM {WAIT}")
        waiting.update(held_out=w.held, not_seen=w.not_seen)
        CAND = _mat(spark, S, "candidates_kept", f"SELECT * FROM {CAND} LEFT ANTI JOIN {WAIT} USING (registry, registration_number)")
    if not _one(spark, f"SELECT count(*) n FROM {PAIRS} WHERE decision = 'group'").n:
        raise RuntimeError("NO_GROUP_PAIRS: registry_pairs holds no group decision (#3265's writer fuses drops over 5%)")
    GP = _mat(spark, S, "group_pairs", f"""SELECT DISTINCT registry, registration_number, partner_registry, partner_number
      FROM {PAIRS} WHERE decision = 'group'""")
    HOLD = _mat(spark, S, "hold_pairs", f"""SELECT DISTINCT registry, registration_number, partner_registry, partner_number FROM {PAIRS}
      WHERE decision = 'hold' UNION SELECT DISTINCT partner_registry, partner_number, registry, registration_number FROM {PAIRS}
      WHERE decision = 'hold'""")  # both directions, whatever the writer gave
    _zero(spark, "ONE_GROUP_PARTNER_PER_REGISTRY", f"""SELECT registry, registration_number, partner_registry FROM {GP}
      GROUP BY 1, 2, 3 HAVING count(*) > 1""")
    _zero(spark, "GROUP_PAIRS_BOTH_WAYS", f"""SELECT 1 FROM {GP} g LEFT ANTI JOIN {GP} h ON h.registry = g.partner_registry
      AND h.registration_number = g.partner_number AND h.partner_registry = g.registry AND h.partner_number = g.registration_number""")
    _zero(spark, "NO_SELF_PAIR", f"SELECT 1 FROM {GP} WHERE registry = partner_registry AND registration_number = partner_number")
    def settle_keys():
        """Keys on a REDIRECTED trial move to its redirect, one hop a round: finishes a merge a crash interrupted
        (completing a decision already recorded, not a new one)."""
        for _ in range(ALIAS_DEPTH + 1):
            moved = spark.sql(f"""MERGE INTO {S}trial_keys k USING (
                SELECT k.registry, k.registration_number, e.redirect_to FROM {S}trial_keys k
                JOIN {S}trial_entities e ON e.stable_id = k.stable_id WHERE e.status = 'REDIRECTED') r
              ON k.registry = r.registry AND k.registration_number = r.registration_number
              WHEN MATCHED THEN UPDATE SET stable_id = r.redirect_to, role = 'MEMBER'""").first()
            if not moved or not moved.num_affected_rows:
                return
        raise RuntimeError(f"SETTLE_KEYS: keys still on REDIRECTED trials after {ALIAS_DEPTH + 1} hops")
    settle_keys()

    def apply_splits():
        """Finish every split the plan holds and hasn't finished: its new home first (the ID born from the registration,
        made or set ACTIVE if the registration is live, else GONE, never left redirecting), then the key, in one
        statement that records where it came from. Re-runnable at any point; the next run finishes a split a crash interrupted, before reading verdicts."""
        pend = f"""(SELECT p.*, c.registry IS NOT NULL live FROM {S}trial_splits p LEFT JOIN {CAND} c
          ON c.registry = p.registry AND c.registration_number = p.registration_number WHERE NOT p.done)"""
        why = "concat('split from ', n.from_id, ': the pair review found a different trial')"
        state = "CASE WHEN n.live THEN 'ACTIVE' ELSE 'GONE' END"
        spark.sql(f"""MERGE INTO {S}trial_entities e USING (SELECT DISTINCT registration_id, from_id, live FROM {pend}) n
          ON e.birth_key = n.registration_id
          WHEN MATCHED AND (e.status = 'REDIRECTED' OR e.status <> {state}) THEN UPDATE SET status = {state},
            redirect_to = NULL, updated_run = '{run_id}', updated_at = current_timestamp(), status_reason = {why}
          WHEN NOT MATCHED THEN INSERT (birth_key, status, redirect_to, status_reason, created_run, created_at, updated_run, updated_at)
          VALUES (n.registration_id, {state}, NULL, {why}, '{run_id}', current_timestamp(), '{run_id}', current_timestamp())""")
        spark.sql(f"""MERGE INTO {S}trial_keys k USING (SELECT p.registry, p.registration_number, p.from_id, e.stable_id target
              FROM {pend} p JOIN {S}trial_entities e ON e.birth_key = p.registration_id) t
          ON k.registry = t.registry AND k.registration_number = t.registration_number AND k.stable_id = t.from_id
          WHEN MATCHED THEN UPDATE SET stable_id = t.target, origin_id = t.target, role = 'FOUNDING', split_from = t.from_id,
            attached_run = '{run_id}', attached_at = current_timestamp()""")
        _zero(spark, "SPLIT_FINISHED", f"""SELECT 1 FROM {S}trial_splits p JOIN {S}trial_keys k
          ON k.registry = p.registry AND k.registration_number = p.registration_number
          LEFT JOIN {S}trial_entities e ON e.stable_id = k.stable_id
          WHERE NOT p.done AND (e.stable_id IS NULL OR e.birth_key <> p.registration_id OR e.status = 'REDIRECTED')""")
        spark.sql(f"UPDATE {S}trial_splits SET done = true WHERE NOT done")

    def settle_redirects():
        """A merged-away ID names the trial its registration is in now. A merge leaves it redirecting to the trial that
        took it; when that trial moved on (merged again, then its own registration was split back out), the redirect
        follows the registration. Runs before this run's merges, so it never sees a chain two steps wrong."""
        spark.sql(f"""MERGE INTO {S}trial_entities e USING (
            SELECT o.stable_id, k.stable_id target FROM {S}trial_entities o
            JOIN {S}trial_keys k ON k.registration_id = o.birth_key
            JOIN {S}trial_entities r ON r.stable_id = o.redirect_to
            WHERE o.status = 'REDIRECTED' AND r.status <> 'REDIRECTED' AND k.stable_id <> o.redirect_to) t
          ON e.stable_id = t.stable_id
          WHEN MATCHED THEN UPDATE SET redirect_to = t.target, updated_run = '{run_id}', updated_at = current_timestamp(),
            status_reason = 'its registration is in this trial now'""")
    apply_splits()  # a split a crash interrupted finishes before anything else is decided
    settle_redirects()
    # the grouped pairs whose two registrations share a trial: what holds a group together
    TOGETHER = f"""SELECT x.stable_id, g.registry, g.registration_number, x.registration_id a, y.registration_id b FROM {GP} g
      JOIN {S}trial_keys x ON x.registry = g.registry AND x.registration_number = g.registration_number
      JOIN {S}trial_keys y ON y.registry = g.partner_registry AND y.registration_number = g.partner_number
      WHERE x.stable_id = y.stable_id"""
    held_together = f"""SELECT h.registry, h.registration_number, h.partner_registry, h.partner_number
      FROM {HOLD} h JOIN {S}trial_keys x ON x.registry = h.registry AND x.registration_number = h.registration_number
      JOIN {S}trial_keys y ON y.registry = h.partner_registry AND y.registration_number = h.partner_number
      WHERE x.stable_id = y.stable_id"""
    # a group whose pair turned 'hold' stays together until the model check refutes it; only a run may not create one
    HELD_BEFORE = _mat(spark, S, "held_before", held_together)


    NEW = _mat(spark, S, "new", f"SELECT c.* FROM {CAND} c LEFT ANTI JOIN {S}trial_keys k USING (registry, registration_number)")
    per_reg = spark.sql(f"""SELECT n.registry, count(*) new, coalesce(max(k.trials), 0) trials FROM {NEW} n
      LEFT JOIN (SELECT registry, count(*) trials FROM {S}trial_keys GROUP BY 1) k USING (registry) GROUP BY 1""").collect()
    boot = {}
    if bootstrap and int(bootstrap_max) > 0:
        # refused once any build has SUCCEEDED since a registry's first key was attached, so a parameter left on
        # fails loud the next night while a retry (same or new run id) of a launch night that died part-way resumes
        for b in bootstrap:
            done = spark.catalog.tableExists(f"{S}trial_build_runs") and _one(spark, f"""SELECT count(*) n
              FROM {S}trial_build_runs r WHERE r.status = 'SUCCEEDED'
              AND r.finished_at >= (SELECT min(attached_at) FROM {S}trial_keys WHERE registry = '{b}')""").n
            if done:
                raise RuntimeError(f"BOOTSTRAP_REFUSED: a build has succeeded since {b} was first attached; clear bootstrap_registry")
    for r in per_reg:
        fuse = max(STEADY_FLOOR, int(0.01 * r.trials))
        if r.registry in bootstrap and int(bootstrap_max) > 0:
            fuse = int(bootstrap_max)
            boot[r.registry] = f"bootstrap of {r.registry}, max {bootstrap_max}"
        if r.new > fuse:
            raise RuntimeError(f"ALLOCATION_FUSE: {r.registry} has {r.new} new registrations, fuse {fuse}")
    max_before = _one(spark, f"""SELECT greatest(coalesce((SELECT max(stable_id) FROM {S}trial_entities), 0),
      coalesce((SELECT max(stable_id) FROM {S}trial_id_events), 0)) m""").m
    PRE = _mat(spark, S, "preexisting", f"""SELECT e.birth_key FROM {S}trial_entities e
      JOIN {NEW} n ON e.birth_key = n.registration_id""")  # minted by a run that died before attaching

    # S. splits, planned before the GONE fuse (which counts what they leave) and carried out after it: who leaves is
    # decided a whole trial at a time (trial_groups.leaving) from the pair review (#3265's model check on the pair as it
    # stands). Each takes back the ID born from it (the one it founded before a merge, or one a crash left), else a new
    # one; those that still pair with each other merge again below. Anything short of different/high stays together
    # (pending_split rows count it). The plan is written first, then carried out.
    DIFF = _mat(spark, S, "different", f"""SELECT x.stable_id, x.registration_id a, y.registration_id b FROM {PAIRS} p
        JOIN {S}trial_keys x ON x.registry = p.registry AND x.registration_number = p.registration_number
        JOIN {S}trial_keys y ON y.registry = p.partner_registry AND y.registration_number = p.partner_number
        WHERE x.stable_id = y.stable_id AND p.decision = 'hold' AND p.verdict = 'different' AND p.confidence = 'high'"""
                if has_verdict else f"SELECT stable_id, registration_id a, registration_id b FROM {S}trial_keys WHERE false")
    by_trial = {}
    for r in spark.sql(f"""SELECT k.stable_id, e.birth_key, collect_set(k.registration_id) regs FROM {S}trial_keys k
        JOIN {S}trial_entities e ON e.stable_id = k.stable_id
        WHERE k.stable_id IN (SELECT stable_id FROM {DIFF}) GROUP BY 1, 2""").collect():
        by_trial[r.stable_id] = {"founder": r.birth_key, "regs": r.regs, "pairs": [], "different": []}
    for k, sql in (("pairs", TOGETHER), ("different", f"SELECT * FROM {DIFF}")):
        for r in spark.sql(f"SELECT stable_id, a, b FROM ({sql}) WHERE stable_id IN (SELECT stable_id FROM {DIFF})").collect():
            by_trial[r.stable_id][k].append((r.a, r.b))
    LEAVE = _rows(spark, S, "leaving", [(x, sid) for sid, t in by_trial.items() for x in sorted(trial_groups.leaving(**t))],
                  "registration_id string, from_id bigint")
    SPL = _mat(spark, S, "splits", f"""SELECT k.registry, k.registration_number, k.registration_id, v.from_id, b.stable_id existing
      FROM {LEAVE} v JOIN {S}trial_keys k USING (registration_id) LEFT JOIN {S}trial_entities b ON b.birth_key = k.registration_id""")
    _zero(spark, "SPLIT_PLAN_UNIQUE", f"SELECT registration_id FROM {SPL} GROUP BY 1 HAVING count(*) > 1")
    splits = _one(spark, f"SELECT count(*) n, (SELECT count(*) FROM {S}trial_entities WHERE status = 'ACTIVE') active FROM {SPL}")
    split_fuse = max(SPLIT_FLOOR, int(SPLIT_SHARE * splits.active))
    if splits.n > split_fuse:
        raise RuntimeError(f"SPLIT_FUSE: {splits.n} splits, fuse {split_fuse}")
    # the GONE fuse, before any write: trials ACTIVE now with no live key once the planned splits have moved their
    # registrations out (merges and joins add no such trial; a split's new home is born GONE, not retired)
    going = spark.sql(f"""WITH live AS (SELECT DISTINCT k.stable_id FROM {S}trial_keys k JOIN {CAND} c USING (registry, registration_number)
        LEFT ANTI JOIN {SPL} s USING (registry, registration_number)),
      f AS (SELECT DISTINCT k.registry, k.stable_id, l.stable_id IS NULL is_going
        FROM {S}trial_keys k JOIN {S}trial_entities e ON e.stable_id = k.stable_id AND e.status = 'ACTIVE'
        LEFT JOIN live l ON l.stable_id = k.stable_id
        UNION  -- an ACTIVE home (keyless, left by a crash) that a split of a registration no longer live would retire
        SELECT s.registry, s.existing, true FROM {SPL} s JOIN {S}trial_entities e ON e.stable_id = s.existing AND e.status = 'ACTIVE'
        LEFT ANTI JOIN {CAND} c USING (registry, registration_number))
      SELECT registry, count_if(is_going) going, count(*) active FROM f GROUP BY registry
      UNION ALL SELECT NULL, count_if(is_going), count(*) FROM (SELECT DISTINCT stable_id, is_going FROM f)""").collect()
    for g in going:
        if g.active >= 100 and g.going > GONE_SHARE * g.active:
            raise RuntimeError(f"GONE_FUSE: {g.going} of {g.active} active trials of {g.registry or 'all registries'} would retire")
    spark.sql(f"""INSERT INTO {S}trial_splits SELECT '{run_id}', current_timestamp(), registry, registration_number,
      registration_id, from_id, existing, false FROM {SPL}""")
    apply_splits()
    settle_redirects()
    record_events()

    # the bound step 3 is held to: every ACTIVE trial with no live key now (splits done), keyless ones included
    going_max = _one(spark, f"""SELECT count(*) n FROM {S}trial_entities e WHERE e.status = 'ACTIVE' AND NOT EXISTS (
      SELECT 1 FROM {S}trial_keys k JOIN {CAND} c USING (registry, registration_number) WHERE k.stable_id = e.stable_id)""").n

    # what this run brings together, decided as whole groups before any write (trial_groups.plan): at most five
    # registrations, one per registry, never a held pair, nor one a split separated lately; a refused merge or join is
    # written to trial_group_review and tried again each night. Only trials and registrations a grouped pair touches are read.
    pair_rows = [(r.a, r.b) for r in spark.sql(f"""SELECT concat(g.registry, ':', g.registration_number) a,
        concat(g.partner_registry, ':', g.partner_number) b FROM {GP} g
      LEFT SEMI JOIN (SELECT registry, registration_number FROM {S}trial_keys UNION SELECT registry, registration_number FROM {NEW}) x
        ON x.registry = g.registry AND x.registration_number = g.registration_number
      LEFT SEMI JOIN (SELECT registry, registration_number FROM {S}trial_keys UNION SELECT registry, registration_number FROM {NEW}) y
        ON y.registry = g.partner_registry AND y.registration_number = g.partner_number
      WHERE struct(g.registry, g.registration_number) < struct(g.partner_registry, g.partner_number)""").collect()]
    PAIRED = f"""(SELECT DISTINCT registry, registration_number FROM {GP})"""
    trials = {}
    for r in spark.sql(f"""SELECT k.stable_id, k.registration_id FROM {S}trial_keys k LEFT SEMI JOIN (
          SELECT t.stable_id FROM {S}trial_keys t JOIN {PAIRED} g USING (registry, registration_number)) s
        ON s.stable_id = k.stable_id""").collect():
        trials.setdefault(r.stable_id, []).append(r.registration_id)
    fresh = {r.registration_id: (r.rank, str(r.day), r.registration_id) for r in spark.sql(f"""SELECT registration_id,
        {LEAD_ORDER.format(t='').split(', coalesce')[0]} rank, coalesce(registration_date, DATE'9999-12-31') day
      FROM {NEW} JOIN {PAIRED} g USING (registry, registration_number)""").collect()}
    held = [(r.a, r.b) for r in spark.sql(f"""SELECT concat(registry, ':', registration_number) a,
        concat(partner_registry, ':', partner_number) b FROM {HOLD}
      WHERE struct(registry, registration_number) < struct(partner_registry, partner_number)""").collect()]
    damped = [(r.a, r.b) for r in spark.sql(f"""SELECT v.registration_id a, f.birth_key b FROM {S}trial_id_events v
      JOIN {S}trial_entities f ON f.stable_id = v.stable_id WHERE v.event = 'SPLIT' GROUP BY 1, 2
      HAVING max(v.at) > current_timestamp() - INTERVAL {SPLIT_DAMP_DAYS} DAYS OR count(*) >= {SPLIT_MAX}""").collect()]
    todo = trial_groups.plan(trials, fresh, pair_rows, held, damped)
    MRG = _rows(spark, S, "merges", todo["merges"], "loser bigint, survivor bigint, registration_id string, p_id string")
    merges = _one(spark, f"SELECT count(*) n, (SELECT count(*) FROM {S}trial_entities WHERE status = 'ACTIVE') active FROM {MRG}")
    merge_fuse = max(MERGE_FLOOR, int(MERGE_SHARE * merges.active))
    if merges.n > merge_fuse:
        raise RuntimeError(f"MERGE_FUSE: {merges.n} merges, fuse {merge_fuse}")
    _zero(spark, "MERGE_EACH_LOSER_ONCE", f"""SELECT loser FROM {MRG} GROUP BY 1 HAVING count(*) > 1
      UNION ALL SELECT m.loser FROM {MRG} m JOIN {MRG} s ON s.survivor = m.loser""")

    # M. merges (the older ID survives; a GONE side returns in step 3, since both registrations are live)
    REFUSED = _rows(spark, S, "refused", todo["refused"],
                    "kind string, registration_id string, p_id string, stable_id bigint, other_id bigint, reason string")
    spark.sql(f"""INSERT INTO {S}trial_group_review SELECT '{run_id}', current_timestamp(), kind, registration_id, p_id,
      stable_id, other_id, reason FROM {REFUSED}""")
    spark.sql(f"""MERGE INTO {S}trial_entities e USING {MRG} m
      ON e.stable_id = m.loser AND e.status <> 'REDIRECTED'
      WHEN MATCHED THEN UPDATE SET status = 'REDIRECTED', redirect_to = m.survivor, updated_run = '{run_id}',
        updated_at = current_timestamp(), status_reason = concat('merged: ', m.registration_id, ' and ', m.p_id, ' are one trial')""")
    settle_keys()

    # N. new registrations: join a partner's trial, follow a new lead partner, or found a trial of their own
    split_id = lambda r: (*r.split(":", 1), r)  # noqa: E731
    JOINS = _rows(spark, S, "joins", [(*split_id(r), t) for r, t in todo["joins"]],
                  "registry string, registration_number string, registration_id string, target bigint")
    FOLLOW = _rows(spark, S, "follow", [(*split_id(r), lead) for r, lead in todo["follows"]],
                   "registry string, registration_number string, registration_id string, lead_id string")
    REFUSED_NEW = _rows(spark, S, "waits", [split_id(r) for r in todo["waits"]],
                        "registry string, registration_number string, registration_id string")
    waiting["refused"] = len(todo["waits"])
    CAND = _mat(spark, S, "candidates_placed", f"SELECT * FROM {CAND} LEFT ANTI JOIN {REFUSED_NEW} USING (registry, registration_number)")
    NEW = _mat(spark, S, "new_placed", f"SELECT * FROM {NEW} LEFT ANTI JOIN {REFUSED_NEW} USING (registry, registration_number)")
    FOUND = _mat(spark, S, "found", f"""SELECT n.* FROM {NEW} n LEFT ANTI JOIN {JOINS} j USING (registry, registration_number)
      LEFT ANTI JOIN {FOLLOW} f USING (registry, registration_number)""")
    # 1. mint: one entity per new birth key (the bootstrap note only on a bootstrapped registry's trials)
    note = "CASE n.registry " + " ".join(f"WHEN '{b}' THEN 'new registration ({t})'" for b, t in boot.items()) \
        + " ELSE 'new registration' END" if boot else "'new registration'"
    spark.sql(f"""MERGE INTO {S}trial_entities e
      USING (SELECT DISTINCT registration_id, registry FROM {FOUND}) n ON e.birth_key = n.registration_id
      WHEN NOT MATCHED THEN INSERT (birth_key, status, redirect_to, status_reason, created_run, created_at, updated_run, updated_at)
      VALUES (n.registration_id, 'ACTIVE', NULL,
        {note},
        '{run_id}', current_timestamp(), '{run_id}', current_timestamp())""")
    _zero(spark, "UNIQUE_BIRTH_KEY", f"SELECT birth_key FROM {S}trial_entities GROUP BY 1 HAVING count(*) <> 1")
    _zero(spark, "UNIQUE_STABLE_ID", f"SELECT stable_id FROM {S}trial_entities GROUP BY 1 HAVING count(*) <> 1")
    _zero(spark, "ALLOCATION_BOUNDARY", f"SELECT 1 FROM {S}trial_entities WHERE stable_id < {FIRST_ID}")
    _zero(spark, "NO_REISSUE", f"""SELECT 1 FROM {S}trial_entities e JOIN {NEW} n ON e.birth_key = n.registration_id
      LEFT ANTI JOIN {PRE} p ON p.birth_key = e.birth_key WHERE e.stable_id <= {max_before}""")

    # 2. attach every new registration in one statement: founders to their own trial, the rest as members
    spark.sql(f"""MERGE INTO {S}trial_keys k
      USING (SELECT n.registry, n.registration_number, n.registration_id, e.stable_id, 'FOUNDING' role FROM {FOUND} n
               JOIN {S}trial_entities e ON e.birth_key = n.registration_id
             UNION ALL SELECT registry, registration_number, registration_id, target, 'MEMBER' FROM {JOINS}
             UNION ALL SELECT f.registry, f.registration_number, f.registration_id, e.stable_id, 'MEMBER' FROM {FOLLOW} f
               JOIN {S}trial_entities e ON e.birth_key = f.lead_id) a
      ON k.registry = a.registry AND k.registration_number = a.registration_number
      WHEN NOT MATCHED THEN INSERT (registry, registration_number, registration_id, stable_id, origin_id, role, attached_run, attached_at)
      VALUES (a.registry, a.registration_number, a.registration_id, a.stable_id, a.stable_id, a.role, '{run_id}', current_timestamp())""")
    # an entity that holds no key, whose birth registration sits on another trial, is what a crash left: a mint that
    # never attached, or a split's new home the key never reached. No key ever pointed at it, so it was never
    # published (or, split back, was published only as a redirect): it redirects to where its registration is.
    spark.sql(f"""MERGE INTO {S}trial_entities e USING (
        SELECT o.stable_id, k.stable_id target FROM {S}trial_entities o
        JOIN {S}trial_keys k ON k.registration_id = o.birth_key AND k.stable_id <> o.stable_id
        WHERE o.status <> 'REDIRECTED'
          AND NOT EXISTS (SELECT 1 FROM {S}trial_keys x WHERE x.stable_id = o.stable_id)) r
      ON e.stable_id = r.stable_id
      WHEN MATCHED THEN UPDATE SET status = 'REDIRECTED', redirect_to = r.target, updated_run = '{run_id}',
        updated_at = current_timestamp(), status_reason = 'left by an interrupted run with no registration; its registration is on another trial'""")

    record_events()

    _zero(spark, "ONE_TRIAL_PER_KEY", f"SELECT registry, registration_number FROM {S}trial_keys GROUP BY 1, 2 HAVING count(*) <> 1")
    _zero(spark, "ONE_KEY_PER_REGISTRATION_ID", f"SELECT registration_id FROM {S}trial_keys GROUP BY 1 HAVING count(*) <> 1")
    _zero(spark, "EVERY_CANDIDATE_ATTACHED", f"SELECT 1 FROM {CAND} c LEFT ANTI JOIN {S}trial_keys k USING (registry, registration_number)")
    _zero(spark, "KEYS_POINT_AT_ENTITIES", f"SELECT 1 FROM {S}trial_keys k LEFT ANTI JOIN {S}trial_entities e USING (stable_id)")
    _zero(spark, "KEYS_ON_REDIRECTED", f"SELECT 1 FROM {S}trial_keys k JOIN {S}trial_entities e USING (stable_id) WHERE e.status = 'REDIRECTED'")
    _zero(spark, "REDIRECTS_FOLLOW_REGISTRATIONS", f"""SELECT 1 FROM {S}trial_entities o JOIN {S}trial_keys k ON k.registration_id = o.birth_key
      JOIN {S}trial_entities r ON r.stable_id = o.redirect_to
      WHERE o.status = 'REDIRECTED' AND r.status <> 'REDIRECTED' AND k.stable_id <> o.redirect_to""")
    _zero(spark, "AT_MOST_FIVE_PER_TRIAL", f"SELECT stable_id FROM {S}trial_keys GROUP BY 1 HAVING count(*) > {trial_groups.MAX_GROUP}")
    _zero(spark, "ONE_PER_REGISTRY_PER_TRIAL", f"SELECT stable_id, registry FROM {S}trial_keys GROUP BY 1, 2 HAVING count(*) > 1")
    _zero(spark, "NO_HELD_PAIR_TOGETHER", f"{held_together} EXCEPT SELECT * FROM {HELD_BEFORE}")  # brought together by this run
    # every group pair whose registrations both hold keys shares one trial, unless this run refused that very pair
    _zero(spark, "PAIRS_SHARE_A_TRIAL", f"""SELECT 1 FROM {GP} g
      JOIN {S}trial_keys ka ON ka.registry = g.registry AND ka.registration_number = g.registration_number
      JOIN {S}trial_keys kb ON kb.registry = g.partner_registry AND kb.registration_number = g.partner_number
      WHERE ka.stable_id <> kb.stable_id AND NOT EXISTS (SELECT 1 FROM {S}trial_group_review v WHERE v.run_id = '{run_id}'
        AND v.kind IN ('merge_refused', 'join_refused') AND ((v.registration_id = ka.registration_id AND v.partner_id = kb.registration_id)
          OR (v.registration_id = kb.registration_id AND v.partner_id = ka.registration_id)))""")

    # 3. retire and return: a trial is GONE while none of its registrations is live, ACTIVE (same ID) when one is again
    LIVE = _mat(spark, S, "live", f"""SELECT DISTINCT k.stable_id FROM {S}trial_keys k
      JOIN {CAND} c USING (registry, registration_number)""")
    FLIPS = _mat(spark, S, "flips", f"""
      SELECT e.stable_id, CASE WHEN e.status = 'ACTIVE' THEN 'GONE' ELSE 'ACTIVE' END new_status
      FROM {S}trial_entities e LEFT JOIN {LIVE} l USING (stable_id)
      WHERE (e.status = 'ACTIVE' AND l.stable_id IS NULL) OR (e.status = 'GONE' AND l.stable_id IS NOT NULL)""")
    gone_now = _one(spark, f"SELECT count_if(new_status = 'GONE') n FROM {FLIPS}").n
    if gone_now > going_max:  # merges, joins and mints retire nothing: more here means a write went wrong
        raise RuntimeError(f"GONE_FUSE: {gone_now} trials would retire, at most {going_max} expected before the writes")
    spark.sql(f"""MERGE INTO {S}trial_entities e USING {FLIPS} f ON e.stable_id = f.stable_id
      WHEN MATCHED THEN UPDATE SET status = f.new_status, updated_run = '{run_id}', updated_at = current_timestamp(),
        status_reason = CASE f.new_status WHEN 'GONE' THEN 'no registration live' ELSE 'a registration is live again' END""")
    record_events()

    # 4. projections, each built in a stage table and checked before it replaces the published one
    def publish(name, select, checks):
        spark.sql(f"CREATE OR REPLACE TABLE {S}{name}_stage AS {select}")
        for check, sql in checks:
            _zero(spark, check, sql.format(t=f"{S}{name}_stage"))
        spark.sql(f"CREATE OR REPLACE TABLE {S}{name} AS SELECT * FROM {S}{name}_stage")
        spark.sql(f"DROP TABLE {S}{name}_stage")

    publish("trial_members", f"""SELECT k.stable_id, k.registry, k.registration_number, k.registration_id, k.role,
        row_number() OVER (PARTITION BY k.stable_id ORDER BY {LEAD_ORDER.format(t='c.')}) = 1 is_primary
      FROM {S}trial_keys k JOIN {CAND} c ON c.registry = k.registry AND c.registration_number = k.registration_number
      JOIN {S}trial_entities e ON e.stable_id = k.stable_id WHERE e.status = 'ACTIVE'""",
            [("MEMBERS_COVER_ACTIVE", f"SELECT stable_id FROM {S}trial_entities WHERE status = 'ACTIVE' EXCEPT SELECT stable_id FROM {{t}}"),
             ("ONE_PRIMARY_PER_TRIAL", "SELECT stable_id FROM {t} GROUP BY 1 HAVING count_if(is_primary) <> 1")])

    RED = _mat(spark, S, "redirects", f"""SELECT stable_id old_id, redirect_to canonical_id, 1 depth
      FROM {S}trial_entities WHERE status = 'REDIRECTED'""")
    hop = RED
    i = 0
    for i in range(1, ALIAS_DEPTH + 2):  # one hop a round over the small REDIRECTED set; a cycle trips the depth check
        hop = _mat(spark, S, f"alias_{i}", f"""SELECT a.old_id, coalesce(r.canonical_id, a.canonical_id) canonical_id,
          a.depth + CASE WHEN r.canonical_id IS NULL THEN 0 ELSE 1 END depth
          FROM {hop} a LEFT JOIN {RED} r ON r.old_id = a.canonical_id""")
        if not _one(spark, f"SELECT count(*) n FROM {hop} a JOIN {RED} r ON r.old_id = a.canonical_id").n:
            break
    publish("trial_id_aliases", f"SELECT old_id, canonical_id, depth FROM {hop}",
            [("ALIASES_END_ACTIVE_OR_GONE", f"""SELECT 1 FROM {{t}} a LEFT JOIN {S}trial_entities e ON e.stable_id = a.canonical_id
               WHERE e.stable_id IS NULL OR e.status = 'REDIRECTED' OR a.depth > {ALIAS_DEPTH} OR a.old_id = a.canonical_id""")])

    # partners shown in a trial's ids only: grouped with a live registration of the trial, not live members themselves
    # (rights not cleared, not yet harvested, or refused a merge); other_trial: the trial the partner holds a key on
    PALL = _mat(spark, S, "partners_all", f"""SELECT t.stable_id, g.partner_registry registry, g.partner_number number,
        concat(g.registry, ':', g.registration_number) member_id, concat(g.partner_registry, ':', g.partner_number) partner_id,
        o.stable_id other_trial
      FROM {GP} g JOIN {S}trial_members t ON t.registry = g.registry AND t.registration_number = g.registration_number
      LEFT ANTI JOIN {S}trial_members x ON x.registry = g.partner_registry AND x.registration_number = g.partner_number
      LEFT JOIN {S}trial_keys o ON o.registry = g.partner_registry AND o.registration_number = g.partner_number""")
    publish("trial_lookup", f"""WITH reg AS (
        SELECT k.registry, k.registration_number number, coalesce(a.canonical_id, k.stable_id) trial_id, 'registration' kind,
          1 claimants, e.status FROM {S}trial_keys k LEFT JOIN {S}trial_id_aliases a ON a.old_id = k.stable_id
        JOIN {S}trial_entities e ON e.stable_id = coalesce(a.canonical_id, k.stable_id)),
      cites AS (
        SELECT m.s.registry, m.s.number, coalesce(m.s.type = 'NCT_ALIAS', false) is_alias, count(DISTINCT m.stable_id) claimants,
          min(m.stable_id) any_id
        FROM (SELECT t.stable_id, r.registry, r.registration_number, explode(r.secondary_ids) s
              FROM {S}trial_members t JOIN {S}registrations r USING (registry, registration_number)) m
        WHERE m.s.registry IS NOT NULL AND m.s.number IS NOT NULL
          AND NOT (m.s.registry = m.registry AND m.s.number = m.registration_number)
        GROUP BY 1, 2, 3),
      -- an old number the registry itself merged into a record (ClinicalTrials.gov nctIdAliases): redirects to the
      -- trial like a merged work's ID (contract v2.1); a number trials only cite stays 'cited': the API answers it
      -- with candidates, never a redirect
      alias AS (SELECT registry, number, claimants, any_id FROM cites WHERE is_alias),
      cited AS (SELECT c.registry, c.number, c.claimants, c.any_id FROM cites c
        LEFT ANTI JOIN alias a ON a.registry = c.registry AND a.number = c.number WHERE NOT c.is_alias),
      partner_nums AS (  -- a never-keyed partner: its number resolves to the trial, and gold shows it in ids
        SELECT registry, number, CASE WHEN count(DISTINCT stable_id) = 1 THEN min(stable_id) END trial_id, 'grouped' kind,
          count(DISTINCT stable_id) claimants, CASE WHEN count(DISTINCT stable_id) = 1 THEN 'ACTIVE' END status
        FROM {PALL} WHERE other_trial IS NULL GROUP BY registry, number)
      SELECT * FROM reg
      UNION ALL SELECT * FROM partner_nums
      UNION ALL
      SELECT c.registry, c.number, CASE WHEN c.claimants = 1 THEN c.any_id END, c.kind, c.claimants,
        CASE WHEN c.claimants = 1 THEN 'ACTIVE' END
      FROM (SELECT *, 'alias' kind FROM alias UNION ALL SELECT *, 'cited' FROM cited) c
      LEFT ANTI JOIN {S}trial_keys k ON k.registry = c.registry AND k.registration_number = c.number
      LEFT ANTI JOIN partner_nums g ON g.registry = c.registry AND g.number = c.number""",
            [("LOOKUP_UNIQUE", "SELECT registry, number FROM {t} GROUP BY 1, 2 HAVING count(*) > 1")])

    # one number per registry per trial (the smallest; the rest to review); never a number keyed on another trial
    PARTNERS = _mat(spark, S, "partners", f"""SELECT a.*, count(*) OVER (PARTITION BY stable_id, registry) candidates,
        row_number() OVER (PARTITION BY stable_id, registry ORDER BY number) rn
      FROM (SELECT stable_id, registry, number, min(member_id) member_id, min(partner_id) partner_id FROM {PALL}
            WHERE other_trial IS NULL OR other_trial = stable_id GROUP BY 1, 2, 3) a""")
    publish("trial_partner_ids", f"SELECT stable_id, registry, number, candidates FROM {PARTNERS} WHERE rn = 1",
            [("PARTNER_ONE_PER_REGISTRY", "SELECT stable_id, registry FROM {t} GROUP BY 1, 2 HAVING count(*) > 1")])
    spark.sql(f"""INSERT INTO {S}trial_group_review
      SELECT '{run_id}', current_timestamp(), 'partner_on_other_trial', member_id, partner_id, stable_id, other_trial,
        'its partner is not live here but holds a key on another trial; its number is not shown'
      FROM {PALL} WHERE other_trial IS NOT NULL AND other_trial <> stable_id
      UNION ALL SELECT '{run_id}', current_timestamp(), 'partner_conflict', member_id, partner_id, stable_id, NULL,
        'more than one partner number from one registry; the smallest is shown' FROM {PARTNERS} WHERE candidates > 1""")
    # groups the model check hasn't settled (no different/high verdict yet); every key counts, live or not
    spark.sql(f"""INSERT INTO {S}trial_group_review SELECT '{run_id}', current_timestamp(), 'pending_split', k.registration_id,
      NULL, k.stable_id, NULL, 'shares a trial with a registration it no longer pairs with'
      FROM {S}trial_keys k
      JOIN (SELECT stable_id FROM {S}trial_keys GROUP BY stable_id HAVING count(*) > 1) multi ON multi.stable_id = k.stable_id
      LEFT ANTI JOIN ({TOGETHER}) ok ON ok.registry = k.registry AND ok.registration_number = k.registration_number
      UNION ALL SELECT '{run_id}', current_timestamp(), 'pending_split', x.registration_id, y.registration_id, x.stable_id, NULL,
        'found to be a different trial, but other pairs hold both here'
      FROM {DIFF} d JOIN {S}trial_keys x ON x.registration_id = d.a JOIN {S}trial_keys y ON y.registration_id = d.b
      WHERE x.stable_id = y.stable_id AND d.a < d.b""")

    out = spark.sql(f"""SELECT
      (SELECT count(*) FROM {S}trial_entities WHERE created_run = '{run_id}') minted,
      (SELECT count(*) FROM {S}trial_entities WHERE status = 'ACTIVE') active,
      (SELECT count(*) FROM {S}trial_entities WHERE status = 'GONE') gone,
      (SELECT count(*) FROM {S}trial_entities WHERE status = 'REDIRECTED') redirected,
      (SELECT count(*) FROM {FLIPS}) status_flips,
      (SELECT count(*) FROM {S}trial_lookup WHERE kind = 'cited') cited_numbers,
      (SELECT count(*) FROM {S}trial_lookup WHERE kind = 'alias') alias_numbers,
      (SELECT count(*) FROM {S}trial_lookup WHERE kind = 'grouped') grouped_numbers,
      (SELECT count(*) FROM {S}trial_partner_ids) partner_ids,
      (SELECT count_if(candidates > 1) FROM {S}trial_partner_ids) partner_id_conflicts,
      (SELECT count_if(kind = 'partner_on_other_trial') FROM {S}trial_group_review WHERE run_id = '{run_id}') partners_on_other_trials,
      {merges.n} merged,
      {splits.n} split,
      (SELECT count(*) FROM {JOINS}) + (SELECT count(*) FROM {FOLLOW}) attached_members,
      (SELECT count(*) FROM {S}trial_members WHERE NOT is_primary) members,
      (SELECT count_if(kind = 'merge_refused') FROM {S}trial_group_review WHERE run_id = '{run_id}') merges_refused,
      (SELECT count_if(kind = 'join_refused') FROM {S}trial_group_review WHERE run_id = '{run_id}') joins_refused,
      (SELECT count_if(kind = 'pending_split') FROM {S}trial_group_review WHERE run_id = '{run_id}') pending_splits,
      (SELECT count_if(trial_id IS NULL) FROM {S}trial_lookup) ambiguous_numbers""").first().asDict()
    out["waiting"] = waiting
    out["bootstrap"] = "; ".join(boot.values()) or None
    for t in spark.sql(f"SHOW TABLES IN {S.split('.')[0]}.{S.split('.')[1]} LIKE '{S.split('.')[2]}ids_tmp_*'").collect():
        spark.sql(f"DROP TABLE IF EXISTS {S.split('.')[0]}.{S.split('.')[1]}.{t.tableName}")
    print("ids:", out)
    return out
