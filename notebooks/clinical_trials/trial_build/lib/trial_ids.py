"""R IDs for clinical trials, minted the awards way (oxjob #3257; SCHEMA § 2.2-2.3; rules and both outside reviews
in the job's work/ID-RULES.md).

Day one a trial is one registration: each live registration (served, in the entity, not removed by its registry
more than GRACE_DAYS ago) gets a trial whose birth key is its registration id (`nct:NCT01131676`). Grouping several
registrations into one trial (SCHEMA § 11) comes later as merges, which these tables can already hold.

- `trial_entities`: one row per R ID ever minted (GENERATED ALWAYS identity: never reissued; rows never deleted).
- `trial_keys`: each registration's membership: `stable_id` is the trial it belongs to now (moves on a merge or
  split), `origin_id` the trial it founded or first joined (never changes), `role` FOUNDING or MEMBER.
- `trial_id_events`: MINT, RETIRE, RETURN (later MERGE, SPLIT), one per (event, stable_id, run).
- `trial_members`: the live registrations of every ACTIVE trial; gold reads this, so ids and gold agree.
- `trial_id_aliases`: merged-away ID -> the ID its chain ends at (ACTIVE or GONE).
- `trial_lookup`: (registry, number) -> trial. A number a trial holds always resolves to that trial (with its
  status, GONE included); a number trials only cite resolves when exactly one live trial cites it.

Retry-safe: minting is a MERGE on the birth key, attaching a MERGE on the registration key, events are written after
the state they record and only once, and projections are built and checked before they replace the published ones.
Never RESTORE `trial_entities` to an older version: its identity high-water mark would go back and reissue IDs.
"""
import re

FIRST_ID = 1_000_000_000      # R IDs start at ten digits (SCHEMA's example R1234567890); clients must not assume a length
STEADY_FLOOR = 2_000          # new trials a registry may add in one run: max(this, 1% of its trials)
GONE_SHARE = 0.01             # share of a registry's (and of all) ACTIVE trials one run may retire
GRACE_DAYS = 8                # a registration removed by its registry stays live this long (the weekly full confirms)
ALIAS_DEPTH = 20

DDL = """
CREATE TABLE IF NOT EXISTS {S}trial_entities (
  stable_id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH {first} INCREMENT BY 1),
  birth_key STRING NOT NULL, status STRING NOT NULL, redirect_to BIGINT, status_reason STRING,
  created_run STRING NOT NULL, created_at TIMESTAMP NOT NULL, updated_run STRING, updated_at TIMESTAMP NOT NULL)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
CREATE TABLE IF NOT EXISTS {S}trial_keys (
  registry STRING NOT NULL, registration_number STRING NOT NULL, registration_id STRING NOT NULL,
  stable_id BIGINT NOT NULL, origin_id BIGINT NOT NULL, role STRING NOT NULL,
  attached_run STRING NOT NULL, attached_at TIMESTAMP NOT NULL)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
CREATE TABLE IF NOT EXISTS {S}trial_id_events (
  run_id STRING NOT NULL, at TIMESTAMP NOT NULL, event STRING NOT NULL, stable_id BIGINT NOT NULL,
  other_id BIGINT, registration_id STRING, reason STRING)
"""
CHECKS = [("trial_entities", "status_known", "status IN ('ACTIVE', 'REDIRECTED', 'GONE')"),
          ("trial_entities", "redirect_iff_redirected", "(status = 'REDIRECTED') = (redirect_to IS NOT NULL)"),
          ("trial_keys", "role_known", "role IN ('FOUNDING', 'MEMBER')")]


def _mat(spark, S, name, sql):
    """A scratch table for this run: a view would re-read tables the run changes (ids_new empties after attaching)."""
    spark.sql(f"CREATE OR REPLACE TABLE {S}ids_tmp_{name} AS {sql}")
    return f"{S}ids_tmp_{name}"


def _one(spark, sql):
    return spark.sql(sql).first()


def _zero(spark, name, sql):
    n = spark.sql(f"SELECT count(*) n FROM ({sql})").first().n
    if n:
        raise RuntimeError(f"{name}: {n} rows ({' '.join(sql.split())[:300]})")


def run(spark, S, run_id, bootstrap_registry="", bootstrap_max=0):
    """bootstrap_registry + bootstrap_max lift that one registry's new-trial fuse for its first mint only: refused
    when the registry already has trials, so a parameter left on fails loud the next night. No other fuse moves."""
    if (not re.fullmatch(r"[A-Za-z0-9_]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]*", S) or not re.fullmatch(r"[A-Za-z0-9_-]+", run_id)
            or not re.fullmatch(r"[a-z0-9_]*", bootstrap_registry)):
        raise ValueError(f"bad schema prefix or run id: {S!r} {run_id!r}")
    for stmt in DDL.format(S=S, first=FIRST_ID).split(";"):
        if stmt.strip():
            spark.sql(stmt)
    for table, name, expr in CHECKS:  # Delta takes CHECK constraints only by ALTER TABLE
        props = {r.key for r in spark.sql(f"SHOW TBLPROPERTIES {S}{table}").collect()}
        if f"delta.constraints.{name}" not in props:
            spark.sql(f"ALTER TABLE {S}{table} ADD CONSTRAINT {name} CHECK ({expr})")

    # 0. pre-flight, before anything permanent: the candidates are well formed and unique
    CAND = _mat(spark, S, "candidates", f"""SELECT registry, registration_number, registration_id FROM {S}registrations
      WHERE in_entity AND (source_removed_at IS NULL OR source_removed_at > current_timestamp() - INTERVAL {GRACE_DAYS} DAYS)""")
    _zero(spark, "CANDIDATE_KEYS_WELL_FORMED", f"""SELECT 1 FROM {CAND} WHERE registry IS NULL OR registration_number IS NULL
      OR registration_id IS DISTINCT FROM concat(registry, ':', registration_number) OR trim(registration_number) <> registration_number
      OR registration_number = ''""")
    _zero(spark, "CANDIDATE_KEYS_UNIQUE", f"SELECT registry, registration_number FROM {CAND} GROUP BY 1, 2 HAVING count(*) > 1")
    NEW = _mat(spark, S, "new", f"SELECT c.* FROM {CAND} c LEFT ANTI JOIN {S}trial_keys k USING (registry, registration_number)")
    per_reg = spark.sql(f"""SELECT n.registry, count(*) new, coalesce(max(k.trials), 0) trials FROM {NEW} n
      LEFT JOIN (SELECT registry, count(*) trials FROM {S}trial_keys GROUP BY 1) k USING (registry) GROUP BY 1""").collect()
    boot_note = ""
    if bootstrap_registry and int(bootstrap_max) > 0:  # a parameter left on fails loud, new registrations or not
        had = _one(spark, f"SELECT count(*) n FROM {S}trial_keys WHERE registry = '{bootstrap_registry}'").n
        if had:
            raise RuntimeError(f"BOOTSTRAP_REFUSED: {bootstrap_registry} already has {had} trials; clear bootstrap_registry")
    for r in per_reg:
        fuse = max(STEADY_FLOOR, int(0.01 * r.trials))
        if r.registry == bootstrap_registry and int(bootstrap_max) > 0:
            fuse = int(bootstrap_max)
            boot_note = f" (bootstrap of {r.registry}, max {bootstrap_max})"
        if r.new > fuse:
            raise RuntimeError(f"ALLOCATION_FUSE: {r.registry} has {r.new} new registrations, fuse {fuse}")
    reason = "new registration" + boot_note
    max_before = _one(spark, f"""SELECT greatest(coalesce((SELECT max(stable_id) FROM {S}trial_entities), 0),
      coalesce((SELECT max(stable_id) FROM {S}trial_id_events), 0)) m""").m
    PRE = _mat(spark, S, "preexisting", f"""SELECT e.birth_key FROM {S}trial_entities e
      JOIN {NEW} n ON e.birth_key = n.registration_id""")  # minted by a run that died before attaching

    # 1. mint: one entity per new birth key
    spark.sql(f"""MERGE INTO {S}trial_entities e
      USING (SELECT DISTINCT registration_id FROM {NEW}) n ON e.birth_key = n.registration_id
      WHEN NOT MATCHED THEN INSERT (birth_key, status, redirect_to, status_reason, created_run, created_at, updated_run, updated_at)
      VALUES (n.registration_id, 'ACTIVE', NULL, '{reason}', '{run_id}', current_timestamp(), '{run_id}', current_timestamp())""")
    _zero(spark, "UNIQUE_BIRTH_KEY", f"SELECT birth_key FROM {S}trial_entities GROUP BY 1 HAVING count(*) <> 1")
    _zero(spark, "UNIQUE_STABLE_ID", f"SELECT stable_id FROM {S}trial_entities GROUP BY 1 HAVING count(*) <> 1")
    _zero(spark, "ALLOCATION_BOUNDARY", f"SELECT 1 FROM {S}trial_entities WHERE stable_id < {FIRST_ID}")
    _zero(spark, "NO_REISSUE", f"""SELECT 1 FROM {S}trial_entities e JOIN {NEW} n ON e.birth_key = n.registration_id
      LEFT ANTI JOIN {PRE} p ON p.birth_key = e.birth_key WHERE e.stable_id <= {max_before}""")

    # 2. attach each new registration to the trial it founded
    spark.sql(f"""MERGE INTO {S}trial_keys k
      USING (SELECT n.registry, n.registration_number, n.registration_id, e.stable_id FROM {NEW} n
             JOIN {S}trial_entities e ON e.birth_key = n.registration_id) a
      ON k.registry = a.registry AND k.registration_number = a.registration_number
      WHEN NOT MATCHED THEN INSERT (registry, registration_number, registration_id, stable_id, origin_id, role, attached_run, attached_at)
      VALUES (a.registry, a.registration_number, a.registration_id, a.stable_id, a.stable_id, 'FOUNDING', '{run_id}', current_timestamp())""")
    # MINT events for every entity that lacks one (an interrupted run's mints included), dated by the entity itself
    spark.sql(f"""INSERT INTO {S}trial_id_events SELECT e.created_run, e.created_at, 'MINT', e.stable_id, NULL, e.birth_key,
      e.status_reason FROM {S}trial_entities e LEFT ANTI JOIN (SELECT stable_id FROM {S}trial_id_events WHERE event = 'MINT') v USING (stable_id)""")
    _zero(spark, "ONE_TRIAL_PER_KEY", f"SELECT registry, registration_number FROM {S}trial_keys GROUP BY 1, 2 HAVING count(*) <> 1")
    _zero(spark, "ONE_KEY_PER_REGISTRATION_ID", f"SELECT registration_id FROM {S}trial_keys GROUP BY 1 HAVING count(*) <> 1")
    _zero(spark, "EVERY_CANDIDATE_ATTACHED", f"SELECT 1 FROM {CAND} c LEFT ANTI JOIN {S}trial_keys k USING (registry, registration_number)")
    _zero(spark, "KEYS_POINT_AT_ENTITIES", f"SELECT 1 FROM {S}trial_keys k LEFT ANTI JOIN {S}trial_entities e USING (stable_id)")
    _zero(spark, "KEYS_ON_REDIRECTED", f"SELECT 1 FROM {S}trial_keys k JOIN {S}trial_entities e USING (stable_id) WHERE e.status = 'REDIRECTED'")

    # 3. retire and return: a trial is GONE while none of its registrations is live, ACTIVE (same ID) when one is again
    LIVE = _mat(spark, S, "live", f"""SELECT DISTINCT k.stable_id FROM {S}trial_keys k
      JOIN {CAND} c USING (registry, registration_number)""")
    FLIPS = _mat(spark, S, "flips", f"""
      SELECT e.stable_id, CASE WHEN e.status = 'ACTIVE' THEN 'GONE' ELSE 'ACTIVE' END new_status
      FROM {S}trial_entities e LEFT JOIN {LIVE} l USING (stable_id)
      WHERE (e.status = 'ACTIVE' AND l.stable_id IS NULL) OR (e.status = 'GONE' AND l.stable_id IS NOT NULL)""")
    going = spark.sql(f"""WITH f AS (
        SELECT DISTINCT k.registry, k.stable_id, g.stable_id IS NOT NULL is_going
        FROM {S}trial_keys k JOIN {S}trial_entities e ON e.stable_id = k.stable_id AND e.status = 'ACTIVE'
        LEFT JOIN (SELECT stable_id FROM {FLIPS} WHERE new_status = 'GONE') g ON g.stable_id = k.stable_id)
      SELECT registry, count_if(is_going) going, count(*) active FROM f GROUP BY registry
      UNION ALL SELECT NULL, count_if(is_going), count(*) FROM (SELECT DISTINCT stable_id, is_going FROM f)""").collect()
    for g in going:
        if g.active >= 100 and g.going > GONE_SHARE * g.active:
            raise RuntimeError(f"GONE_FUSE: {g.going} of {g.active} active trials of {g.registry or 'all registries'} would retire")
    spark.sql(f"""MERGE INTO {S}trial_entities e USING {FLIPS} f ON e.stable_id = f.stable_id
      WHEN MATCHED THEN UPDATE SET status = f.new_status, updated_run = '{run_id}', updated_at = current_timestamp(),
        status_reason = CASE f.new_status WHEN 'GONE' THEN 'no registration live' ELSE 'a registration is live again' END""")
    spark.sql(f"""INSERT INTO {S}trial_id_events SELECT '{run_id}', current_timestamp(),
      CASE f.new_status WHEN 'GONE' THEN 'RETIRE' ELSE 'RETURN' END, f.stable_id, NULL, NULL, e.status_reason
      FROM {FLIPS} f JOIN {S}trial_entities e USING (stable_id)
      WHERE NOT EXISTS (SELECT 1 FROM {S}trial_id_events v WHERE v.run_id = '{run_id}' AND v.stable_id = f.stable_id
        AND v.event = CASE f.new_status WHEN 'GONE' THEN 'RETIRE' ELSE 'RETURN' END)""")

    # 4. projections, each built in a stage table and checked before it replaces the published one
    def publish(name, select, checks):
        spark.sql(f"CREATE OR REPLACE TABLE {S}{name}_stage AS {select}")
        for check, sql in checks:
            _zero(spark, check, sql.format(t=f"{S}{name}_stage"))
        spark.sql(f"CREATE OR REPLACE TABLE {S}{name} AS SELECT * FROM {S}{name}_stage")
        spark.sql(f"DROP TABLE {S}{name}_stage")

    publish("trial_members", f"""SELECT k.stable_id, k.registry, k.registration_number, k.registration_id, k.role
      FROM {S}trial_keys k JOIN {CAND} c USING (registry, registration_number)
      JOIN {S}trial_entities e ON e.stable_id = k.stable_id WHERE e.status = 'ACTIVE'""",
            [("MEMBERS_COVER_ACTIVE", f"SELECT stable_id FROM {S}trial_entities WHERE status = 'ACTIVE' EXCEPT SELECT stable_id FROM {{t}}")])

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

    publish("trial_lookup", f"""WITH reg AS (
        SELECT k.registry, k.registration_number number, coalesce(a.canonical_id, k.stable_id) trial_id, 'registration' kind,
          1 claimants, e.status FROM {S}trial_keys k LEFT JOIN {S}trial_id_aliases a ON a.old_id = k.stable_id
        JOIN {S}trial_entities e ON e.stable_id = coalesce(a.canonical_id, k.stable_id)),
      cited AS (
        SELECT m.s.registry, m.s.number, count(DISTINCT m.stable_id) claimants, min(m.stable_id) any_id
        FROM (SELECT t.stable_id, r.registry, r.registration_number, explode(r.secondary_ids) s
              FROM {S}trial_members t JOIN {S}registrations r USING (registry, registration_number)) m
        WHERE m.s.registry IS NOT NULL AND m.s.number IS NOT NULL
          AND NOT (m.s.registry = m.registry AND m.s.number = m.registration_number)
        GROUP BY 1, 2)
      SELECT * FROM reg
      UNION ALL
      SELECT c.registry, c.number, CASE WHEN c.claimants = 1 THEN c.any_id END, 'cited', c.claimants,
        CASE WHEN c.claimants = 1 THEN 'ACTIVE' END
      FROM cited c LEFT ANTI JOIN {S}trial_keys k ON k.registry = c.registry AND k.registration_number = c.number""",
            [("LOOKUP_UNIQUE", "SELECT registry, number FROM {t} GROUP BY 1, 2 HAVING count(*) > 1")])

    out = spark.sql(f"""SELECT
      (SELECT count(*) FROM {S}trial_entities WHERE created_run = '{run_id}') minted,
      (SELECT count(*) FROM {S}trial_entities WHERE status = 'ACTIVE') active,
      (SELECT count(*) FROM {S}trial_entities WHERE status = 'GONE') gone,
      (SELECT count(*) FROM {S}trial_entities WHERE status = 'REDIRECTED') redirected,
      (SELECT count(*) FROM {FLIPS}) status_flips,
      (SELECT count(*) FROM {S}trial_lookup WHERE kind = 'cited') cited_numbers,
      (SELECT count_if(trial_id IS NULL) FROM {S}trial_lookup) ambiguous_numbers""").first().asDict()
    out["bootstrap"] = boot_note.strip() or None
    for t in spark.sql(f"SHOW TABLES IN {S.split('.')[0]}.{S.split('.')[1]} LIKE '{S.split('.')[2]}ids_tmp_*'").collect():
        spark.sql(f"DROP TABLE IF EXISTS {S.split('.')[0]}.{S.split('.')[1]}.{t.tableName}")
    print("ids:", out)
    return out
