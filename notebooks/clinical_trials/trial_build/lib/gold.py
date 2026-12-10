"""Gold: `clinical_trials` (every contract field, typed) and `clinical_trials_api` (what is served) (oxjob #3257).

One row per ACTIVE trial. Day one a trial is its founding registration, so its record is that registration's
rendered record from silver with the R ID filled in. The matching (#3260) and link (#3259) lanes' fields join here
when their tables exist (a re-render with matches; extra inputs of the nightly).

Typed by the vendored contract (`contract/schema.json`, strict: a value of the wrong type fails the run). The API
table serves a top-level field only once its step (`fills` in `contract/fields.json`) has run over every record
(SCHEMA § 3.11); `steps_done` names them. `updated_date` moves only when the served content's hash changes.
"""
import hashlib
import json
import os

import contract_types as ct

CANARY = "OPENALEX-CANARY-3257"
BUILD_FIELDS = {"id", "updated_date", "created_date"}  # set here, not by the renderer


def contract(contract_dir):
    schema = ct.load(os.path.join(contract_dir, "schema.json"))
    fields = ct.load(os.path.join(contract_dir, "fields.json"))
    sha = hashlib.sha256(open(os.path.join(contract_dir, "fields.json"), "rb").read()).hexdigest()
    return schema, fields, sha


def served_fields(schema, fields, steps_done):
    fills = {f["path"]: f["fills"] for f in fields["fields"]}
    top = [n for n in ct.top_fields(schema) if n not in BUILD_FIELDS]
    served = [n for n in top if fills.get(n, "day-one") in steps_done]
    pending_nested = sorted(p for p, f in fills.items() if f not in steps_done and p.split(".")[0].split("[")[0] in served)
    return served, [n for n in top if n not in served], pending_nested


def run(spark, S, run_id, contract_dir, steps_done=("day-one", "build")):
    schema, fields, sha = contract(contract_dir)
    ddl = ct.record_ddl(schema)
    served, held, pending_nested = served_fields(schema, fields, set(steps_done))
    print(f"gold: serving {len(served)} top-level fields; held until their step runs: {held}")
    if pending_nested:
        print(f"gold: nested paths whose step hasn't run (served empty, as processed-no-match): {pending_nested}")

    # 1. one record per ACTIVE trial (the ids stage's trial_members, so ids and gold agree), typed, R ID filled in
    spark.sql(f"""CREATE OR REPLACE TEMP VIEW gold_src AS
      SELECT m.stable_id id, e.created_at, r.registration_id,
        from_json(r.record, '{ddl.replace("'", "''")}', map('mode', 'FAILFAST')) rec
      FROM {S}trial_members m
      JOIN {S}trial_entities e ON e.stable_id = m.stable_id
      JOIN {S}registrations r ON r.registry = m.registry AND r.registration_number = m.registration_number
      WHERE m.role = 'FOUNDING'""")  # day one a trial is its founding registration; grouping renders members together
    url = "concat('https://openalex.org/R', CAST(id AS STRING))"
    cols = ",\n        ".join(
        f"map_concat(map('openalex', {url}), map_filter(rec.`ids`, (k, v) -> k <> 'openalex')) `ids`" if n == "ids"
        else f"rec.`{n}`" for n in served)
    spark.sql(f"""CREATE OR REPLACE TEMP VIEW gold_typed AS
      SELECT id, {cols},
        CAST(created_at AS DATE) created_date
      FROM gold_src""")
    hash_expr = "sha2(to_json(struct(" + ", ".join(f"`{n}`" for n in served) + ")), 256)"
    prev = spark.catalog.tableExists(f"{S}clinical_trials_api".rstrip("."))
    prev_join = (f"LEFT JOIN (SELECT id, content_hash prev_hash, updated_date prev_updated FROM {S}clinical_trials_api) p USING (id)"
                 if prev else "LEFT JOIN (SELECT CAST(NULL AS BIGINT) id, CAST(NULL AS STRING) prev_hash, CAST(NULL AS TIMESTAMP) prev_updated) p USING (id)")
    spark.sql(f"""CREATE OR REPLACE TABLE {S}gold_stage AS
      WITH h AS (SELECT *, {hash_expr} content_hash FROM gold_typed)
      SELECT h.*, CASE WHEN p.prev_hash = h.content_hash THEN p.prev_updated ELSE current_timestamp() END updated_date,
        p.prev_hash IS DISTINCT FROM h.content_hash _changed
      FROM h {prev_join}""")
    changed = spark.sql(f"SELECT count_if(_changed) n FROM {S}gold_stage").first().n

    # 2. checks before anything replaces the served tables
    def zero(name, sql):
        n = spark.sql(f"SELECT count(*) n FROM ({sql})").first().n
        if n:
            raise RuntimeError(f"{name}: {n}")
    zero("ONE_ROW_PER_TRIAL", f"SELECT id FROM {S}gold_stage GROUP BY id HAVING count(*) > 1")
    zero("EVERY_ACTIVE_TRIAL", f"SELECT stable_id FROM {S}trial_entities WHERE status = 'ACTIVE' EXCEPT SELECT id FROM {S}gold_stage")
    zero("NO_CANARY", f"SELECT 1 FROM {S}gold_stage WHERE contains(to_json(struct(* EXCEPT (_changed))), '{CANARY}')")
    for n in ("display_name", "registration_number", "primary_registration"):
        if n in served:
            zero(f"NOT_NULL_{n}", f"SELECT 1 FROM {S}gold_stage WHERE `{n}` IS NULL")

    # 3. publish: full gold (every column the contract has, for the lanes and checks) and the served projection
    spark.sql(f"CREATE OR REPLACE TABLE {S}clinical_trials CLUSTER BY (id) AS SELECT * EXCEPT (_changed) FROM {S}gold_stage")
    spark.sql(f"""CREATE OR REPLACE TABLE {S}clinical_trials_api CLUSTER BY (id)
      COMMENT 'One row per ACTIVE trial, contract fields as typed columns (oxjob #3257); the ES doc id is https://openalex.org/R<id>.'
      AS SELECT id, {", ".join(f"`{n}`" for n in served)}, updated_date, created_date, content_hash FROM {S}gold_stage""")
    version = spark.sql(f"DESCRIBE HISTORY {S}clinical_trials_api LIMIT 1").first().version
    vocab(spark, S)
    trials = spark.sql(f"SELECT count(*) n FROM {S}clinical_trials_api").first().n
    out = dict(trials=trials, restamped=changed, api_table_version=version, contract_sha256=sha, served_fields=len(served), held_fields=held)
    print("gold:", out)
    return out


def vocab(spark, S):
    """`trial_vocab`: every value of the trials' vocabularies (/trial-phases, /trial-statuses, /intervention-types,
    and the values trials use of /study-designs and /contributor-roles) with how many trials carry it."""
    spark.sql(f"""CREATE OR REPLACE TABLE {S}trial_vocab
      COMMENT 'Vocabulary values used by clinical trials, with trial counts (oxjob #3257).' AS
      WITH v AS (
        SELECT 'trial-phases' vocabulary, id trial_id, p.id value_id, p.display_name FROM {S}clinical_trials LATERAL VIEW explode(phases) x AS p
        UNION ALL SELECT 'trial-statuses', id, status.id, status.display_name FROM {S}clinical_trials WHERE status IS NOT NULL
        UNION ALL SELECT 'trial-statuses', id, last_known_status.id, last_known_status.display_name FROM {S}clinical_trials WHERE last_known_status IS NOT NULL
        UNION ALL SELECT 'intervention-types', id, i.type.id, i.type.display_name FROM {S}clinical_trials LATERAL VIEW explode(interventions) x AS i WHERE i.type IS NOT NULL
        UNION ALL SELECT 'study-designs', id, d.id, d.display_name FROM {S}clinical_trials LATERAL VIEW explode(study_designs) x AS d
        UNION ALL SELECT 'contributor-roles', id, r.id, r.display_name FROM {S}clinical_trials
          LATERAL VIEW explode(investigators) x AS inv LATERAL VIEW explode(inv.contributor_roles) y AS r)
      SELECT vocabulary, value_id id, min(display_name) display_name, count(DISTINCT display_name) names,
        count(DISTINCT trial_id) trials_count
      FROM v GROUP BY 1, 2""")
    bad = spark.sql(f"SELECT count(*) n FROM {S}trial_vocab WHERE names <> 1").first().n
    if bad:
        raise RuntimeError(f"VOCAB_ONE_NAME: {bad} values carry two display names")
