"""Gold: `clinical_trials` (every contract field, typed) and `clinical_trials_api` (what is served) (oxjob #3257).

One row per ACTIVE trial: its lead registration re-rendered by that registry's parser, with the R ID, the matching
(#3260) and link (#3259) lanes' fields when their steps have run, and the unions SCHEMA lists from the trial's other
registrations (work/GROUPING.md).

Typed by the vendored contract (`contract/schema.json`, strict: a value of the wrong type fails the run). The API
table serves a top-level field only once its step (`fills` in `contract/fields.json`) has run over every record
(SCHEMA § 3.11); `steps_done` names them. `updated_date` moves only when the served content's hash changes.
"""
import hashlib
import json
import os

import contract_types as ct
import silver
import udf_modules

CANARY = "OPENALEX-CANARY-3257"
BUILD_FIELDS = {"id", "updated_date", "created_date"}  # set here, not by the renderer
# The matching lane's (#3260) tables, keyed (registry, registration_number[, role, position]); a missing table or row
# means "not processed", a row with a null object "processed, no match". Read only when steps_done has "matching".
MATCH_TABLES = ["trial_institutions", "trial_authorships", "trial_awards", "trial_funders"]
LINK_TABLES = ["trial_link_counts"]  # #3259: one row per trial_id (R number); no row = no served link
# #4249: our topics, keywords and SDGs, scored on trial text by job AwardTopics' notebooks (so their key column, `award_id`,
# holds the trial's R number). No row = not scored yet, or too little text: null / []. Read when steps_done has "classifiers".
CLASSIFIER_TABLES = ["trial_topics", "trial_keywords", "trial_sdgs"]
CLASSIFIER_COLUMNS = {"primary_topic": "get(tp.topics, 0)", "topics": "tp.topics", "keywords": "kw.keywords",
                      "sustainable_development_goals": "sd.sdgs"}


def table_version(spark, name):
    try:
        return spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first().version
    except Exception as e:
        if "TABLE_OR_VIEW_NOT_FOUND" in str(e) or "not found" in str(e).lower():
            return None
        raise


def _rerender(files, parsers):
    """mapInPandas: each trial's projected study re-rendered by its registry's parser with the matching lane's rows
    and the link counts. Match rows are keyed by match_key (contract/match_keys.md): the renderer computes each
    slot's key itself, so a renamed sponsor, a moved site or a changed affiliation finds no stale match."""
    ensure = udf_modules.make_ensure()

    def run(batches):
        import copy
        import importlib
        import json as j
        ensure(files)
        import pandas as pd
        mods = {reg: importlib.import_module(name) for reg, name in parsers.items()}
        import re
        import unicodedata

        def norm(t):  # render_ctgov.norm_title: letters and digits of any script (contract v2.1)
            return re.sub(r"[\W_]+", "", unicodedata.normalize("NFKC", t or "").casefold())

        def key(v):  # one entry per matched entity
            return v.get("id") or j.dumps(v, sort_keys=True)

        def js(v, empty=None):  # a JSON column's value; pandas can hand a null as None or NaN
            return j.loads(v) if isinstance(v, str) else empty
        for b in batches:
            out = []
            for r in b.itertuples(index=False):
                study = j.loads(r.study)
                inst_rows, auth_rows = js(r.inst_rows, []), js(r.auth_rows, [])
                if any(not x.get("match_key") for x in inst_rows + auth_rows):
                    raise ValueError(f"MATCH_ROWS_NEED_KEY: {r.registration_id} has match rows without match_key")
                m = {"sites": {x["match_key"]: x["institution"] for x in inst_rows
                               if x.get("role") == "site" and x.get("institution")},
                     "sponsors": {x["match_key"]: x["institution"] for x in inst_rows
                                  if x.get("role") in ("lead-sponsor", "collaborator") and x.get("institution")},
                     "investigators": {x["match_key"]: {k: x[k] for k in ("author", "institutions") if x.get(k)}
                                       for x in auth_rows}}
                lk = js(r.links)
                if lk is not None:
                    for k in ("results_works", "referenced_works"):
                        m[k] = [f"https://openalex.org/W{w}" for w in (lk.get(k) or [])]
                    m["cited_by_count"] = lk.get("cited_by_count") or 0
                    m["counts_by_year"] = lk.get("counts_by_year") or []
                if js(r.awards) is not None:
                    m["awards"] = js(r.awards)
                if js(r.funders) is not None:
                    m["funders"] = js(r.funders)
                # a group: the lead's record plus the unions SCHEMA lists from its served members (each member's
                # silver record, rendered alone); a partner that isn't a live member adds its number to ids, nothing else
                lead = js(r.record) or {}
                lead_ids = lead.get("ids") or {}
                members = [(rec_, x) for x in sorted(js(r.member_records, []), key=lambda x: x["registration_id"])
                           if (rec_ := js(x.get("record")))]  # a fixed order, so a rebuild changes nothing
                member_ids = {}
                for rec_, _ in members:
                    for k, v in (rec_.get("ids") or {}).items():
                        if v and k not in ("openalex", "doi") and not lead_ids.get(k):
                            member_ids.setdefault(k, v)
                partner_ids = {k: v for k, v in js(r.grouped_ids, {}).items()
                               if v and not lead_ids.get(k) and k not in member_ids}
                if members:
                    m["extra_registrations"] = [rec_["primary_registration"] for rec_, _ in members]
                    m["extra_countries"] = sorted({c for rec_, _ in members for c in rec_.get("countries") or []})
                    seen = {norm(lead.get("display_name")), norm(lead.get("scientific_title")), ""}  # empty never matches
                    m["alternate_titles"] = []  # members' display names the renderer adds itself
                    for rec_, _ in members:
                        t = rec_.get("scientific_title")
                        if t and norm(t) not in seen:
                            seen.add(norm(t))
                            m["alternate_titles"].append(t)
                    acr = next((rec_.get("acronym") for rec_, _ in members if rec_.get("acronym")), None)
                    if acr and not lead.get("acronym"):
                        m["acronym"] = acr
                    for field in ("awards", "funders"):  # matched per registration (#3260): the lead's, then members' new ones
                        have = list(m.get(field) or [])
                        keys = {key(v) for v in have}
                        for _, x in members:
                            for v in x.get(field) or []:  # arrays, nested by the mem CTE's to_json
                                if key(v) not in keys:
                                    keys.add(key(v))
                                    have.append(v)
                        if have or field in m:
                            m[field] = have
                if member_ids:
                    m["ids"] = dict(member_ids)
                mod = mods[r.registry]
                rec = mod.render(study, copy.deepcopy(dict(m, ids={**member_ids, **partner_ids}) if partner_ids else m))
                if partner_ids:  # #3255's rule, checked on every such trial
                    alone = mod.render(study, copy.deepcopy(m))
                    if (rec is None) != (alone is None) or (rec is not None and (
                            rec != dict(alone, ids={**alone["ids"], **partner_ids})
                            or rec["registrations_count"] != 1 + len(members))):
                        raise ValueError(f"GROUPED_PARTNER_ADDED_VALUES: {r.registration_id}")
                copies = js(r.copy_dois, [])
                if rec is not None and copies:  # a registry copy's DOI moves to its trial (SCHEMA § 1, #3317)
                    rec["secondary_ids"] = list(dict.fromkeys(rec["secondary_ids"] + copies))
                out.append((r.id, r.created_at, j.dumps(rec, ensure_ascii=False, separators=(",", ":")) if rec else None))
            yield pd.DataFrame(out, columns=["id", "created_at", "record"])
    return run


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


def classifier_sql(name, schema):
    """A classifier's side-table column as the contract types it, by field name. Through JSON, as the links come in, so a
    FLOAT score of 0.9974 becomes that DOUBLE and not 0.99739998579. A trial with no row: null for the object, [] for a list."""
    x = f"from_json(to_json({CLASSIFIER_COLUMNS[name]}), '{ct.spark_type(schema['properties'][name])}')"
    return x if name == "primary_topic" else f"coalesce({x}, array())"


def run(spark, S, run_id, contract_dir, parsers, steps_done=("day-one", "build"), copy_table=None):
    """parsers: {registry: parser module name} for the served registries (sources.csv).
    copy_table: (doi, registry, registration_number) of works that copy a ClinicalTrials.gov record (Case Medical
    Research, 10.31525/ct1-nct...; #3317's registry_copy_crosswalk): each DOI goes into its trial's secondary_ids, so a
    lookup by it finds the trial once the copy leaves works (SCHEMA § 1). A retired NCT reaches its trial through
    trial_lookup's 'alias' rows. Missing or empty: no copy DOIs."""
    schema, fields, sha = contract(contract_dir)
    ddl = ct.record_ddl(schema)
    served, held, pending_nested = served_fields(schema, fields, set(steps_done))
    print(f"gold: serving {len(served)} top-level fields; held until their step runs: {held}")
    if pending_nested:
        print(f"gold: nested paths whose step hasn't run (served empty, as processed-no-match): {pending_nested}")

    # 1. one record per ACTIVE trial (the ids stage's trial_members, so ids and gold agree), every input pinned to the
    #    Delta version read here so the index sync can pin the same ones (trial_build_runs)
    use_classifiers = "classifiers" in steps_done   # off: the classifier tables aren't even looked up, so a revert needs nothing from them
    versions = {t: table_version(spark, f"{S}{t}") for t in
                ["registrations", "trial_entities", "trial_members", "trial_id_aliases", "trial_lookup", "trial_partner_ids"]
                + MATCH_TABLES + LINK_TABLES + (CLASSIFIER_TABLES if use_classifiers else [])}
    at = lambda t: f"{S}{t} VERSION AS OF {versions[t]}"  # noqa: E731
    copy_version = table_version(spark, copy_table) if copy_table else None
    if copy_table and copy_version is None:
        print(f"gold: {copy_table} not found: no registry-copy DOIs this run")
    base = f"""SELECT m.stable_id id, e.created_at, r.registry, r.registration_number, r.registration_id, r.record, r.study
      FROM {at('trial_members')} m
      JOIN {at('trial_entities')} e ON e.stable_id = m.stable_id
      JOIN {at('registrations')} r ON r.registry = m.registry AND r.registration_number = m.registration_number
      WHERE m.is_primary"""  # the lead registration (ids stage's lead rule); members join as unions below
    use_matches = "matching" in steps_done
    use_links = "links" in steps_done
    missing = [t for t in (MATCH_TABLES if use_matches else []) + (LINK_TABLES if use_links else [])
               + (CLASSIFIER_TABLES if use_classifiers else []) if versions[t] is None]
    if missing:
        raise RuntimeError(f"steps_done names a step whose table is missing: {missing}")
    if versions["trial_partner_ids"] is None:
        raise RuntimeError("trial_partner_ids is missing: the ids stage publishes it before gold")
    # every trial is re-rendered by its registry's parser: matches, links and group unions all enter through m
    member_matches = ", aw.awards, fu.funders" if use_matches else ""
    member_joins = (f"""LEFT JOIN {at('trial_awards')} aw ON aw.registry = m.registry AND aw.registration_number = m.registration_number
              LEFT JOIN {at('trial_funders')} fu ON fu.registry = m.registry AND fu.registration_number = m.registration_number"""
                    if use_matches else "")
    files = silver.parser_bundle(os.path.dirname(os.path.abspath(__file__)), set(parsers.values()))
    none = "CAST(NULL AS STRING)"
    ctes = [f"b AS ({base})",
            f"""mem AS (SELECT m.stable_id id,
                to_json(collect_list(struct(r.registration_id, r.record{member_matches}))) member_records
              FROM {at('trial_members')} m
              JOIN {at('registrations')} r ON r.registry = m.registry AND r.registration_number = m.registration_number
              {member_joins}
              WHERE NOT m.is_primary GROUP BY m.stable_id)""",
            f"""gid AS (SELECT stable_id id, to_json(map_from_entries(collect_list(struct(registry, number)))) grouped_ids
              FROM {at('trial_partner_ids')} GROUP BY stable_id)"""]
    # the lead's silver record is read only for a group (its ids and titles); every trial is rendered from study
    cols = ["CASE WHEN mem.member_records IS NOT NULL OR gid.grouped_ids IS NOT NULL THEN b.record END record",
            "mem.member_records", "gid.grouped_ids"]
    joins = ["LEFT JOIN mem ON mem.id = b.id", "LEFT JOIN gid ON gid.id = b.id"]
    if use_matches:
        ctes += [f"""ti AS (SELECT registry, registration_number,
               to_json(collect_list(struct(*))) inst_rows
             FROM {at('trial_institutions')} GROUP BY registry, registration_number)""",
                 f"""ta AS (SELECT registry, registration_number,
               to_json(collect_list(struct(*))) auth_rows
             FROM {at('trial_authorships')} GROUP BY registry, registration_number)""",
                 f"aw AS (SELECT registry, registration_number, to_json(awards) awards FROM {at('trial_awards')})",
                 f"fu AS (SELECT registry, registration_number, to_json(funders) funders FROM {at('trial_funders')})"]
        cols += ["ti.inst_rows", "ta.auth_rows", "aw.awards", "fu.funders"]
        joins += [f"LEFT JOIN {t} USING (registry, registration_number)" for t in ("ti", "ta", "aw", "fu")]
    else:
        cols += [f"{none} inst_rows", f"{none} auth_rows", f"{none} awards", f"{none} funders"]
    if copy_version is not None:
        ctes.append(f"""cp AS (SELECT l.trial_id id, to_json(array_sort(collect_set(
                lower(regexp_replace(trim(c.doi), '^https?://(dx[.])?doi[.]org/', ''))))) copy_dois
              FROM {copy_table} VERSION AS OF {copy_version} c
              JOIN {at('trial_lookup')} l ON l.registry = c.registry AND l.number = upper(trim(c.registration_number))
              WHERE c.registry = 'nct' AND l.kind IN ('registration', 'alias') AND l.trial_id IS NOT NULL
                AND trim(coalesce(c.doi, '')) <> ''
              GROUP BY l.trial_id)""")
        cols.append("cp.copy_dois")
        joins.append("LEFT JOIN cp ON cp.id = b.id")
    else:
        cols.append(f"{none} copy_dois")
    if use_links:
        ctes.append(f"lk AS (SELECT trial_id id, to_json(struct(* EXCEPT (trial_id))) links FROM {at('trial_link_counts')})")
        cols.append("lk.links")
        joins.append("LEFT JOIN lk ON lk.id = b.id")
    else:
        cols.append(f"{none} links")
    src = spark.sql(f"""WITH {', '.join(ctes)} SELECT b.id, b.created_at, b.registry, b.registration_id, b.study,
      {', '.join(cols)} FROM b {' '.join(joins)}""")
    n = src.count()
    src.repartition(max(8, n // 1000)).mapInPandas(
        _rerender(files, parsers), "id bigint, created_at timestamp, record string").createOrReplaceTempView("gold_records")
    spark.sql(f"""CREATE OR REPLACE TEMP VIEW gold_src AS
      SELECT id, created_at, from_json(record, '{ddl.replace("'", "''")}', map('mode', 'FAILFAST')) rec FROM gold_records""")
    url = "concat('https://openalex.org/R', CAST(gold_src.id AS STRING))"
    cols = ",\n        ".join(
        f"map_concat(map('openalex', {url}), map_filter(rec.`ids`, (k, v) -> k <> 'openalex')) `ids`" if n == "ids"
        else f"{classifier_sql(n, schema)} `{n}`" if use_classifiers and n in CLASSIFIER_COLUMNS
        else f"rec.`{n}`" for n in served)
    classifier_joins = "\n      ".join(f"LEFT JOIN {at(t)} {a} ON {a}.award_id = gold_src.id"
                                       for t, a in zip(CLASSIFIER_TABLES, ("tp", "kw", "sd"))) if use_classifiers else ""
    spark.sql(f"""CREATE OR REPLACE TEMP VIEW gold_typed AS
      SELECT gold_src.id, {cols},
        CAST(gold_src.created_at AS DATE) created_date
      FROM gold_src {classifier_joins}""")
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
    zero("NO_PLACEHOLDER_DATES", f"""SELECT 1 FROM {S}gold_stage WHERE created_date = DATE'2027-01-15'
      OR updated_date = TIMESTAMP'2027-01-15 03:00:00' OR created_date > current_date()
      OR updated_date > current_timestamp()""")  # the renderer's sample dates, or any date in the future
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
    out = dict(trials=trials, restamped=changed, input_versions=dict(versions, registry_copy=copy_version),
               entities_table_version=versions["trial_entities"], aliases_table_version=versions["trial_id_aliases"],
               links_table_version=versions.get("trial_link_counts") if use_links else None, api_table_version=version, contract_sha256=sha, served_fields=len(served), held_fields=held)
    print("gold:", out)
    return out


def vocab(spark, S):
    """`trial_vocab`: every value of the trials' vocabularies (/trial-statuses, /intervention-types, and the values
    trials use of /study-designs and /contributor-roles) with how many trials carry it. Phases are numbers (contract v2)."""
    spark.sql(f"""CREATE OR REPLACE TABLE {S}trial_vocab
      COMMENT 'Vocabulary values used by clinical trials, with trial counts (oxjob #3257).' AS
      WITH v AS (
        SELECT 'trial-statuses' vocabulary, id trial_id, status.id value_id, status.display_name FROM {S}clinical_trials WHERE status IS NOT NULL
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
