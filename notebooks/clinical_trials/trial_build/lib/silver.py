"""Silver: one row per registration, parsed from bronze (oxjob #3257).

Only registries sources.csv marks served, and only records whose `rights` value that row clears, leave bronze
(#3255 release design: uncleared records stay out of silver). Each registry's parser module (sources.csv `parser`)
gives the projected study, the contract-shaped record from that registration alone, and the slots the matching
(#3260) and link (#3259) lanes read. Prose never passes the parser's allowlist, so it never reaches this table.
"""
import json
import os
import re

import udf_modules

CANARY = "OPENALEX-CANARY-3257"  # planted in bronze prose by ingest/LoadRaw.py; must never reach silver

SLOTS_SCHEMA = """study_type STRING,
  lead_sponsor STRUCT<raw_institution_name: STRING, class: STRING, ror: STRING>,
  collaborators ARRAY<STRUCT<position: INT, raw_institution_name: STRING, class: STRING, record_index: INT, ror: STRING>>,
  officials ARRAY<STRUCT<position: INT, raw_author_name: STRING, role: STRING, affiliation: STRING, record_index: INT,
    raw_orcid: STRING>>,
  funders ARRAY<STRUCT<position: INT, raw_funder_name: STRING>>,
  sites ARRAY<STRUCT<position: INT, raw_institution_name: STRING, city: STRING, state: STRING, zip: STRING,
    country: STRING, country_code: STRING, lat: DOUBLE, lon: DOUBLE, recruitment_status: STRING>>,
  secondary_ids ARRAY<STRUCT<id: STRING, type: STRING, domain: STRING, link: STRING, registry: STRING, number: STRING>>,
  `references` ARRAY<STRUCT<pmid: STRING, doi: STRING, type: STRING, citation: STRING>>,
  has_results BOOLEAN"""

PARSED_SCHEMA = ("registry string, registration_number string, raw_content_hash string, registry_last_updated timestamp, "
                 "source_removed_at timestamp, rights string, parser_version string, in_entity boolean, study string, record string, "
                 "slots string, error string, new_words string")

# Module files each parser needs on the workers, by sources.csv `parser` name, as paths under notebooks/clinical_trials.
# Every parser module gives PARSER_VERSION, parse(raw) -> (study, record, slots), slots(study), render(study, m).
RENDERER = ["trial_build/lib/render_ctgov.py", "trial_build/lib/country_names.json",   # the contract's renderer and its data
            "trial_build/contract/vocabularies.json", "trial_build/contract/mappings/trial-statuses.json",
            "trial_build/contract/mappings/intervention-types.json"]
SHARED = RENDERER + ["sources/common/registry_trial.py"]   # what every parser built on registry_trial.py needs
PARSER_FILES = {"ctgov_parse": ["trial_build/lib/ctgov_parse.py"] + RENDERER,
                "parse_isrctn": RENDERER + ["sources/isrctn/parse_isrctn.py", "sources/isrctn/isrctn_harvest.py"],
                **{f"parse_{r}": SHARED + [f"sources/{r}/parse_{r}.py"] for r in (
                    "drks", "eclaire", "healthcanada", "humres", "renis", "tfda")}}


def parser_bundle(lib_dir, names):
    """The files the named parsers need, keyed by file name, plus the contract pin ctgov_parse reads beside itself."""
    root = os.path.join(lib_dir, "..", "..")
    files = {}
    for path in sorted({p for name in names for p in PARSER_FILES[name]}):
        folder, name = os.path.split(path)
        files.update(udf_modules.bundle(os.path.join(root, folder), [name]))
    files["PINNED_COMMIT"] = open(os.path.join(lib_dir, "..", "contract", "PINNED_COMMIT")).read()
    return files


ERROR_FUSE = 0.001  # more than 0.1% of a registry's records failing to parse stops the build


def _parse_partitions(files, parsers):
    def run(batches):
        # everything this closure needs is local: workers don't import this module (udf_modules.ensure, inlined)
        import hashlib, importlib, sys, tempfile
        import pandas as pd
        key = hashlib.sha256("".join(k + v for k, v in sorted(files.items())).encode()).hexdigest()[:16]
        folder = os.path.join(tempfile.gettempdir(), f"ct_modules_{key}")
        if folder not in sys.path:
            os.makedirs(folder, exist_ok=True)
            for name, text in files.items():
                path = os.path.join(folder, name)
                if not os.path.exists(path):
                    tmp = path + f".{os.getpid()}"
                    with open(tmp, "w", encoding="utf-8") as f:
                        f.write(text)
                    os.replace(tmp, path)
            sys.path.insert(0, folder)
        mods = {reg: importlib.import_module(name) for reg, name in parsers.items()}
        take_new_words = importlib.import_module("render_ctgov").take_new_words
        take_new_words()   # a worker is reused: what another stage's records left there is not this one's
        for b in batches:
            out = []
            for r in b.itertuples(index=False):
                mod = mods[r.registry]
                study = rec = sl = err = None
                try:
                    study, rec, sl = mod.parse(r.raw)
                except Exception as e:  # counted and fused below; one bad record never stops the night alone
                    err = f"{type(e).__name__}: {e}"[:1000]
                new = take_new_words()   # registry words the contract's mapping doesn't have: null, kept raw, reported
                out.append((r.registry, r.registration_number, r.content_hash, r.registry_last_updated,
                            r.source_removed_at, r.rights, getattr(mod, "PARSER_VERSION", None),
                            rec is not None if err is None else None,
                            json.dumps(study, ensure_ascii=False, separators=(",", ":")) if study is not None else None,
                            json.dumps(rec, ensure_ascii=False, separators=(",", ":")) if rec is not None else None,
                            json.dumps(sl, ensure_ascii=False, separators=(",", ":")) if sl is not None else None, err,
                            json.dumps(new, ensure_ascii=False) if new else None))
            yield pd.DataFrame(out, columns=[c.split()[0] for c in PARSED_SCHEMA.split(", ")])
    return run


def keep_clause(sources):
    """SQL: the bronze rows silver may read. A served registry's rows pass when their rights value is one its
    sources.csv row clears; a registry that clears named rights fails closed on a missing value (#3255: records whose
    rights aren't cleared never leave bronze)."""
    parts = []
    for s in sources:
        if not (s["enabled"] and s["served"]):
            continue
        if not re.fullmatch(r"[a-z0-9_]+", s["registry"]) or not all(re.fullmatch(r"[a-z0-9_.-]+", r) for r in s["rights_cleared"]):
            raise ValueError(f"bad sources.csv row: {s}")
        cleared = " OR ".join(f"rights = '{r}'" for r in s["rights_cleared"]) or "rights IS NULL"
        parts.append(f"(registry = '{s['registry']}' AND ({cleared}))")
    return " OR ".join(parts) or "false"


def run(spark, S, sources, lib_dir):
    served = [s for s in sources if s["enabled"] and s["served"]]
    parsers = {s["registry"]: s["parser"] for s in served}
    files = parser_bundle(lib_dir, set(parsers.values()))
    keep = keep_clause(sources)
    bronze = spark.sql(f"""SELECT registry, registration_number, raw, content_hash, registry_last_updated,
        source_removed_at, rights FROM {S}clinical_trials_raw WHERE {keep}""")
    # ~1,000 records a partition keeps each Arrow batch near 20 MB of raw JSON (serverless can't set the batch size)
    n = bronze.count()
    bronze = bronze.repartition(max(8, n // 1000))
    parsed = bronze.mapInPandas(_parse_partitions(files, parsers), PARSED_SCHEMA)
    parsed.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S}silver_parsed_stage")
    errs = spark.sql(f"""SELECT registry, count(*) n, count_if(error IS NOT NULL) bad, first(error, true) example
        FROM {S}silver_parsed_stage GROUP BY registry""").collect()
    for e in errs:
        print(f"silver parse {e.registry}: {e.n} records, {e.bad} errors; e.g. {e.example}")
        if e.bad > ERROR_FUSE * e.n:
            raise RuntimeError(f"PARSE_ERROR_FUSE: {e.registry} {e.bad} of {e.n} failed to parse")
    spark.sql(f"""CREATE OR REPLACE TABLE {S}registry_new_words
      COMMENT 'Registry words the contract maps to no value, as of the last silver build: served as null with the raw words kept. CheckRegistryWords raises them (oxjob #3257).' AS
      SELECT w[0] vocabulary, w[1] registry, w[2] word, count(DISTINCT registration_number) registrations, min(registration_number) example
      FROM (SELECT registration_number, explode(from_json(new_words, 'array<array<string>>')) w
            FROM {S}silver_parsed_stage WHERE new_words IS NOT NULL) GROUP BY ALL""")
    r = "record"
    spark.sql(f"""CREATE OR REPLACE TABLE {S}registrations CLUSTER BY (registry, registration_number)
      COMMENT 'One row per registration, parsed from clinical_trials_raw (oxjob #3257). No prose: the parser allowlist.'
      AS WITH p AS (SELECT *, from_json(slots, '{" ".join(SLOTS_SCHEMA.split())}') s FROM {S}silver_parsed_stage WHERE error IS NULL)
      SELECT registry, registration_number, concat(registry, ':', registration_number) registration_id,
        raw_content_hash, registry_last_updated, source_removed_at, rights, parser_version, in_entity,
        s.study_type,
        get_json_object({r}, '$.display_name') display_name,
        get_json_object({r}, '$.scientific_title') scientific_title,
        get_json_object({r}, '$.acronym') acronym,
        -- the phase numbers of the record (contract v2) as the v1 slugs: the link lane cards read this column (#3259)
        transform(from_json(get_json_object({r}, '$.phases'), 'array<int>'),
          x -> CASE WHEN x = 0 THEN 'early-phase-1' ELSE concat('phase-', x) END) phases,
        regexp_extract(get_json_object({r}, '$.status.id'), '[^/]+$', 0) status,
        regexp_extract(get_json_object({r}, '$.last_known_status.id'), '[^/]+$', 0) last_known_status,
        get_json_object({r}, '$.primary_registration.raw_status') raw_status,
        to_date(get_json_object({r}, '$.registration_date')) registration_date,
        to_date(get_json_object({r}, '$.start_date')) start_date,
        get_json_object({r}, '$.start_date_precision') start_date_precision,
        to_date(get_json_object({r}, '$.primary_completion_date')) primary_completion_date,
        get_json_object({r}, '$.primary_completion_date_precision') primary_completion_date_precision,
        to_date(get_json_object({r}, '$.completion_date')) completion_date,
        get_json_object({r}, '$.completion_date_precision') completion_date_precision,
        to_date(get_json_object({r}, '$.results_posted_date')) results_posted_date,
        from_json(get_json_object({r}, '$.ids'), 'map<string,string>') ids,
        s.lead_sponsor, s.collaborators, s.officials, s.funders, s.sites, s.secondary_ids, s.`references`, s.has_results,
        study, {r} record, current_timestamp() parsed_at
      FROM p""")
    leak = spark.sql(f"SELECT count(*) n FROM {S}registrations WHERE contains(record, '{CANARY}') OR contains(to_json(struct(*)), '{CANARY}')").first().n
    if leak:
        raise RuntimeError(f"CANARY_LEAK: {leak} silver rows hold the bronze canary {CANARY}")
    n = spark.sql(f"SELECT count(*) n, count_if(in_entity) e FROM {S}registrations").first()
    print(f"silver: {n.n} registrations, {n.e} in the entity")
    return {"registrations": n.n, "in_entity": n.e}
