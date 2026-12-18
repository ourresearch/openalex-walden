#!/usr/bin/env python3
"""Writes notebooks/funders/FunderResolver.sql from the shared matcher's own files (oxjob #2373, prototype).

The resolver is one SQL text (notebooks/funders/resolver/funder_resolver.sql) that also runs in the tests. As plain views it
does not finish on Databricks (stopped after 16 minutes on dev, 19 Nov 2026); with each step built as a table it took about 75
seconds for 790K mentions. So the notebook builds every step as a table, in the file's order, from the same text.
Run: python3 scripts/build_funder_resolver_notebook.py [--check]     (--check fails if the committed notebook is stale)
"""
import csv
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
F = ROOT / 'notebooks' / 'funders'
OUT = F / 'FunderResolver.sql'
OUT_NUM = F / 'FunderResolverNumbers.sql'   # after notebooks/funders/FunderMatcherNightly
OUT_FN = F / 'FunderResolverFunctions.sql'   # the job's first task
OUT_CHECK = F / 'FunderCurationsCheck.sql'   # oxjob #3033: the curated steps on copies, run by hand before the switch goes on
S = 'openalex.funders.'
RORK = lambda x: f"lower(regexp_extract(trim({x}),r'(?i)^(?:https?://ror\\.org/)?([0-9a-z]{{9}})/?$',1))"
# relations the resolver reads, and where they live
INPUTS = {'funder_mentions': S + 'funder_mentions', 'funder_mention_numbers': S + 'funder_mention_numbers',
          'funder_resolver_catalogue': S + 'funder_resolver_catalogue', 'funder_resolver_names': S + 'funder_resolver_names',
          'funder_resolver_ror_names': S + 'funder_resolver_ror_names', 'funder_resolver_holds': S + 'funder_resolver_holds',
          'funder_resolver_lookup': S + 'funder_resolver_lookup', 'funder_grant_doi_prefixes': S + 'funder_grant_doi_prefixes',
          'funder_registry_keys': S + 'funder_registry_keys', 'funder_number_shapes': S + 'funder_number_shapes',
          'work_author_countries': S + 'funder_mention_author_countries'}
OUTPUTS = ('funder_mention_resolution', 'funder_mention_number_resolution')
# oxjob #3033: the funders' own names and formats (FunderCurations, the Funder Curations job at 19:00 UTC). Created empty by the
# functions notebook, so a night before that job's first run reads nothing from them.
CURATED = {'funder_curated_names': S + 'funder_curated_names', 'funder_curated_number_patterns': S + 'funder_curated_number_patterns',
           'funder_mention_resolution': S + 'funder_mention_resolution', 'funder_mentions': S + 'funder_mentions',
           'funder_mention_number_resolution': S + 'funder_mention_number_resolution'}
CURATED_DDL = {'funder_curated_names': '(name_key STRING, raw_key STRING, funder_id BIGINT, rule STRING, decided_by STRING, curation_id STRING, created TIMESTAMP)',
               'funder_curated_number_patterns': '(funder_id BIGINT, pattern STRING, regex STRING, shape STRING, curation_id STRING, created TIMESTAMP)'}
EXCLUDED = f"(SELECT DISTINCT name_key, raw_key, funder_id FROM {S}funder_curated_names WHERE rule = 'excluded')"
# a MERGE source must be one row per join key (two spellings of one excluded name share a key)
EXCLUDED_KEYS = f"(SELECT DISTINCT name_key, funder_id FROM {S}funder_curated_names WHERE rule = 'excluded')"


def curations_on():
    """notebooks/funders/curations/rollout.json "funder_names": off (prod until FunderCurationsCheck runs clean), the three
    notebooks are byte-for-byte what they were before oxjob #3033 (docs/funding/FUNDER-CURATIONS-ROLLOUT.md)."""
    return json.loads((F / 'curations' / 'rollout.json').read_text())['funder_names'] is True


def name_table_cell(table, on, target=S + 'funder_resolver_name_table'):
    rows = values(('raw_key', 'country', 'funder_id'), [(r['raw_key'], r['country'], int(r['funder_id'])) for r in table])
    if not on:
        return ("-- funder_resolver_name_table: exact SQL mirror of notebooks/funders/resolver/funder_name_table.csv (v0.4, model-labelled, for review)\n"
                f"CREATE OR REPLACE TABLE {target} AS\n" + rows)
    return ("-- funder_resolver_name_table: exact SQL mirror of notebooks/funders/resolver/funder_name_table.csv (v0.4, model-labelled, for review),\n"
            "-- plus each funder's own alternate names (oxjob #3033, decided_by 'funder' or 'staff' in funder_curated_names), minus its excluded ones\n"
            f"CREATE OR REPLACE TABLE {target} AS\nWITH csv AS (\n" + rows
            + f"),\ncur AS (SELECT DISTINCT regexp_replace(raw_key, ' +', ' ') raw_key, '*' country, funder_id FROM {S}funder_curated_names WHERE rule = 'alternate')\n"
            f"SELECT t.* FROM (SELECT * FROM csv UNION SELECT * FROM cur) t\n"
            f"LEFT ANTI JOIN {EXCLUDED} x ON regexp_replace(x.raw_key, ' +', ' ') = t.raw_key AND x.funder_id = t.funder_id")


def own_names_cell(key, on, target=S + 'funder_resolver_own_names'):
    k = f"k AS (SELECT {key('nm')} name_key, lower(trim(nm)) raw_key, funder_id, is_display FROM d"
    k += (")\n" if not on else "\n-- oxjob #3033: a funder's own alternate names (Funder Curations), as listed names that are not its display name\n"
          f" UNION ALL SELECT name_key, raw_key, funder_id, false FROM {S}funder_curated_names WHERE rule = 'alternate')\n")
    return ("-- Every listed name of each funder (a merged record's names go to its survivor).\n"
            "-- Our records' names; funder_resolver_names adds ROR's names for each funder's own ROR record below (round 5).\n"
            f"CREATE OR REPLACE TABLE {target} AS\n"
            "WITH n AS (SELECT coalesce(merge_into_id,funder_id) funder_id, nm, (merge_into_id IS NULL AND nm=display_name) is_display FROM openalex.funders.funders\n"
            " LATERAL VIEW explode(array_union(array(display_name),coalesce(from_json(alternate_titles,'array<string>'),array()))) x AS nm),\n"
            "d AS (SELECT DISTINCT funder_id, nm, is_display FROM n WHERE nm IS NOT NULL AND trim(nm)<>''),\n"
            + k +
            f"SELECT k.name_key, k.raw_key, k.funder_id, max(k.is_display) is_display FROM k JOIN {S}funder_resolver_catalogue c ON c.funder_id=k.funder_id\n"
            "WHERE k.name_key<>'' GROUP BY 1,2,3")


def excluded_name_cells(names=S + 'funder_resolver_names', lookup=S + 'funder_resolver_lookup'):
    return ["-- oxjob #3033: a name a funder excluded leaves its names (from our records or ROR, never its display name) and today's lookup\n"
            f"MERGE INTO {names} t USING {EXCLUDED_KEYS} x ON t.name_key = x.name_key AND t.funder_id = x.funder_id AND NOT t.is_display\n"
            "WHEN MATCHED THEN DELETE",
            f"MERGE INTO {lookup} t USING {EXCLUDED_KEYS} x ON t.name_key = x.name_key AND t.funder_id = x.funder_id\n"
            "WHEN MATCHED THEN DELETE"]


def excluded_answer_cells(final=S + 'funder_mention_resolution', step=S + 'funder_resolver_step_'):
    cells = [c.replace(S + 'funder_resolver_step_', step) for c in step_tables((F / 'resolver' / 'funder_curations_names.sql').read_text(), CURATED)]
    return cells + ["-- oxjob #3033: a name the funder excluded never links it, whatever rule, table or model pick answered it\n"
                    f"MERGE INTO {final} t USING {step}fc_excluded_mentions s ON t.mention_id = s.mention_id\n"
                    "WHEN MATCHED THEN UPDATE SET t.funder_id = NULL, t.hold_reason = 'excluded_by_funder', t.resolution_path = 'excluded by the funder'"]


def format_number_cells(numbers=S + 'funder_mention_number_resolution', step=S + 'funder_resolver_step_'):
    cells = [c.replace(S + 'funder_resolver_step_', step) for c in step_tables((F / 'resolver' / 'funder_curations_numbers.sql').read_text(), CURATED)]
    return cells + ["-- oxjob #3033: a cross-listed number that fits one funder's own format on the record is that funder's\n"
                    f"MERGE INTO {numbers} t USING {step}fc_pattern_numbers s\n"
                    "ON t.mention_id = s.mention_id AND t.award_id = s.award_id\n"
                    "WHEN MATCHED THEN UPDATE SET t.kept = true, t.reason = 'fits the funder''s own format'"]


def number_hold_cells(numbers=S + 'funder_mention_number_resolution'):
    """The last word on a number (oxjob #2373): a number on notebooks/funders/number_holds.csv is held for its funder, whatever kept
    it. The list is numbers the grant registry stores under the wrong grant (oxjob #1765); its rows leave when the registry's keys
    are undone. An empty list changes nothing."""
    holds = [(int(r['funder_id']), r['number'], r['reason']) for r in csv.DictReader((F / 'number_holds.csv').open(newline='', encoding='utf-8'))]
    key = lambda c: f"regexp_replace(lower({c}), '[^a-z0-9]', '')"
    table = values(('funder_id', 'number', 'reason'), holds) if holds else "SELECT CAST(NULL AS BIGINT) funder_id, CAST(NULL AS STRING) number, CAST(NULL AS STRING) reason WHERE false"
    return [f"-- funder_number_holds: exact SQL mirror of notebooks/funders/number_holds.csv\nCREATE OR REPLACE TABLE {S}funder_number_holds AS\n{table}",
            "-- oxjob #2373: a number on the holds list is held for its funder, whatever kept it: the grant registry stores it under the\n"
            "-- wrong grant (oxjob #1765), so the Nightly would link the paper there. Matched on letters and digits only.\n"
            f"MERGE INTO {numbers} t USING (\n"
            f" SELECT r.mention_id, r.award_id, max(h.reason) reason FROM {numbers} r\n"
            f" JOIN {S}funder_number_holds h ON h.funder_id = r.funder_id AND {key('h.number')} = {key('r.award_id')}\n"
            " GROUP BY r.mention_id, r.award_id) s\n"
            "ON t.mention_id = s.mention_id AND t.award_id = s.award_id\n"
            "WHEN MATCHED AND t.kept THEN UPDATE SET t.kept = false, t.reason = s.reason"]


def curated_ddl_cells():
    return [f"-- oxjob #3033: written by the Funder Curations job; empty until its first run\nCREATE TABLE IF NOT EXISTS {S}{t} {ddl}"
            for t, ddl in CURATED_DDL.items()]
# the second pass (funder_resolver_loose.sql, v0.1-v0.5) reads the first pass's answers and writes the answer the readers read
LOOSE_INPUTS = {'funder_resolver_loose_names': S + 'funder_resolver_loose_names', 'funder_resolver_ror_loose': S + 'funder_resolver_ror_loose',
                'funder_resolver_name_table': S + 'funder_resolver_name_table', 'funder_resolver_lineage': S + 'funder_resolver_lineage',
                'ror_parent': S + 'funder_resolver_ror_parent', 'funder_programme_parents': S + 'funder_programme_parents',
                'funder_mention_resolution': S + 'funder_resolver_first_pass',
                'funder_loose_key': S + 'funder_loose_key',   # functions: the notebook names every object with its schema
                'funder_skeleton_key': S + 'funder_skeleton_key'}
# award provenances that come from papers or deposits, not from a funder's own records
DEPOSITED = "('crossref_work_funders','crossref_work.grants','crossref_work','europepmc_work_funders','datacite_work_funders','pubmed_work_funders')"
# a funder's own grant-DOI prefix: one funder owns every registry award DOI with it, and at least 200 (awards_api, 17 Nov 2026)
# The rest (purge step 5, matcher-legs 30 Nov 2026): each prefix that registers 20+ Crossref grant records whose deposited
# funder names the matcher answers with one funder, and whose Crossref member is that funder (10.67297: BOEM, not its parent
# department). Proposed, not yet reviewed by a person: matcher-legs-1130/review/grant_prefix_map_proposed.csv.
PREFIXES = ("('10.55776',4320321181),('10.35802',4320311904),('10.46540',4320322928),('10.46936',4320306084),('10.47379',4320321003),('10.54224',4320327239),('10.55762',4320308306),('10.61686',4320321800),"
            "('10.54499',4320334779),('10.67599',4320320883),('10.52926',4320334789),('10.52044',4320320338),('10.58275',4320306230),('10.53354',4320306095),('10.67297',4320333318),('10.61918',4320306231),('10.48105',4320306649),('10.37717',4320306183),('10.30852',4320308564),('10.52546',4320306232),('10.48050',4320308296),('10.68759',4320311581),('10.37807',4320306202),('10.55619',4320314164),('10.63055',4320306260),('10.47486',4320331131),('10.55247',4320308987),('10.56610',4320319964),('10.71342',4320325630),('10.57104',4320306237),('10.57196',4320318999)")


def step_tables(sql, renames=None):
    """The resolver's statements with every view built as a table and every input pointed at its table."""
    views = re.findall(r'CREATE OR REPLACE TEMP VIEW (\w+) AS', sql)
    names = {v: S + (v if v in OUTPUTS else 'funder_resolver_step_' + v) for v in views}
    names.update(INPUTS)
    names.update(renames or {})
    pat = re.compile(r'\b(' + '|'.join(sorted(names, key=len, reverse=True)) + r')\b')
    out = []
    for stmt in sql.split(';\n'):
        if 'CREATE OR REPLACE TEMP VIEW' not in stmt:
            continue
        body = '\n'.join(l for l in stmt.splitlines() if not l.strip().startswith('--'))
        out.append(pat.sub(lambda m: names[m.group(1)], body).replace('CREATE OR REPLACE TEMP VIEW', 'CREATE OR REPLACE TABLE').strip())
    assert len(out) == len(views)
    return out


def values(cols, rows):
    """A SELECT over a VALUES list. String columns travel hex-encoded (as the holds mirror does) and are decoded outside the
    list: Databricks evaluates no function inside an inline table."""
    lit = lambda v: str(int(v)) if isinstance(v, int) else "'%s'" % v.encode().hex()
    out = ', '.join(f"decode(unhex({c}),'UTF-8') {c}" if isinstance(rows[0][i], str) else c for i, c in enumerate(cols))
    return f"SELECT {out} FROM VALUES\n " + ',\n '.join('(' + ','.join(lit(v) for v in r) + ')' for r in rows) + f"\nAS t({', '.join(cols)})"


def second_pass_cells(key, on=False):
    """The second pass (oxjob #2373, name-matcher-mm 21 Nov and name-matcher-1123 23 Nov): its catalogue inputs, the ROR
    lineage, then funder_resolver_loose.sql step by step. It answers only what the first pass left open."""
    table = list(csv.DictReader((F / 'resolver' / 'funder_name_table.csv').open(newline='')))
    progs = list(csv.DictReader((F / 'resolver' / 'funder_programme_parents.csv').open(newline='')))
    lineage = step_tables((F / 'resolver' / 'funder_resolver_lineage.sql').read_text(), LOOSE_INPUTS)
    loose = step_tables((F / 'resolver' / 'funder_resolver_loose.sql').read_text(),
                        dict(LOOSE_INPUTS, funder_mention_resolution_loose=S + 'funder_resolver_rules'))
    return [
        f"CREATE OR REPLACE FUNCTION {S}funder_loose_key(name STRING) RETURNS STRING LANGUAGE PYTHON AS $$\n" + (F / 'resolver' / 'funder_name_key.py').read_text() + "\nreturn funder_loose_key(name)\n$$",
        f"CREATE OR REPLACE FUNCTION {S}funder_skeleton_key(name STRING) RETURNS STRING LANGUAGE PYTHON AS $$\n" + (F / 'resolver' / 'funder_name_key.py').read_text() + "\nreturn funder_skeleton_key(name)\n$$",
        "-- Every name of every funder, and of every ROR organisation, in loose-key form (v0.1).\n"
        f"CREATE OR REPLACE TABLE {S}funder_resolver_loose_names AS SELECT DISTINCT {S}funder_loose_key(raw_key) loose_key, funder_id FROM {S}funder_resolver_names",
        f"CREATE OR REPLACE TABLE {S}funder_resolver_ror_loose AS SELECT DISTINCT {S}funder_loose_key(raw_key) loose_key, ror_key FROM {S}funder_resolver_ror_names",
        name_table_cell(table, on),
        "-- funder_programme_parents: exact SQL mirror of notebooks/funders/resolver/funder_programme_parents.csv (v0.5)\n"
        f"CREATE OR REPLACE TABLE {S}funder_programme_parents AS\n" + values(('funder_id', 'parent_ror'), [(int(r['funder_id']), r['parent_ror']) for r in progs]),
        "-- ROR parent links: ROR's parent rows and its mirrored child rows (ROR lists some links on one side only).\n"
        f"CREATE OR REPLACE TABLE {S}funder_resolver_ror_parent AS\n"
        "SELECT DISTINCT lower(regexp_extract(r.id, '([0-9a-z]{9})$', 1)) child_rk, lower(regexp_extract(x.id, '([0-9a-z]{9})$', 1)) parent_rk\n"
        "FROM openalex.institutions.ror r LATERAL VIEW explode(r.relationships) t AS x WHERE x.type = 'parent'\nUNION\n"
        "SELECT DISTINCT lower(regexp_extract(x.id, '([0-9a-z]{9})$', 1)), lower(regexp_extract(r.id, '([0-9a-z]{9})$', 1))\n"
        "FROM openalex.institutions.ror r LATERAL VIEW explode(r.relationships) t AS x WHERE x.type = 'child'",
    ] + lineage + loose


def build(on=None):
    on = curations_on() if on is None else on
    key_py = (F / 'resolver' / 'funder_name_key.py').read_text()
    assert '$$' not in key_py
    fit = '\n'.join(l for l in (F / 'resolver' / 'award_fits_format.body.sql').read_text().splitlines() if not l.startswith('--')).strip()
    holds = list(csv.DictReader((F / 'name_match_holds.csv').open(newline='')))
    hold_values = ',\n '.join("('%s','%s')" % (h['name_key'].encode().hex(), h['reason']) for h in holds)
    key = lambda x: f"{S}funder_name_key({x})"
    # the first pass in two parts: names (to funder_resolver_first_pass), then, after the second pass, numbers (they read the
    # final answers). The split is at the first number step; nothing above it reads a number step's output.
    first = (F / 'resolver' / 'funder_resolver.sql').read_text()
    cut = first.index('CREATE OR REPLACE TEMP VIEW fr_record_funders AS')
    cut = first.rindex(';\n', 0, cut) + 2
    first_names, first_numbers = first[:cut], first[cut:]
    assert 'CREATE OR REPLACE TEMP VIEW funder_mention_resolution AS' in first_names and 'fr_record_funders' not in first_names
    cells = [
        "-- MAGIC %md\n-- MAGIC ### The shared funder name matcher (oxjob #2373, prototype)\n-- MAGIC\n"
        "-- MAGIC Written by `scripts/build_funder_resolver_notebook.py` from `notebooks/funders/resolver/`. Do not edit here.\n"
        "-- MAGIC Readers stage their mentions in `openalex.funders.funder_mentions` (one `source` each). This notebook writes the rules'\n"
        "-- MAGIC answers to `funder_resolver_rules`; `FunderMatcherNightly` then answers new names and writes each mention's final answer to\n"
        "-- MAGIC `funder_mention_resolution`; `FunderResolverNumbers` keeps the grant numbers. No Crossref funder ID is read.",
        "-- Funder families: a funder with its parents and children (oxjob #624's ancestor table) and records that share one ROR\n"
        "-- record. Piece 2's relations table replaces this.\n"
        f"CREATE OR REPLACE TABLE {S}funder_resolver_family AS\n"
        f"WITH live AS (SELECT funder_id, {RORK('ror_id')} rk FROM openalex.funders.funders WHERE merge_into_id IS NULL),\n"
        "e AS (SELECT fid a, anc b FROM openalex.transient.oxjob624_funder_anc WHERE fid<>anc\n"
        " UNION SELECT anc, fid FROM openalex.transient.oxjob624_funder_anc WHERE fid<>anc\n"
        " UNION SELECT x.funder_id, y.funder_id FROM live x JOIN live y ON x.rk=y.rk AND x.rk<>'' AND x.funder_id<>y.funder_id),\n"
        "l1 AS (SELECT f.funder_id, least(f.funder_id, coalesce(min(e.b), f.funder_id)) g FROM live f LEFT JOIN e ON e.a=f.funder_id GROUP BY f.funder_id),\n"
        "l2 AS (SELECT l.funder_id, least(l.g, coalesce(min(m.g), l.g)) g FROM l1 l LEFT JOIN e ON e.a=l.funder_id LEFT JOIN l1 m ON m.funder_id=e.b GROUP BY l.funder_id, l.g),\n"
        "l3 AS (SELECT l.funder_id, least(l.g, coalesce(min(m.g), l.g)) g FROM l2 l LEFT JOIN e ON e.a=l.funder_id LEFT JOIN l2 m ON m.funder_id=e.b GROUP BY l.funder_id, l.g),\n"
        "l4 AS (SELECT l.funder_id, least(l.g, coalesce(min(m.g), l.g)) g FROM l3 l LEFT JOIN e ON e.a=l.funder_id LEFT JOIN l3 m ON m.funder_id=e.b GROUP BY l.funder_id, l.g)\n"
        "SELECT funder_id, concat('G', g) family_id FROM l4",
        "-- Served, unmerged funders. A funder with no country of its own takes its ROR record's.\n"
        f"CREATE OR REPLACE TABLE {S}funder_resolver_catalogue AS\n"
        f"WITH ror AS (SELECT {RORK('id')} rk, max(locations[0].geonames_details.country_code) rc FROM openalex.institutions.ror GROUP BY 1)\n"
        f"SELECT f.funder_id, {key('f.display_name')} display_key, coalesce(nullif(trim(f.country_code),''), r.rc) country_code,\n"
        f" nullif({RORK('f.ror_id')},'') ror_key, g.family_id\n"
        "FROM openalex.funders.funders f JOIN openalex.funders.funders_api s ON s.id=f.funder_id\n"
        f"JOIN {S}funder_resolver_family g ON g.funder_id=f.funder_id LEFT JOIN ror r ON r.rk={RORK('f.ror_id')} AND r.rk<>''\n"
        "WHERE f.merge_into_id IS NULL",
        own_names_cell(key, on),
        f"CREATE OR REPLACE TABLE {S}funder_resolver_ror_names AS\n"
        f"WITH n AS (SELECT DISTINCT trim(e.value) nm, {RORK('x.id')} ror_key, x.locations[0].geonames_details.country_code country_code\n"
        " FROM openalex.institutions.ror x LATERAL VIEW explode(x.names) a AS e WHERE trim(e.value)<>'')\n"
        f"SELECT {key('nm')} name_key, lower(nm) raw_key, ror_key, max(country_code) country_code FROM n GROUP BY 1,2,3 HAVING name_key<>''",
        "-- ROR's renames: a record's successor, from either side (ROR lists some on one side only).\n"
        f"CREATE OR REPLACE TABLE {S}funder_resolver_ror_renames AS\n"
        "SELECT DISTINCT lower(regexp_extract(r.id, '([0-9a-z]{9})$', 1)) old_rk, lower(regexp_extract(x.id, '([0-9a-z]{9})$', 1)) new_rk\n"
        "FROM openalex.institutions.ror r LATERAL VIEW explode(r.relationships) t AS x WHERE x.type = 'successor'\nUNION\n"
        "SELECT DISTINCT lower(regexp_extract(x.id, '([0-9a-z]{9})$', 1)), lower(regexp_extract(r.id, '([0-9a-z]{9})$', 1))\n"
        "FROM openalex.institutions.ror r LATERAL VIEW explode(r.relationships) t AS x WHERE x.type = 'predecessor'",
    ] + step_tables((F / 'resolver' / 'funder_resolver_names_ror.sql').read_text(),
                    {'funder_resolver_names': S + 'funder_resolver_names', 'funder_resolver_own_names': S + 'funder_resolver_own_names',
                     'ror_renames': S + 'funder_resolver_ror_renames'}) + [
        "-- funder_resolver_holds: exact SQL mirror of notebooks/funders/name_match_holds.csv, in key form\n"
        f"CREATE OR REPLACE TABLE {S}funder_resolver_holds AS\n"
        f"SELECT {key('cast(unhex(k) AS STRING)')} name_key, min(reason) reason FROM VALUES\n {hold_values}\n h(k,reason) GROUP BY 1",
        f"CREATE OR REPLACE TABLE {S}funder_grant_doi_prefixes AS SELECT * FROM VALUES {PREFIXES} g(prefix,funder_id)",
        "-- Today's signed name lookup, bound to the live catalogue as the readers bind it.\n"
        f"CREATE OR REPLACE TABLE {S}funder_resolver_lookup AS\n"
        f"SELECT rule, name_key raw_key, {key('name_key')} name_key, funder_id FROM openalex.funders.funder_name_lookup\n"
        "WHERE catalogue_signature = (SELECT concat(count(*), char(58), cast(sum(cast(xxhash64(funder_id,display_name,alternate_titles,ror_id,doi,crossref_id,merge_into_id) AS DECIMAL(38,0))) AS STRING)) FROM openalex.funders.funders)",
        f"SELECT assert_true(count(*)>0,'Funder resolver: the signed name lookup does not match the live catalogue') FROM {S}funder_resolver_lookup",
    ] + (excluded_name_cells() if on else []) + [
        "-- Numbers in funders' own records, keyed as the Nightly keys them.\n"
        f"CREATE OR REPLACE TABLE {S}funder_registry_keys AS\n"
        "SELECT DISTINCT funder_id, openalex.awards.award_norm_key(funder_id, funder_award_id, 'registry') award_key\n"
        f"FROM openalex.awards.awards_api WHERE provenance NOT IN {DEPOSITED} AND funder_award_id IS NOT NULL AND funder_id IS NOT NULL",
        "-- What each funder's own numbers look like (name-matcher-2, 19 Nov 2026), for the cross-listed-number rule. Its numbers:\n"
        "-- those a Crossref deposit lists under it alone (its written name has one owner in the signed lookup and is not a reviewed\n"
        "-- hold), and those in its own records. Shapes: 'L' every digit written 9, letters kept; 'G' letters written A too; 'T' all.\n"
        f"CREATE OR REPLACE TABLE {S}funder_number_shapes AS\n"
        "WITH dep AS (SELECT lower(lm.native_id) record_id, lower(trim(f.name)) k, upper(trim(aid)) num FROM openalex.works.locations_mapped lm\n"
        " LATERAL VIEW explode(lm.funders) e AS f LATERAL VIEW explode(f.awards) a AS aid\n"
        " WHERE lm.provenance='crossref' AND openalex.common.is_usable_award_id(aid)),\n"
        f"one AS (SELECT l.raw_key, max(l.funder_id) funder_id FROM {S}funder_resolver_lookup l LEFT ANTI JOIN {S}funder_resolver_holds h ON h.name_key=l.name_key\n"
        " GROUP BY l.raw_key HAVING count(DISTINCT l.funder_id)=1),\n"
        "named AS (SELECT d.record_id, d.k, d.num, o.funder_id FROM dep d LEFT JOIN one o ON o.raw_key=d.k),\n"
        "rec AS (SELECT record_id, num, count(DISTINCT coalesce(CAST(funder_id AS STRING), k)) listers, max(funder_id) funder_id, count_if(funder_id IS NULL) unresolved\n"
        " FROM named GROUP BY record_id, num),\n"
        "nums AS (SELECT funder_id, num FROM rec WHERE listers=1 AND unresolved=0\n"
        " UNION SELECT funder_id, upper(trim(funder_award_id)) FROM openalex.awards.awards_api\n"
        f" WHERE provenance NOT IN {DEPOSITED} AND funder_award_id IS NOT NULL AND funder_id IS NOT NULL AND openalex.common.is_usable_award_id(funder_award_id)),\n"
        "d AS (SELECT DISTINCT funder_id, num, translate(num, '0123456789', '9999999999') l FROM nums),\n"
        "s AS (SELECT funder_id, 'L' kind, l shape, count(*) n FROM d GROUP BY funder_id, l\n"
        " UNION ALL SELECT funder_id, 'G', translate(l, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'AAAAAAAAAAAAAAAAAAAAAAAAAA'), count(*) FROM d\n"
        " GROUP BY funder_id, translate(l, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'AAAAAAAAAAAAAAAAAAAAAAAAAA'))\n"
        "SELECT funder_id, kind, shape, n, rank() OVER (PARTITION BY funder_id, kind ORDER BY n DESC) rk FROM s\n"
        "UNION ALL SELECT funder_id, 'T', '', count(*), 1 FROM d GROUP BY funder_id",
        "-- The countries of the authors' institutions, for the papers that have a staged mention.\n"
        f"CREATE OR REPLACE TABLE {S}funder_mention_author_countries AS\n"
        "SELECT DISTINCT w.work_id, c country_code FROM openalex.works.work_authorships w\n"
        "LATERAL VIEW explode(flatten(transform(w.authorships, a -> coalesce(a.countries, array())))) x AS c\n"
        f"WHERE c IS NOT NULL AND w.work_id IN (SELECT DISTINCT work_id FROM {S}funder_mentions)",
    ] + step_tables(first_names, {'funder_mention_resolution': S + 'funder_resolver_first_pass'}) + [
        f"SELECT assert_true(count(*)=count(DISTINCT mention_id),'Funder resolver: more than one first-pass answer for a mention') FROM {S}funder_resolver_first_pass",
    ] + second_pass_cells(key, on) + [
        f"SELECT assert_true(count(*)=count(DISTINCT mention_id),'Funder resolver: more than one answer for a mention') FROM {S}funder_resolver_rules",
        f"SELECT assert_true((SELECT count(*) FROM {S}funder_resolver_rules)=(SELECT count(*) FROM {S}funder_resolver_first_pass),"
        "'Funder resolver: the second pass lost or added a mention') ",
        f"SELECT source, coalesce(resolution_path,'unresolved') resolution_path, coalesce(hold_reason,'-') hold_reason, count(*) mentions\nFROM {S}funder_resolver_rules GROUP BY 1,2,3 ORDER BY 1, mentions DESC",
    ]
    numbers = [
        "-- MAGIC %md\n-- MAGIC ### Grant numbers on the final answers (oxjob #2373, prototype)\n-- MAGIC\n"
        "-- MAGIC Written by `scripts/build_funder_resolver_notebook.py`. Runs after `FunderMatcherNightly`, which writes each mention's\n"
        "-- MAGIC final answer: the first pass's number steps read it, so a name the matcher answers keeps its numbers behind the same\n"
        "-- MAGIC guards (#1303's links-only rule is gone).",
        # the final answers must be tonight's, for tonight's mentions: a matcher run that failed before writing them leaves
        # last night's table, and the numbers would follow the wrong answers. A failure here leaves last night's numbers in place.
        f"SELECT assert_true((SELECT count(*) FROM {S}funder_mention_resolution)=(SELECT count(DISTINCT mention_id) FROM {S}funder_mention_resolution)"
        f" AND (SELECT count(*) FROM {S}funder_mention_resolution)=(SELECT count(*) FROM {S}funder_resolver_rules)"
        f" AND NOT EXISTS (SELECT 1 FROM {S}funder_resolver_rules r LEFT ANTI JOIN {S}funder_mention_resolution f ON f.mention_id = r.mention_id),"
        "'Funder resolver numbers: the final answers are not this run (FunderMatcherNightly did not write them)')",
    ] + (excluded_answer_cells() if on else []) + step_tables(first_numbers, {'funder_mention_resolution': S + 'funder_mention_resolution'}) + (
        format_number_cells() if on else []) + number_hold_cells() + [
        f"SELECT source, coalesce(resolution_path,'unresolved') resolution_path, coalesce(hold_reason,'-') hold_reason, count(*) mentions\nFROM {S}funder_mention_resolution GROUP BY 1,2,3 ORDER BY 1, mentions DESC",
    ]
    # the key functions the stage notebooks call (and the number steps' format check), before anything else runs: on a first
    # night none exists in prod, and the stages run before FunderResolver
    functions = [
        "-- MAGIC %md\n-- MAGIC ### The funder matcher's SQL functions (oxjob #2373, prototype)\n-- MAGIC\n"
        "-- MAGIC Written by `scripts/build_funder_resolver_notebook.py` from `notebooks/funders/resolver/`. The first task of the job:\n"
        "-- MAGIC the stage notebooks key names with these, and the number steps check formats with the last.",
        f"CREATE OR REPLACE FUNCTION {S}funder_name_key(name STRING) RETURNS STRING LANGUAGE PYTHON AS $$\n{key_py}\nreturn funder_name_key(name)\n$$",
        f"CREATE OR REPLACE FUNCTION {S}funder_leaf_key(name STRING) RETURNS STRING LANGUAGE PYTHON AS $$\n{key_py}\nreturn funder_leaf_key(name)\n$$",
        # the name a stage notebook stores: as printed, without a Crossref registry DOI (registry-identity, 9 Dec 2026)
        f"CREATE OR REPLACE FUNCTION {S}funder_printed_name(name STRING) RETURNS STRING LANGUAGE PYTHON AS $$\n{key_py}\nreturn funder_printed_name(name)\n$$",
        f"CREATE OR REPLACE FUNCTION openalex.awards.award_fits_format(funder_id BIGINT, award_id STRING) RETURNS BOOLEAN RETURN\n{fit}",
        f"SELECT assert_true({S}funder_name_key('The National Natural Science Foundation of China') = 'national natural science foundation of china', 'funder_name_key')",
        f"SELECT assert_true({S}funder_printed_name('MCIN/AEI/10.13039/501100011033') = 'MCIN/AEI', 'funder_printed_name')",
        # both stages create these too; made here first, so the two parallel stage tasks never race to create them on night 1
        f"CREATE TABLE IF NOT EXISTS {S}funder_mentions (mention_id STRING, source STRING, record_id STRING, work_id BIGINT,\n"
        " funder_name STRING, name_key STRING, leaf_key STRING, deposit_ror STRING, forward BOOLEAN) USING delta PARTITIONED BY (source)",
        f"CREATE TABLE IF NOT EXISTS {S}funder_mention_numbers (mention_id STRING, source STRING, award_id STRING) USING delta PARTITIONED BY (source)",
    ] + (curated_ddl_cells() if on else [])
    nb = lambda cs: '-- Databricks notebook source\n' + '\n\n-- COMMAND ----------\n\n'.join(cs) + '\n'
    return nb(cells), nb(numbers), nb(functions)


def check_notebook():
    """FunderCurationsCheck.sql (oxjob #3033): every statement the switch adds, run on copies (fcheck_*) of tonight's resolver
    tables, so the switch can go on only after this has run clean on a warehouse. It changes no table the job or the readers
    read; it creates the two curated tables if they don't exist (the Funder Curations job writes them)."""
    key = lambda x: f"{S}funder_name_key({x})"
    table = list(csv.DictReader((F / 'resolver' / 'funder_name_table.csv').open(newline='')))
    c = lambda name: S + 'fcheck_' + name
    copies = [('resolver_names', 'funder_resolver_names'), ('resolver_lookup', 'funder_resolver_lookup'),
              ('mention_resolution', 'funder_mention_resolution'), ('mention_number_resolution', 'funder_mention_number_resolution')]
    cells = [
        "-- MAGIC %md\n-- MAGIC ### Funder curations: check run (oxjob #3033)\n-- MAGIC\n"
        "-- MAGIC Written by `scripts/build_funder_resolver_notebook.py`. Runs the statements `rollout.json` \"funder_names\" adds to the\n"
        "-- MAGIC Funder Names job, on copies of tonight's tables (`openalex.funders.fcheck_*`), and says what they would change. Run it on\n"
        "-- MAGIC the job's warehouse after a Funder Names night; switch on only when every cell ran. Nothing reads the copies.",
    ] + curated_ddl_cells() + [
        f"CREATE OR REPLACE TABLE {c(n)} AS SELECT * FROM {S}{src}" for n, src in copies
    ] + [own_names_cell(key, True, c('own_names')), name_table_cell(table, True, c('name_table'))] + excluded_name_cells(
        c('resolver_names'), c('resolver_lookup')) + excluded_answer_cells(c('mention_resolution'), c('step_')) + format_number_cells(
        c('mention_number_resolution'), c('step_')) + [
        "-- What the switch would change tonight (0 everywhere until funders curate)\n"
        f"SELECT 'own names' what, (SELECT count(*) FROM {c('own_names')}) - (SELECT count(*) FROM {S}funder_resolver_own_names) delta\n"
        f"UNION ALL SELECT 'name table', (SELECT count(*) FROM {c('name_table')}) - (SELECT count(*) FROM {S}funder_resolver_name_table)\n"
        f"UNION ALL SELECT 'names', (SELECT count(*) FROM {c('resolver_names')}) - (SELECT count(*) FROM {S}funder_resolver_names)\n"
        f"UNION ALL SELECT 'lookup', (SELECT count(*) FROM {c('resolver_lookup')}) - (SELECT count(*) FROM {S}funder_resolver_lookup)\n"
        f"UNION ALL SELECT 'answers excluded', (SELECT count(*) FROM {c('mention_resolution')} WHERE hold_reason = 'excluded_by_funder')\n"
        f"UNION ALL SELECT 'numbers kept by a format', (SELECT count(*) FROM {c('mention_number_resolution')} WHERE reason = 'fits the funder''s own format')",
    ]
    return '-- Databricks notebook source\n' + '\n\n-- COMMAND ----------\n\n'.join(cells) + '\n'


if __name__ == '__main__':
    texts = dict(zip((OUT, OUT_NUM, OUT_FN), build()))
    texts[OUT_CHECK] = check_notebook()
    if '--check' in sys.argv:
        for out, text in texts.items():
            assert out.exists() and out.read_text() == text, f'{out.relative_to(ROOT)} is stale: run scripts/build_funder_resolver_notebook.py'
        print('PASS: FunderResolver.sql, FunderResolverNumbers.sql and FunderResolverFunctions.sql match the resolver files')
    else:
        for out, text in texts.items():
            out.write_text(text)
            print('wrote', out.relative_to(ROOT), len(text.splitlines()), 'lines')
