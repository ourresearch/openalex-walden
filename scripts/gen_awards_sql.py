#!/usr/bin/env python3
"""Generate notebooks/awards/CreateOrUpdateAwards.sql, the one Awards job notebook (pipeline piece 1).

Edit only the inputs, then rerun this script and commit all three:
  notebooks/awards/sources.csv            one row per source, in run order:
      source         the provenance written to raw; also the prefix of the source's CTEs
      priority       raw priority, unchanged from the source's old notebook
      funder_ids     every funder the mapping may emit, F-prefixed, joined with |
      s3_path        a prefix ending in / (the newest *.parquet under it is read) or one .parquet object, or for a frozen row
                     one JSON-lines object (.jsonl), read as JSON
      fetch_cadence  weekly | monthly | manual (a prefix) | frozen (one saved object that never changes)
      row_floor_pct  skip the source when the file maps to fewer rows than this percent of raw's slice (98 = default)
  notebooks/awards/sources/<source>.sql  the mapping: comment lines, then WITH ... awards_transformed AS (...),
      reading <source>_input. It ends at the closing parenthesis of awards_transformed.

One pass for every source, so the run grows by a branch per source, not by statements per source:
pin each source's object (a frozen row names it; a prefix row's newest *.parquet) and the raw version once; map every source into one candidate view and compare it
null-safely with its raw slice; one guard query gives every source its result row (row floor, duplicate keys,
invalid rows, no object, and for a prefix row the content gate); one MERGE, with no DELETE branch, writes the new and changed
rows of the sources that pass.
The candidate view and its guard are cut into chunks of CHUNK sources in csv order (measured 11-02: a 128-source guard
took 196 s, a 273-source one over 600 s), so the notebook grows by two cells per CHUNK sources.
A skipped source writes nothing, so raw keeps serving its rows, and fails the run at the end, naming it and why, after the others
are written.
The content gate holds a damaged new file: on the rows it shares with raw, a field's fill drops more than GATE_FILL_PTS points, or
the lead's family name or the institution changes on more than GATE_CHANGE_PCT% of them; or awards move funder on more than
GATE_CHANGE_PCT% of raw's rows; or fewer of raw's rows than the row floor are in the file (its award ids changed).
It applies to every row that is not frozen: those read the newest object of a prefix, which no one has looked at; a frozen row
reads an object someone named. A prefix row whose newest object is already loaded reads it again and writes nothing, however old it is.
To hold a source on purpose, make its row frozen at its last good object; to accept a held object, freeze the row at that object
for one run, then point it back at the prefix. A mapping change that moves a prefix source past the gate ships the same way.

Usage: python3 scripts/gen_awards_sql.py           rewrite the notebook
       python3 scripts/gen_awards_sql.py --check   exit 1 if the committed notebook differs from the render (CI)
"""
import argparse
import csv
import re
import sys
from pathlib import Path

AWARDS = Path(__file__).resolve().parents[1] / 'notebooks/awards'
COLUMNS = ['source', 'priority', 'funder_ids', 's3_path', 'fetch_cadence', 'row_floor_pct']
PREFIX = 's3://openalex-ingest/awards/'
WORDS = 'zero one two three four five six seven eight nine ten eleven twelve'.split()
CHUNK = 100   # sources per candidate view and guard: one plan over hundreds of branches grows faster than linearly
# The content gate (pipeline piece 7's fixed floor): one rule for every source that reads the newest object of a prefix.
GATE_FILL_PTS = 5     # a field's fill on the rows the file shares with raw may drop at most this many points
GATE_CHANGE_PCT = 2   # leads, institutions or funders may change on at most this share of rows
# (name, filled test on a row alias x): a field is filled when it holds a non-blank value.
GATE_FIELDS = [
    ('title', "nullif(trim({x}.display_name), '') IS NOT NULL"),
    ('description', "nullif(trim({x}.description), '') IS NOT NULL"),
    ('amount', "{x}.amount IS NOT NULL"),
    ('currency', "nullif(trim({x}.currency), '') IS NOT NULL"),
    ('funding_type', "nullif(trim({x}.funding_type), '') IS NOT NULL"),
    ('scheme', "nullif(trim({x}.funder_scheme), '') IS NOT NULL"),
    ('start_date', "{x}.start_date IS NOT NULL"),
    ('end_date', "{x}.end_date IS NOT NULL"),
    ('start_year', "{x}.start_year IS NOT NULL"),
    ('end_year', "{x}.end_year IS NOT NULL"),
    ('lead', "nullif(trim({x}.lead_investigator.family_name), '') IS NOT NULL"),
    ('lead_given_name', "nullif(trim({x}.lead_investigator.given_name), '') IS NOT NULL"),
    ('lead_orcid', "nullif(trim({x}.lead_investigator.orcid), '') IS NOT NULL"),
    ('institution', "nullif(trim({x}.lead_investigator.affiliation.name), '') IS NOT NULL"),
    ('institution_country', "nullif(trim({x}.lead_investigator.affiliation.country), '') IS NOT NULL"),
    ('institution_ids', "coalesce(size({x}.lead_investigator.affiliation.ids) > 0, false)"),
    ('co_lead', "nullif(trim({x}.co_lead_investigator.family_name), '') IS NOT NULL"),
    ('investigators', "coalesce(size({x}.investigators) > 0, false)"),
    ('landing_page_url', "nullif(trim({x}.landing_page_url), '') IS NOT NULL"),
    ('doi', "nullif(trim({x}.doi), '') IS NOT NULL"),
]

HEADER = """-- Databricks notebook source
-- GENERATED by scripts/gen_awards_sql.py from sources.csv and sources/<source>.sql. DO NOT EDIT BY HAND.
-- Each source reads its latest production object.
-- Job base_parameters create raw_table/stage widgets; named markers bind them here.
-- Only the paired production and review shadow targets are allowed.
SELECT CASE WHEN (:stage = 'prod' AND :raw_table = 'openalex.awards.openalex_awards_raw')
 OR (:stage = 'dev' AND :raw_table = 'openalex_dev.rohan_lab.gr1009_review_shadow_raw')
 THEN 'target accepted' ELSE raise_error('Awards: stage and raw_table must match an allowed production or review shadow pair') END;

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE awards_target STRING DEFAULT :raw_table;

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE awards_version BIGINT;

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE awards_sql STRING;

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE awards_timestamp TIMESTAMP DEFAULT current_timestamp();

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE awards_objects MAP<STRING, STRING>;

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE awards_results ARRAY<STRUCT<source: STRING, object: STRING, baseline_version: BIGINT,
 rows_in: BIGINT, rows_prev: BIGINT, new: BIGINT, changed: BIGINT, unchanged: BIGINT, retained: BIGINT,
 duplicate_keys: BIGINT, invalid_rows: BIGINT, state: STRING, reason: STRING>> DEFAULT array();

-- COMMAND ----------

DECLARE OR REPLACE VARIABLE awards_to_merge ARRAY<STRING>;

-- COMMAND ----------

-- The sources, from sources.csv (ord is run order; chunk is ord's block of CHUNK sources).
CREATE OR REPLACE TEMP VIEW awards_sources AS SELECT * FROM VALUES
{source_rows}
AS t(ord, source, source_priority, row_floor_pct, funder_ids, fetch_cadence, chunk);

-- COMMAND ----------

-- Each source's object, fixed for the run. A frozen row names its object. A prefix row pins its newest *.parquet:
-- max modification time, then path, so exactly one file even on a timestamp tie.
SET VAR awards_objects = (SELECT map_from_entries(collect_list(struct(source, object))) FROM (
{object_rows}
));

-- COMMAND ----------

-- One baseline for every source: raw pinned at its current version, only the sources' (provenance, priority) slices.
SET VAR awards_version = (SELECT max(version) FROM (DESCRIBE HISTORY IDENTIFIER(:raw_table)));

-- COMMAND ----------

SET VAR awards_sql = 'CREATE OR REPLACE TEMP VIEW awards_baseline AS SELECT b.* FROM ' || session.awards_target || ' VERSION AS OF ' || CAST(session.awards_version AS STRING) || ' b LEFT SEMI JOIN awards_sources s ON b.provenance = s.source AND b.priority = s.source_priority';

-- COMMAND ----------

EXECUTE IMMEDIATE awards_sql;

-- COMMAND ----------

"""

BRANCH = """-- {source}: priority {priority}, {cadence} fetch cadence (descriptive).
SELECT '{source}' AS _source, * FROM (
WITH {source}_input AS (
    SELECT * EXCEPT (_file_path) FROM (SELECT *, _metadata.file_path AS _file_path FROM read_files('{read_path}', format => '{file_format}'))
    WHERE _file_path = try_element_at(session.awards_objects, '{source}')
),
{mapping_rest},
incoming AS (
    SELECT CAST(id AS bigint) AS id,
        CAST(display_name AS string) AS display_name,
        CAST(description AS string) AS description,
        CAST(funder_id AS bigint) AS funder_id,
        CAST(funder_award_id AS string) AS funder_award_id,
        CAST(amount AS double) AS amount,
        CAST(currency AS string) AS currency,
        CAST(funder AS struct<id:string,display_name:string,ror_id:string,doi:string>) AS funder,
        CAST(funding_type AS string) AS funding_type,
        CAST(funder_scheme AS string) AS funder_scheme,
        CAST(provenance AS string) AS provenance,
        CAST(start_date AS date) AS start_date,
        CAST(end_date AS date) AS end_date,
        CAST(start_year AS bigint) AS start_year,
        CAST(end_year AS bigint) AS end_year,
        CAST(lead_investigator AS struct<given_name:string,family_name:string,orcid:string,role_start:date,affiliation:struct<name:string,country:string,ids:array<struct<id:string,type:string,asserted_by:string>>>>) AS lead_investigator,
        CAST(co_lead_investigator AS struct<given_name:string,family_name:string,orcid:string,role_start:date,affiliation:struct<name:string,country:string,ids:array<struct<id:string,type:string,asserted_by:string>>>>) AS co_lead_investigator,
        CAST(investigators AS array<struct<given_name:string,family_name:string,orcid:string,role_start:date,affiliation:struct<name:string,country:string,ids:array<struct<id:string,type:string,asserted_by:string>>>>>) AS investigators,
        CAST(landing_page_url AS string) AS landing_page_url,
        CAST(doi AS string) AS doi,
        CAST(works_api_url AS string) AS works_api_url,
        CAST(created_date AS timestamp) AS created_date,
        CAST(updated_date AS timestamp) AS updated_date,
        {priority} AS priority
    FROM awards_transformed
)
SELECT * FROM incoming)"""

OBJECT = ("SELECT '{source}' AS source, max_by(_metadata.file_path, struct(_metadata.file_modification_time, _metadata.file_path)) AS object\n"
          " FROM read_files('{read_path}', format => 'parquet')")

CHUNK_VIEW = """-- Chunk {chunk} of {chunks}: sources {first} to {last} in sources.csv order. Each source's candidate rows: its mapping over
-- its pinned object, cast to the raw contract, compared with its slice.
CREATE OR REPLACE TEMP VIEW awards_candidate_{chunk} AS
WITH awards_incoming AS (
{branches}
),
baseline AS (
    SELECT b.* FROM awards_baseline b LEFT SEMI JOIN awards_sources s ON s.source = b.provenance AND s.chunk = {chunk}
),
-- Compare trailing-space-normalized payload only; never normalize emitted baseline values.
-- Existing funder structs are frozen independently of other payload changes.
compared AS (
    SELECT i.*, struct(b.*) AS baseline_row,
        b.funder_id IS NOT NULL AS _exists,
        (i.id <=> b.id)
        AND (rtrim(i.display_name) <=> rtrim(b.display_name))
        AND (rtrim(i.description) <=> rtrim(b.description))
        AND (i.funder_id <=> b.funder_id)
        AND (rtrim(i.funder_award_id) <=> rtrim(b.funder_award_id))
        AND (i.amount <=> b.amount)
        AND (rtrim(i.currency) <=> rtrim(b.currency))
        AND (rtrim(i.funding_type) <=> rtrim(b.funding_type))
        AND (rtrim(i.funder_scheme) <=> rtrim(b.funder_scheme))
        AND (rtrim(i.provenance) <=> rtrim(b.provenance))
        AND (i.start_date <=> b.start_date)
        AND (i.end_date <=> b.end_date)
        AND (i.start_year <=> b.start_year)
        AND (i.end_year <=> b.end_year)
        AND (IF(i.lead_investigator IS NULL, NULL, named_struct('given_name', rtrim(i.lead_investigator.given_name), 'family_name', rtrim(i.lead_investigator.family_name), 'orcid', rtrim(i.lead_investigator.orcid), 'role_start', i.lead_investigator.role_start, 'affiliation', IF(i.lead_investigator.affiliation IS NULL, NULL, named_struct('name', rtrim(i.lead_investigator.affiliation.name), 'country', rtrim(i.lead_investigator.affiliation.country), 'ids', transform(i.lead_investigator.affiliation.ids, x2 -> IF(x2 IS NULL, NULL, named_struct('id', rtrim(x2.id), 'type', rtrim(x2.type), 'asserted_by', rtrim(x2.asserted_by)))))))) <=> IF(b.lead_investigator IS NULL, NULL, named_struct('given_name', rtrim(b.lead_investigator.given_name), 'family_name', rtrim(b.lead_investigator.family_name), 'orcid', rtrim(b.lead_investigator.orcid), 'role_start', b.lead_investigator.role_start, 'affiliation', IF(b.lead_investigator.affiliation IS NULL, NULL, named_struct('name', rtrim(b.lead_investigator.affiliation.name), 'country', rtrim(b.lead_investigator.affiliation.country), 'ids', transform(b.lead_investigator.affiliation.ids, x2 -> IF(x2 IS NULL, NULL, named_struct('id', rtrim(x2.id), 'type', rtrim(x2.type), 'asserted_by', rtrim(x2.asserted_by)))))))))
        AND (IF(i.co_lead_investigator IS NULL, NULL, named_struct('given_name', rtrim(i.co_lead_investigator.given_name), 'family_name', rtrim(i.co_lead_investigator.family_name), 'orcid', rtrim(i.co_lead_investigator.orcid), 'role_start', i.co_lead_investigator.role_start, 'affiliation', IF(i.co_lead_investigator.affiliation IS NULL, NULL, named_struct('name', rtrim(i.co_lead_investigator.affiliation.name), 'country', rtrim(i.co_lead_investigator.affiliation.country), 'ids', transform(i.co_lead_investigator.affiliation.ids, x2 -> IF(x2 IS NULL, NULL, named_struct('id', rtrim(x2.id), 'type', rtrim(x2.type), 'asserted_by', rtrim(x2.asserted_by)))))))) <=> IF(b.co_lead_investigator IS NULL, NULL, named_struct('given_name', rtrim(b.co_lead_investigator.given_name), 'family_name', rtrim(b.co_lead_investigator.family_name), 'orcid', rtrim(b.co_lead_investigator.orcid), 'role_start', b.co_lead_investigator.role_start, 'affiliation', IF(b.co_lead_investigator.affiliation IS NULL, NULL, named_struct('name', rtrim(b.co_lead_investigator.affiliation.name), 'country', rtrim(b.co_lead_investigator.affiliation.country), 'ids', transform(b.co_lead_investigator.affiliation.ids, x2 -> IF(x2 IS NULL, NULL, named_struct('id', rtrim(x2.id), 'type', rtrim(x2.type), 'asserted_by', rtrim(x2.asserted_by)))))))))
        AND (transform(i.investigators, x0 -> IF(x0 IS NULL, NULL, named_struct('given_name', rtrim(x0.given_name), 'family_name', rtrim(x0.family_name), 'orcid', rtrim(x0.orcid), 'role_start', x0.role_start, 'affiliation', IF(x0.affiliation IS NULL, NULL, named_struct('name', rtrim(x0.affiliation.name), 'country', rtrim(x0.affiliation.country), 'ids', transform(x0.affiliation.ids, x3 -> IF(x3 IS NULL, NULL, named_struct('id', rtrim(x3.id), 'type', rtrim(x3.type), 'asserted_by', rtrim(x3.asserted_by))))))))) <=> transform(b.investigators, x0 -> IF(x0 IS NULL, NULL, named_struct('given_name', rtrim(x0.given_name), 'family_name', rtrim(x0.family_name), 'orcid', rtrim(x0.orcid), 'role_start', x0.role_start, 'affiliation', IF(x0.affiliation IS NULL, NULL, named_struct('name', rtrim(x0.affiliation.name), 'country', rtrim(x0.affiliation.country), 'ids', transform(x0.affiliation.ids, x3 -> IF(x3 IS NULL, NULL, named_struct('id', rtrim(x3.id), 'type', rtrim(x3.type), 'asserted_by', rtrim(x3.asserted_by))))))))))
        AND (rtrim(i.landing_page_url) <=> rtrim(b.landing_page_url))
        AND (rtrim(i.doi) <=> rtrim(b.doi))
        AND (rtrim(i.works_api_url) <=> rtrim(b.works_api_url))
        AND (i.priority <=> b.priority) AS _unchanged,
{gate_row} AS _gate
    FROM awards_incoming i LEFT JOIN baseline b
      ON b.provenance = i._source AND b.priority = i.priority
     AND i.funder_id <=> b.funder_id
     AND lower(i.funder_award_id) <=> lower(b.funder_award_id)
)
SELECT
    _source,
    CASE WHEN _exists AND _unchanged THEN baseline_row.id ELSE id END AS id,
    CASE WHEN _exists AND _unchanged THEN baseline_row.display_name ELSE display_name END AS display_name,
    CASE WHEN _exists AND _unchanged THEN baseline_row.description ELSE description END AS description,
    CASE WHEN _exists AND _unchanged THEN baseline_row.funder_id ELSE funder_id END AS funder_id,
    CASE WHEN _exists AND _unchanged THEN baseline_row.funder_award_id ELSE funder_award_id END AS funder_award_id,
    CASE WHEN _exists AND _unchanged THEN baseline_row.amount ELSE amount END AS amount,
    CASE WHEN _exists AND _unchanged THEN baseline_row.currency ELSE currency END AS currency,
    CASE WHEN _exists THEN baseline_row.funder ELSE funder END AS funder,
    CASE WHEN _exists AND _unchanged THEN baseline_row.funding_type ELSE funding_type END AS funding_type,
    CASE WHEN _exists AND _unchanged THEN baseline_row.funder_scheme ELSE funder_scheme END AS funder_scheme,
    CASE WHEN _exists AND _unchanged THEN baseline_row.provenance ELSE provenance END AS provenance,
    CASE WHEN _exists AND _unchanged THEN baseline_row.start_date ELSE start_date END AS start_date,
    CASE WHEN _exists AND _unchanged THEN baseline_row.end_date ELSE end_date END AS end_date,
    CASE WHEN _exists AND _unchanged THEN baseline_row.start_year ELSE start_year END AS start_year,
    CASE WHEN _exists AND _unchanged THEN baseline_row.end_year ELSE end_year END AS end_year,
    CASE WHEN _exists AND _unchanged THEN baseline_row.lead_investigator ELSE lead_investigator END AS lead_investigator,
    CASE WHEN _exists AND _unchanged THEN baseline_row.co_lead_investigator ELSE co_lead_investigator END AS co_lead_investigator,
    CASE WHEN _exists AND _unchanged THEN baseline_row.investigators ELSE investigators END AS investigators,
    CASE WHEN _exists AND _unchanged THEN baseline_row.landing_page_url ELSE landing_page_url END AS landing_page_url,
    CASE WHEN _exists AND _unchanged THEN baseline_row.doi ELSE doi END AS doi,
    CASE WHEN _exists AND _unchanged THEN baseline_row.works_api_url ELSE works_api_url END AS works_api_url,
    CASE WHEN _exists THEN baseline_row.created_date ELSE created_date END AS created_date,
    CASE WHEN _exists AND _unchanged THEN baseline_row.updated_date ELSE updated_date END AS updated_date,
    CASE WHEN _exists AND _unchanged THEN baseline_row.priority ELSE priority END AS priority,
    CASE WHEN NOT _exists THEN 'new' WHEN _unchanged THEN 'unchanged' ELSE 'changed' END AS _change,
    _gate
FROM compared;

-- COMMAND ----------

-- Chunk {chunk}: guard metrics in one pass over its candidate (grouped once by key), appended to the result rows and
-- frozen before MERGE (views themselves are lazy).
SET VAR awards_results = concat(session.awards_results, (
WITH s AS (SELECT * FROM awards_sources WHERE chunk = {chunk}),
bl AS (SELECT b.* FROM awards_baseline b LEFT SEMI JOIN s ON s.source = b.provenance),
k AS (
 SELECT _source, funder_id, lower(funder_award_id) award_key, count(*) n,
 count_if(_change = 'new') new, count_if(_change = 'changed') changed, count_if(_change = 'unchanged') unchanged,
 count_if(funder_id IS NULL OR funder_award_id IS NULL OR trim(funder_award_id) = ''
 OR NOT (provenance <=> _source) OR NOT (priority <=> s.source_priority) OR NOT array_contains(s.funder_ids, funder_id)) invalid_rows,
 {gate_k}
 FROM awards_candidate_{chunk} JOIN s ON s.source = _source GROUP BY _source, funder_id, lower(funder_award_id)
),
c AS (SELECT _source, sum(n) rows_in, sum(new) new, sum(changed) changed, sum(unchanged) unchanged,
 sum(invalid_rows) invalid_rows, count_if(n > 1) dup_in,
 {gate_c} FROM k GROUP BY _source),
prev AS (SELECT provenance, count(*) rows_prev FROM bl GROUP BY provenance),
gone AS (SELECT b.provenance, b.funder_id, lower(b.funder_award_id) award_key FROM bl b LEFT ANTI JOIN k
 ON k._source = b.provenance AND b.funder_id = k.funder_id AND lower(b.funder_award_id) = k.award_key),
retained AS (SELECT provenance, count(*) retained FROM gone GROUP BY provenance),
-- a funder change: a key gone from the file whose award id the file now has under another funder
moved AS (SELECT g.provenance, count(DISTINCT g.funder_id, g.award_key) moved FROM gone g
 JOIN k ON k._source = g.provenance AND k.award_key = g.award_key AND k.new > 0 GROUP BY g.provenance),
dup_prev AS (SELECT provenance, count(*) n FROM (SELECT provenance, funder_id, lower(funder_award_id) FROM bl GROUP BY ALL HAVING count(*) > 1) GROUP BY provenance),
m AS (
 SELECT s.ord, s.source, try_element_at(session.awards_objects, s.source) object, s.row_floor_pct, s.fetch_cadence <> 'frozen' gated,
 coalesce(c.rows_in, 0) rows_in, coalesce(p.rows_prev, 0) rows_prev, coalesce(c.new, 0) new, coalesce(c.changed, 0) changed,
 coalesce(c.unchanged, 0) unchanged, coalesce(r.retained, 0) retained, coalesce(c.dup_in, 0) + coalesce(dp.n, 0) duplicate_keys,
 coalesce(c.invalid_rows, 0) invalid_rows, coalesce(c.changed, 0) + coalesce(c.unchanged, 0) matched, coalesce(mv.moved, 0) moved,
 {gate_m}
 FROM s LEFT JOIN c ON c._source = s.source LEFT JOIN prev p ON p.provenance = s.source
 LEFT JOIN retained r ON r.provenance = s.source LEFT JOIN dup_prev dp ON dp.provenance = s.source
 LEFT JOIN moved mv ON mv.provenance = s.source
),
-- The content gate, for a source that reads the newest object of its prefix (not frozen) and has rows in raw: the file is
-- held when a field's fill on the rows it shares with raw drops more than {fill_pts} points, or when leads or institutions
-- change on more than {change_pct}% of them, or awards move funder on more than {change_pct}% of raw's rows.
g AS (
 SELECT m.*, concat_ws('; ',
{gate_reasons}) gate_reason
 FROM m
),
v AS (
 SELECT g.*, concat_ws('; ',
 IF(rows_in * 100 < rows_prev * row_floor_pct, format_string('%d rows < %d%% of %d', rows_in, row_floor_pct, rows_prev), NULL),
 IF(duplicate_keys > 0, format_string('%d duplicate keys', duplicate_keys), NULL),
 IF(invalid_rows > 0, format_string('%d invalid rows', invalid_rows), NULL),
 IF(object IS NULL, 'no object', NULL),
 nullif(gate_reason, '')) reason
 FROM g
)
SELECT transform(array_sort(collect_list(named_struct('ord', ord, 'r', named_struct('source', source, 'object', object, 'baseline_version', session.awards_version,
 'rows_in', rows_in, 'rows_prev', rows_prev, 'new', new, 'changed', changed, 'unchanged', unchanged,
 'retained', retained, 'duplicate_keys', duplicate_keys, 'invalid_rows', invalid_rows,
 'state', CASE WHEN rows_in * 100 < rows_prev * row_floor_pct OR duplicate_keys > 0 OR invalid_rows > 0 OR object IS NULL OR gate_reason <> '' THEN 'skipped' ELSE 'written' END,
 'reason', nullif(reason, ''))))), x -> x.r)
FROM v));

-- COMMAND ----------

"""

FOOTER = """-- The sources that pass and have a new or changed row. A skipped source contributes nothing: no DELETE branch, no absent-row UNION.
SET VAR awards_to_merge = (SELECT collect_list(r.source) FROM (SELECT explode(session.awards_results) AS r) WHERE r.state = 'written' AND r.new + r.changed > 0);

-- COMMAND ----------

-- Result rows, one per source (pre-write metrics remain frozen).
SELECT to_json(r) AS result FROM (SELECT posexplode(session.awards_results) AS (pos, r)) ORDER BY pos;

-- COMMAND ----------

-- Fail closed on target drift between guard and write. One writer per slice is still required.
SELECT CASE WHEN (SELECT max(version) FROM (DESCRIBE HISTORY IDENTIFIER(:raw_table))) = session.awards_version
 THEN 'baseline current' ELSE raise_error('Awards target advanced during validation; rerun') END;

-- COMMAND ----------

-- Write, one MERGE statement for every source. Unchanged rows are left out of the source: they already match raw.
MERGE INTO IDENTIFIER(session.awards_target) t
USING (SELECT * FROM ({candidates}) WHERE array_contains(session.awards_to_merge, _source) AND _change <> 'unchanged') c
ON t.provenance = c._source AND t.priority = c.priority
 AND t.funder_id = c.funder_id AND lower(t.funder_award_id) = lower(c.funder_award_id)
WHEN MATCHED AND c._change = 'changed' THEN UPDATE SET
 id = c.id,
 display_name = c.display_name,
 description = c.description,
 funder_id = c.funder_id,
 funder_award_id = c.funder_award_id,
 amount = c.amount,
 currency = c.currency,
 funder = t.funder,
 funding_type = c.funding_type,
 funder_scheme = c.funder_scheme,
 provenance = c.provenance,
 start_date = c.start_date,
 end_date = c.end_date,
 start_year = c.start_year,
 end_year = c.end_year,
 lead_investigator = c.lead_investigator,
 co_lead_investigator = c.co_lead_investigator,
 investigators = c.investigators,
 landing_page_url = c.landing_page_url,
 doi = c.doi,
 works_api_url = c.works_api_url,
 created_date = t.created_date,
 updated_date = c.updated_date,
 priority = c.priority
WHEN NOT MATCHED THEN INSERT (id, display_name, description, funder_id, funder_award_id, amount, currency, funder, funding_type, funder_scheme, provenance, start_date, end_date, start_year, end_year, lead_investigator, co_lead_investigator, investigators, landing_page_url, doi, works_api_url, created_date, updated_date, priority)
VALUES (c.id, c.display_name, c.description, c.funder_id, c.funder_award_id, c.amount, c.currency, c.funder, c.funding_type, c.funder_scheme, c.provenance, c.start_date, c.end_date, c.start_year, c.end_year, c.lead_investigator, c.co_lead_investigator, c.investigators, c.landing_page_url, c.doi, c.works_api_url, c.created_date, c.updated_date, c.priority);

-- COMMAND ----------

SELECT CASE WHEN exists(session.awards_results, r -> r.state = 'skipped')
 THEN raise_error('Skipped sources: ' || concat_ws(', ', transform(filter(session.awards_results, r -> r.state = 'skipped'), r -> r.source || ' (' || r.reason || ')')))
 ELSE 'All {count} sources written' END AS result;
"""


def gate_sql():
    """The content gate's SQL pieces for CHUNK_VIEW: per matched row an array (lead changed, institution changed, then per field
    1 when raw has it and the file does not, -1 the other way round); its sums per key and per source; the reasons."""
    filled = lambda f, x: f.format(x=x)
    # a lead changes when the family name differs: given names churn with titles and middle names (Wellcome, July to
    # November: 374 of 430 differing leads kept the family name, "Dr" -> "Prof"); a blanked given name is a fill drop
    lead = ("(nullif(trim(i.lead_investigator.family_name), '') IS NOT NULL AND nullif(trim(b.lead_investigator.family_name), '') IS NOT NULL\n"
            "         AND NOT (rtrim(i.lead_investigator.family_name) <=> rtrim(b.lead_investigator.family_name)))")
    inst = ("(nullif(trim(i.lead_investigator.affiliation.name), '') IS NOT NULL AND nullif(trim(b.lead_investigator.affiliation.name), '') IS NOT NULL\n"
            "         AND NOT (rtrim(i.lead_investigator.affiliation.name) <=> rtrim(b.lead_investigator.affiliation.name)))")
    cells = [f'CAST({lead} AS INT)', f'CAST({inst} AS INT)'] + [
        f"CAST({filled(f, 'b')} AS INT) - CAST({filled(f, 'i')} AS INT)" for _, f in GATE_FIELDS]
    row = ('        CASE WHEN b.funder_id IS NULL THEN NULL ELSE array(\n' + ',\n'.join('         ' + c for c in cells) + ') END')
    names = ['lead_changed', 'institution_changed'] + [f'lost_{n}' for n, _ in GATE_FIELDS]
    pct, pts, live = GATE_CHANGE_PCT, GATE_FILL_PTS, 'gated AND rows_prev > 0'
    reasons = [f" IF({live} AND lead_changed * 100 > matched * {pct}, format_string('leads changed on %.1f%% of rows', 100 * try_divide(lead_changed, matched)), NULL)",
               f" IF({live} AND institution_changed * 100 > matched * {pct}, format_string('institutions changed on %.1f%% of rows', 100 * try_divide(institution_changed, matched)), NULL)",
               f" IF({live} AND moved * 100 > rows_prev * {pct}, format_string('funder changed on %.1f%% of rows', 100 * try_divide(moved, rows_prev)), NULL)",
               # keys changed: the row floor counts rows, so a file whose award ids changed format passes it with every row new
               f" IF({live} AND matched * 100 < rows_prev * row_floor_pct, format_string('only %d of %d rows in raw are in the file', matched, rows_prev), NULL)"]
    reasons += [f" IF({live} AND lost_{n} * 100 > matched * {pts}, format_string('{n} fill -%.1f points', 100 * try_divide(lost_{n}, matched)), NULL)"
                for n, _ in GATE_FIELDS]
    return dict(gate_row=row,
                gate_k=', '.join(f'sum(_gate[{j}]) {n}' for j, n in enumerate(names)),
                gate_c=', '.join(f'sum({n}) {n}' for n in names),
                gate_m=', '.join(f'coalesce(c.{n}, 0) {n}' for n in names),
                gate_reasons=',\n'.join(reasons), fill_pts=pts, change_pct=pct)


def fail(msg):
    raise SystemExit(f'gen_awards_sql: {msg}')


def load(awards=AWARDS):
    """sources.csv rows, checked, each with its mapping text."""
    with open(awards / 'sources.csv', newline='') as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != COLUMNS:
            fail(f'sources.csv header must be {",".join(COLUMNS)}')
        rows = list(reader)
    seen = set()
    for n, r in enumerate(rows, start=2):
        where = f'sources.csv line {n}'
        if None in r or any(v is None or v != v.strip() for v in r.values()):
            fail(f'{where}: wrong field count or stray spaces')
        s = r['source']
        if not re.fullmatch(r'[a-z][a-z0-9_]*', s) or s in seen:
            fail(f'{where}: source {s!r} must be a new lower_snake name')
        seen.add(s)
        if not re.fullmatch(r'[1-9][0-9]*', r['priority']):
            fail(f'{where}: priority must be a positive integer')
        ids = r['funder_ids'].split('|')
        if not all(re.fullmatch(r'F[1-9][0-9]*', i) for i in ids) or len(set(ids)) != len(ids):
            fail(f'{where}: funder_ids must be distinct F<digits> joined with |')
        path, cadence = r['s3_path'], r['fetch_cadence']
        if not path.startswith(PREFIX) or not re.fullmatch(r'[A-Za-z0-9_./:-]+', path):
            fail(f'{where}: s3_path must be under {PREFIX}')
        if cadence in ('weekly', 'monthly') and not path.endswith('/'):
            fail(f'{where}: a {cadence} source reads a prefix (ends with /)')
        if cadence == 'manual' and not path.endswith('/'):
            fail(f'{where}: a manual source reads a prefix (ends with /); a named object is frozen')
        if cadence == 'frozen' and not path.endswith(('.parquet', '.jsonl')):
            fail(f'{where}: a frozen source reads one .parquet or .jsonl object')
        if cadence != 'frozen' and path.endswith('.jsonl'):
            fail(f'{where}: only a frozen row reads a .jsonl object (a prefix reads its newest *.parquet)')
        if cadence not in ('weekly', 'monthly', 'manual', 'frozen') or not path.endswith(('/', '.parquet', '.jsonl')):
            fail(f'{where}: fetch_cadence or s3_path not recognised')
        if not re.fullmatch(r'[1-9][0-9]?|100', r['row_floor_pct']):
            fail(f'{where}: row_floor_pct must be 1-100')
        mapping_file = awards / 'sources' / f'{s}.sql'
        if not mapping_file.exists():
            fail(f'{where}: missing sources/{s}.sql')
        mapping = mapping_file.read_text().rstrip('\n')
        code = [l for l in mapping.splitlines() if not l.lstrip().startswith('--')]
        if any(';' in l for l in code) or '{{' in mapping:
            fail(f'sources/{s}.sql: no semicolons or {{{{ }}}} placeholders outside comment lines')
        if f'{s}_input' not in mapping or 'awards_transformed AS (' not in mapping or not mapping.endswith(')'):
            fail(f'sources/{s}.sql: must read {s}_input and end with the awards_transformed CTE')
        if not code or not re.match(r'WITH\s', code[0] + ' ') or re.search(rf'\b{s}_input\s+AS\s*\(', mapping, re.I):
            fail(f'sources/{s}.sql: must start with WITH (after comment lines) and must not define {s}_input itself')
        r['mapping'] = mapping
    extra = {p.stem for p in (awards / 'sources').glob('*.sql')} - seen
    if extra:
        fail(f'sources/ has mappings with no sources.csv row: {sorted(extra)}')
    return rows


def read_path(r):
    return r['s3_path'] + '*.parquet' if r['s3_path'].endswith('/') else r['s3_path']


def file_format(r):
    return 'json' if r['s3_path'].endswith('.jsonl') else 'parquet'


def branch(r):
    """The source's comment lines, then its mapping spliced after its pinned input CTE."""
    lines = r['mapping'].splitlines()
    k = next(i for i, l in enumerate(lines) if not l.lstrip().startswith('--'))
    comments, code = lines[:k], '\n'.join(lines[k:])
    rest = re.sub(r'^WITH\s+', '', code, count=1)
    body = BRANCH.format(source=r['source'], priority=r['priority'], cadence=r['fetch_cadence'],
                         read_path=read_path(r), file_format=file_format(r), mapping_rest=rest)
    return '\n'.join(comments + [body]) if comments else body


def render(rows):
    source_rows = ',\n'.join(
        f" ({n}, '{r['source']}', {r['priority']}, {r['row_floor_pct']}, "
        f"array({', '.join(i[1:] + 'L' for i in r['funder_ids'].split('|'))}), '{r['fetch_cadence']}', {(n - 1) // CHUNK + 1})"
        for n, r in enumerate(rows, start=1))
    frozen = [r for r in rows if r['fetch_cadence'] == 'frozen']
    named = ['SELECT * FROM VALUES\n' + ',\n'.join(f" ('{r['source']}', '{r['s3_path']}')" for r in frozen)
             + '\nAS t(source, object)'] if frozen else []
    object_rows = '\nUNION ALL\n'.join(named + [OBJECT.format(source=r['source'], read_path=read_path(r))
                                                 for r in rows if r['fetch_cadence'] != 'frozen'])
    n = len(rows)
    chunks = (n + CHUNK - 1) // CHUNK
    gate = gate_sql()
    views = [CHUNK_VIEW.format(chunk=c, chunks=chunks, first=(c - 1) * CHUNK + 1, last=min(c * CHUNK, n),
                               branches='\nUNION ALL\n'.join(branch(r) for r in rows[(c - 1) * CHUNK:c * CHUNK]), **gate)
             for c in range(1, chunks + 1)]
    candidates = ' UNION ALL '.join(f'SELECT * FROM awards_candidate_{c}' for c in range(1, chunks + 1))
    return (HEADER.format(source_rows=source_rows, object_rows=object_rows) + ''.join(views)
            + FOOTER.replace('{candidates}', candidates).replace('{count}', WORDS[n] if n < len(WORDS) else str(n)))


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument('--check', action='store_true', help='exit 1 if the committed notebook is stale')
    args = ap.parse_args()
    rows = load()
    text = render(rows)
    target = AWARDS / 'CreateOrUpdateAwards.sql'
    if args.check:
        if target.read_text() != text:
            sys.exit('CreateOrUpdateAwards.sql is stale or hand-edited: run python3 scripts/gen_awards_sql.py and commit it')
        print(f'CreateOrUpdateAwards.sql is current ({len(rows)} sources)')
        return
    target.write_text(text)
    print(f'wrote {target.relative_to(AWARDS.parents[1])} ({len(rows)} sources)')


if __name__ == '__main__':
    main()
