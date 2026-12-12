"""SQL for the registry numbers found in papers (oxjob #3258), built from registry_patterns.

Tables, all in one schema (default `openalex.clinical_trials`):

- `registry_number_candidates`: every token CAPTURE found in a text source (title, abstract, full text), with its
  character offset, the text's length, 120 characters on each side taken from the text itself, and the CAPTURE
  fingerprint it was found with. Internal only: it holds pieces of papers' text and is never served. A rule change
  re-reads it; a CAPTURE change needs a rescan (the notebook refuses an incremental run on stale candidates).
- `work_registry_mention_sources`: one row per (found_in, work_id, registry, registration_number, rule): the number
  canonical, the rule that read it and its fingerprint, how many times the source names it and where (relative
  position in the text: a number only in a full text's last part is likely in its references), and the first date
  this pipeline saw it. Partitioned by `found_in`; each source replaces only its own partition.
- `work_registry_mentions`: what other lanes read. One row per (work_id, registry, registration_number), with
  `found_in` (every source that names it), `rules`, and `crossref_types` (Crossref's preResults / results /
  postResults hint, if any). Built from approved (found_in, rule) pairs only: a pair is approved when its
  independently judged sample passed the bar (approved_rules.json, with the rule's fingerprint; a changed rule
  drops out until judged again). A mention says the paper names the number; it is not a link type (#3259 types
  links).
"""

import json
import os

import registry_patterns as rp

SCHEMA = "openalex.clinical_trials"

FOUND_IN = ("pubmed_databank", "crossref_clinical_trial_number", "europepmc", "title", "abstract", "fulltext")

# Sources staged for measuring recall only, never in work_registry_mentions: Europe PMC's text-mined numbers (their
# terms aren't stated; oxjob #3258 README).
MEASURE_ONLY = {"europepmc"}

# Europe PMC's weekly text-mined accession files (https://ftp.ebi.ac.uk/pub/databases/pmc/TextMinedTerms/), copied
# to a volume as nct_<YYYY-MM-DD>.csv and eudract_<YYYY-MM-DD>.csv (columns: the number, PMCID, EXTID, SOURCE).
EUROPEPMC_FILES = {"nct": "nct_*.csv", "eudract": "eudract_*.csv"}
EUROPEPMC_DIR = "/Volumes/openalex/oxjobs/data/clinical-trials-registry-numbers-in-papers/europepmc"

APPROVED_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "approved_rules.json")

CONTEXT_KEEP = 120  # characters kept on each side of a candidate


def approved():
    """{"<found_in>/<rule>": {"fp": ..., ...}} from the judged samples (missing file: nothing approved)."""
    if not os.path.exists(APPROVED_FILE):
        return {}
    return json.load(open(APPROVED_FILE))["approved"]


def ddl(schema=SCHEMA):
    return [
        f"CREATE SCHEMA IF NOT EXISTS {schema}",
        f"""CREATE TABLE IF NOT EXISTS {schema}.registry_number_candidates (
  work_id BIGINT, found_in STRING, idx INT, token STRING, char_offset INT, text_length INT, left_ctx STRING,
  right_ctx STRING, capture_fp STRING, scanned_at TIMESTAMP)
USING delta CLUSTER BY (found_in, work_id)""",
        f"""CREATE TABLE IF NOT EXISTS {schema}.work_registry_mention_sources (
  work_id BIGINT, registry STRING, registration_number STRING, found_in STRING, rule STRING, rule_fp STRING,
  record_id STRING, raw STRING, hint STRING, occurrences INT, min_rel_pos DOUBLE, max_rel_pos DOUBLE,
  pattern_version STRING, first_seen_date DATE, updated_at TIMESTAMP)
USING delta PARTITIONED BY (found_in)""",
        f"""CREATE TABLE IF NOT EXISTS {schema}.work_registry_mentions (
  work_id BIGINT, registry STRING, registration_number STRING, found_in ARRAY<STRING>, rules ARRAY<STRING>,
  crossref_types ARRAY<STRING>, first_seen_date DATE, updated_at TIMESTAMP)
USING delta""",
        f"""CREATE TABLE IF NOT EXISTS {schema}.registry_mention_watermarks (
  found_in STRING, done_through TIMESTAMP, run_started TIMESTAMP, rows_scanned BIGINT, candidates BIGINT)
USING delta""",
    ]


def _hint_case(expr, mapping):
    whens = " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in sorted(mapping.items()) if v)
    return f"CASE {expr} {whens} END"


def _tokens(raw):
    """Tokens of a structured value: every CAPTURE match, or the whole value when nothing matches (a bare number).
    shortcut: a value mixing a prefixed and a bare number (NCT01131676; 04353156) keeps only the prefixed one."""
    caps = f"regexp_extract_all({raw}, {rp.CAPTURE_SQL}, 0)"
    return f"explode(CASE WHEN size({caps}) > 0 THEN {caps} ELSE array(trim({raw})) END)"


def _stage_insert(schema, found_in, body):
    """Replace one source's partition: one row per (work, number, rule), keeping first_seen_date for numbers seen
    before. `body` yields work_id, registry, registration_number, rule, record_id, raw, hint, rel_pos."""
    return f"""INSERT INTO {schema}.work_registry_mention_sources REPLACE WHERE found_in = '{found_in}'
WITH new AS (
{body}
), one AS (
  SELECT work_id, registry, registration_number, rule, min(struct(record_id, raw)) ev, count(*) occurrences,
    min(rel_pos) min_rel_pos, max(rel_pos) max_rel_pos,
    nullif(concat_ws(',', array_sort(collect_set(hint))), '') hint
  FROM new WHERE work_id IS NOT NULL AND registry IS NOT NULL
  GROUP BY work_id, registry, registration_number, rule
), seen AS (
  SELECT work_id, registry, registration_number, min(first_seen_date) first_seen_date
  FROM {schema}.work_registry_mention_sources WHERE found_in = '{found_in}'
  GROUP BY work_id, registry, registration_number
)
SELECT o.work_id, o.registry, o.registration_number, '{found_in}' found_in, o.rule, {rp.rule_fp_sql("o.rule")} rule_fp,
  o.ev.record_id record_id, o.ev.raw raw, o.hint, CAST(o.occurrences AS INT) occurrences, o.min_rel_pos,
  o.max_rel_pos, '{rp.PATTERN_VERSION}' pattern_version, coalesce(s.first_seen_date, current_date()) first_seen_date,
  current_timestamp() updated_at
FROM one o LEFT JOIN seen s USING (work_id, registry, registration_number)"""


def _classified(src):
    """Classify `token` (with kind, hint, left_ctx, right_ctx columns) from the relation `src`, into `cls`."""
    cls0 = rp.classify_sql("tok_clean", "kind", "hint", "left_ctx", "right_ctx")
    return f"""  SELECT *, {rp.finish_sql("cls0", "token")} cls
  FROM (SELECT *, {cls0} cls0 FROM (SELECT *, {rp.clean_sql("token")} tok_clean FROM {src}))"""


def _structured(src_id, hint_col):
    """The rows a structured source stages, keyed on the work of `src_id` (classified relation `keyed`)."""
    return f"""  SELECT work_id, cls.registry, cls.registration_number, cls.rule rule, {src_id} record_id, raw,
    {hint_col} hint, CAST(NULL AS DOUBLE) rel_pos
  FROM keyed"""


def stage_pubmed(schema=SCHEMA):
    """PubMed's DataBankList on each record's latest version, keyed on the work its PMID belongs to."""
    banks = ", ".join(f"'{b}'" for b in sorted(rp.PUBMED_DATABANKS))
    body = f"""  WITH latest AS (
    SELECT CAST(MedlineCitation.PMID._VALUE AS STRING) pmid, MedlineCitation.Article.DataBankList.DataBank banks
    FROM openalex.pubmed.pubmed_items WHERE MedlineCitation.PMID._VALUE IS NOT NULL
    QUALIFY row_number() OVER (PARTITION BY MedlineCitation.PMID._VALUE ORDER BY ingested_at DESC) = 1
  ), acc AS (
    SELECT l.pmid, b.DataBankName bank, lower(trim(b.DataBankName)) bank_key, a raw
    FROM latest l LATERAL VIEW explode(l.banks) e AS b LATERAL VIEW explode(b.AccessionNumberList.AccessionNumber) x AS a
    WHERE lower(trim(b.DataBankName)) IN ({banks}) AND trim(coalesce(a, '')) <> ''
  ), tok AS (
    SELECT pmid, bank, raw, {_tokens("raw")} AS token, 'structured' kind,
      {_hint_case("bank_key", rp.PUBMED_DATABANKS)} hint, '' left_ctx, '' right_ctx
    FROM acc
  ), classified AS (
{_classified("tok")}
  ), keyed AS (
    SELECT c.*, lm.work_id FROM classified c
    JOIN openalex.works.locations_mapped lm ON lm.provenance = 'pubmed' AND lm.native_id = c.pmid
    WHERE c.cls IS NOT NULL
  )
{_structured("pmid", "bank")}"""
    return _stage_insert(schema, "pubmed_databank", body)


def stage_crossref(schema=SCHEMA):
    """Crossref's clinical-trial-number on each DOI's latest deposit, keyed on the work its DOI belongs to. The latest
    deposit is chosen before its trial numbers are read, so numbers a later deposit removed drop out."""
    body = f"""  WITH dois AS (
    SELECT DISTINCT lower(native_id) doi FROM openalex.crossref.crossref_exploded WHERE size(`clinical-trial-number`) > 0
  ), latest AS (
    SELECT lower(x.native_id) doi, x.`clinical-trial-number` ctn
    FROM openalex.crossref.crossref_exploded x JOIN dois d ON lower(x.native_id) = d.doi
    QUALIFY row_number() OVER (PARTITION BY lower(x.native_id) ORDER BY x.ingested_at DESC, x.indexed_date DESC) = 1
  ), acc AS (
    SELECT l.doi, regexp_replace(lower(trim(t.registry)), {rp.sql_str("^https?://(dx\\.)?doi\\.org/")}, '') reg,
      t.type typ, t.`clinical-trial-number` raw
    FROM latest l LATERAL VIEW explode(l.ctn) e AS t WHERE trim(coalesce(t.`clinical-trial-number`, '')) <> ''
  ), tok AS (
    SELECT doi, typ, raw, {_tokens("raw")} AS token, 'structured' kind,
      {_hint_case("reg", rp.CROSSREF_REGISTRIES)} hint, '' left_ctx, '' right_ctx
    FROM acc
  ), classified AS (
{_classified("tok")}
  ), keyed AS (
    SELECT c.*, lm.work_id FROM classified c
    JOIN openalex.works.locations_mapped lm ON lm.provenance = 'crossref' AND lower(lm.native_id) = c.doi
    WHERE c.cls IS NOT NULL
  )
{_structured("doi", "typ")}"""
    return _stage_insert(schema, "crossref_clinical_trial_number", body)


def stage_europepmc(schema=SCHEMA, folder=EUROPEPMC_DIR):
    """Europe PMC's text-mined NCT and EudraCT numbers on PubMed records (SOURCE MED; ~98% of its rows), keyed on the
    work the PMID belongs to. The newest file of each kind wins (names end in an ISO date). Measure-only."""
    parts = []
    for col, pattern in sorted(EUROPEPMC_FILES.items()):
        parts.append(f"""    SELECT `{col}` raw, '{col}' hint, EXTID pmid
    FROM read_files('{folder}/{pattern}', format => 'csv', header => true)
    WHERE SOURCE = 'MED'
    QUALIFY dense_rank() OVER (ORDER BY _metadata.file_name DESC) = 1""")
    union = "\n    UNION ALL\n".join(parts)
    body = f"""  WITH acc AS (
{union}
  ), tok AS (
    SELECT pmid, raw, hint, {_tokens("raw")} AS token, 'structured' kind, '' left_ctx, '' right_ctx FROM acc
  ), classified AS (
{_classified("tok")}
  ), keyed AS (
    SELECT c.*, lm.work_id FROM classified c
    JOIN openalex.works.locations_mapped lm ON lm.provenance = 'pubmed' AND lm.native_id = c.pmid
    WHERE c.cls IS NOT NULL
  )
{_structured("pmid", "hint")}"""
    return _stage_insert(schema, "europepmc", body)


def scan_text(src_sql, replace_where=None, schema=SCHEMA):
    """Write CAPTURE's tokens from the (work_id, found_in, text) rows of `src_sql` into the candidates table.

    split() and regexp_extract_all() walk the same matches, so a text is the pieces seg0, tok0, seg1, ..., segN. The
    pieces become rows (tokens at odd positions); a token's offset is the summed lengths of the pieces before it, and
    its context joins the trimmed pieces around it (a bounded window, so a list of numbers keeps the registry name
    before it). Rows and windows on purpose: lambdas over a text's arrays (`transform(sequence(..), i -> segs[i])`)
    ran a full scan of titles and abstracts past 20 minutes on one task, where v2's posexplode took 2.5 minutes.
    replace_where: the candidates this scan replaces (a whole source for a backfill); None appends (the incremental
    scan deletes its window's candidates first).
    """
    head = (f"INSERT INTO {schema}.registry_number_candidates REPLACE WHERE {replace_where}" if replace_where
            else f"INSERT INTO {schema}.registry_number_candidates")
    k = CONTEXT_KEEP
    w = 2 * (k // 6 + 4)   # pieces to look across: every token is 5+ characters and has 1+ before it
    win = "PARTITION BY work_id, found_in ORDER BY pos"
    return f"""{head}
WITH t AS ({src_sql}),
m AS (SELECT work_id, found_in, text, regexp_extract_all(text, {rp.CAPTURE_SQL}, 0) toks FROM t WHERE text IS NOT NULL),
h AS (SELECT work_id, found_in, length(text) text_length, toks, split(text, {rp.CAPTURE_SQL}, -1) segs
  FROM m WHERE size(toks) > 0),
pc AS (SELECT work_id, found_in, text_length, pos, piece
  FROM h LATERAL VIEW posexplode(flatten(zip_with(segs, toks, (s, x) -> array(s, x)))) e AS pos, piece),
q AS (SELECT work_id, found_in, text_length, pos, CASE WHEN pos % 2 = 1 THEN piece END token, length(piece) len,
    right(piece, {k}) pl, left(piece, {k}) pr
  FROM pc WHERE piece IS NOT NULL),
c AS (SELECT work_id, found_in, text_length, pos, token,
    coalesce(sum(len) OVER ({win} ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) char_offset,
    right(array_join(collect_list(pl) OVER ({win} ROWS BETWEEN {w} PRECEDING AND 1 PRECEDING), ''), {k}) left_ctx,
    left(array_join(collect_list(pr) OVER ({win} ROWS BETWEEN 1 FOLLOWING AND {w} FOLLOWING), ''), {k}) right_ctx
  FROM q)
SELECT work_id, found_in, CAST((pos - 1) DIV 2 AS INT) idx, token, CAST(char_offset AS INT) char_offset, text_length,
  left_ctx, right_ctx, '{rp.CAPTURE_FP}' capture_fp, current_timestamp() scanned_at
FROM c WHERE token IS NOT NULL"""


def titles_abstracts_sql(where="true"):
    """Titles and abstracts of works as served (openalex_works), one row per (work, field)."""
    return f"""SELECT id work_id, 'title' found_in, title text FROM openalex.works.openalex_works WHERE {where}
  UNION ALL
  SELECT id work_id, 'abstract' found_in, abstract text FROM openalex.works.openalex_works WHERE {where}"""


def fulltext_sql(where="true"):
    """Our full text (work_fulltext: GROBID and JATS text, one row per work)."""
    return f"SELECT work_id, 'fulltext' found_in, fulltext text FROM openalex.works.work_fulltext WHERE {where}"


# Text scans: key -> (the found_in values it writes, its source, the source's table, id and change-time columns).
TEXT_SCANS = {
    "title_abstract": (("title", "abstract"), titles_abstracts_sql, "openalex.works.openalex_works", "id", "updated_date"),
    "fulltext": (("fulltext",), fulltext_sql, "openalex.works.work_fulltext", "work_id", "updated_at"),
}
# Incremental windows reach this far back before the watermark, so rows committed late with an earlier change time
# are still read; rescans replace by work, so the overlap costs only reading.
OVERLAP = "INTERVAL 2 DAYS"


def _in(values):
    return "(" + ", ".join(f"'{v}'" for v in values) + ")"


SCAN_CHUNKS = 16


def id_cuts_sql(key, n=SCAN_CHUNKS):
    """The source's id quantiles, to cut a full scan into n statements of about equal size."""
    _, _, table, id_col, _ = TEXT_SCANS[key]
    qs = ", ".join(str(i / n) for i in range(1, n))
    return f"SELECT percentile_approx({id_col}, array({qs}), 10000) cuts FROM {table}"


def scan_full(key, cuts=(), schema=SCHEMA):
    """Rescan a whole source, one statement per id range between `cuts` (the first and last ranges are open, so every
    work falls in exactly one). In ranges on purpose: one statement over all titles and abstracts stalled twice on a
    single task past 20 minutes (cause not found), while the same SQL in eight id ranges ran each in under 5
    minutes; ranges also give a backfill progress and a restart point."""
    found, src, _, id_col, _ = TEXT_SCANS[key]
    bounds = [None] + sorted(set(int(c) for c in cuts)) + [None]
    out = []
    for lo, hi in zip(bounds, bounds[1:]):
        def rng(col):
            parts = ([f"{col} >= {lo}"] if lo is not None else []) + ([f"{col} < {hi}"] if hi is not None else [])
            return " AND ".join(parts) or "true"
        out.append(scan_text(src(rng(id_col)), f"found_in IN {_in(found)} AND {rng('work_id')}", schema))
    return out


def scan_window(key, since, until, schema=SCHEMA):
    """Rescan the works whose text changed in (since - OVERLAP, until]: drop their candidates, then add the new ones."""
    found, src, table, id_col, ts_col = TEXT_SCANS[key]
    where = f"{ts_col} > TIMESTAMP'{since}' - {OVERLAP} AND {ts_col} <= TIMESTAMP'{until}'"
    return [f"""DELETE FROM {schema}.registry_number_candidates
WHERE found_in IN {_in(found)} AND work_id IN (SELECT {id_col} FROM {table} WHERE {where})""",
            scan_text(src(where), None, schema)]


def stale_candidates_sql(schema=SCHEMA):
    """Candidates found with another CAPTURE than today's: nonzero means a full rescan is due."""
    return f"SELECT count(*) n FROM {schema}.registry_number_candidates WHERE capture_fp <> '{rp.CAPTURE_FP}'"


def advance_watermark(key, until, schema=SCHEMA):
    return f"""MERGE INTO {schema}.registry_mention_watermarks w
USING (SELECT '{key}' found_in, TIMESTAMP'{until}' done_through) s ON w.found_in = s.found_in
WHEN MATCHED THEN UPDATE SET done_through = s.done_through, run_started = current_timestamp()
WHEN NOT MATCHED THEN INSERT (found_in, done_through, run_started) VALUES (s.found_in, s.done_through, current_timestamp())"""


# Works of these types often hold another work's full text: a peer review, erratum or supporting file carries its
# parent article, paratext an issue's, a conference abstract the supplement page it shares with its neighbours.
# Judged 10 Dec 2026 on 400 random full-text mentions: 11 of 16 such works held another work's text, against 7 of
# 352 for every other type (oxjob #3258, EXPLORE "Some stored full texts are another work's"). Their full-text
# mentions are not staged; their abstracts and structured sources still are.
FULLTEXT_SKIP_TYPES = ("peer-review", "erratum", "retraction", "paratext", "supplementary-materials",
                       "conference-abstract")

# A whole supplement, issue or book stored as the full text of each of its papers makes every one of them name every
# number in it (539 Critical Care 17 S2 abstracts each "named" NCT00672334, printed in one of them). The candidates
# show it without rereading the text: the same token at the same offset of a text of the same length, with the same
# characters on both sides. Held by this many works with different titles, the text belongs to none of them in
# particular, and their full-text mentions are not staged. Types in FULLTEXT_SKIP_TYPES don't count as holders (a
# paper's own supporting files and reviews carry its text), and two holders are left alone: usually one is right.
SHARED_TEXT_WORKS = 3


def shared_text_works_sql(schema=SCHEMA):
    """work_id of every work whose full text is held by SHARED_TEXT_WORKS or more works with different titles."""
    same = "token, char_offset, text_length, left_ctx, right_ctx"
    title = r"left(regexp_replace(lower(title), '[^\\p{L}0-9]', ''), 60)"
    return f"""WITH c AS (
    SELECT DISTINCT k.work_id, w.t, {same} FROM {schema}.registry_number_candidates k
    JOIN (SELECT id, {title} t FROM openalex.works.openalex_works
      WHERE title IS NOT NULL AND type NOT IN {_in(FULLTEXT_SKIP_TYPES)}) w ON w.id = k.work_id
    WHERE k.found_in = 'fulltext')
  SELECT DISTINCT work_id FROM c JOIN (
    SELECT {same} FROM c GROUP BY ALL HAVING count(DISTINCT t) >= {SHARED_TEXT_WORKS}) g USING ({same})"""


def stage_text(found_in, schema=SCHEMA):
    """Classify a text source's candidates into its partition of the sources table."""
    skip = ""
    if found_in == "fulltext":
        skip = (f"\n      AND work_id NOT IN (SELECT id FROM openalex.works.openalex_works "
                f"WHERE type IN {_in(FULLTEXT_SKIP_TYPES)} AND id IS NOT NULL)"
                f"\n      AND work_id NOT IN ({shared_text_works_sql(schema)})")
    body = f"""  WITH tok AS (
    SELECT work_id, token, '{found_in}' kind, CAST(NULL AS STRING) hint, left_ctx, right_ctx,
      char_offset / greatest(text_length, 1) rel_pos
    FROM {schema}.registry_number_candidates WHERE found_in = '{found_in}'{skip}
  ), classified AS (
{_classified("tok")}
  )
  SELECT work_id, cls.registry, cls.registration_number, cls.rule rule, concat('W', work_id) record_id, token raw,
    CAST(NULL AS STRING) hint, rel_pos
  FROM classified WHERE cls IS NOT NULL"""
    return _stage_insert(schema, found_in, body)


def build_final(schema=SCHEMA, gate="approved"):
    """work_registry_mentions from the sources table: approved (found_in, rule, fingerprint) only, or with
    gate='all' every pair but the MEASURE_ONLY sources (a development build, never for the nightly)."""
    held = " AND ".join(f"found_in <> '{f}'" for f in sorted(MEASURE_ONLY))
    if gate == "approved":
        ok = sorted(f"{k}/{v['fp']}" for k, v in approved().items())
        keep = f"concat_ws('/', found_in, rule, rule_fp) IN ({', '.join(repr(x) for x in ok) or 'NULL'})"
    elif gate == "all":
        keep = "true"
    else:
        raise ValueError(gate)
    return f"""INSERT OVERWRITE {schema}.work_registry_mentions
SELECT work_id, registry, registration_number, array_sort(collect_set(found_in)) found_in,
  array_sort(collect_set(rule)) rules,
  array_sort(array_distinct(flatten(collect_list(CASE WHEN found_in = 'crossref_clinical_trial_number' AND hint IS NOT NULL
    THEN split(hint, ',') ELSE array() END)))) crossref_types,
  min(first_seen_date) first_seen_date, current_timestamp() updated_at
FROM {schema}.work_registry_mention_sources
WHERE {held} AND {keep}
GROUP BY work_id, registry, registration_number"""


def checks(schema=SCHEMA, rows_before=0):
    """Assertions on the built table: one row per key, no measure-only source, and no sudden shrink (a 5% fuse)."""
    held = " OR ".join(f"array_contains(found_in, '{f}')" for f in sorted(MEASURE_ONLY)) or "false"
    return [
        f"""SELECT assert_true(count(*) = count(DISTINCT work_id, registry, registration_number),
  'work_registry_mentions: a (work_id, registry, registration_number) appears twice') FROM {schema}.work_registry_mentions""",
        f"""SELECT assert_true(count_if({held}) = 0, 'work_registry_mentions holds a measure-only source')
FROM {schema}.work_registry_mentions""",
        f"""SELECT assert_true({rows_before} = 0 OR count(*) >= {rows_before} * 0.95,
  concat('work_registry_mentions shrank from {rows_before} to ', count(*), ' rows: more than the 5% fuse'))
FROM {schema}.work_registry_mentions""",
    ]
