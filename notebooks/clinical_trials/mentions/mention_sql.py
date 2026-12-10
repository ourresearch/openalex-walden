"""SQL for the registry numbers found in papers (oxjob #3258), built from registry_patterns.

Tables, all in one schema (default `openalex.clinical_trials`):

- `registry_number_candidates`: every token CAPTURE found in a text source (title, abstract, full text), with 120
  characters on each side. Internal only: it holds pieces of papers' text and is never served. It is what makes a
  pattern change a cheap re-read instead of a 1.5 TB rescan.
- `work_registry_mention_sources`: one row per (found_in, work_id, registry, registration_number), the number
  canonical, the rule that read it, and the first date this pipeline saw it. Partitioned by `found_in`; each source
  replaces only its own partition (the awards funder-mention stages do the same).
- `work_registry_mentions`: what other lanes read. One row per (work_id, registry, registration_number), with
  `found_in` (every source that names it) and `crossref_types` (Crossref's preResults / results / postResults
  hint, if any). A mention says the paper names the number; it is not a link type (#3259 types links).
"""

import registry_patterns as rp

SCHEMA = "openalex.clinical_trials"

FOUND_IN = ("pubmed_databank", "crossref_clinical_trial_number", "europepmc", "title", "abstract", "fulltext")

# Sources staged for measuring coverage only, never in work_registry_mentions: Europe PMC's text-mined numbers until
# their licence is known (oxjob #3258 README).
MEASURE_ONLY = {"europepmc"}

# Europe PMC's weekly text-mined accession files (https://ftp.ebi.ac.uk/pub/databases/pmc/TextMinedTerms/), copied
# to a volume: nct.csv and eudract.csv (columns: the number, PMCID, EXTID, SOURCE).
EUROPEPMC_FILES = {"nct": "nct_*.csv", "eudract": "eudract_*.csv"}
EUROPEPMC_DIR = "/Volumes/openalex/oxjobs/data/clinical-trials-registry-numbers-in-papers/europepmc"

# (found_in, rule id) pairs held out of work_registry_mentions because their measured precision is under the bar
# (ACCEPTANCE.md, 98%). Filled from the hand-checked samples; empty until the first ones are judged.
SUPPRESSED = set()

CONTEXT_KEEP = 120  # characters kept on each side of a candidate


def ddl(schema=SCHEMA):
    return [
        f"CREATE SCHEMA IF NOT EXISTS {schema}",
        f"""CREATE TABLE IF NOT EXISTS {schema}.registry_number_candidates (
  work_id BIGINT, found_in STRING, idx INT, token STRING, left_ctx STRING, right_ctx STRING, scanned_at TIMESTAMP)
USING delta PARTITIONED BY (found_in)""",
        f"""CREATE TABLE IF NOT EXISTS {schema}.work_registry_mention_sources (
  work_id BIGINT, registry STRING, registration_number STRING, found_in STRING, record_id STRING, raw STRING,
  rule STRING, hint STRING, pattern_version STRING, first_seen_date DATE, updated_at TIMESTAMP)
USING delta PARTITIONED BY (found_in)""",
        f"""CREATE TABLE IF NOT EXISTS {schema}.work_registry_mentions (
  work_id BIGINT, registry STRING, registration_number STRING, found_in ARRAY<STRING>, crossref_types ARRAY<STRING>,
  first_seen_date DATE, updated_at TIMESTAMP)
USING delta""",
        f"""CREATE TABLE IF NOT EXISTS {schema}.registry_mention_watermarks (
  found_in STRING, done_through TIMESTAMP, run_started TIMESTAMP, rows_scanned BIGINT, candidates BIGINT)
USING delta""",
    ]


def _hint_case(expr, mapping):
    whens = " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in sorted(mapping.items()))
    return f"CASE {expr} {whens} END"


def _tokens(raw):
    """Tokens of a structured value: every CAPTURE match, or the whole value when nothing matches (a bare number)."""
    caps = f"regexp_extract_all({raw}, {rp.CAPTURE_SQL}, 0)"
    return f"explode(CASE WHEN size({caps}) > 0 THEN {caps} ELSE array(trim({raw})) END)"


def _stage_insert(schema, found_in, body):
    """Replace one source's partition, keeping first_seen_date for rows seen before."""
    return f"""INSERT INTO {schema}.work_registry_mention_sources REPLACE WHERE found_in = '{found_in}'
WITH new AS (
{body}
), one AS (
  SELECT work_id, registry, registration_number, min(record_id) record_id, min(raw) raw, min(rule) rule,
    nullif(concat_ws(',', array_sort(collect_set(hint))), '') hint
  FROM new WHERE work_id IS NOT NULL AND registry IS NOT NULL
  GROUP BY work_id, registry, registration_number
)
SELECT o.work_id, o.registry, o.registration_number, '{found_in}' found_in, o.record_id, o.raw, o.rule, o.hint,
  '{rp.PATTERN_VERSION}' pattern_version, coalesce(s.first_seen_date, current_date()) first_seen_date,
  current_timestamp() updated_at
FROM one o LEFT JOIN (SELECT work_id, registry, registration_number, first_seen_date
                      FROM {schema}.work_registry_mention_sources WHERE found_in = '{found_in}') s
  USING (work_id, registry, registration_number)"""


def _classified(src):
    """Classify `token` (with kind, hint, left_ctx columns) from the relation `src`."""
    c = rp.clean_sql("token")
    return f"""  SELECT *, {rp.classify_sql("tok_clean", "kind", "hint", "left_ctx", "token")} cls
  FROM (SELECT *, {c} tok_clean FROM {src})"""


def stage_pubmed(schema=SCHEMA):
    """PubMed's DataBankList on each record's latest version, keyed on the work its PMID belongs to."""
    banks = ", ".join(f"'{b}'" for b in sorted(rp.PUBMED_DATABANKS))
    body = f"""  WITH latest AS (
    SELECT CAST(MedlineCitation.PMID._VALUE AS STRING) pmid, MedlineCitation.Article.DataBankList.DataBank banks
    FROM openalex.pubmed.pubmed_items WHERE MedlineCitation.PMID._VALUE IS NOT NULL
    QUALIFY row_number() OVER (PARTITION BY MedlineCitation.PMID._VALUE ORDER BY ingested_at DESC) = 1
  ), acc AS (
    SELECT l.pmid, b.DataBankName bank, a raw
    FROM latest l LATERAL VIEW explode(l.banks) e AS b LATERAL VIEW explode(b.AccessionNumberList.AccessionNumber) x AS a
    WHERE b.DataBankName IN ({banks}) AND trim(coalesce(a, '')) <> ''
  ), tok AS (
    SELECT pmid, bank, raw, {_tokens("raw")} AS token, 'structured' kind,
      {_hint_case("bank", rp.PUBMED_DATABANKS)} hint, '' left_ctx
    FROM acc
  ), classified AS (
{_classified("tok")}
  )
  SELECT lm.work_id, c.cls.registry, c.cls.registration_number, c.pmid record_id, c.raw, c.cls.rule rule,
    c.bank hint
  FROM classified c JOIN openalex.works.locations_mapped lm ON lm.provenance = 'pubmed' AND lm.native_id = c.pmid
  WHERE c.cls IS NOT NULL"""
    return _stage_insert(schema, "pubmed_databank", body)


def stage_crossref(schema=SCHEMA):
    """Crossref's clinical-trial-number on each DOI's latest deposit, keyed on the work its DOI belongs to."""
    body = f"""  WITH latest AS (
    SELECT lower(native_id) doi, `clinical-trial-number` ctn
    FROM openalex.crossref.crossref_exploded WHERE size(`clinical-trial-number`) > 0
    QUALIFY row_number() OVER (PARTITION BY lower(native_id) ORDER BY ingested_at DESC, indexed_date DESC) = 1
  ), acc AS (
    SELECT l.doi, lower(trim(t.registry)) reg, t.type typ, t.`clinical-trial-number` raw
    FROM latest l LATERAL VIEW explode(l.ctn) e AS t WHERE trim(coalesce(t.`clinical-trial-number`, '')) <> ''
  ), tok AS (
    SELECT doi, typ, raw, {_tokens("raw")} AS token, 'structured' kind,
      {_hint_case("reg", rp.CROSSREF_REGISTRIES)} hint, '' left_ctx
    FROM acc
  ), classified AS (
{_classified("tok")}
  )
  SELECT lm.work_id, c.cls.registry, c.cls.registration_number, c.doi record_id, c.raw, c.cls.rule rule,
    c.typ hint
  FROM classified c JOIN openalex.works.locations_mapped lm ON lm.provenance = 'crossref' AND lower(lm.native_id) = c.doi
  WHERE c.cls IS NOT NULL"""
    return _stage_insert(schema, "crossref_clinical_trial_number", body)


def stage_europepmc(schema=SCHEMA, folder=EUROPEPMC_DIR):
    """Europe PMC's text-mined NCT and EudraCT numbers on PubMed records (SOURCE MED; ~98% of its rows), keyed on the
    work the PMID belongs to. The newest file of each kind wins. Measure-only (MEASURE_ONLY)."""
    parts = []
    for col, pattern in sorted(EUROPEPMC_FILES.items()):
        parts.append(f"""    SELECT `{col}` raw, '{col}' hint, EXTID pmid, _metadata.file_name f
    FROM read_files('{folder}/{pattern}', format => 'csv', header => true)
    WHERE SOURCE = 'MED'
    QUALIFY dense_rank() OVER (ORDER BY _metadata.file_name DESC) = 1""")
    union = "\n    UNION ALL\n".join(parts)
    body = f"""  WITH acc AS (
{union}
  ), tok AS (
    SELECT pmid, raw, hint, {_tokens("raw")} AS token, 'structured' kind, '' left_ctx FROM acc
  ), classified AS (
{_classified("tok")}
  )
  SELECT lm.work_id, c.cls.registry, c.cls.registration_number, c.pmid record_id, c.raw, c.cls.rule rule,
    CAST(NULL AS STRING) hint
  FROM classified c JOIN openalex.works.locations_mapped lm ON lm.provenance = 'pubmed' AND lm.native_id = c.pmid
  WHERE c.cls IS NOT NULL"""
    return _stage_insert(schema, "europepmc", body)


def scan_text(src_sql, replace_where, schema=SCHEMA):
    """Write CAPTURE's tokens from the (work_id, found_in, text) rows of `src_sql` into the candidates table,
    replacing the candidates `replace_where` names (a whole found_in partition for a backfill, a window of works for
    the nightly)."""
    return f"""INSERT INTO {schema}.registry_number_candidates REPLACE WHERE {replace_where}
WITH t AS ({src_sql}),
m AS (SELECT work_id, found_in, text, regexp_extract_all(text, {rp.CAPTURE_SQL}, 0) toks FROM t WHERE text IS NOT NULL),
h AS (SELECT work_id, found_in, toks, split(text, {rp.CAPTURE_SQL}, -1) segs FROM m WHERE size(toks) > 0)
SELECT work_id, found_in, i idx, tok token, right(segs[i], {CONTEXT_KEEP}) left_ctx,
  left(segs[i + 1], {CONTEXT_KEEP}) right_ctx, current_timestamp() scanned_at
FROM h LATERAL VIEW posexplode(toks) p AS i, tok"""


def titles_abstracts_sql(where="true"):
    """Titles and abstracts of works as served (openalex_works), one row per (work, field)."""
    return f"""SELECT id work_id, 'title' found_in, title text FROM openalex.works.openalex_works WHERE {where}
  UNION ALL
  SELECT id work_id, 'abstract' found_in, abstract text FROM openalex.works.openalex_works WHERE {where}"""


def fulltext_sql(where="true"):
    """Our full text (work_fulltext: GROBID and JATS text, one row per work)."""
    return f"SELECT work_id, 'fulltext' found_in, fulltext text FROM openalex.works.work_fulltext WHERE {where}"


def stage_text(found_in, schema=SCHEMA):
    """Classify a text source's candidates into its partition of the sources table."""
    body = f"""  WITH tok AS (
    SELECT work_id, token, '{found_in}' kind, CAST(NULL AS STRING) hint, left_ctx
    FROM {schema}.registry_number_candidates WHERE found_in = '{found_in}'
  ), classified AS (
{_classified("tok")}
  )
  SELECT work_id, cls.registry, cls.registration_number, concat('W', work_id) record_id, token raw, cls.rule rule,
    CAST(NULL AS STRING) hint
  FROM classified WHERE cls IS NOT NULL"""
    return _stage_insert(schema, found_in, body)


def build_final(schema=SCHEMA):
    """work_registry_mentions from every source's partition, less MEASURE_ONLY sources and SUPPRESSED pairs."""
    held = [f"found_in = '{f}'" for f in sorted(MEASURE_ONLY)]
    held += [f"(found_in = '{f}' AND rule = '{r}')" for f, r in sorted(SUPPRESSED)]
    keep = " AND ".join(f"NOT {h}" for h in held) or "true"
    return f"""INSERT OVERWRITE {schema}.work_registry_mentions
SELECT work_id, registry, registration_number, array_sort(collect_set(found_in)) found_in,
  array_sort(array_distinct(flatten(collect_list(CASE WHEN found_in = 'crossref_clinical_trial_number' AND hint IS NOT NULL
    THEN split(hint, ',') ELSE array() END)))) crossref_types,
  min(first_seen_date) first_seen_date, current_timestamp() updated_at
FROM {schema}.work_registry_mention_sources
WHERE {keep}
GROUP BY work_id, registry, registration_number"""
