# Databricks notebook source
# MAGIC %md
# MAGIC # Build Lakebase works docs + id map (oxjob #576)
# MAGIC
# MAGIC Maintains the MERGE-updated Delta tables that feed the Lakebase serving layer for
# MAGIC single-work lookups (`GET /works/{id}`):
# MAGIC
# MAGIC - `openalex.works.lakebase_works_docs_0..7` — work_id → API-doc JSON, sharded by
# MAGIC   `pmod(work_id, 8)` (synced tables recommend ≤1 TB per refreshed table)
# MAGIC - `openalex.works.lakebase_works_ids` — external id (DOI/PMID, URL form) → work_id
# MAGIC
# MAGIC `openalex_works` is CREATE-OR-REPLACE'd daily, so these MERGE-maintained intermediates
# MAGIC (CDF enabled, doc_hash-gated) exist so the Lakebase synced tables see only true churn.
# MAGIC
# MAGIC The doc transform is copied from `notebooks/elastic/sync_works.ipynb` (the ES `_source`
# MAGIC shape that the API's WorksSchema consumes), with three deliberate exclusions:
# MAGIC `fulltext` and plaintext `abstract` (not part of API responses; excluded from the #576
# MAGIC storage sizing) and `indexed_timestamp` (nondeterministic — would churn every doc_hash).
# MAGIC Exact-parity serialization (2026-07-13): created/updated_date pre-formatted to mimic
# MAGIC Python isoformat (fraction omitted when zero), and all FLOATs widened to DOUBLE so
# MAGIC to_json prints the same double expansions Python json.dumps sent to ES.
# MAGIC TODO(#576 follow-up): unify this transform with sync_works/export_works into a shared
# MAGIC builder; deliberately not touching the production ES sync in Phase 1.
# MAGIC
# MAGIC Modes:
# MAGIC - `is_full_build=true` — one-time/recovery: rebuild all shards + id map from scratch.
# MAGIC - default (incremental) — same freshness contract as the ES sync: the works stamped since the last clean run
# MAGIC   (watermark row `lakebase_works_docs` in `openalex.works.elastic_sync_state`, oxjob #867; 2-day fallback with no
# MAGIC   row), hash-gated MERGE per shard, then every doc / id-map row whose work is no longer in `openalex_works`
# MAGIC   (deleted or merged away) is deleted, every run.

# COMMAND ----------

# MAGIC %pip install -U -q databricks-sdk
# MAGIC %restart_python

# COMMAND ----------

import time
from datetime import datetime, timedelta, timezone
from pyspark.sql import functions as F
from pyspark.sql.types import *

SCHEMA = "openalex.works"
WORKS_TABLE = f"{SCHEMA}.openalex_works"
N_SHARDS = 8
DOCS_TABLE = lambda s: f"{SCHEMA}.lakebase_works_docs_{s}"
IDS_TABLE = f"{SCHEMA}.lakebase_works_ids"
BUILD_STAGING = f"{SCHEMA}._lakebase_docs_build"
INCR_STAGING = f"{SCHEMA}._lakebase_docs_incr"
GONE_STAGING = f"{SCHEMA}._lakebase_gone_incr"
GIVEN_UP_STAGING = f"{SCHEMA}._lakebase_ids_given_up_incr"  # oxjob #1656: id-map keys a churned work gave up
SYNC_STATE_TABLE = f"{SCHEMA}.elastic_sync_state"  # the ES syncs' watermark table; this notebook owns one row
SYNC_STATE_KEY = "lakebase_works_docs"
WATERMARK_BUFFER_SECONDS = 60  # clock skew only, as in sync_works: a longer buffer re-selects the previous night's stamps

dbutils.widgets.text("is_full_build", "false")
dbutils.widgets.text("guardrails_override", "false")
dbutils.widgets.text("trigger_syncs", "false")  # end2end passes true once synced tables exist
dbutils.widgets.text("run_deletes", "false")    # force the full delete sweep (auto-runs when docs still outnumber works after the targeted deletes)
# "k/N": incremental MERGE over every work with pmod(id, N) = k instead of the works changed since the last run, for a
# hash-rebaselined change that moved no updated_date (oxjob #1322 keywords). doc_hash still gates the writes.
dbutils.widgets.text("id_mod", "")
# Only the works listed in this table (column `id` BIGINT), e.g. the works whose content changed on a hash-rebaselined
# night (oxjob #1386); combine with id_mod for chunks. doc_hash still gates the writes.
dbutils.widgets.text("ids_table", "")
# Faster form: a table already holding the works rows (openalex_works schema, built on a SQL warehouse) (oxjob #1386)
dbutils.widgets.text("rows_table", "")

IS_FULL_BUILD = dbutils.widgets.get("is_full_build").lower() == "true"
# The job parameter only (a manual run-now). This notebook's two checks below are "upstream looks broken" floors that no
# planned change needs opened, so a pre-clear row (openalex.works.e2e_overrides) no longer opens them (oxjob #2005: before,
# any guardrails_override row did, on 36 of 47 nights).
GUARDRAILS_OVERRIDE = dbutils.widgets.get("guardrails_override").strip().lower() == "true"
TRIGGER_SYNCS = dbutils.widgets.get("trigger_syncs").lower() == "true"
RUN_DELETES = dbutils.widgets.get("run_deletes").lower() == "true"
# The gone-works guard below honours the night's deleted-works pre-clear exactly as TrackDeletedWorks and delete_works do
# (job parameter or a pre-cleared row; the row's max_changed caps it). 4 Nov 2026 (#1642): #1902 merged 17.3M works under a
# 17.9M deleted_works_guard_override row; TrackDeletedWorks and ES took them, this guard alone stopped and Lakebase kept
# serving the merged-away works.
dbutils.widgets.text("deleted_works_guard_override", "false")
DELETED_OVERRIDE = spark.sql(
    f"SELECT openalex.works.e2e_override_active('deleted_works_guard_override', '{dbutils.widgets.get('deleted_works_guard_override').replace(chr(39), chr(39) * 2)}')"
).collect()[0][0]
# Read through the one reader, openalex.works.e2e_cap (notebooks/end2end/e2e_gate.sql, oxjob #2005): NULL = no row,
# BIGINT max = an uncapped row, else the smallest open cap.
_deleted_cap = spark.sql(
    "SELECT openalex.works.e2e_cap('deleted_works_guard_override', 'works_deleted').cap AS c"
).collect()[0]["c"] if DELETED_OVERRIDE else None
DELETED_CAP = None if _deleted_cap is None or _deleted_cap == 2**63 - 1 else _deleted_cap
ID_MOD = dbutils.widgets.get("id_mod").strip()
if ID_MOD:
    import re
    _m = re.fullmatch(r"(\d+)/(\d+)", ID_MOD)
    if not _m or int(_m.group(1)) >= int(_m.group(2)) or IS_FULL_BUILD:
        raise ValueError(f"id_mod must be k/N with 0 <= k < N and is_full_build=false, got {ID_MOD!r}")
    ID_MOD_K, ID_MOD_N = int(_m.group(1)), int(_m.group(2))
BACKFILL_IDS_TABLE = dbutils.widgets.get("ids_table").strip()  # not IDS_TABLE: that name is lakebase_works_ids
if BACKFILL_IDS_TABLE:
    import re
    if not re.fullmatch(r"[A-Za-z0-9_]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+", BACKFILL_IDS_TABLE) or IS_FULL_BUILD:
        raise ValueError(f"ids_table must be catalog.schema.table and is_full_build=false, got {BACKFILL_IDS_TABLE!r}")
BACKFILL_ROWS_TABLE = dbutils.widgets.get("rows_table").strip()
if BACKFILL_ROWS_TABLE:
    import re
    if not re.fullmatch(r"[A-Za-z0-9_]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+", BACKFILL_ROWS_TABLE) or IS_FULL_BUILD:
        raise ValueError(f"rows_table must be catalog.schema.table and is_full_build=false, got {BACKFILL_ROWS_TABLE!r}")

print(f"IS_FULL_BUILD: {IS_FULL_BUILD}")

# COMMAND ----------

# Guardrails: never build/merge from a broken upstream.
# Loose sanity floor only — catches an empty/partially-written table on standalone runs.
# The precise count check (-2M vs the last accepted run, guardrails_history) is Guardrails.ipynb check 8, which
# gates this task in end2end; don't tighten this one, it goes stale on planned deletions.
# Captured before any read; becomes the next watermark only if this run finishes clean (the sync_works pattern).
run_started_at = datetime.now(timezone.utc).replace(tzinfo=None)
ON_WATERMARK = False
total_works = spark.sql(f"SELECT COUNT(*) AS cnt FROM {WORKS_TABLE}").collect()[0].cnt
print(f"{WORKS_TABLE}: {total_works:,} rows")
if total_works < 400_000_000 and not GUARDRAILS_OVERRIDE:
    raise Exception(
        f"GUARDRAIL: {WORKS_TABLE} has {total_works:,} rows (< 400M) — upstream looks broken. "
        "Pass guardrails_override=true to proceed anyway."
    )

if IS_FULL_BUILD:
    SQL_QUERY = f"SELECT * FROM {WORKS_TABLE}"
elif BACKFILL_ROWS_TABLE:
    SQL_QUERY = f"SELECT * FROM {BACKFILL_ROWS_TABLE}"
    print(f"rows_table backfill: works rows from {BACKFILL_ROWS_TABLE} (doc_hash-gated MERGE; no churn-window guard)")
elif BACKFILL_IDS_TABLE:
    _mod = f"AND pmod(w.id, {ID_MOD_N}) = {ID_MOD_K}" if ID_MOD else ""
    SQL_QUERY = f"SELECT w.* FROM {WORKS_TABLE} w LEFT SEMI JOIN {BACKFILL_IDS_TABLE} t ON t.id = w.id WHERE TRUE {_mod}"
    print(f"ids_table backfill: works in {BACKFILL_IDS_TABLE} {_mod} (doc_hash-gated MERGE; no churn-window guard)")
elif ID_MOD:
    SQL_QUERY = f"SELECT * FROM {WORKS_TABLE} WHERE pmod(id, {ID_MOD_N}) = {ID_MOD_K}"
    print(f"ID_MOD backfill: pmod(id, {ID_MOD_N}) = {ID_MOD_K} (doc_hash-gated MERGE; no churn-window guard)")
else:
    # The works stamped since the last clean run, as the ES sync does (oxjob #867). The fixed 2-day window this replaces
    # held every wave for three nights, and FWCI (in the doc, not in the works content hash) moves nightly, so doc_hash
    # rewrote the whole wave each of those nights: #1902's 81.7M works re-stamped on 4 Nov meant ~86M docs and a ~7 h
    # synced-table refresh. The 2-day window stays as the fallback when there is no watermark row.
    ON_WATERMARK = True
    _wm = spark.sql(f"SELECT last_sync_started_at FROM {SYNC_STATE_TABLE} WHERE index_name = '{SYNC_STATE_KEY}'").collect()
    if _wm:
        SINCE_SQL = f"TIMESTAMP'{(_wm[0][0] - timedelta(seconds=WATERMARK_BUFFER_SECONDS)):%Y-%m-%d %H:%M:%S}'"
        print(f"Watermark {_wm[0][0]} minus {WATERMARK_BUFFER_SECONDS}s buffer")
    else:
        SINCE_SQL = "current_date() - INTERVAL 2 days"
        print(f"No {SYNC_STATE_KEY} watermark row; falling back to the 2-day window")
    SQL_QUERY = f"""SELECT * FROM {WORKS_TABLE}
WHERE updated_date >= {SINCE_SQL}
"""
    churn_count = spark.sql(
        f"SELECT COUNT(*) AS cnt FROM {WORKS_TABLE} WHERE updated_date >= {SINCE_SQL}"
    ).collect()[0].cnt
    print(f"Incremental churn: {churn_count:,} works with updated_date >= {SINCE_SQL}")
    if churn_count == 0 and not GUARDRAILS_OVERRIDE:
        raise Exception(
            f"GUARDRAIL: 0 works with updated_date >= {SINCE_SQL} — upstream updated_date looks broken. "
            "Pass guardrails_override=true to proceed anyway."
        )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Prepare input (copied from sync_works.ipynb)

# COMMAND ----------

# oxjob #1162 (ruling D7): a conference abstract's leading number leaves the served title. CreateWorksEnriched stores it
# in title_abstract_number (NULL on every other work); `title` itself keeps it for keys and models. This is
# abstract_number.display_title_sql() verbatim (a test checks the copy); a table without the column serves title.
# oxjob #3359: the same for a library catalogue's author statement at the end of a title ("The stars / by Edgar Morin"),
# stored in title_author_statement; a table without that column (last published before it shipped) reads it as NULL.
D7_DISPLAY_TITLE = "CASE WHEN title_abstract_number IS NOT NULL AND substr(title, 1, length(title_abstract_number)) = title_abstract_number THEN substr(title, length(title_abstract_number) + 1) WHEN title_author_statement IS NOT NULL AND endswith(title, title_author_statement) THEN substr(title, 1, length(title) - length(title_author_statement)) ELSE title END"
_rows = spark.sql(SQL_QUERY)
df = (
    _rows
    .withColumn("title", F.expr(D7_DISPLAY_TITLE if "title_author_statement" in _rows.columns else D7_DISPLAY_TITLE.replace("title_author_statement", "CAST(NULL AS STRING)"))
                if "title_abstract_number" in _rows.columns else F.col("title"))
    .withColumn("display_name", F.col("title"))
    # First cast to date/timestamp
    .withColumn("created_date", F.to_timestamp("created_date"))
    .withColumn("updated_date", F.to_timestamp("updated_date"))
    .withColumn("publication_date", F.to_date("publication_date"))
    .withColumn(
        "concepts",
        F.transform(
            F.col("concepts"),
            lambda c: F.struct(
                F.concat(F.lit("https://openalex.org/C"), c.id).alias("id"),
                c.wikidata.alias("wikidata"),
                c.display_name.alias("display_name"),
                c.level.alias("level"),
                c.score.alias("score")
            )
        )
    )
    # Apply range checks using BETWEEN
    .withColumn(
        "created_date",
        F.when(
            F.col("created_date").between(F.lit("1000-01-01"), F.lit("9999-12-31")),
            F.col("created_date")
        ).otherwise(F.lit(None).cast("timestamp"))
    )
    .withColumn(
        "updated_date",
        F.when(
            F.col("updated_date").between(F.lit("1000-01-01"), F.lit("9999-12-31")),
            F.col("updated_date")
        ).otherwise(F.lit(None).cast("timestamp"))
    )
    .withColumn(
        "publication_date",
        F.when(
            F.col("publication_date").between(F.lit("1000-01-01"), F.lit("2050-12-31")),
            F.col("publication_date")
        ).otherwise(F.lit(None).cast("date"))
    )
    .filter(F.col("id").isNotNull())
)

if IS_FULL_BUILD:
    df = df.repartitionByRange(8096, "id")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transform to the API doc shape (copied from sync_works.ipynb `df_transformed`)

# COMMAND ----------

@udf(StringType())
def truncate_abstract_index_string(raw_json: str, max_bytes: int = 32760) -> str:
    """
    Truncate inverted index JSON by finding a safe cutoff point.
    """
    try:
        if not raw_json:
            return None

        encoded = raw_json.encode('utf-8')
        if len(encoded) <= max_bytes:
            return raw_json

        safe_bytes = max_bytes - 100
        truncated = encoded[:safe_bytes].decode('utf-8', errors='ignore')

        last_complete_array = -1
        for pattern in ['],"', '],']:
            pos = truncated.rfind(pattern)
            if pos > last_complete_array:
                last_complete_array = pos

        if last_complete_array == -1:
            return '{}'

        if truncated[last_complete_array:last_complete_array+3] == '],"':
            result = truncated[:last_complete_array+1] + '}'
        else:
            result = truncated[:last_complete_array+1] + '}'

        if result.count('{') != result.count('}'):
            return '{}'

        return result

    except Exception:
        return None

def sanitize_name(col_name: str):
  """
  Cleans a string column by removing unwanted characters and normalizing whitespace.
  Handles multilingual text by preserving letters, numbers, punctuation, and symbols from all Unicode scripts.
  """
  # oxjob #2081: keep combining marks (\p{M}: Thai vowels and tone marks, Indic vowel signs, Arabic harakat,
  # Hebrew points, accents stored decomposed) and the zero-width non-joiner / joiner U+200C / U+200D (Persian
  # and Indic spelling). Control characters and other format characters are still removed.
  unwanted_chars_pattern = r"[^\p{L}\p{M}\p{N}\p{P}\p{S}\p{Z}\x{200C}\x{200D}]"
  multiple_spaces_pattern = r"\s+"

  col = F.col(col_name) if isinstance(col_name, str) else col_name  # oxjob #1610: or a Column (each alternate title)

  return F.trim(
      F.regexp_replace(
          F.regexp_replace(col, unwanted_chars_pattern, ""),
          multiple_spaces_pattern, " "
      )
  )

def sanitize_string(col_name: str, max_len: int = 32000):
    return F.when(F.col(col_name).isNotNull(), F.substring(F.col(col_name), 1, max_len)).otherwise(None)

def iso_ts(col_name: str):
    # Mimic Python datetime.isoformat(), which is what the ES bulk sync emits into
    # _source (elasticsearch-py json default): fractional seconds are 6 digits when
    # nonzero and OMITTED entirely when zero. A fixed to_json timestampFormat cannot
    # reproduce the conditional omission, so pre-format to string here (oxjob #576
    # exact-parity fix, 2026-07-13).
    return F.when(F.col(col_name).isNull(), F.lit(None).cast("string")).otherwise(
        F.concat(
            F.date_format(col_name, "yyyy-MM-dd'T'HH:mm:ss"),
            F.when(
                F.date_format(col_name, "SSSSSS") != "000000",
                F.concat(F.lit("."), F.date_format(col_name, "SSSSSS")),
            ).otherwise(F.lit("")),
        )
    )

empty_sdg_array = F.array().cast("array<struct<id:string,display_name:string,score:double>>")
empty_study_design_array = F.array().cast("array<struct<id:string,display_name:string>>")  # oxjob #1312
# oxjob #2264: is_pulled reaches openalex_works on the first End 2 End run after it ships; a run before that must not
# fail on the missing column.
is_pulled_col = F.coalesce(F.col("is_pulled"), F.lit(False)) if "is_pulled" in df.columns else F.lit(False)
# oxjob #2788: the work's own statement that AI was used to make it. The two columns reach openalex_works on the first
# End 2 End run after they ship; a run before that must not fail on them. No statement found: false and no string.
has_ai_disclosure_col = (F.coalesce(F.col("has_ai_disclosure"), F.lit(False)) if "has_ai_disclosure" in df.columns
                         else F.lit(False))
ai_disclosure_col = F.col("ai_disclosure") if "ai_disclosure" in df.columns else F.lit(None).cast("string")
# oxjob #2481: reviewed_by_count reaches openalex_works on the first End 2 End run after it ships; a sync run before
# that (the manual full sync) must not fail on the missing column. NULL on a work nothing reviews (the API serves 0).
reviewed_by_count_col = F.col("reviewed_by_count") if "reviewed_by_count" in df.columns else F.lit(None).cast("int")
# oxjob #1709 (D19): how much of publication_date the work's record states: day, month or year; NULL when we can't tell.
# NULL whenever the served publication_date is NULL (none, or out of range). A run before the first build that carries
# the column serves NULL.
publication_date_precision_col = (F.when(F.col("publication_date").isNotNull(), F.col("publication_date_precision"))
                                  if "publication_date_precision" in df.columns else F.lit(None).cast("string"))
# oxjob #2264: pull_notice_works reaches openalex_works on the first End 2 End run after it ships; a run before that must
# not fail on the missing column. NULL on a work no pull notice names (the API serves []).
pull_notice_works_col = (F.col("pull_notice_works") if "pull_notice_works" in df.columns
                         else F.lit(None).cast("array<struct<id:string,display_name:string,link_type:string>>"))
# oxjob #3090: a book's ISBN-13s (openalex_works.isbns, CreateWorksBase's work_isbns cell), served as ids.isbn on books
# only (type = 'book' AND SIZE(isbns) > 0, the content hash's gate). NULL otherwise, and on a run before the first build
# that carries the column. Spliced into the ids object after serializing (cell below): ids is a string map.
ids_isbn_col = (F.when((F.col("type") == "book") & (F.size("isbns") > 0), F.col("isbns"))
                if "isbns" in df.columns else F.lit(None).cast("array<string>"))

# oxjob #2075: authorships[].contributor_roles ({id, display_name}, [] when none). CreateWorksEnriched adds the
# field; a run before the first build that carries it must not fail on it, so every seat gets [] until then.
_cr_empty = "cast(array() as array<struct<id:string,display_name:string>>)"
CONTRIBUTOR_ROLES_SQL = (f"coalesce(x.contributor_roles, {_cr_empty})"
                         if "contributor_roles" in df.schema["authorships"].dataType.elementType.fieldNames()
                         else _cr_empty)
# oxjob #2437: authorships[].acted_on_behalf_of, the people or organizations an author (an AI agent, say) acted for:
# {id, display_name}, an author or institution id, the same shape as contributor_roles. No source states one yet, so
# the build has no such field and every seat gets []; the night CreateWorksEnriched adds it, it is served from there.
ACTED_ON_BEHALF_OF_SQL = (f"coalesce(x.acted_on_behalf_of, {_cr_empty})"
                          if "acted_on_behalf_of" in df.schema["authorships"].dataType.elementType.fieldNames()
                          else _cr_empty)
df_transformed = (
    df
    .withColumn("work_id", F.col("id").cast("bigint"))
    .withColumn("id", F.concat(F.lit("https://openalex.org/W"), F.col("id")))
    .withColumn("publication_year", F.coalesce(
        F.col("publication_year"),
        F.year(F.col("publication_date"))
    ))
    .withColumn("publication_year", F.year("publication_date"))
    .withColumn("title", sanitize_name("title"))
    .withColumn("display_name", sanitize_name("display_name"))
    # oxjob #1610: as in sync_works, [] when none
    .withColumn("alternate_titles", F.coalesce(F.transform("alternate_titles", lambda t: sanitize_name(t)), F.array().cast("array<string>"))
                if "alternate_titles" in df.columns else F.array().cast("array<string>"))
    .withColumn("ids",
        F.transform_values("ids",
            lambda k, v: F.when(k == "doi",
                    F.concat(F.lit("https://doi.org/"), v)).otherwise(v)
        )
    )
    .withColumn("doi", sanitize_string("doi"))
    .withColumn("language", sanitize_string("language"))
    .withColumn("type", sanitize_string("type"))
    .withColumn("referenced_works",
                F.expr("transform(referenced_works, x -> 'https://openalex.org/W' || x)"))
    .withColumn("referenced_works_count",
                F.when(F.col("referenced_works").isNotNull(), F.size("referenced_works")).otherwise(0))
    .withColumn("abstract_inverted_index", truncate_abstract_index_string(F.col("abstract_inverted_index")))
    .withColumn("open_access", F.struct(
        F.col("open_access.is_oa"),
        sanitize_string("open_access.oa_status").alias("oa_status"),
        F.col("open_access.any_repository_has_fulltext"),
        F.col("open_access.oa_url")
    ))
    # Build full authorships first, then truncate for the limited version
    .withColumn("authorships_full", F.expr("""
        transform(authorships, x -> named_struct(
            'affiliations', x.affiliations,
            'author', x.author,
            'author_position', substring(x.author_position, 1, 32000),
            'countries', x.countries,
            'raw_author_name', substring(x.raw_author_name, 1, 32000),
            'raw_orcid', x.raw_orcid,
            'is_corresponding', x.is_corresponding,
            'raw_affiliation_strings', transform(x.raw_affiliation_strings, aff -> substring(aff, 1, 32000)),
            'institutions', x.institutions,
            'contributor_roles', """ + CONTRIBUTOR_ROLES_SQL + """,
            'acted_on_behalf_of', """ + ACTED_ON_BEHALF_OF_SQL + """
        ))
    """))
    .withColumn("authorships", F.slice(F.col("authorships_full"), 1, 100))
    .withColumn("locations", F.expr("""
        transform(locations, x -> named_struct(
            'is_oa', x.is_oa,
            'is_published', x.version = 'publishedVersion',
            'landing_page_url', substring(x.landing_page_url, 1, 32000),
            'pdf_url', substring(x.pdf_url, 1, 32000),
            'source', x.source,
            'raw_source_name', x.raw_source_name,
            'raw_type', x.raw_type,
            'native_id', x.native_id,
            'provenance', x.provenance,
            'license', x.license,
            'license_id', x.license_id,
            'version', x.version,
            'is_accepted', x.is_accepted,
            'doi', x.doi
        ))
    """))
    # limit to a reasonable number (they go up to 130) - mainly for xpac
    .withColumn("concepts", F.slice(F.col("concepts"), 1, 40))
    # oxjob #2198: openalex_works carries has_fulltext; the text is in work_fulltext (older versions carry the text)
    .withColumn("has_fulltext", F.col("fulltext").isNotNull() if "fulltext" in df.columns
                else F.coalesce(F.col("has_fulltext"), F.lit(False)))
    .withColumn("_doc", F.struct(
        F.col("id"),
        F.col("doi"),
        F.col("title"),
        F.col("display_name"),
        F.col("alternate_titles"),  # oxjob #1610
        F.col("ids"),
        # oxjob #2184: indexed_in is computed once, in CreateWorksBase (openalex_works.indexed_in), as in sync_works.
        F.coalesce(F.col("indexed_in"), F.array().cast("array<string>")).alias("indexed_in"),
        F.col("publication_date"),
        publication_date_precision_col.alias("publication_date_precision"),  # oxjob #1709
        F.col("publication_year"),
        F.col("language"),
        F.col("type"),
        F.coalesce(F.col("authorships"), F.lit([])).alias("authorships"),
        F.coalesce(F.col("authorships_full"), F.lit([])).alias("authorships_full"),
        F.col("authors_count"),
        F.coalesce(F.col("corresponding_author_ids"), F.lit([])).alias("corresponding_author_ids"),
        F.coalesce(F.col("corresponding_institution_ids"), F.lit([])).alias("corresponding_institution_ids"),
        F.col("primary_topic"),
        F.col("topics"),
        F.col("keywords"),
        F.col("concepts"),
        F.col("locations"),
        F.col("locations_count"),
        F.col("primary_location"),
        F.col("best_oa_location"),
        F.coalesce(F.col("sustainable_development_goals"), empty_sdg_array).alias("sustainable_development_goals"),
        F.coalesce(F.col("study_designs"), empty_study_design_array).alias("study_designs"),
        F.col("awards"),
        F.col("funders"),
        F.col("institutions"),
        F.col("countries_distinct_count"),
        F.col("institutions_distinct_count"),
        F.col("open_access"),
        F.col("is_paratext"),
        F.col("is_retracted"),
        is_pulled_col.alias("is_pulled"),  # oxjob #2264, as in sync_works
        F.col("is_xpac"),
        F.col("biblio"),
        F.col("parent_works"),  # oxjob #2065
        F.col("lineage"),
        F.col("child_works_count"),
        reviewed_by_count_col.alias("reviewed_by_count"),  # oxjob #2481
        has_ai_disclosure_col.alias("has_ai_disclosure"),  # oxjob #2788
        ai_disclosure_col.alias("ai_disclosure"),
        pull_notice_works_col.alias("pull_notice_works"),  # oxjob #2264
        F.col("referenced_works"),
        F.col("referenced_works_count"),
        F.coalesce(F.col("related_works"), F.lit([])).alias("related_works"),
        F.col("abstract_inverted_index"),
        F.col("cited_by_count"),
        F.col("counts_by_year"),
        F.col("apc_list"),
        F.col("apc_paid"),
        F.col("fwci"),
        F.col("citation_normalized_percentile"),
        F.col("cited_by_percentile_year"),
        F.coalesce(F.col("mesh"), F.lit([])).alias("mesh"),
        F.col("abstract_inverted_index").isNotNull().alias("has_abstract"),
        F.col("has_content"),
        F.col("has_fulltext"),
        iso_ts("created_date").alias("created_date"),
        iso_ts("updated_date").alias("updated_date")
    ))
    .withColumn("_ids_isbn", ids_isbn_col)  # oxjob #3090
    .select("work_id", "_doc", "_ids_isbn")
)

# Widen every FLOAT to DOUBLE before serializing: the ES sync hands Spark floats to
# Python, where they become doubles, and json.dumps prints the full double expansion
# (e.g. 0.6881897449493408). to_json on a raw float prints the short form (0.68818974),
# which parses to a DIFFERENT double at serve time. float->double cast is exact and
# reproduces the ES bytes. (oxjob #576 exact-parity fix, 2026-07-13)
def _widen_floats(dt):
    if isinstance(dt, FloatType):
        return DoubleType()
    if isinstance(dt, StructType):
        return StructType([StructField(f.name, _widen_floats(f.dataType), f.nullable) for f in dt.fields])
    if isinstance(dt, ArrayType):
        return ArrayType(_widen_floats(dt.elementType), dt.containsNull)
    if isinstance(dt, MapType):
        return MapType(_widen_floats(dt.keyType), _widen_floats(dt.valueType), dt.valueContainsNull)
    return dt

_doc_type = df_transformed.schema["_doc"].dataType
df_transformed = df_transformed.withColumn("_doc", F.col("_doc").cast(_widen_floats(_doc_type)))

# Explicit nulls (ignoreNullFields=false) so the JSON matches the ES _source shape,
# where absent-vs-null matters to the API serializer.
df_docs = (
    df_transformed
    .select(
        "work_id",
        F.to_json(F.col("_doc"), {"ignoreNullFields": "false"}).alias("doc"),
        F.to_json(F.col("_doc.ids"), {"ignoreNullFields": "false"}).alias("_ids_json"),  # oxjob #3090: as the doc
        "_ids_isbn",
    )
    # oxjob #3090: ids.isbn, a list, can't sit in the ids string map, so a book's ISBNs are spliced into the serialized ids
    # object: a literal replace of '"ids":{...}' (the work's own openalex URL makes it unique in the doc) with the same
    # object plus "isbn":[...]. Every other doc is unchanged, as is one whose ids is null (a NULL in replace blanks the doc).
    .withColumn("doc", F.expr("""CASE WHEN _ids_isbn IS NULL OR _ids_json IS NULL THEN doc ELSE replace(doc,
        concat('"ids":', _ids_json),
        concat('"ids":', IF(_ids_json = '{}', '{', concat(substring(_ids_json, 1, length(_ids_json) - 1), ',')),
               '"isbn":', to_json(_ids_isbn), '}')) END"""))
    .drop("_ids_json", "_ids_isbn")
    .withColumn("doc_hash", F.xxhash64(F.col("doc")))
    .dropDuplicates(["work_id"])
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stage the transformed docs

# COMMAND ----------

STAGING = BUILD_STAGING if IS_FULL_BUILD else INCR_STAGING
df_docs.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(STAGING)
staged = spark.sql(f"SELECT COUNT(*) AS cnt FROM {STAGING}").collect()[0].cnt
print(f"Staged {staged:,} docs into {STAGING}")

# oxjob #3090: every staged book with ISBNs must carry them in its ids object; a miss means the ids splice above stopped
# matching the serialized doc. Stops the build past 1% of them (a systematic miss), else names the count.
if "isbns" in df.columns:
    _isbn = spark.sql(f"""SELECT COUNT(*) AS books, COUNT_IF(get_json_object(s.doc, '$.ids.isbn') IS NULL) AS missed
        FROM {STAGING} s JOIN {WORKS_TABLE} w ON w.id = s.work_id
        WHERE w.type = 'book' AND SIZE(w.isbns) > 0""").collect()[0]
    print(f"ids.isbn: {_isbn.books - _isbn.missed:,} of {_isbn.books:,} staged books with ISBNs carry them")
    if _isbn.missed > max(10, _isbn.books // 100):
        raise Exception(f"ids.isbn missing from {_isbn.missed:,} of {_isbn.books:,} staged books: the ids splice (oxjob #3090) "
                        "no longer matches the serialized doc")

# COMMAND ----------

# Shared SQL: external-id claims (DOI + PMID, in the URL/term form the API queries — DOI gets
# the https://doi.org/ prefix exactly like the doc transform's ids map; location doi and pmid
# are stored in URL form upstream). A DOI is claimed by every work holding its Crossref/DataCite
# record (a Crossref/DataCite locations[].doi, rk 0) and every work whose ids['doi'] it is (rk 1;
# a repo/MAG/PubMed location's doi is that work's ids['doi'] since oxjob #1616). When several
# works claim a key, the record holder wins, then the lowest work id (Casey, oxjob #1605).
# oxjob #2509: arXiv's DataCite record is merged into arXiv's one location on a work (an arXiv-sourced location
# carrying the 10.48550/arxiv DOI), so that location claims the DOI as the record holder (rk 0); another
# repository's copy carrying it as the work's DOI (#1616) stays rk 1 through ids['doi'].
# oxjob #4437: a zbMATH copy's own DOI (CreateWorksBase keeps it on an arXiv work's zbMATH copy when it is not the work's
# DOI, e.g. 10.16205/j.cnki.cama.2024.0020 on W4224861468) is claimed at rk 2, after the record holder and the work whose
# DOI it is; read in the same pass over the locations. Revert: drop the zbMATH arm and the CASE (rk back to 0).
EXT_ID_CLAIMS = f"""
SELECT l.doi AS ext_id, w.id AS work_id,
  CASE WHEN l.provenance IN (/*DOI_RA*/ 'crossref', 'datacite', 'medra', 'kisti', 'op', 'airiti')
         OR (l.source.id = 'https://openalex.org/S4306400194' AND LOWER(l.doi) LIKE 'https://doi.org/10.48550/arxiv.%')
       THEN 0 ELSE 2 END AS rk
FROM {WORKS_TABLE} w LATERAL VIEW explode(w.locations) x AS l
WHERE w.id IS NOT NULL AND l.doi IS NOT NULL AND (l.provenance IN (/*DOI_RA*/ 'crossref', 'datacite', 'medra', 'kisti', 'op', 'airiti')
  OR (l.source.id = 'https://openalex.org/S4306400194' AND LOWER(l.doi) LIKE 'https://doi.org/10.48550/arxiv.%')
  OR (l.provenance = 'repo' AND l.native_id LIKE 'zbmath:%'))
UNION ALL
SELECT CONCAT('https://doi.org/', ids['doi']) AS ext_id, id AS work_id, 1 AS rk
FROM {WORKS_TABLE} WHERE id IS NOT NULL AND ids['doi'] IS NOT NULL
UNION ALL
SELECT ids['pmid'] AS ext_id, id AS work_id, 0 AS rk
FROM {WORKS_TABLE} WHERE id IS NOT NULL AND ids['pmid'] IS NOT NULL
"""

def ext_id_winners(claims_sql):
    return f"""
SELECT ext_id, MIN(named_struct('rk', rk, 'work_id', work_id)).work_id AS work_id
FROM ({claims_sql})
GROUP BY ext_id
"""

EXT_ID_SOURCE = ext_id_winners(EXT_ID_CLAIMS)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Full build: create shards + id map from scratch

# COMMAND ----------

if IS_FULL_BUILD:
    for s in range(N_SHARDS):
        t = DOCS_TABLE(s)
        spark.sql(f"""
            CREATE OR REPLACE TABLE {t}
            CLUSTER BY (work_id)
            TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
            AS SELECT work_id, doc, doc_hash, current_timestamp() AS updated_at
            FROM {BUILD_STAGING}
            WHERE pmod(work_id, {N_SHARDS}) = {s}
        """)
        spark.sql(f"ALTER TABLE {t} ALTER COLUMN work_id SET NOT NULL")
        spark.sql(f"ALTER TABLE {t} ADD CONSTRAINT lakebase_works_docs_{s}_pk PRIMARY KEY (work_id)")
        cnt = spark.sql(f"SELECT COUNT(*) AS cnt FROM {t}").collect()[0].cnt
        print(f"{t}: {cnt:,} rows")

    spark.sql(f"""
        CREATE OR REPLACE TABLE {IDS_TABLE}
        CLUSTER BY (ext_id)
        TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
        AS SELECT ext_id, work_id, current_timestamp() AS updated_at
        FROM ({EXT_ID_SOURCE})
    """)
    spark.sql(f"ALTER TABLE {IDS_TABLE} ALTER COLUMN ext_id SET NOT NULL")
    spark.sql(f"ALTER TABLE {IDS_TABLE} ADD CONSTRAINT lakebase_works_ids_pk PRIMARY KEY (ext_id)")
    cnt = spark.sql(f"SELECT COUNT(*) AS cnt FROM {IDS_TABLE}").collect()[0].cnt
    print(f"{IDS_TABLE}: {cnt:,} rows")

    spark.sql(f"DROP TABLE IF EXISTS {BUILD_STAGING}")
    print(f"Dropped {BUILD_STAGING}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Incremental: churn-only hash-gated MERGE per shard, then id map
# MAGIC
# MAGIC Daily MERGEs use ONLY the transformed churn as source (file-pruned by work_id
# MAGIC clustering — minutes). Then a targeted delete, every run: the work_ids in the shards or the id map that are not in
# MAGIC `openalex_works` (an id-only anti-join, ~30 s on a warehouse) are deleted by id (oxjob #1099, 2026-10-10: the sweep
# MAGIC used to be the only delete path and fired only when the doc count, taken before the night's inserts, beat the works
# MAGIC count, which a night that mints more works than it deletes never does, so 59,795 merged-away ids kept serving their
# MAGIC old doc through the Lakebase-first single-work read).
# MAGIC The full-table sweep (`NOT MATCHED BY SOURCE`) scans every shard (~90 min observed 2026-07-11) and stays as the
# MAGIC backstop: `run_deletes=true`, or the doc tables still outnumbering `openalex_works` after the targeted delete.

# COMMAND ----------

if not IS_FULL_BUILD:
    for s in range(N_SHARDS):
        t = DOCS_TABLE(s)
        result = spark.sql(f"""
            MERGE INTO {t} AS target
            USING (SELECT work_id, doc, doc_hash FROM {INCR_STAGING} WHERE pmod(work_id, {N_SHARDS}) = {s}) AS source
            ON target.work_id = source.work_id
            WHEN MATCHED AND target.doc_hash <> source.doc_hash THEN
                UPDATE SET doc = source.doc, doc_hash = source.doc_hash, updated_at = current_timestamp()
            WHEN NOT MATCHED THEN
                INSERT (work_id, doc, doc_hash, updated_at)
                VALUES (source.work_id, source.doc, source.doc_hash, current_timestamp())
        """).collect()[0]
        print(f"{t}: updated={result.num_updated_rows:,} inserted={result.num_inserted_rows:,}")

    # Gone works: ids held by a shard or the id map that are no longer in openalex_works (deleted or merged away)
    held = " UNION ALL ".join([f"SELECT work_id FROM {DOCS_TABLE(s)}" for s in range(N_SHARDS)] + [f"SELECT work_id FROM {IDS_TABLE}"])
    spark.sql(f"""
        CREATE OR REPLACE TABLE {GONE_STAGING} AS
        SELECT DISTINCT h.work_id FROM ({held}) h LEFT ANTI JOIN {WORKS_TABLE} w ON w.id = h.work_id
    """)
    n_gone = spark.sql(f"SELECT COUNT(*) AS cnt FROM {GONE_STAGING}").collect()[0].cnt
    print(f"gone works (in the shards or id map, not in {WORKS_TABLE}): {n_gone:,}")
    # a partial openalex_works would read as millions of gone works: stop before deleting (largest planned wave so far,
    # #1581 on 2026-10-08, was 5.76M = 1.2 %); rerun with run_deletes=true once the deletions are confirmed as intended
    # a deleted_works_guard_override pre-clear sanctions the night's planned deletions up to its cap
    deletions_precleared = DELETED_OVERRIDE and (DELETED_CAP is None or n_gone <= DELETED_CAP)
    if n_gone > 0.02 * total_works and not RUN_DELETES and not deletions_precleared:
        raise Exception(
            f"GUARDRAIL: {n_gone:,} docs / id-map works are not in {WORKS_TABLE} (> 2 % of {total_works:,}); nothing deleted. "
            + (f"The deleted_works_guard_override pre-clear caps deletions at {DELETED_CAP:,}. " if DELETED_OVERRIDE and DELETED_CAP is not None else "")
            + "If the deletions are intended, rerun with run_deletes=true or file a deleted_works_guard_override row that covers them."
        )
    if n_gone > 0.02 * total_works and deletions_precleared:
        print(f"{n_gone:,} gone works > 2 % of {total_works:,}: sanctioned by the deleted_works_guard_override pre-clear"
              + (f" (cap {DELETED_CAP:,})" if DELETED_CAP is not None else ""))
    for s in range(N_SHARDS):
        t = DOCS_TABLE(s)
        result = spark.sql(f"""
            DELETE FROM {t} WHERE work_id IN (SELECT work_id FROM {GONE_STAGING} WHERE pmod(work_id, {N_SHARDS}) = {s})
        """).collect()[0]
        print(f"{t} (gone): deleted={result.num_affected_rows:,}")

    # Id map, churn-only: keys the churned works claim now or held as winner, with the winner
    # recomputed over ALL claimants of those keys (a churned claimant can take or give up a key
    # whose other claimants did not churn), plus the keys a gone work held (re-claimed by the work that took its
    # records). A key left pointing at a gone work after that has no claimant and is deleted below.
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW churn_ext_ids AS
        SELECT c.ext_id FROM ({EXT_ID_CLAIMS}) c JOIN {INCR_STAGING} d ON c.work_id = d.work_id
        UNION
        SELECT t.ext_id FROM {IDS_TABLE} t JOIN {INCR_STAGING} d ON t.work_id = d.work_id
        UNION
        SELECT t.ext_id FROM {IDS_TABLE} t JOIN {GONE_STAGING} g ON t.work_id = g.work_id
    """)
    churn_claims = f"""
        SELECT c.* FROM ({EXT_ID_CLAIMS}) c LEFT SEMI JOIN churn_ext_ids k ON c.ext_id = k.ext_id
    """
    result = spark.sql(f"""
        MERGE INTO {IDS_TABLE} AS target
        USING ({ext_id_winners(churn_claims)}) AS source
        ON target.ext_id = source.ext_id
        WHEN MATCHED AND target.work_id <> source.work_id THEN
            UPDATE SET work_id = source.work_id, updated_at = current_timestamp()
        WHEN NOT MATCHED THEN
            INSERT (ext_id, work_id, updated_at) VALUES (source.ext_id, source.work_id, current_timestamp())
    """).collect()[0]
    print(f"{IDS_TABLE} (churn): updated={result.num_updated_rows:,} inserted={result.num_inserted_rows:,}")
    # Keys a churned work gave up, with no claimant left (oxjob #1656): after the MERGE above, a key that still points at
    # a churned work which no longer claims it has no claimant at all (any other claimant would have won it in that
    # MERGE), so only the full sweep removed it, and /works/doi:<a DOI the work no longer carries> kept answering with
    # that work (247,590 such keys on 2026-11-29, 29,393 of them from that night's churn). These are rows the sweep's
    # NOT MATCHED BY SOURCE would delete. Staged first, as the gone works are, so the DELETE reads a fixed key list.
    spark.sql(f"""
        CREATE OR REPLACE TABLE {GIVEN_UP_STAGING} AS
        SELECT t.ext_id FROM {IDS_TABLE} t JOIN {INCR_STAGING} d ON t.work_id = d.work_id
        LEFT ANTI JOIN ({EXT_ID_CLAIMS}) c ON c.ext_id = t.ext_id AND c.work_id = t.work_id
    """)
    result = spark.sql(f"DELETE FROM {IDS_TABLE} WHERE ext_id IN (SELECT ext_id FROM {GIVEN_UP_STAGING})").collect()[0]
    print(f"{IDS_TABLE} (churn, key given up, no claimant left): deleted={result.num_affected_rows:,}")
    spark.sql(f"DROP TABLE IF EXISTS {GIVEN_UP_STAGING}")
    result = spark.sql(f"DELETE FROM {IDS_TABLE} WHERE work_id IN (SELECT work_id FROM {GONE_STAGING})").collect()[0]
    print(f"{IDS_TABLE} (gone, no claimant left): deleted={result.num_affected_rows:,}")
    spark.sql(f"DROP TABLE IF EXISTS {GONE_STAGING}")

    total_docs = sum(
        spark.sql(f"SELECT COUNT(*) AS cnt FROM {DOCS_TABLE(s)}").collect()[0].cnt
        for s in range(N_SHARDS)
    )
    do_deletes = RUN_DELETES or (total_docs > total_works)
    if do_deletes and not RUN_DELETES:
        print(f"Auto-enabling delete sweep: docs total {total_docs:,} > openalex_works {total_works:,} after the targeted delete")
    print(f"docs total: {total_docs:,} | works: {total_works:,} | delete sweep this run: {do_deletes}")

    if do_deletes:
        for s in range(N_SHARDS):
            t = DOCS_TABLE(s)
            result = spark.sql(f"""
                MERGE INTO {t} AS target
                USING (SELECT id FROM {WORKS_TABLE} WHERE id IS NOT NULL AND pmod(id, {N_SHARDS}) = {s}) AS source
                ON target.work_id = source.id
                WHEN NOT MATCHED BY SOURCE THEN DELETE
            """).collect()[0]
            print(f"{t} (sweep): deleted={result.num_deleted_rows:,}")
        result = spark.sql(f"""
            MERGE INTO {IDS_TABLE} AS target
            USING ({EXT_ID_SOURCE}) AS source
            ON target.ext_id = source.ext_id
            WHEN MATCHED AND target.work_id <> source.work_id THEN
                UPDATE SET work_id = source.work_id, updated_at = current_timestamp()
            WHEN NOT MATCHED THEN
                INSERT (ext_id, work_id, updated_at) VALUES (source.ext_id, source.work_id, current_timestamp())
            WHEN NOT MATCHED BY SOURCE THEN DELETE
        """).collect()[0]
        print(f"{IDS_TABLE} (sweep): updated={result.num_updated_rows:,} inserted={result.num_inserted_rows:,} deleted={result.num_deleted_rows:,}")

    spark.sql(f"DROP TABLE IF EXISTS {INCR_STAGING}")

    # Every shard MERGE, the deletes and the id map are in: advance the watermark. Never on id_mod / ids_table /
    # rows_table runs. The ES works and locations syncs MERGE their own rows of this table the same night, hence the retry.
    if ON_WATERMARK:
        _stamp = f"{run_started_at:%Y-%m-%d %H:%M:%S}"
        for _attempt in range(3):
            try:
                spark.sql(f"""MERGE INTO {SYNC_STATE_TABLE} AS t
USING (SELECT '{SYNC_STATE_KEY}' AS index_name, TIMESTAMP'{_stamp}' AS last_sync_started_at,
              current_timestamp() AS updated_at) AS s
ON t.index_name = s.index_name
WHEN MATCHED THEN UPDATE SET t.last_sync_started_at = s.last_sync_started_at, t.updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT (index_name, last_sync_started_at, updated_at)
VALUES (s.index_name, s.last_sync_started_at, s.updated_at)
""")
                break
            except Exception as e:
                if _attempt == 2:
                    raise
                print(f"Watermark MERGE attempt {_attempt + 1} failed ({e}); retrying in 30 s")
                time.sleep(30)
        print(f"Watermark {SYNC_STATE_KEY} -> {_stamp}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Report

# COMMAND ----------

shard_counts = [
    spark.sql(f"SELECT COUNT(*) AS cnt FROM {DOCS_TABLE(s)}").collect()[0].cnt
    for s in range(N_SHARDS)
]
ids_count = spark.sql(f"SELECT COUNT(*) AS cnt FROM {IDS_TABLE}").collect()[0].cnt
print(f"Shard counts: {[f'{c:,}' for c in shard_counts]}")
print(f"Total docs: {sum(shard_counts):,} (openalex_works: {total_works:,})")
print(f"Id map: {ids_count:,}")
if sum(shard_counts) != total_works:
    print(f"WARNING: shard total differs from openalex_works by {total_works - sum(shard_counts):,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Trigger Lakebase synced-table refreshes (end2end only)
# MAGIC
# MAGIC Triggered-mode synced tables refresh on demand; this starts all 9 pipeline updates and
# MAGIC returns WITHOUT waiting — the Postgres apply can run 4h+ on spike days (7.7M rows/shard
# MAGIC took 4h33m on 2026-07-15) and holding this cluster idle to poll for it blocked end2end.
# MAGIC Each run instead verifies the PREVIOUS run's updates before triggering: a FAILED or
# MAGIC CANCELED refresh fails this task a day late, which is the alerting channel. A refresh
# MAGIC still RUNNING from yesterday is skipped (its CDF cursor advances next run), not an error.
# MAGIC Requires the synced tables to exist (created in oxjob #576 step 4).

# COMMAND ----------

if TRIGGER_SYNCS:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.errors import ResourceConflict

    SYNCED_TABLES = [f"openalex.lakebase.lakebase_works_docs_{s}" for s in range(N_SHARDS)] + [
        "openalex.lakebase.lakebase_works_ids"
    ]

    w = WorkspaceClient()
    failed_prev = {}
    still_running = []
    for name in SYNCED_TABLES:
        st = w.database.get_synced_database_table(name=name)
        pid = getattr(st.data_synchronization_status, "pipeline_id", None) or getattr(
            getattr(st, "spec", None), "pipeline_id", None
        )
        if not pid:
            raise Exception(f"Could not resolve pipeline id for synced table {name}: {st}")

        latest = w.pipelines.list_updates(pipeline_id=pid, max_results=1).updates or []
        prev_state = latest[0].state.value if latest else None
        if prev_state in ("FAILED", "CANCELED"):
            failed_prev[name] = prev_state

        try:
            w.pipelines.start_update(pipeline_id=pid)
            print(f"Triggered refresh: {name} (pipeline {pid})")
        except ResourceConflict as e:
            still_running.append(name)
            print(f"Skipped {name}: previous update still applying ({e})")

    if still_running:
        print(f"{len(still_running)} refresh(es) still applying yesterday's changes: {still_running}")
    if failed_prev:
        raise Exception(
            f"Previous synced-table refresh(es) ended dirty (found at trigger time, one run late): {failed_prev}"
        )
    print(f"{len(SYNCED_TABLES) - len(still_running)}/{len(SYNCED_TABLES)} refreshes triggered (not awaited)")
