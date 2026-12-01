# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.53-py3-none-any.whl

# COMMAND ----------

import re
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, ArrayType, BooleanType, TimestampType

from openalex.dlt.normalize import normalize_license_udf, walden_works_schema
from openalex.dlt.transform import apply_initial_processing, apply_final_merge_key_and_filter, enrich_with_features_and_author_keys


# COMMAND ----------

import dlt

# COMMAND ----------

MAX_ABSTRACT_LENGTH = 65535
MAX_AUTHOR_NAME_LENGTH = 1000
MAX_AFFILIATION_STRING_LENGTH = 1000

# COMMAND ----------

@dlt.table(
    comment="Landing page data streamed from Parseland results",
    table_properties={
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    },
    partition_cols=["native_id_namespace"]
)
def landing_page_parsed():
    return (
        spark.readStream
            .format("delta")
            .table("openalex.parseland.parsed_pages")
            .withColumn("ingested_at", F.current_timestamp())
    )

@dlt.table(
    name="landing_page_staged",
    comment="Intermediate staging table for landing page works",
    temporary=True
)
def landing_page_staged():
    # Fetch outcome for the page this parse came from, aggregated per taxicab_id (~0.6% of
    # ids repeat). Backfill html.gz reparses have no taxicab row; those count as clean.
    fetch_status = (
        spark.read.table("openalex.taxicab.taxicab_results")
        .groupBy("taxicab_id")
        .agg(F.max(
            F.when((F.col("status_code") == 200) & ~F.coalesce(F.col("is_soft_block"), F.lit(False)), 1)
             .otherwise(0)
        ).alias("fetch_ok"))
    )
    return (
        dlt.read_stream("landing_page_parsed")
        .join(fetch_status, "taxicab_id", "left")
        .select(
            F.col("url").alias("native_id"),
            F.lit("url").alias("native_id_namespace"),
            F.col("authors"),
            F.array(
                F.struct(
                    F.col("url").alias("id"),
                    F.lit("url").alias("namespace"),
                    F.lit("self").alias("relationship")
                ),
                F.struct(
                    F.col("native_id").alias("id"),
                    F.col("native_id_namespace").alias("namespace"),
                    F.lit(None).alias("relationship")
                ),
                F.struct(
                    F.concat(F.col("taxicab_id"), F.lit(".html.gz")).alias("id"),
                    F.lit("docs.html").alias("namespace"),
                    F.lit(None).alias("relationship")
                )
            ).alias("ids"),
            F.col("version"),
            F.when(
                F.col("license") == "other-oa",  # need to set to None due to parseland detection too broad
                F.lit(None)
            ).otherwise(
                normalize_license_udf(F.col("license"))
            ).alias("license"),
            F.when(
                F.length(F.col("abstract")) > MAX_ABSTRACT_LENGTH,
                F.substring(F.col("abstract"), 1, MAX_ABSTRACT_LENGTH)
            ).otherwise(F.col("abstract")).alias("abstract"),
            # oxjob #2215: the page's reference list, only when Parseland has positive evidence the page shows the
            # whole list (references_complete; a sample or a "show more" list is never used). Page order, each entry's
            # verbatim text and the DOI the page links for it (bare, may be NULL), in the common record's reference
            # struct. CreateSuperLocations ranks it below Crossref, repository and PDF lists (references_priority 3),
            # so it fills only works with no other list. No list, or an empty one, stays NULL.
            # Revert: drop this column (landing_page_combined keeps it, all NULL from then on).
            F.when(
                F.coalesce(F.col("references_complete"), F.lit(False)) & (F.size(F.col("references")) > 0),
                F.transform(F.array_sort(F.col("references")), lambda r: F.struct(
                    r["doi"].alias("doi"),
                    F.lit(None).cast(StringType()).alias("pmid"),
                    F.lit(None).cast(StringType()).alias("arxiv"),
                    F.lit(None).cast(StringType()).alias("title"),
                    F.lit(None).cast(StringType()).alias("authors"),
                    F.lit(None).cast(StringType()).alias("year"),
                    r["raw"].alias("raw"),
                ))
            ).alias("references"),
            F.expr("""
                array_distinct(
                    array_union(
                        coalesce(urls, array()),
                        array_union(
                            CASE WHEN url IS NOT NULL THEN
                                array(struct(url as url, 'html' as content_type))
                            ELSE array()
                            END,
                            CASE WHEN resolved_url IS NOT NULL THEN
                                array(struct(resolved_url as url, 'html' as content_type))
                            ELSE array()
                            END
                        )
                    )
                )
            """).alias("urls"),
            F.when(
                F.col("license").isNotNull() &
                F.lower(F.col("license")).like("%cc%"),
                F.lit(True)
            ).otherwise(F.lit(False)).alias("is_oa"),
            # oxjob #837: dates derive from stored parse time, never processing time —
            # a refresh replays them instead of restamping the whole corpus. Capped at
            # ingest time: a future-dated parse could never be superseded.
            F.least(F.col("parsed_date"), F.col("ingested_at")).alias("updated_date"),
            F.least(F.col("parsed_date"), F.col("ingested_at")).alias("created_date"),
            F.least(F.col("parsed_date"), F.col("ingested_at")).alias("parsed_ts"),
            F.col("had_error"),
            F.col("ingested_at"),
            F.col("fetch_ok"),
        )
        .filter(
            # Keep every clean parse, including an empty one: a page that no longer exposes
            # authors, abstract or licence must be able to clear the stored values. Only a
            # fetch that proved nothing is dropped (parser error, non-200, soft block), so a
            # bot block still cannot overwrite good data.
            (F.col("had_error") == False) &
            (F.col("fetch_ok").isNull() | (F.col("fetch_ok") == 1))
        )
        .drop("fetch_ok")
    )

# COMMAND ----------

@dlt.view(
    name="landing_page_backfill",
    comment="Landing page backfill view"
)
def landing_page_backfill():
    return (
        spark.readStream
        .format("delta")
        .option("skipChangeCommits", "true")
        .table("openalex.landing_page.landing_page_works_backfill")
        .withColumn("license",
            F.when(
                F.col("license") == "other-oa",
                F.lit(None)
            ).otherwise(normalize_license_udf(F.col("license")))
        )
        .withColumn("ingested_at", F.current_timestamp())
    )

@dlt.table(
    name="landing_page_combined",
    comment="Combined data from staged and backfill sources"
)
def landing_page_combined():
    staged_data = dlt.read_stream("landing_page_staged")
    backfill_data = dlt.read_stream("landing_page_backfill")
    return staged_data.unionByName(backfill_data, allowMissingColumns=True)

# COMMAND ----------

# oxjob #837: total-order dedup sequence — parsed_ts is the interim lead until #844
# stamps harvested_at into parsed_pages (then: struct(harvested_at, parsed_ts, hash)).
def _with_total_order_sequence(df, lead_col):
    hash_cols = [c for c, t in df.dtypes if not t.startswith("map") and not c.startswith("_")]
    return df.withColumn("_sequence", F.struct(
        lead_col.alias("lead"),
        F.xxhash64(*[F.col(f"`{c}`") for c in hash_cols]).alias("content_hash"),
    ))

@dlt.table(name="landing_page_enriched",
           comment="Landing page data after full parsing and author/feature enrichment.")
def landing_page_enriched():
    # oxjob #2198: a batch arrives as one large file, so the UDFs below ran on one core (227 s on 1 Dec). The merge's
    # sequence is a total order (parse time, row hash), so spreading the rows can't change which row wins.
    df_parsed_input = dlt.read_stream("landing_page_combined").repartition(32)
    schema_with_parsed_ts = StructType(
        walden_works_schema.fields + [StructField("parsed_ts", TimestampType(), True)]
    )
    df_walden_works_schema = apply_initial_processing(df_parsed_input, "landing_page", schema_with_parsed_ts)

    # enrich_with_features_and_author_keys is imported from your openalex.dlt.transform
    # It applies udf_last_name_only (Pandas UDF) and udf_f_generate_inverted_index (Pandas UDF)
    df_enriched = enrich_with_features_and_author_keys(df_walden_works_schema)
    return _with_total_order_sequence(
        # Landing pages carry no title, so a page whose only identifier is a PMH id has no
        # merge key (oxjob #880 removed the native_id fallback) and has_key would drop it --
        # every repository landing page, 238M rows. It attaches to its repository record
        # downstream by that id, so keep it with title_author NULL.
        apply_final_merge_key_and_filter(
            df_enriched,
            keep_when=F.expr("exists(ids, x -> x.namespace = 'pmh')"),
        ),
        # backfill rows have no parsed_ts; their stored updated_date (midnight after the
        # DATE cast) anchors them, so a same-day live parse beats its backfill twin
        F.coalesce(F.col("parsed_ts"), F.col("updated_date").cast("timestamp")),
    )

dlt.create_streaming_table(
    name="landing_page_works",
    comment="Final landing page works table with unique records",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
        "quality": "gold"
    }
)

dlt.apply_changes(
    target="landing_page_works",
    source="landing_page_enriched",
    keys=["native_id"],
    sequence_by="_sequence",
    except_column_list=["_sequence", "parsed_ts"],
    # The newest parse replaces the whole row, NULLs included. ignore_null_updates=True kept
    # old abstracts/licences alive under a re-parse that no longer found them.
    ignore_null_updates=False
)
