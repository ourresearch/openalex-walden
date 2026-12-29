from .normalize import *
from .text_clean import (clean_text, clean_title, decode_formula_codes, drop_wrap_whitespace, fix_hidden_words,
                         map_private_use, space_sentence_joins, strip_abstract_heading, strip_tags)

def clean_abstract_text(abstract_string_input, _rounds=3):
    # Shared cleaner: the searched `abstract`/`fulltext` ES fields and the
    # `abstract_inverted_index` MUST derive from identical text. If they don't,
    # a JATS tag between two words pushes a token position into the searched
    # field that is absent from the inverted index, so an exact-phrase query
    # the inverted index says should match silently fails (oxjob 191.1, Case 1).
    import re

    if not abstract_string_input or not isinstance(abstract_string_input, str):
        return None

    # oxjob #807: decode HTML entities + repair mojibake + strip ALL tags before the
    # JATS/whitespace pass. clean_text is idempotent (this fn is applied twice on the
    # abstract path — once here, once inside f_generate_inverted_index) and strips tags
    # LAST so entity-encoded markup is neutralized (inert). The residual JATS/<p> regex
    # below is now redundant with strip_tags but kept as belt-and-suspenders.
    abstract_s = drop_wrap_whitespace(clean_text(abstract_string_input))  # oxjob #2570

    abstract_s = re.sub(
        r"\n|\t|<jats:[^>]*?>|</jats:[^>]*?>|<p>|</p>",
        " ",
        abstract_s,
    )

    abstract_s = " ".join(abstract_s.split()).strip()

    # oxjob #2729: invisible characters inside and at the edge of a word, printed line-break splits ('deficien- cies');
    # before the heading strip ('Ab\u00adstract.' is a heading too) and the sentence rule, so both see whole words. A
    # text they change is cleaned again from the top: a stray soft hyphen can hide mojibake from repair_mojibake (its
    # 0xAD byte breaks the round trip), so the result is a fixpoint of this function.
    hidden = fix_hidden_words(abstract_s)
    if hidden != abstract_s and _rounds > 0:
        return clean_abstract_text(hidden, _rounds - 1)
    abstract_s = hidden

    abstract_s = strip_abstract_heading(abstract_s)  # oxjob #2059

    # oxjob #2689: after the heading strip, so a second pass sees the same text (idempotent)
    abstract_s = space_sentence_joins(abstract_s)

    return abstract_s if abstract_s else None

def clean_if_hidden_words(abstract_s):
    """oxjob #2729, for the stored-text rebuilds: the whole cleaner's text when fix_hidden_words changes this stored
    abstract (so the stored text becomes what ingest gives today), else None (leave the row as it is). A text that
    cleans to nothing also gives None."""
    if not isinstance(abstract_s, str) or fix_hidden_words(abstract_s) == abstract_s:
        return None
    return clean_abstract_text(abstract_s)

def clean_if_formula_codes(abstract_s):
    """oxjob #3426, for the stored-text rebuilds: the whole cleaner's text when the formula-code or private-use rules
    change this stored abstract ('/spl mu/m' -> 'μm', a Symbol-font alpha -> 'α'), else None (leave the row as it is).
    A text that cleans to nothing also gives None."""
    if not isinstance(abstract_s, str):
        return None
    for s in (abstract_s, strip_tags(abstract_s)):   # a tag can sit inside a code: 'Ga/sub <i>x</i>/In'
        if map_private_use(decode_formula_codes(s)) != s:
            return clean_abstract_text(abstract_s)
    return None

def _inverted_index_from_cleaned(abstract_s):
    """Index builder over ALREADY-CLEANED text. Split out (oxjob #881) so the main UDF does not
    pay a redundant second cleaning pass per abstract."""
    import json
    from collections import OrderedDict

    if not abstract_s:
        return None

    invertedIndex = OrderedDict()
    words = abstract_s.split()
    for i, word in enumerate(words):
        if word not in invertedIndex:
            invertedIndex[word] = []
        invertedIndex[word].append(i)

    return json.dumps(invertedIndex, ensure_ascii=False) if invertedIndex else None


def f_generate_inverted_index(abstract_string_input):
    # public signature unchanged: raw text in, cleans then inverts (used standalone by the
    # maintenance notebooks). The enrichment UDF below calls the builder directly on its
    # already-cleaned series instead.
    return _inverted_index_from_cleaned(clean_abstract_text(abstract_string_input))

@F.pandas_udf(StringType())
def udf_f_generate_inverted_index(abstract_series: pd.Series) -> pd.Series: # Name matches your original UDF variable
    # This Pandas UDF calls your 'f_generate_inverted_index' Python function
    return abstract_series.apply(f_generate_inverted_index)

@F.pandas_udf(StringType())
def udf_clean_abstract_text(text_series: pd.Series) -> pd.Series:
    # Same JATS/whitespace cleaning as the inverted index, for the searched
    # `abstract`/`fulltext` fields so the two stay byte-for-byte consistent.
    return text_series.apply(clean_abstract_text)

# Single Arrow pass producing both abstract outputs. The cleaner is idempotent,
# so inverting the cleaned text is byte-identical to inverting the original.
abstract_features_struct_type = StructType([
    StructField("abstract", StringType(), True),
    StructField("abstract_inverted_index", StringType(), True),
])

@F.pandas_udf(abstract_features_struct_type)
def udf_abstract_features(abstract_series: pd.Series) -> pd.DataFrame:
    cleaned = abstract_series.apply(clean_abstract_text)
    inverted = cleaned.apply(_inverted_index_from_cleaned)
    return pd.DataFrame({"abstract": cleaned, "abstract_inverted_index": inverted})

@F.pandas_udf(StringType())
def udf_clean_title(title_series: pd.Series) -> pd.Series:
    # oxjob #807: clean the DISPLAY title (HTML entities + mojibake + strip-all-tags).
    # Applied AFTER create_merge_column so the matching key (normalized_title / merge_key)
    # is still derived from the original title -> zero identity/matching change.
    return title_series.apply(clean_title)

def transform_struct(col_name, source_struct, target_struct):
    target_fields = {f.name: f for f in target_struct.fields}
    source_fields = {f.name: f for f in source_struct.fields}
    expressions = []
    for field_name, field in target_fields.items():
        if field_name in source_fields:
            if isinstance(field.dataType, StructType):
                expressions.append(
                    transform_struct(f"{col_name}.{field_name}", source_fields[field_name].dataType, field.dataType)
                )
            else:
                expressions.append(F.col(f"{col_name}.{field_name}").cast(field.dataType).alias(field_name))
        else:
            expressions.append(F.lit(None).cast(field.dataType).alias(field_name))
    return F.struct(*expressions).alias(col_name)

def transform_array_of_structs(col_name, source_array, target_array):
    target_fields = target_array.elementType.fields
    source_fields = {f.name: f for f in source_array.elementType.fields}
    struct_fields_expr = []
    for field in target_fields:
        if field.name in source_fields:
            if isinstance(field.dataType, StructType):
                nested_expr = transform_struct("x." + field.name, source_fields[field.name].dataType, field.dataType)
                struct_fields_expr.append(f"{nested_expr} AS {field.name}")
            else:
                struct_fields_expr.append(f"x.{field.name} AS {field.name}")
        else:
            struct_fields_expr.append(f"CAST(NULL AS STRING) AS {field.name}")
    struct_expr = f"STRUCT({', '.join(struct_fields_expr)})"
    return F.expr(f"TRANSFORM({col_name}, x -> {struct_expr})").alias(col_name)

def align_column(col_name, source_type, target_type):
    if isinstance(target_type, StructType) and isinstance(source_type, StructType):
        return transform_struct(col_name, source_type, target_type)
    elif isinstance(target_type, ArrayType) and isinstance(source_type, ArrayType):
        if isinstance(target_type.elementType, StructType) and isinstance(source_type.elementType, StructType):
            return transform_array_of_structs(col_name, source_type, target_type)
        else:
            return F.col(col_name).cast(target_type)
    else:
        return F.col(col_name).cast(target_type)

def apply_walden_schema(df, schema):
    schema_fields = {field.name: field for field in schema.fields}
    source_schema_fields = {field.name: field for field in df.schema.fields}
    aligned_columns = []
    for col_name, target_field in schema_fields.items():
        if col_name in source_schema_fields:
            aligned_columns.append(align_column(col_name, source_schema_fields[col_name].dataType, target_field.dataType))
        else:
            aligned_columns.append(F.lit(None).cast(target_field.dataType).alias(col_name))
    return df.select(*aligned_columns)

def apply_initial_processing(df_input, source_key, target_walden_schema):
    """
    Applies Walden schema alignment, source-specific fixes, and DOI normalization.
    Relies on apply_walden_schema and normalize_doi_spark_col from utils.
    """
    df = df_input.withColumn("provenance", F.lit(source_key))

    if source_key == "repo_backfill":
        df = df.withColumn("ids", F.when(
            (F.col("native_id").like("oai:arXiv.org:%")) & (F.expr("exists(ids, x -> x['namespace'] = 'doi')") == False),
            F.array_union(F.col("ids"), F.array(F.struct(
                F.regexp_replace(F.col("native_id"), "oai:arXiv.org:", "10.48550/arxiv.").alias("id"),
                F.lit("doi").alias("namespace"), F.lit("self").alias("relationship"))))
        ).otherwise(F.col("ids")))
    
    df_aligned = apply_walden_schema(df, target_walden_schema) 

    if source_key == "landing_page": 
        df_aligned = df_aligned.withColumn("authors",
            F.transform( F.col("authors"), lambda auth_s: F.struct(
                auth_s.getItem("given").alias("given"), auth_s.getItem("family").alias("family"),
                auth_s.getItem("name").alias("name"), auth_s.getItem("orcid").alias("orcid"),
                F.transform( auth_s.getItem("affiliations"), lambda aff_s: F.struct(
                    aff_s.getItem("name").alias("name"), 
                    F.lit(None).cast(StringType()).alias("department"), 
                    F.lit(None).cast(StringType()).alias("ror_id"))
                ).alias("affiliations"), 
                auth_s.getItem("is_corresponding").cast(BooleanType()).alias("is_corresponding"))))
    
    df_doi_normalized = df_aligned.withColumns({
        "native_id": F.when(F.col("native_id_namespace") == "doi", normalize_doi_spark_col(F.col("native_id"))).otherwise(F.col("native_id")),
        "ids": F.transform(F.col("ids"), lambda x: F.struct(
            F.when(x.getItem("namespace") == "doi", normalize_doi_spark_col(x.getItem("id"))).otherwise(x.getItem("id")).alias("id"),
            x.getItem("namespace").alias("namespace"), x.getItem("relationship").alias("relationship")))})
    return df_doi_normalized


def enrich_with_features_and_author_keys(df_input, authors_udf=None):
    """
    Enriches the DataFrame with author keys (using a Pandas UDF for author name parsing)
    and other derived features like abstract_inverted_index, authors_exist, etc.
    """
    # This function now expects that the udf_last_name_only Pandas UDF is defined
    # (e.g., in utils.normalize or utils.parsing) and imported into this transform module.
    # Or, the DLT notebook itself defines the Pandas UDFs and passes them as arguments here.
    # For simplicity, let's assume they are imported and available.
    
    # authors_udf: authors_row_udf for serverless pipelines with hyperauthorship rows (Repo, oxjob #2198)
    df_with_enriched_authors = df_input.withColumn(
        "authors", (authors_udf or udf_last_name_only)(F.col("authors"))
    )
    
    df_with_enriched_authors = df_with_enriched_authors.withColumn(
        "_abstract_features", udf_abstract_features(F.col("abstract")) # PANDAS UDF
    )

    df_final_enriched = df_with_enriched_authors.withColumns({
        # oxjob 191.1: clean JATS/<p>/whitespace out of `abstract` at the same point
        # the inverted index is built, so the stored abstract and the inverted index
        # derive from identical text.
        "abstract": F.col("_abstract_features.abstract"),
        "abstract_inverted_index": F.col("_abstract_features.abstract_inverted_index"),
        "authors_exist": F.expr("concat_ws('', authors[0].given, authors[0].family, authors[0].name) != ''"),
        "affiliations_exist": F.expr("exists(authors, author -> nvl(size(author.affiliations), 0) > 0 AND exists(author.affiliations, aff -> aff.name is not null or aff.department is not null or aff.ror_id is not null))"),
        "is_corresponding_exists": F.exists(F.col("authors"), lambda x: x.getItem("is_corresponding") == True), 
        "best_doi": F.when(F.col("native_id_namespace") == "doi", F.col("native_id")).otherwise(F.element_at(F.expr("filter(ids, id_struct -> id_struct.namespace == 'doi')"), 1).getField("id"))
    }).drop("_abstract_features")
    return df_final_enriched


def apply_final_merge_key_and_filter(df_enriched_input, keep_when=None):
    MERGE_COL = "merge_key"

    """
    Applies the create_merge_column logic and the final filtering logic.
    Assumes create_merge_column is available (e.g. imported from utils.dataframe or defined in normalize).
    """
    df_with_merge_key = create_merge_column(df_enriched_input)

    _has_key = F.expr(
        f"({MERGE_COL}.doi is not null) or " +
        f"({MERGE_COL}.pmid is not null) or " +
        f"({MERGE_COL}.arxiv is not null) or " +
        f"(({MERGE_COL}.title_author is not null and {MERGE_COL}.title_author <> ''))"
    )
    # oxjob #881: keep_when lets CDF delete events through. A delete carries the pre-image of a
    # record we are removing precisely because it is junk, so it fails this filter and the
    # deletion would silently never reach apply_changes. Default None = unchanged behaviour for
    # every other ingest.
    df_filtered = df_with_merge_key.filter(_has_key if keep_when is None else (keep_when | _has_key))

    # oxjob #807: clean the display title LAST — merge_key above was built from the
    # original title, so this changes only what's shown/searched, never work identity.
    return df_filtered.withColumn("title", udf_clean_title(F.col("title")))
