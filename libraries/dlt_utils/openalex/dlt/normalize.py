import pyspark.sql.functions as F
from pyspark.sql.types import *
from nameparser import HumanName # Will be installed via pipeline libraries

import re
import unicodedata
from functools import reduce, lru_cache
import pandas as pd

# Walden Schema definition (as per your Locations.py)
# This is the target schema for the first major normalization step.
# It does NOT initially contain authors_exist or authors.author_key as per your notebook.
# These will be added in subsequent transformations.
walden_works_schema = StructType([
    StructField("provenance", StringType(), True), StructField("native_id", StringType(), True),
    StructField("native_id_namespace", StringType(), True), StructField("title", StringType(), True),
    StructField("normalized_title", StringType(), True),
    StructField("authors", ArrayType(StructType([
        StructField("given", StringType(), True), StructField("family", StringType(), True),
        StructField("name", StringType(), True), StructField("orcid", StringType(), True),
        StructField("affiliations", ArrayType(StructType([
            StructField("name", StringType(), True), StructField("department", StringType(), True),
            StructField("ror_id", StringType(), True)])), True),
        StructField("is_corresponding", BooleanType(), True)
    ])), True),
    StructField("ids", ArrayType(StructType([
        StructField("id", StringType(), True), StructField("namespace", StringType(), True),
        StructField("relationship", StringType(), True)])), True),
    StructField("raw_native_type", StringType(), True), StructField("type", StringType(), True), StructField("version", StringType(), True),
    StructField("license", StringType(), True), StructField("language", StringType(), True),
    StructField("published_date", DateType(), True), StructField("created_date", DateType(), True),
    StructField("updated_date", DateType(), True), StructField("issue", StringType(), True),
    StructField("volume", StringType(), True), StructField("first_page", StringType(), True),
    StructField("last_page", StringType(), True), StructField("is_retracted", BooleanType(), True),
    StructField("abstract", StringType(), True), StructField("source_name", StringType(), True),
    StructField("publisher", StringType(), True),
    StructField("funders", ArrayType(StructType([
        StructField("doi", StringType(), True), StructField("ror", StringType(), True),
        StructField("name", StringType(), True), StructField("awards", ArrayType(StringType(), True), True)
    ])), True),
    StructField("references", ArrayType(StructType([
        StructField("doi", StringType(), True), StructField("pmid", StringType(), True),
        StructField("arxiv", StringType(), True), StructField("title", StringType(), True),
        StructField("authors", StringType(), True), StructField("year", StringType(), True),
        StructField("raw", StringType(), True)
    ])), True),
    StructField("urls", ArrayType(StructType([
        StructField("url", StringType(), True), StructField("content_type", StringType(), True)
    ])), True),
    StructField("mesh", StringType(), True), StructField("is_oa", BooleanType(), True),
    StructField("ingested_at", TimestampType(), True)
])


# --- last_name_only UDF and its helpers (VERBATIM) ---
def remove_latin_characters(author):
    if author and any("\u0080" <= c <= "\u02AF" for c in author):
        author = (
            unicodedata.normalize("NFKD", author)
            .encode("ascii", "ignore")
            .decode("ascii")
        )
    return author

def remove_author_prefixes(author):
    if not author: return ""
    prefixes = ["None ", "Array "]
    for prefix in prefixes:
        if author.startswith(prefix):
            author = author.replace(prefix, "")
    return author

def clean_author_name(author_name):
    if not author_name: return ""
    return re.sub(r"[ \-‐.'' ́>]", "", author_name).strip()

# Pure function of the input string, so memoizable. Cached per Python worker
# process; worker reuse keeps it warm across batches for a whole pipeline run.
@lru_cache(maxsize=500_000)
def _last_name_only_cached(author):
    author = remove_latin_characters(author)
    author = remove_author_prefixes(author)
    author_name_obj = HumanName(author)
    first_name = clean_author_name(author_name_obj.first)
    last_name = clean_author_name(author_name_obj.last)
    first_initial = first_name[0] if first_name else ""
    return ( f"{last_name};{first_initial}", f"{first_name}", f"{last_name}" )

def last_name_only(author):
    if not author:
        return ["", "", ""]
    return list(_last_name_only_cached(author))

# Schema for the enriched author struct (output of the author processing Pandas UDF)
# This MUST match the structure of the dictionaries returned by the Pandas UDF's internal logic
# AND the walden_work_schema's authors element type plus author_key.
enriched_author_struct_type = StructType([
    StructField("given", StringType(), True),
    StructField("family", StringType(), True),
    StructField("name", StringType(), True),
    StructField("orcid", StringType(), True),
    StructField("affiliations", walden_works_schema["authors"].dataType.elementType["affiliations"].dataType, True), 
    StructField("is_corresponding", BooleanType(), True), 
    StructField("author_key", StringType(), True)
])

# removed lower() that exists/used by Locations Parsed
# if there are any that need to be adjusted, let's deal with that outside of DLTs and preserve fidelity of data
def clean_native_id(df, column_name="native_id"): # NOT USED by Crossref or Datacite
    return (
            df.withColumn(column_name, F.regexp_replace(F.col(column_name), r"https?://", ""))
            .withColumn(column_name, F.regexp_replace(F.col(column_name), r"/+$", ""))
            .withColumn(column_name, F.regexp_replace(F.col(column_name), r"[^a-zA-Z0-9./:-]", ""))
    )

# oxjob #1864: a related id is never the record's own (Casey 2026-10-07, dedup charter). DataCite carries its
# relatedIdentifiers in `ids` with their relationType, so a Dagstuhl paper that `Cites` arXiv:1810.04805 got
# merge_key.arxiv = BERT's id and MapWorkIds' arxiv tier merged it into BERT (27,360 DataCite rows on 15,172 works;
# 53,147 more on PMIDs, mostly datasets `IsDerivedFrom` an article). Only these relations say the id names the same
# item; NULL / 'None' are sources that tag no relation (Crossref, PubMed, repo, MAG, PDF).
MERGE_KEY_IDENTITY_RELATIONS = ("self", "none", "isidenticalto", "isvariantformof", "isoriginalformof",
                                "isversionof", "hasversion", "isnewversionof", "ispreviousversionof")


def merge_key_id_filter(namespace):
    """SQL lambda: the record's `ids` in `namespace` that may feed merge_key (identity relations only).

    arXiv also takes an id the record itself declares with an identity relation on its arXiv DOI: Dagstuhl (DROPS) tags a
    paper's own full version `Cites arXiv:2311.15883` next to `IsVersionOf 10.48550/arXiv.2311.15883` (1,987 LIPIcs /
    OASIcs papers on their preprint's work, 26 Oct), and the arxiv tier is how they join that preprint at arrival.
    """
    rels = ", ".join(f"'{r}'" for r in MERGE_KEY_IDENTITY_RELATIONS)
    declared = ""
    if namespace == "arxiv":
        declared = (f" or exists(ids, y -> y.namespace = 'doi' and y.relationship is not null"
                    f" and lower(y.relationship) in ({rels})"
                    f" and lower(y.id) = concat('10.48550/arxiv.', lower(regexp_replace(x.id, '(?i)^arxiv:|v[0-9]+$', ''))))")
    return (f"filter(ids, x -> x.namespace = '{namespace}' and x.id is not null "
            f"and (x.relationship is null or lower(x.relationship) in ({rels}){declared}))")


# oxjob #1940: arXiv's own DataCite record (DOI 10.48550/arXiv.<id>) names its paper only in that DOI, so it carried no
# merge_key.arxiv (0 of 3,222,679 on 30 Oct) and MapWorkIds could join it to the paper's arXiv record (`oai:arXiv.org:<id>`,
# key `arXiv:<id>`) only by title: 139,059 sat on a second work. Every live arXiv DOI is lowercase and matches one of
# these two id shapes; arXiv DOIs carry no version suffix. `[.]` instead of `\.` keeps the SQL free of escapes.
ARXIV_DOI_PATTERN = "^10[.]48550/arxiv[.]([a-z][a-z.-]*/[0-9]{7}|[0-9]{4}[.][0-9]{4,5})$"


def arxiv_key_from_own_doi(doi_sql):
    """SQL: `arXiv:<id>` (the form arXiv's OAI records carry) when the DOI is arXiv's DOI for paper <id>, else NULL."""
    d = f"lower(trim({doi_sql}))"
    return (f"CASE WHEN {d} RLIKE '{ARXIV_DOI_PATTERN}' "
            f"THEN concat('arXiv:', regexp_extract({d}, '{ARXIV_DOI_PATTERN}', 1)) END")


def create_merge_column(df, MERGE_COLUMN_NAME="merge_key"):
    # oxjob #880 (Casey 2026-09-03): title_author is a title-derived key or NULL, nothing else.
    # The old first branch wrote native_id + provenance for bad/short/NULL titles so those
    # records would mint without merging; that decision now belongs to MapWorkIds (the
    # LENGTH > 20 guard parks short keys, bad_titles is checked there). A title that
    # normalizes to nothing gives no key, and has_key drops the record like an untitled one.
    return (
        df
            # decided together with Casey to keep only one native_id
            # can apply more deduplication cleaning if needed in later steps
            # removed lower() - it lowercases URLs from PDF and causes a JSON discrepancy + other ids may be case-sensitive
            .withColumn("native_id", F.trim(F.col("native_id")))
            .withColumn("_title_key",
                F.when(F.col("authors_exist") == False, F.col("normalized_title"))
                 .otherwise(F.concat_ws("_", F.col("normalized_title"), F.col("authors").getItem(0).getField("author_key"))))
            .withColumn(MERGE_COLUMN_NAME,
                F.struct(
                    F.element_at(F.expr("filter(ids, x -> x.namespace = 'doi' and x.id is not null)"), 1).getField("id").alias("doi"),
                    F.element_at(F.expr(merge_key_id_filter("pmid")), 1).getField("id").alias("pmid"),
                    # oxjob #1940: a record whose own DOI is arXiv's DOI for a paper is that arXiv paper
                    F.coalesce(
                        F.element_at(F.expr(merge_key_id_filter("arxiv")), 1).getField("id"),
                        F.expr(arxiv_key_from_own_doi(
                            "element_at(filter(ids, x -> x.namespace = 'doi' and x.id is not null), 1).id")),
                    ).alias("arxiv"),
                    F.when(F.coalesce(F.col("normalized_title"), F.lit("")) == "", F.lit(None).cast("string"))
                     .otherwise(F.col("_title_key"))
                     .alias("title_author")
                )
            ).drop("_title_key")
    )
# normalize title and types UDFs

def clean_html(raw_html):
    cleanr = re.compile(r'<\w+.*?>')
    cleantext = re.sub(cleanr, '', raw_html)
    return cleantext

# oxjob #880: digits are identity (`Folder 1983: Scan 29`, `Graduate Catalog 2009-2011`,
# `HII 2927`) -- stripping them collapsed thousands of distinct records onto one work.
def remove_everything_but_alphanumerics(input_string):
    if input_string:
        return "".join(e for e in input_string if e.isalpha() or e.isdigit())
    return ""

def remove_accents(text):
    normalized = unicodedata.normalize('NFD', text)
    return ''.join(char for char in normalized if unicodedata.category(char) != 'Mn')

def normalize_title(title):
    if not title:
        return ""

    if isinstance(title, bytes):
        title = str(title, 'ascii')

    text = title[0:500]

    text = text.lower()

    # handle unicode characters
    text = remove_accents(text)

    # remove HTML tags
    text = clean_html(text)

    # remove articles and common prepositions
    text = re.sub(r"\b(the|a|an|of|to|in|for|on|by|with|at|from|\n)\b", "", text)

    # remove everything except letters and digits
    text = remove_everything_but_alphanumerics(text)

    return text.strip()

def normalize_license(text):
    if not text:
        return None

    normalized_text = text.replace(" ", "").replace("-", "").lower()

    license_lookups = [
        # publisher-specific
        ("elsevier.com/openaccess/userlicense", None),
        ("pubs.acs.org/page/policy/authorchoice_termsofuse.html", "other-oa"),
        # oxjob #1228: a publisher's own licence for its paid open access option, registered only on OA articles,
        # counts as open (help.openalex.org Licenses: publisher-specific open licences, like ACS AuthorChoice above).
        # IEEE OAPA.html (IEEE.html, the copyright transfer, stays unmapped); Optica #VOR-OA (#VOR, #AM, #GOV and
        # #OPG-OO stay unmapped). Keep in step with the copies in PDF.py and RepoBackfill.py (oxjob #991).
        ("licenseinformation/oapa.html", "other-oa"),
        ("10.1364/oa_license_v1#voroa", "other-oa"),
        ("10.1364/oa_license_v2#voroa", "other-oa"),
        ("arxiv.orgperpetual", "other-oa"),
        ("arxiv.orgnonexclusive", "other-oa"),
        # oxjob #1169: the UK Open Government Licence (nationalarchives.gov.uk/doc/open-government-licence) and the
        # Open Government Licence - Canada (open.canada.ca/en/open-government-licence-canada) are open licences like
        # CC BY; Crown-copyright articles and Natural Resources Canada's GEOSCAN reports (10.4095) carry them.
        ("opengovernmentlicence", "other-oa"),
        ("opengovernmentlicense", "other-oa"),
        
        # creative Commons licenses
        # Text form ("CC BY-NC-ND 4.0") and URL form
        # ("creativecommons.org/licenses/by-nc-nd/4.0") differ once hyphens are
        # stripped, so each flavor needs both keys. Longest-first.
        ("ccbyncnd", "cc-by-nc-nd"),
        ("licenses/byncnd", "cc-by-nc-nd"),
        ("ccbyncsa", "cc-by-nc-sa"),
        ("licenses/byncsa", "cc-by-nc-sa"),
        ("ccbynd", "cc-by-nd"),
        ("licenses/bynd", "cc-by-nd"),
        ("ccbysa", "cc-by-sa"),
        ("licenses/bysa", "cc-by-sa"),
        ("ccbync", "cc-by-nc"),
        ("licenses/bync", "cc-by-nc"),
        ("ccby", "cc-by"),
        # plain BY needs a trailing boundary, or a malformed flavor
        # (licenses/by-n345667c-nd) resolves to the most permissive answer.
        ("creativecommons.org/licenses/by/", "cc-by"),
        ("licenses/by/", "cc-by"),
        ("licenses/by4", "cc-by"),
        ("licenses/by3", "cc-by"),
        ("licenses/by2", "cc-by"),
        ("licenses/by1", "cc-by"),
        
        # public domain
        ("publicdomain", "public-domain"),

        # open Access patterns
        ("infoeureposematicsaccess", "other-oa"),
        ("openaccess", "other-oa"),
        
        # software/Dataset licenses
        ("mit ", "mit"),
        ("gpl3", "gpl-3"),
        ("gpl2", "gpl-2"),
        ("gpl", "gpl"),
        ("apache2", "apache-2.0")
    ]

    for lookup, license in license_lookups:
        if lookup in normalized_text:
            if license == "public-domain" and "worksnotinthepublicdomain" in normalized_text:
                continue
            return license
    return None

# --- DOI Normalization (Spark native version for DLT - no UDF needed) ---
def normalize_doi_spark_col(doi_string_col_expr):
    return F.regexp_replace(
        F.regexp_extract(
            F.lower(F.trim(F.regexp_replace(doi_string_col_expr, " ", ""))),
            r"(10\.\d+/[^\s]+)", 1),
        r"\u0000", "")
    
def _enrich_author(author):
    """One author dict -> the enriched author dict (parsed given/family, display name, author_key)."""
    # Select raw name string
    raw_name = author.get("name")
    if not raw_name:
        raw_given = author.get("given", "") or ""
        raw_family = author.get("family", "") or ""
        raw_name = f"{raw_given} {raw_family}".strip()

    # Parse components
    try:
        parsed_components = last_name_only(raw_name)
        author_key = parsed_components[0].lower() if parsed_components[0] else None
        given_clean = parsed_components[1]
        family_clean = parsed_components[2]
    except Exception:
        author_key = None
        given_clean = author.get("given", "")
        family_clean = author.get("family", "")

    # Reconstruct display name: prioritize original "name" if present
    display_name = author.get("name")
    if not display_name:
        display_name = f"{raw_given} {raw_family}".strip()

    # Normalize is_corresponding to boolean
    is_corr = author.get("is_corresponding")
    if isinstance(is_corr, str):
        is_corr = is_corr.lower() == "true"
    elif not isinstance(is_corr, bool):
        is_corr = None

    return {
        "given": given_clean,
        "family": family_clean,
        "name": display_name,
        "orcid": author.get("orcid"),
        "affiliations": author.get("affiliations"),
        "is_corresponding": is_corr,
        "author_key": author_key,
    }


@F.pandas_udf(ArrayType(enriched_author_struct_type))
def udf_last_name_only(authors_arrays_series: pd.Series) -> pd.Series:
    return pd.Series([None if author_list is None else [None if a is None else _enrich_author(a) for a in author_list]
                      for author_list in authors_arrays_series])


_ENRICHED_AUTHOR_FIELDS = [f.name for f in enriched_author_struct_type.fields]


def enrich_author_rows(author_list):
    """authors_row_udf's body: a list of author Rows -> a list of enriched author tuples (struct field order)."""
    if author_list is None:
        return None
    return [None if a is None else tuple(_enrich_author(a.asDict()).get(f) for f in _ENRICHED_AUTHOR_FIELDS)
            for a in author_list]


# oxjob #2198: udf_last_name_only as a plain (non-Arrow) Python UDF, same output. Serverless ignores
# spark.sql.execution.arrow.maxRecordsPerBatch (1 Dec, set to 125: batches of 9-4,096 rows), and a 1,000-row Arrow batch
# of hyperauthorship rows needs ~2.8 GB in Python against serverless's 1 GiB UDF sandbox. A plain UDF gets small batches.
authors_row_udf = F.udf(enrich_author_rows, ArrayType(enriched_author_struct_type), useArrow=False)


@F.pandas_udf(StringType())
def normalize_license_udf(license_series: pd.Series) -> pd.Series:
    # This Pandas UDF calls your original 'normalize_license' Python function
    return license_series.apply(normalize_license)

@F.pandas_udf(StringType())
def normalize_title_udf(title_series: pd.Series) -> pd.Series:
    # This Pandas UDF calls your original 'normalize_title' Python function
    return title_series.apply(normalize_title)