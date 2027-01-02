# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.66-py3-none-any.whl

# COMMAND ----------

import dlt
import pyspark.sql.functions as F
from pyspark.sql.types import *
from pyspark.sql.functions import pandas_udf
import pandas as pd

import re
import unicodedata
import html
from functools import reduce

from openalex.dlt.normalize import normalize_title_udf, normalize_license_udf, walden_works_schema, authors_row_udf
from openalex.dlt.transform import apply_initial_processing, apply_final_merge_key_and_filter, enrich_with_features_and_author_keys
from openalex.dlt.repo_types import best_type_udf
from openalex.dlt.repo_filters import (apply_repo_policy_filters, apply_endpoint_filters, kug_phaidra_drop_sql,
                                        kug_phaidra_types_sql, kug_phaidra_year_sql, first_title_sql,
                                        MIN_TITLE_LENGTH)
from openalex.dlt.repo_ids import extract_ids_udf
from openalex.dlt.title_language import OJS_ID_PATTERN, declared_title_udf
from openalex.dlt.oai_ids import read_endpoint_hosts, with_rekeyed_native_id

# oxjob #933: repositories that host only open content attest OA on their own. OSTI is
# the origin of its reports (10.2172) and DOE data-centre DOIs, but a record carrying a
# publisher's DOI is a pointer at a paywalled article; those get OA only from a PDF the
# PDF pipeline actually fetched (composed in CreateSuperLocations).
OSTI_ORIGIN_DOI_PREFIXES = "2172|25582|17188|11578|5439|18429|15121|21947|25585|17190|17182|15485|18141|15473|34664|7910"
# oxjob #1407: reads oai_identifier, the RAW header id. native_id may be re-keyed from a placeholder
# host to the endpoint's own host, and an unanchored RLIKE on that host ('osti', 'zenodo') must not
# flip is_oa. Keep byte-identical with RepoBackfill.py.
TRUSTED_HOST_IS_OA_EXPR = f"""
    size(split(oai_identifier, ':')) >= 2 AND (
      lower(split(oai_identifier, ':')[1]) RLIKE 'arxiv|pubmedcentral|europepmc|biorxiv|medrxiv|zenodo|open-science\\\\.canada'
      OR (
        lower(split(oai_identifier, ':')[1]) RLIKE 'osti'
        AND NOT exists(ids, x -> x.namespace = 'doi'
                             AND NOT lower(x.id) RLIKE '(^|doi\\\\.org/)10\\\\.({OSTI_ORIGIN_DOI_PREFIXES})/')
      )
    )
"""
# oxjob #1773 (card C66744747ce, decided 14 Dec 2026; ZD 21970): EPFL Infoscience copies are open on EPFL's own per-record
# label, not on the source-wide open flag (S4306400487), which comes off the same night this reaches the records. Its oai_dc
# never lists files or rights, but EPFL puts every record that holds a public full-text file in the OAI set
# 'fulltext-public' (set 'fulltext' = holds a file, public or not). Checked against EPFL's own oai_openaire COAR access
# right on 30 Nov 2026 (oxjob #1165 work/infoscience_oai_2026-11-30): metadata-only and restricted records serve no free
# file 40/40; open ones serve a free file 40/40, but for a master thesis, a lecture or a book that file was a cover image,
# a thumbnail or slides 6 times in 9 ("images or slides alone are not the paper"), so those types open only through a PDF
# we fetched (composed in CreateSuperLocations) or a licence. Reads the RAW header id (oxjob #1407).
# The regex uses [.] for a literal dot, so it reads the same whatever Spark's string-literal escaping setting.
# Images only (22 Dec 2026, oxjob #1773 flag-off step f): EPFL's oai_dc lists a record's files in dc:relation as
# https://infoscience.epfl.ch/record/N/files/<name>. Of the 56,285 records the rule opened on 21 Dec, 260 list only image
# files (a book cover, a title page, a screenshot, a table-of-contents graphic: W3023279060's chapter lists only Cover.JPG):
# "images alone are not the paper", so such a record does not open here. A poster or a still image is the work itself and
# still opens (16 posters). A record that lists no file is not touched (it opens on the set, as before).
# Revert: drop this constant and its .when() in is_oa below (the flag must go back on the same night); for the images
# hold alone, drop the last AND NOT (...) block.
INFOSCIENCE_PUBLIC_FILE_EXPR = """
    lower(oai_identifier) RLIKE '^oai:infoscience[.](epfl[.]ch|tind[.]io):'
    AND array_contains(coalesce(set_spec, CAST(array() AS ARRAY<STRING>)), 'fulltext-public')
    AND NOT arrays_overlap(
      filter(transform(coalesce(raw_native_types, CAST(array() AS ARRAY<STRING>)), x -> lower(trim(x))), x -> x IS NOT NULL),
      array('master thesis', 'lecture', 'book'))
    AND NOT (
      size(filter(coalesce(`ns0:metadata`.`ns1:dc`.`dc:relation`, CAST(array() AS ARRAY<STRING>)),
                  x -> lower(x) RLIKE '/record/[^/]+/files/')) > 0
      AND forall(filter(coalesce(`ns0:metadata`.`ns1:dc`.`dc:relation`, CAST(array() AS ARRAY<STRING>)),
                        x -> lower(x) RLIKE '/record/[^/]+/files/'),
                 x -> lower(x) RLIKE '[.](jpe?g|png|gif|tiff?|bmp|webp|svg)([?#].*)?$')
      AND NOT arrays_overlap(
        filter(transform(coalesce(raw_native_types, CAST(array() AS ARRAY<STRING>)), x -> lower(trim(x))), x -> x IS NOT NULL),
        array('conference poster', 'still image')))
"""
# oxjob #1344: PubMed Central / Europe PMC version from the record's own OAI setSpec. PMC oai_dc
# never states a version, so the regex in detect_version_* fell through to submittedVersion for
# ~2.9M works. The set names the kind of deposit: funder author-manuscript sets (>=99.6% carry a
# PubMed NIHMS/UKMS/CAMS/HALMS manuscript id; gatesmanu 63/110), preprint sets, or a journal set
# (publisher deposit). NULL for non-PMC records and PMC records with no setSpec -> the regex
# decides, as before. Keep byte-identical with the other ingest notebook. Reads the RAW id (oxjob #1407).
PMC_VERSION_FROM_SET_SPEC_EXPR = """
    CASE WHEN (lower(oai_identifier) LIKE 'oai:pubmedcentral.nih.gov:%' OR lower(oai_identifier) LIKE 'oai:europepmc.org:%')
              AND size(set_spec) > 0 THEN
      CASE WHEN arrays_overlap(set_spec, array('nihpa','wtpa','hhspa','epapa','nistpa','vapa','capmc','nasapa',
                                                'hhmipa','hal','hrams','dhspa','asms','gatesmanu','manusctipt'))
             THEN 'acceptedVersion'
           WHEN arrays_overlap(set_spec, array('biorxiv','medrxiv','ressq','arxiv','ssrn','chemrxiv'))
             THEN 'submittedVersion'
           ELSE 'publishedVersion'
      END
    END
"""



def normalize_language_code(lang_code):
    """
    Normalize language codes to ISO 639-1 two-letter lowercase format.
    Handles ISO 639-1 (two-letter), ISO 639-2/T (three-letter), and common variations.
    """
    if not lang_code or not isinstance(lang_code, str):
        return None

    lang_code = lang_code.strip().lower()
    
    # remove any [[iso]] prefix
    if "[[iso]]" in lang_code:
        lang_code = lang_code.replace("[[iso]]", "")
        
    # handle special cases
    if lang_code in ["null", "und", "other"]:
        return None
    
    # handle codes with regional variants
    if "_" in lang_code:
        lang_code = lang_code.split("_")[0]
        
    # handle multiple codes (e.g., "tr; en")
    if ";" in lang_code:
        lang_code = lang_code.split(";")[0].strip()

    # full names to codes mapping
    names_to_codes = {
        "english": "en",
        "spanish": "es",
        "french": "fr",
        "german": "de",
        "chinese": "zh",
        "russian": "ru",
        "japanese": "ja",
        "arabic": "ar",
        "portuguese": "pt",
        "italian": "it",
    }

    # ISO 639-2 to ISO 639-1 mapping
    three_to_two = {
        # most common languages first for quick matches
        "eng": "en", "fra": "fr", "spa": "es", "deu": "de", "rus": "ru",
        "zho": "zh", "jpn": "ja", "ara": "ar", "por": "pt", "ita": "it",
        # additional languages
        "abk": "ab", "aar": "aa", "afr": "af", "aka": "ak", "alb": "sq",
        "amh": "am", "arg": "an", "arm": "hy", "asm": "as", "ava": "av",
        "ave": "ae", "aym": "ay", "aze": "az", "bam": "bm", "bak": "ba",
        "baq": "eu", "bel": "be", "ben": "bn", "bih": "bh", "bis": "bi",
        "bos": "bs", "bre": "br", "bul": "bg", "bur": "my", "cat": "ca",
        "cha": "ch", "che": "ce", "nya": "ny", "chi": "zh", "chu": "cu",
        "chv": "cv", "cor": "kw", "cos": "co", "cre": "cr", "hrv": "hr",
        "cze": "cs", "dan": "da", "div": "dv", "dut": "nl", "dzo": "dz",
        "epo": "eo", "est": "et", "ewe": "ee", "fao": "fo", "fij": "fj",
        "fin": "fi", "fre": "fr", "fry": "fy", "ful": "ff", "geo": "ka",
        "ger": "de", "gla": "gd", "gle": "ga", "glg": "gl", "glv": "gv",
        "gre": "el", "grn": "gn", "guj": "gu", "hat": "ht", "hau": "ha",
        "heb": "he", "her": "hz", "hin": "hi", "hmo": "ho", "hun": "hu",
        "ice": "is", "ido": "io", "iii": "ii", "iku": "iu", "ile": "ie",
        "ina": "ia", "ind": "id", "ipk": "ik", "isl": "is", "jav": "jv",
        "kan": "kn", "kau": "kr", "kas": "ks", "kaz": "kk", "khm": "km",
        "kik": "ki", "kin": "rw", "kir": "ky", "kom": "kv", "kon": "kg",
        "kor": "ko", "kua": "kj", "kur": "ku", "lao": "lo", "lat": "la",
        "lav": "lv", "lim": "li", "lin": "ln", "lit": "lt", "ltz": "lb",
        "lub": "lu", "lug": "lg", "mac": "mk", "mah": "mh", "mal": "ml",
        "mao": "mi", "mar": "mr", "may": "ms", "mlg": "mg", "mlt": "mt",
        "mon": "mn", "nau": "na", "nav": "nv", "nbl": "nr", "nde": "nd",
        "ndo": "ng", "nep": "ne", "nno": "nn", "nob": "nb", "nor": "no",
        "oji": "oj", "ori": "or", "orm": "om", "oss": "os", "pan": "pa",
        "per": "fa", "pli": "pi", "pol": "pl", "pus": "ps", "que": "qu",
        "roh": "rm", "rum": "ro", "run": "rn", "sag": "sg", "san": "sa",
        "sin": "si", "slo": "sk", "slv": "sl", "sme": "se", "smo": "sm",
        "sna": "sn", "snd": "sd", "som": "so", "sot": "st", "srd": "sc",
        "srp": "sr", "ssw": "ss", "sun": "su", "swa": "sw", "swe": "sv",
        "tah": "ty", "tam": "ta", "tat": "tt", "tel": "te", "tgk": "tg",
        "tgl": "tl", "tha": "th", "tib": "bo", "tir": "ti", "ton": "to",
        "tsn": "tn", "tso": "ts", "tuk": "tk", "tur": "tr", "twi": "tw",
        "uig": "ug", "ukr": "uk", "urd": "ur", "uzb": "uz", "ven": "ve",
        "vie": "vi", "vol": "vo", "wel": "cy", "wln": "wa", "wol": "wo",
        "xho": "xh", "yid": "yi", "yor": "yo", "zha": "za", "zul": "zu"
    }
    
    # check if it's already a valid two-letter code
    if len(lang_code) == 2:
        return lang_code
        
    # check full names
    if lang_code in names_to_codes:
        return names_to_codes[lang_code]
        
    # check three-letter codes
    if len(lang_code) == 3:
        return three_to_two.get(lang_code)
        
    return None

def detect_version_from_metadata(metadata_string, native_id):
    """
    Detect version from stringified metadata and native_id based on regex patterns
    Returns 'acceptedVersion', 'publishedVersion', or 'submittedVersion'
    """
    
    ACCEPTED_VERSION_REPOS = [
        "oai:catalog.lib.kyushu-u.ac.jp",
        "oai:cronfa.swan.ac.uk",
        "oai:dora",
        "oai:e-space.mmu.ac.uk",
        "oai:hrcak.srce.hr",
        "oai:infocom.co.jp",
        "oai:library.wur.nl",
        "oai:lirias2repo.kuleuven.be",
        "oai:mro.massey.ac.nz",
        "oai:raumplan.iaus.ac.rs",
        "oai:repository.arizona.edu",
        "oai:repository.cardiffmet.ac.uk",
        "oai:researchbank.swinburne.edu.au",
        "oai:researchonline.gcu.ac.uk",
        "oai:rke.abertay.ac.uk",
        "oai:shura.shu.ac.uk",
        "oai:taju.uniarts.fi"
    ]
    
    if native_id:
        native_id_str = str(native_id)
        for repo in ACCEPTED_VERSION_REPOS:
            if native_id_str.startswith(repo + ":"):
                return "acceptedVersion"
    
    if not metadata_string:
        return "submittedVersion"
    
    search_text = str(metadata_string).lower()
    
    accepted_patterns = [
        r"accepted.?version",
        r"version.?accepted", 
        r"accepted.?manuscript",
        r"peer.?reviewed",
        r"refereed/peer-reviewed"
    ]
    
    for pattern in accepted_patterns:
        if re.search(pattern, search_text, re.IGNORECASE | re.MULTILINE | re.DOTALL):
            return "acceptedVersion"
    
    published_patterns = [
        r"publishedversion",
        r"published.*version",
        r"version.*published"
    ]
    
    for pattern in published_patterns:
        if re.search(pattern, search_text, re.IGNORECASE | re.MULTILINE | re.DOTALL):
            return "publishedVersion"
    
    return "submittedVersion"

normalize_language_code_udf = F.udf(normalize_language_code, StringType())
detect_version_udf = F.udf(detect_version_from_metadata, StringType())

# COMMAND ----------

# IDs UDF

url_pattern = r"(https?://\S+|www\.\S+)"

# oxjob #2965 (ZD 26648): Higher Education Press's journal platform names an article's page by its DOI, and prints some
# DOIs with spaces in the page's address too ('https://cjournal.hep.com.cn/2095-1566/CN/10.3868 / j.issn.2095-1566.2022.01.009').
# url_pattern stops at the first space, so all 235 such records of 伤害医学 got one cut address (.../CN/10.3868, a 404) and,
# keyed on it, one work between them: 262 records of 3 HEP journals, 259 of them with no work (23 Dec 2026). The page opens
# when each space is sent as %20 (9 of 9 sampled, each the record's own title); with the spaces dropped it is a 404. Scoped
# to HEP's DOI-path pages: over all repo_items, 651,728 records carry an identifier URL with whitespace inside, often
# 'URL (PDF)', where the cut is right; this rule changes those 262 and no other. Java's \s and \S (ASCII), as url_pattern.
# Revert: drop this step and its use in _identifier_urls.
HEP_DOI_PATH_URL = r"^https?://c?journal\.hep\.com\.cn/\S+/10\.[0-9]{4,}"
HEP_URL_SPACES = r"\s+(?=\S)"


def hep_spaced_url(x):
  """A dc:identifier that is a DOI-path page on HEP's platform, with each whitespace run inside sent as %20; else x."""
  return F.when(x.rlike(HEP_DOI_PATH_URL), F.regexp_replace(x, HEP_URL_SPACES, "%20")).otherwise(x)


# COMMAND ----------

# oxjob #227: prefixes the oai_dc wrapper gets besides ns1 (why: repository_schema below), in coalesce order.
DC_WRAPPER_ALIASES = ("ns2:dc", "ns3:dc", "dc:dc")

# The Dublin Core record's fields, the same under every wrapper prefix.
_dc_record_struct = StructType([
            StructField("dc:title", StringType(), True),
            StructField("dc:creator", ArrayType(StringType()), True),
            StructField("dc:contributor", ArrayType(StringType()), True),
            StructField("dc:subject", ArrayType(StringType()), True),
            StructField("dc:description", ArrayType(StringType()), True),
            StructField("dc:source", StringType(), True),
            StructField("dc:date", ArrayType(StringType()), True),
            StructField("dc:type", ArrayType(StringType()), True),
            StructField("dc:identifier", ArrayType(StringType()), True),
            StructField("dc:language", StringType(), True),
            StructField("dc:format", ArrayType(StringType()), True),
            StructField("dc:publisher", StringType(), True),
            StructField("dc:rights", ArrayType(StringType()), True),
            # Licence carried outside dc:rights. The harvester re-serialises records with
            # ElementTree, which names unregistered namespaces ns0, ns1, ... in order of first
            # use, so this matches the SERIALISED PREFIX, not the namespace URI: dcterms lands
            # as ns4 in every harvested file that carries accessRights/license (Persee:
            # dcterms:accessRights = "Content available online under CC BY-NC-SA 3.0 (...)"
            # behind a copyright line in dc:rights; Pure: dcterms:license). Files that bind
            # dcterms to another nsN are not covered (3 of 8,485 sampled files, isPartOf only).
            # Text only: an element's attributes (DOAB's licenseCondition uri=...) are dropped
            # by StringType, the row is not corrupted.
            StructField("ns4:accessRights", ArrayType(StringType()), True),
            StructField("ns4:license", ArrayType(StringType()), True),
            StructField("dc:relation", ArrayType(StringType()), True)
        ])

# oxjob #3361: _dc_record_struct is the shape the tables store; the files are read with this one. dc:source and dc:title
# are single strings in the stored shape, and Spark's XML reader keeps the LAST of a repeated element in a string field:
# OJS sends its citation first and its ISSNs after it, so every OJS record kept an ISSN and lost "Journal; Vol. 4 No. 8
# (2025); 80-83". Read as lists here; fold_dc_wrapper stores the last value in the old field and the whole list beside it.
# oxjob #1965: dc:language too (an OJS record names one per file). Never read an element here as a struct to get its
# attributes (xml:lang): Spark then drops the text around an inline tag ('Growth of <i>E. coli</i> in milk' -> 'in milk').
DC_REPEATED = {"dc:source": "dc_sources", "dc:title": "dc_titles", "dc:language": "dc_languages"}  # element: its list's column
_dc_read_struct = StructType([
    StructField(f.name, ArrayType(StringType()), True) if f.name in DC_REPEATED else f for f in _dc_record_struct.fields])

repository_schema = StructType([
    StructField("ns0:header", StructType([
        # StructField("@status", StringType(), True),
        StructField("ns0:identifier", StringType(), True),
        StructField("ns0:datestamp", TimestampType(), True),
        StructField("ns0:setSpec", ArrayType(StringType()), True)
    ]), True),
    StructField("ns0:metadata", StructType([
        StructField("ns1:dc", _dc_read_struct, True),
        # oxjob #227: the same record under the other prefixes its wrapper gets in a harvested file. ElementTree names
        # a namespace ns<count of namespaces seen so far, registered ones included>, so the oai_dc wrapper is ns1 only
        # when nothing else came first: xsi:schemaLocation on <metadata> (WestminsterResearch, EPrints) makes it ns2,
        # dc and xsi both make it ns3. A wrapper in the dc-elements namespace itself, <dc xmlns="http://purl.org/dc/
        # elements/1.1/"> instead of <oai_dc:dc> (IRUA, UAntwerp: every record since at least Jan 2025), is stored as
        # <dc:dc>, "dc" being ElementTree's registered prefix. ns1:dc came back NULL for all of them: no title, so
        # repo_parsed dropped the record (19,253 IRUA rows, 0 parsed). Read only here: fold_dc_wrapper() moves the
        # one present into ns1:dc before anything is stored, so no table gains a column.
        *[StructField(name, _dc_read_struct, True) for name in DC_WRAPPER_ALIASES],
    ]), True)
])


def fold_dc_wrapper(df):
  """oxjob #227: `ns0:metadata` as stored, struct<ns1:dc>: the oai_dc wrapper under whichever prefix the file gave it
  (ns1:dc, else DC_WRAPPER_ALIASES in order). Applied where the raw files are read (repo_items, RepoReparse.py), so
  tables keep their schema and every reader of `ns0:metadata`.`ns1:dc` sees these records too. A record with no
  <metadata> (deleted) stays NULL.
  oxjob #3361: dc:source and dc:title, read as lists (_dc_read_struct), go back to the one string the tables store: the
  last value, as the string read kept it (journal matching and titles read it). A record that repeats the element keeps
  every value, in order, in the top-level dc_sources / dc_titles; NULL when there is one value or none. The citation
  parse reads dc_sources; the title comes from dc_titles (oxjob #1965, parse_repo_records).
  oxjob #1965: dc:language the same way (dc_languages)."""
  dc = F.coalesce(*[F.col(f"`ns0:metadata`.`{name}`") for name in ("ns1:dc", *DC_WRAPPER_ALIASES)])
  for name, column in DC_REPEATED.items():
    values = dc.getField(name)
    df = df.withColumn(column, F.when(F.size(values) > 1, values))
    dc = dc.withField(f"`{name}`", F.try_element_at(values, F.lit(-1)))
  return df.withColumn("ns0:metadata", F.when(F.col("`ns0:metadata`").isNotNull(), F.struct(dc.alias("ns1:dc"))))

# COMMAND ----------

MAX_TITLE_LENGTH = 5000
MAX_ABSTRACT_LENGTH = 10000
MAX_AUTHOR_NAME_LENGTH = 500
MAX_AFFILIATION_STRING_LENGTH = 1000

# CC0 named as text in dc:rights: the normaliser knows the CC0 URL and the words "public domain"
# only. Whole-value forms seen in the corpus (whitespace collapsed, lower-cased, trailing period
# stripped); a bare token would also match revocations such as "In Copyright - The CC0 1.0
# Universal license was removed from this item". The value is checked as a whole, so a
# sentence that merely mentions CC0 does not count.
CC0_TEXT_PATTERNS = (
    r"^(creative commons |cc |licen[cs]e:? ?)?cc0([- ]1\.0)?( universal| universell| uniwersalna| παγκόσμια| public domain dedication)?( \(cc0([- ]1\.0)?\))?$"
    r"|^cc-?zero$|^creative commons \(cc0\)$|^creative commons zero v?1\.0 universal( \(cc0[- ]1\.0\))?$"
    r"|^cc0:? creative commons zero( 1\.0)?( universal)?$|^cc0[- ]?(1\.0 )?no rights reserved$|^no rights reserved \(cc0( 1\.0)?\)$"
    r"|^https?://(spdx\.org|choosealicense\.com)/licenses/cc0-1\.0(\.html)?/?$|^https?://api\.github\.com/licenses/cc0-1\.0$"
    r"|^https?://(www\.)?opendefinition\.org/licenses/cc-zero/?$"
    r"|^dedicaci[óo]n de dominio p[úu]blico 1\.0 universal\.? \(cc0\)$|^uznanie cc0 1\.0 universal \(cc0 1\.0\) przekazanie do domeny publicznej$"
)
# Whole values only. The full CC0 legal-code text, the deed sentence ("To the extent possible under
# law, X has waived ...") and per-item statements ("Items in this record are available as ...") are
# deliberately not matched: an open-ended prefix would also accept a negated or qualified sentence.
# A dc:rights value that restricts access blocks every fallback below (not the dc:rights pick
# itself, whose behaviour is unchanged). Tested on the normalised form (spaces/hyphens removed).
RIGHTS_RESTRICTED_PATTERN = r"restrictedaccess|closedaccess|embargoedaccess|rightsstatements\.org/vocab/inc|incopyright"

# --- gallica public domain (oxjob #4085): start. RepoBackfill.py holds the same expression, byte for byte ---
# oxjob #4085: Gallica, the French national library's digital library, writes its rights twice, 'domaine public' then
# 'public domain' (the normaliser knows only the English words, and reads only the first value), so about 140K visible
# works read closed though anyone can read the scan. A record of a scan (ark types bpt6k and bd6t, printed books and
# papers; btv1b, manuscripts, maps, coins) whose every dc:rights value says public domain is an open copy, licence
# public-domain. Checked 2 Jan 2027 signed out through the library's image API: the middle page opened for 184 of 184
# random closed works undated or before 1956, and 127 of 130 from 1956 on (2 restricted, 1 server error). By ark type
# because the record alone opens nothing (Jason, 22 Oct 2026): bc6p (born-digital reports) lists no pages there, and
# 'conditions spécifiques d'utilisation' / 'restricted use' stays closed. This repository only: Deep Blue has records
# whose first value is 'research only in the Reading Room' and a later one public domain. Revert: drop this block and
# its one use.
GALLICA_PUBLIC_DOMAIN_EXPR = """
    lower(oai_identifier) RLIKE '^oai:bnf[.]fr:gallica/ark:/12148/(bpt6k|bd6t|btv1b)'
    AND size({rights}) > 0
    AND forall({rights}, v -> coalesce(lower(trim(v)) IN ('domaine public', 'public domain'), false))
"""
# --- gallica public domain (oxjob #4085): end ---

# --- cc licence block (oxjob #2516): start. RepoBackfill.py holds the same block, byte for byte ---
# oxjob #2516: a Creative Commons licence a dc:rights value states without a creativecommons.org URL. EPrints exports
# its licence codes (cc_by_4, cc_by_nc_nd, cc_by_nc_sa_4_0: underscores, which normalize_license never matched), and
# many repositories write the licence in words ("Creative Commons Attribution 4.0 International", "Atribución-
# NoComercial-SinDerivadas 3.0 España", "Creative Commons - Namensnennung 4.0"), or after a copyright line. Pure Python;
# notebooks/ingest/tests/test_repo_cc_licence.py runs it and checks RepoBackfill.py holds the same block.
# Read in this order: a CC code or abbreviation (cc by-nc-nd, cc_by_4, CCBYNC, spdx CC-BY-SA-4.0); the EPrints CC0 codes;
# the licence's name in words. The name must follow "Creative Commons" or "CC" in the value, or be the whole value
# ("Attribution-NonCommercial 4.0 International"). Its elements are read only as a chain right after the Attribution
# element, so prose after the name ("... Attribution License, which permits commercial and non-commercial use") adds
# nothing. No Attribution element, or ND with SA, names no licence ("Creative Commons", "Title 17 ... unless on a
# Creative Commons license"). Licences that reuse the BY-NC-ND letters (KOGL BY-NC-ND) never match: the letters must
# follow "CC" or "Creative Commons".
# A dc:rights value that restricts access keeps a licence read here off the record: RIGHTS_RESTRICTED_PATTERN plus the
# COAR closed / restricted / embargoed URIs and "metadata only", tested on the same form (lower case, no spaces/hyphens).
CC_RIGHTS_BLOCK_PATTERN = RIGHTS_RESTRICTED_PATTERN + r"|coar/access_right/c_(?:14cb|16ec|f1cf)|metadataonly"
# A prompt to pick a licence names none: "Bitte wählen Sie eine Lizenz aus: (Unsere Empfehlung: CC-BY)" (Bremen).
CC_PROMPT_RE = re.compile(r"w[äa]hlen sie|empfehlung|please (?:choose|select)|we recommend|recommended licen")
# "cc_by_og" is not CC BY: DERA's EPrints code for the UK Open Government Licence (its pages say so).
CC_CODE_RE = re.compile(r"(?<![a-z0-9])cc[\s:-]*by((?:[\s/-]*(?:nc|nd|sa)(?![a-z]))*)(?![a-z])(?!\s*og(?![a-z]))")
CC_NAMED_BY_RE = re.compile(r"creative[\s-]*commons?[\s:-]*(?:licen[cs]e[\s:-]*)?(?:«\s*)?by((?:[\s/-]*(?:nc|nd|sa)(?![a-z]))*)(?![a-z])")
CC_ZERO_RE = re.compile(r"^cc[\s-]*(?:zero|public[\s-]*domain)$")
# A whole value that is only the letters: "by-nc-nd", "BY-SA 4.0".
CC_BARE_LETTERS_RE = re.compile(r"^by((?:[\s/-]+(?:nc|nd|sa))+)(?:\s*v?\d(?:\.\d)?)?$")
CC_CONTEXT_RE = re.compile(r"creative[\s-]*commons?|(?<![a-z])(?<!data )commons attribution|クリエイティブ・?コモンズ|(?<![a-z0-9])cc(?![a-z0-9])")
_CC_BY = (r"attribution|atribuci[oó]n|reconocimiento|atribui[cç][aã]o|reconeixement|namensnennung|uznanie autorstwa"
          r"|naamsvermelding|attribuzione|paternit[eé]|nimeä|erkännande|navngivelse|uznání autorství")
_CC_NC = (r"non[\s-]?commerc|no[\s-]?comercial|n[ãa]o[\s-]?comercial|nicht[\s-]?kommerz|keine kommerzielle nutzung"
          r"|niekomercyjn|niet[\s-]?commercieel|pas d.utilisation commerciale|非営利|epäkaupallinen|ickekommersiell"
          r"|ikke[\s-]?kommerciel|nekomerční")
_CC_ND = (r"no[\s-]?deriv|sin[\s-]?(?:obras?[\s-]?)?deriva|no[\s-]?derivadas|sem[\s-]?(?:obras?[\s-]?)?deriva"
          r"|vedada a cria[cç][aã]o de obras derivadas|sense[\s-]?obr\w*[\s-]?deriva|keine[\s-]?bearbeitung"
          r"|bez utworów zależnych|geen[\s-]?afgeleide|non[\s-]?opere[\s-]?derivate|pas de modification|改変禁止"
          r"|ei muutoksia|inga bearbetningar|ingen bearbejdelse")
_CC_SA = (r"share[\s-]?alike|compartir[\s-]?igual|compartilha[\s-]?igual|weitergabe unter gleichen(?: bedingungen)?"
          r"|na tych samych warunkach|gelijk[\s-]?delen|condividi allo stesso modo|partage dans les m[êe]mes|継承"
          r"|jaa samoin|dela lika")
CC_PARTS = (("nc", re.compile(_CC_NC)), ("nd", re.compile(_CC_ND)), ("sa", re.compile(_CC_SA)))
_CC_CHAIN = (r"(?:" + _CC_BY + r"|(?<=コモンズ)\s*表示|(?<=コモンズ・)表示)((?:[\s,.:;–—‐・/-]*(?:uso\s+|u[żz]ycie\s+)?(?:"
             + _CC_NC + "|" + _CC_ND + "|" + _CC_SA + r")\w*)*)")
CC_CHAIN_RE = re.compile(_CC_CHAIN)
# The whole value is the licence name: "Attribution", "Attribution-NonCommercial-NoDerivatives 4.0 International",
# "Atribución-NoComercial-SinDerivadas 3.0 España", "Reconocimiento – NoComercial – SinObraDerivada".
CC_WHOLE_NAME_RE = re.compile(r"^(?:licen[cs]e:?\s*|udzielam licencji\.?\s*)?" + _CC_CHAIN.replace("((?:", "(?:(?:", 1)
                              + r"(?:\s*v?\d(?:\.\d)?(?:\s+[^\W\d]+){0,3}"
                              r"|\s+(?:international|internacional|internationale?|unported|generic|licen[cs]e))?\.?$")


def _cc_flavour(parts):
    """{'nc', 'nd', 'sa'} -> 'cc-by-nc-nd' etc. (every licence here has BY); None for ND with SA."""
    if "nd" in parts and "sa" in parts:
        return None
    return "-".join(["cc-by"] + [p for p in ("nc", "nd", "sa") if p in parts])


def cc_licence_from_text(value):
    """The Creative Commons licence one dc:rights value names in a code or in words, else None."""
    if not value:
        return None
    t = re.sub(r"\s+", " ", unicodedata.normalize("NFKC", value).lower().replace("_", " ")).strip()
    if CC_PROMPT_RE.search(t):
        return None
    m = CC_CODE_RE.search(t)
    if m:
        return _cc_flavour(set(re.findall(r"nc|nd|sa", m.group(1))))
    if CC_ZERO_RE.match(t):
        return "public-domain"
    m = CC_BARE_LETTERS_RE.match(t)
    if m:
        return _cc_flavour(set(re.findall(r"nc|nd|sa", m.group(1))))
    if CC_CONTEXT_RE.search(t):
        m = CC_NAMED_BY_RE.search(t)
        if m:
            return _cc_flavour(set(re.findall(r"nc|nd|sa", m.group(1))))
        m = CC_CHAIN_RE.search(t)
    elif CC_WHOLE_NAME_RE.match(t):
        m = CC_CHAIN_RE.search(t)
    else:
        return None
    if not m:
        return None
    return _cc_flavour({p for p, rx in CC_PARTS if rx.search(m.group(1))})


def cc_licence_from_rights(values):
    """The licence of the first dc:rights value that names a Creative Commons licence (see above), else None."""
    for v in values or []:
        lic = cc_licence_from_text(v)
        if lic:
            return lic
    return None
# --- cc licence block (oxjob #2516): end ---


# --- iris citation block (oxjob #2850): start. RepoBackfill.py holds the same block, byte for byte ---
# Italian IRIS (Cineca's research archive, ~90 universities) has no oai_dc field for the venue or the citation, so it
# writes them into dc:relation as key:value strings: 'journal:RENDICONTI DI MATEMATICA' (articles; upper case),
# 'ispartofbook:CVPAE. Riletture e novità' (chapters, conference papers), 'volume:13', 'issue:2', 'firstpage:271',
# 'lastpage:281'. Nothing read them, so ~1.1M visible works whose only copies are repository records showed no source
# name, and ~580K visible works lacked the volume or pages their IRIS record gives (10 Dec 2026, repo_items and the
# backfill).
# A record counts only when it carries journal:, ispartofbook: or firstpage: (22 Italian hosts, ~7.6M records; three
# other repositories write 88 records the same way, with the same meaning). The first value of each key; values with
# no letter or digit ('-', '"-"', '.') and the placeholders below are dropped, as are a volume, issue or page over 50
# characters, all zeros ('0'), or saying the record has none ('Publish Ahead of Print', 'la rivista non ha numero di
# volume').
# Backfill values are XML-escaped, so every value is unescaped (a no-op on the live harvest's parsed text), and line
# breaks become one space.
IRIS_RELATION_KEYS = ("journal", "ispartofbook", "volume", "issue", "firstpage", "lastpage")
IRIS_RELATION_GATE = r"^(journal|ispartofbook|firstpage):"  # SQL RLIKE pre-filter: the UDF sees NULL on other records
IRIS_PLACEHOLDERS = {"n/a", "na", "n.a.", "n.a", "nd", "n.d.", "n.d", "s.n.", "null", "none", "x", "xx", "xxx"}
IRIS_CONTAINER_PLACEHOLDERS = {"titolo volume non avvalorato", "web repository"}
IRIS_NO_NUMBER = r"ahead of print|non ha numero"
IRIS_MAX_BIBLIO_LENGTH = 50
# line breaks, also as the backfill's JSON escapes ('SIAM Conference on IMAGING SCIENCE&#13;\\nBook of abstracts')
IRIS_SPACE = r"(?:\\[nrt]|\s)+"


def _iris_value(value, container):
    v = re.sub(IRIS_SPACE, " ", html.unescape(html.unescape(value))).strip()  # some exports escape twice: '&amp;amp;'
    if not re.search(r"[^\W_]", v) or v.lower() in IRIS_PLACEHOLDERS:
        return None
    if container:
        return None if v.lower() in IRIS_CONTAINER_PLACEHOLDERS else v
    if len(v) > IRIS_MAX_BIBLIO_LENGTH or re.search(IRIS_NO_NUMBER, v.lower()) or re.fullmatch(r"0+", v):
        return None
    return v


def iris_citation(relations):
    """[container, volume, issue, first_page, last_page] from an IRIS record's dc:relation values (the journal's
    name, else the book's), each None when absent or a placeholder; None for a record without the convention."""
    first = {}
    for r in relations or []:
        key, sep, value = (r or "").partition(":")
        if sep and key in IRIS_RELATION_KEYS and key not in first:
            first[key] = value
    if not first.keys() & {"journal", "ispartofbook", "firstpage"}:
        return None
    journal, book = (_iris_value(first[k], True) if k in first else None for k in ("journal", "ispartofbook"))
    return [journal or book] + [_iris_value(first[k], False) if k in first else None
                                for k in ("volume", "issue", "firstpage", "lastpage")]
# --- iris citation block (oxjob #2850): end ---


# --- ojs citation block (oxjob #3361): start. RepoBackfill.py holds the same block, byte for byte (its identifier
# citation block reads the word lists); notebooks/ingest/tests/test_repo_ojs_citation.py runs it ---
# oxjob #3361: Open Journal Systems states an article's volume, issue and pages only in dc:source, as "<journal>; <issue
# label>; <pages>": "Scientific Behavior; Vol. 7 No. 2 (2024): Title; 34-59", once per interface language, with the ISSNs
# in dc:source values of their own. Read as: the first ';' part after the journal that opens with a volume or issue word
# and its number is the label; the last part, where there are three or more, is the pages when it is nothing but a range,
# a lone page or an article number ("e87401").
#   * A volume is 1-4 digits and not a year (19xx/20xx stands in for a journal without volumes); an issue is 1-3 digits,
#     a combined issue (3-4, 1/2), a decimal one (17.1, as repo_source_biblio in CreateWorksBase
#     reads it) or an issue with its running number ("3 (40)"). Supplements and lettered issues
#     ("Supplement 1", "2 SPECIAL", "5.D", "2 (S)") state no issue here. Leading zeros dropped.
#   * Pages count only in a value that also names a volume or issue, or a year ("Memorias; Congreso de prospectiva; 386"
#     states none): other repositories write ';' lists too. A range that runs backwards or over 500 pages states nothing,
#     nor do years ("2012"; "1977-1982" beside no volume or issue). A range from page 1 counts: it is the journal's own
#     feed. A lone page is a start page, with no last page (OJS's page field often holds only the start).
#   * Where the values of one record disagree on a field, the record states nothing for it.
# Beside the same records' own article pages (citation_* tags, 152K records of 1,500 endpoints, 12 Dec 2026) it agrees on
# the volume 99.9%, the issue 99.7%, the first page 99.96% and the last page 99.8%.
OJS_VOLUME_WORDS = frozenset(
    "vol v volume volumen volum tom tome tomo t т том bd band cilt årg årgang jg jahrgang évf letn letnik god tập jild жилд "
    "τόμ svezak diel ročník roč ტომ ปีที่ مجلد المجلد دوره खंड 卷 巻 ##issue.vol##".split())
OJS_ISSUE_WORDS = frozenset(
    "no n nr nro nº n.º n° n.° № nos núm num número numero number nomeri issue iss бр br αρ τεύχος szám št č číslo số sayı sayi "
    "ฉบับที่ عدد العدد شماره 期 号 號 编号 zk ##issue.no##".split())  # '##issue.no##': a locale string OJS lacked
# the number ends at a space, comma, colon, full stop or the end, and a bracket after it holds a year ('(2024)', '(Dez. 1993)')
OJS_LABEL_RE = re.compile(
    r"[\s.,]*([^0-9:(\s.,][^0-9:(]{0,19}?)[\s.:,]*([0-9]{1,4}(?: ?[-–/] ?[0-9]{1,4}|\.[0-9]{1,2})?(?: ?\([0-9]{1,3}\)(?=\s*\())?)(?=[\s,:]|\.(?![0-9])|$)"
    r"(?!\s*\((?![^)]*[0-9]{4}))")
# after an issue number: a supplement or special issue ("2 SPECIAL", "2 (Suppl. 2024)", "13 bis", "5.D", "23 [2]") or a second
# number ("3 & 4", "139 e 140", "1 e n. 2"), not the plain issue
OJS_SPECIAL_RE = re.compile(
    r"\s*\[|\.\w\b|[\s.,(-]*(?:supp?l\w*|supp|spec\w*|esp|especial|extra\w*|bis|khusus|спец\w*)\b|\s*[-(]\s*(?:s|si|sp|ek)\b"
    r"|\s*(?:&|,|\b(?:e|y|i|et|and|und|og|и)\b)\s*(?:n\w?[.º°]*\s*)?[0-9]{1,3}(?![0-9])", re.I)
OJS_VOLUME_RE = re.compile(r"0*(?!(?:19|20)[0-9]{2}$)([1-9][0-9]{0,3})")
OJS_ISSUE_RE = re.compile(r"0*[1-9][0-9]{0,2}(?: ?[-–/] ?0*[1-9][0-9]{0,2}|\.[0-9]{1,2})?(?: ?\([0-9]+\))?")
OJS_PAGES_RE = re.compile(r"(?:pp?\.? ?)?0*([1-9][0-9]{0,5}) ?[-–—] ?0*([1-9][0-9]{0,5})\.?")
OJS_LONE_PAGE_RE = re.compile(r"0*(?!(?:19|20)[0-9]{2}$)([1-9][0-9]{0,5}|e[0-9]{3,8})")
OJS_YEAR_RE = re.compile(r"(?<![0-9])(?:1[5-9]|20)[0-9]{2}(?![0-9])")


def _ojs_label(part):
    """(volume, issue) an OJS issue label states ('Vol. 4 No. 8 (2025): Title'), each None when it names none."""
    volume = issue = None
    end = 0
    for _ in range(2):  # 'Vol. 4', then 'No. 8'
        m = OJS_LABEL_RE.match(part, end)
        if not m:
            break
        word, number, end = m[1].lower(), m[2], m.end()
        if word in OJS_VOLUME_WORDS and volume is None:
            v = OJS_VOLUME_RE.fullmatch(number)
            volume = v[1] if v else None
        elif (word in OJS_ISSUE_WORDS and issue is None and OJS_ISSUE_RE.fullmatch(number)
              and not OJS_SPECIAL_RE.match(part, end)):
            issue = re.sub(r" ?([-–/]) ?", r"\1", re.sub(r"(?<![0-9])0+(?=[0-9])", "", number)).replace("–", "-")
    return volume, issue


def _ojs_pages(part, labelled):
    """(first, last) when the part is nothing but pages, last None for a lone page; None otherwise."""
    m = OJS_PAGES_RE.fullmatch(part)
    if m:
        a, b = int(m[1]), int(m[2])
        years = 1900 <= a and b <= 2099 and (not labelled or b - a < 2)
        return (m[1], m[2]) if a <= b <= a + 500 and not years else None
    m = OJS_LONE_PAGE_RE.fullmatch(part)
    return (m[1], None) if m else None


def _only(values):
    """The one value stated; None when there is none or they disagree."""
    values = values - {None}
    return next(iter(values)) if len(values) == 1 else None


def ojs_citation(sources):
    """[volume, issue, first_page, last_page] that a record's dc:source values state, each None when none or when they
    disagree; None for a record that states nothing."""
    volumes, issues, pages = set(), set(), set()
    for source in sources or []:
        parts = [re.sub(r"\s+", " ", p).strip() for p in html.unescape(html.unescape(source or "")).split(";")]
        volume, issue = next((v for v in map(_ojs_label, parts[1:]) if any(v)), (None, None))
        volumes.add(volume)
        issues.add(issue)
        if len(parts) > 2 and (volume or issue or any(map(OJS_YEAR_RE.search, parts[1:-1]))):
            pages.add(_ojs_pages(parts[-1], bool(volume or issue)))
    volume, issue, page = _only(volumes), _only(issues), _only(pages)
    if not (volume or issue or page):
        return None
    return [volume, issue, *(page or (None, None))]
# --- ojs citation block (oxjob #3361): end ---


# --- identifier citation block (oxjob #3589): start. RepoBackfill.py holds the same block, byte for byte ---
# oxjob #3589: DSpace (dc.identifier.citation) and EPrints send the item's own citation as a dc:identifier, and many
# records state their volume, issue and pages nowhere else: 'Свободная мысль. – 2015. – № 2. – С. 81-94' (BNTU),
# 'Endocrine Journal, T. 67, nr 3, s. 367-371' (Jagiellonian RUJ), 'Revista CEJ, Brasília, v. 21, n. 72, p. 54-67'
# (BDJur), 'Child Indicators Research. pp. 367-383' (EPrints). Read as:
#   * Only values that are a citation: not a URL, DOI, URN, handle, ISBN, ISSN or RePEc id, with a digit and a word.
#   * A volume or an issue is a number after one of #3361's words (ojs citation block above), under its number rules: a
#     volume 1-4 digits and not a year, an issue 1-3 digits or a combined one; supplements and special issues state none.
#     An issue counts only in a citation that also states a volume or pages: a series' own number ('CP No.30',
#     'Hofgeismarer Protokolle ; No. 251', 'art. no. 042') is not an issue of the work.
#   * Pages are one range after 'p.' / 'pp.' or a local word for page (#3187: s., S., ss., str., pag., pág., págs., С.),
#     with #1098's limits: not from page 0 or 1, not backwards, at most 500 pages.
#   * Each field counts only when the record's citations state exactly one value for it.
# SQL RLIKE pre-filter on each dc:identifier value: the UDF sees NULL on records with none that could be a citation
CITATION_IDENTIFIER_GATE = r"(?s)^(?!\s*(?i:https?://|www\.|doi:|10\.[0-9]{4,}/|urn:|hdl:|info:|isbn|issn|oai:|repec:))(?=.*[0-9]).*\p{L}\p{L}"
CITATION_NOT_RE = re.compile(r"\s*(?:https?://|www\.|doi:|10\.[0-9]{4,}/|urn:|hdl:|info:|isbn|issn|oai:|repec:)", re.I)
CITATION_LABEL_RE = re.compile(
    r"(?<![^\W_])(" + "|".join(sorted(map(re.escape, OJS_VOLUME_WORDS | OJS_ISSUE_WORDS), key=len, reverse=True))
    + r")(?:(?<![^\W\d_])[\s.:]*|[\s.:]+)([0-9]{1,4}(?: ?[-–/] ?[0-9]{1,4}|\.[0-9]{1,2})?)(?=[\s,:;()\]]|\.(?![0-9])|$)", re.I)
# a label right after one of these numbers an article, a paper or a series, not an issue ('art. no. 042', 'Supplement No. 8')
CITATION_SERIES_RE = re.compile(
    r"(?<![^\W_])(?:art|arts|article|paper|papers|report|reports|series|serie|suppl|supl|supp|supplement|working|discussion)"
    r"[\s.:]*$", re.I)
# OJS_SPECIAL_RE reads ', 4' after an issue as a second issue number; in a citation the comma leads to the pages
# ('Vol. 26, No. 2, 161-161')
CITATION_COMMA_RE = re.compile(r"\s*,\s*[0-9]")
CITATION_LONE_PAGE_RE = re.compile(r"(?<![\w/.-])(?:pp?|ss?|str|p[áa]gs?|[Сс])\.\s*[0-9]{1,6}(?![0-9\w])", re.I)
CITATION_PAGES_RE = re.compile(
    r"(?<![\w/.-])(?:pp?\.?|(?:ss?|str|p[áa]gs?|[Сс])\.)\s*([0-9]{1,6})\s*[-–—]\s*([0-9]{1,6})(?![0-9\w-])", re.I)


def _citation_fields(citation):
    """(volumes, issues, page ranges) one citation states, as sets."""
    volumes, issues = set(), set()
    for m in CITATION_LABEL_RE.finditer(citation):
        word, number = m[1].lower(), m[2]
        if CITATION_SERIES_RE.search(citation, 0, m.start()):
            continue
        if word in OJS_VOLUME_WORDS:
            v = OJS_VOLUME_RE.fullmatch(number)
            if v:
                volumes.add(v[1])
        special = OJS_SPECIAL_RE.match(citation, m.end())
        if word in OJS_ISSUE_WORDS and OJS_ISSUE_RE.fullmatch(number) and not (special and not CITATION_COMMA_RE.match(special[0])):
            issues.add(re.sub(r" ?([-–/]) ?", r"\1", re.sub(r"(?<![0-9])0+(?=[0-9])", "", number)).replace("–", "-"))
    pages = set()
    for m in CITATION_PAGES_RE.finditer(citation):
        a, b = int(m[1]), int(m[2])
        pages.add((str(a), str(b)) if 1 < a <= b <= a + 500 else None)
    if not (volumes or pages - {None} or CITATION_LONE_PAGE_RE.search(citation)):
        issues = set()
    return volumes, issues, pages


def identifier_citation(identifiers):
    """[volume, issue, first_page, last_page] that a record's dc:identifier citations state, each None when none or when
    they disagree; None for a record that states nothing."""
    volumes, issues, pages = set(), set(), set()
    for value in identifiers or []:
        citation = re.sub(r"\s+", " ", html.unescape(html.unescape(value or ""))).strip()
        if CITATION_NOT_RE.match(citation) or not re.search(r"[^\W\d_]{2}", citation) or not re.search(r"[0-9]", citation):
            continue
        v, i, p = _citation_fields(citation)
        volumes |= v
        issues |= i
        pages |= p
    volume, issue = _only(volumes), _only(issues)
    page = next(iter(pages)) if len(pages) == 1 else None
    if not (volume or issue or page):
        return None
    return [volume, issue, *(page or (None, None))]
# --- identifier citation block (oxjob #3589): end ---



# oxjob #2965: Higher Education Press's platform (journal.hep.com.cn/oai, 666 journals) writes most bylines as one
# dc:creator, '蒋荣, 马金明', which made two people one author on 41,537 of its first 57,377 records. Its commas separate
# people. Kept whole: organisations in English ('National Health Commission of ...', 'Landhoo ... Co., Ltd.') and a lone
# 'LI, Xiang' (none seen yet). Only this host: Japanese feeds write one person as '山田, 太郎'. '等' is 'et al.'
HEP_CREATORS_EXPR = r"""
CASE WHEN oai_identifier LIKE 'oai:1045748351789510663.%'
      AND size(`ns0:metadata`.`ns1:dc`.`dc:creator`) = 1
      AND `ns0:metadata`.`ns1:dc`.`dc:creator`[0] LIKE '%,%'
      AND NOT `ns0:metadata`.`ns1:dc`.`dc:creator`[0] RLIKE '(?i)\\bof\\b|, *(ltd|inc|llc)\\b|^[a-z\\u00C0-\\u024F.-]+,[^,]*$'
     THEN filter(transform(split(`ns0:metadata`.`ns1:dc`.`dc:creator`[0], ','), n -> trim(n)), n -> n NOT IN ('', '等'))
     ELSE `ns0:metadata`.`ns1:dc`.`dc:creator` END
"""

# oxjob #2939 (29 Dec 2026): theses of Pergamos, the University of Athens' repository (oai:lib.uoa.gr:uoadl:<n>, its three
# born_digital_*thesis types), list their authors twice, all in Greek (xml:lang el) and then all in Latin letters (en), and
# write each 'Family Given' with no comma. The language tag is gone here (dc:creator is read as text). Two steps:
#   1. an even list whose second half names the same people as the first, in the same order, keeps the first half. Same
#      person: with both names in one Latin spelling (_pergamos_letters_sql), the family names differ in under 50% of
#      their letters and the whole names in under 45%, the second name read as written or given name first. Two names in
#      the same alphabet must have the same letters. By letters, not by alphabet alone: many second names are typed in
#      Greek or with look-alike letters ('Alexiοs'), and a Greek and a foreign co-author ('Γκάτση Ένρι', 'Mema Gerald')
#      are two people. In doubt both names stay: a doubled name is a smaller error than a lost co-author.
#   2. a comma after the family name: 'Family, Given', as most repositories write it, so given and family are read right
#      and a doctoral thesis keys like its copy from the national thesis archive (10.12681/eadd). A name with a comma, one
#      word or a leading initial stays as it is.
# Regexes here run on Photon and on the JVM: no POSIX class ([[:space:]] is the letters s, p, a, c, e to Java).
# Numbers, on the feed's own language tags: oxjobs #2939 work/79_pergamos_creator_rule.py and its evidence file.
# Revert: read HEP_CREATORS_EXPR in "authors" again; records parsed meanwhile need a RepoReparse of oai:lib.uoa.gr:%.
PERGAMOS_FROM = "ΑΆΒΓΔΕΈΖΗΉΘΙΊΪΚΛΜΝΞΟΌΠΡΣΤΥΎΫΦΧΨΩΏY" + "UJWCQBH"  # after TH, PH and CH: 'Chatzis' and 'Hatzis' are Χατζής
PERGAMOS_TO = "AAVGDEEZIITIIIKLMNXOOPRSTIIIFXPOOI" + "IIOKKVX"
PERGAMOS_GREEK_WORD = "[Α-Ωα-ωΆ-ώ]{4}"  # a name written in Greek, not a Latin one with a look-alike letter


def _pergamos_plain_sql(name_sql):
    """A name's letters alone, without accents or look-alikes: to compare two names in the same alphabet."""
    return f"regexp_replace(translate(upper({name_sql}), '{PERGAMOS_FROM[:34]}', '{PERGAMOS_TO[:34]}'), '[^A-Z]', '')"


def _pergamos_letters_sql(name_sql):
    # then MP and NT, the Greek spellings of B and D: 'ΜΠΟΜΠΟΣ' is 'BOBOS' or 'MPOMPOS'
    return (f"replace(replace(regexp_replace(translate(replace(replace(replace(upper({name_sql}), 'TH', 'T'), 'PH', 'F'), "
            f"'CH', 'X'), '{PERGAMOS_FROM}', '{PERGAMOS_TO}'), '[^A-Z]', ''), 'MP', 'V'), 'NT', 'D')")


PERGAMOS_THESIS_CREATORS_EXPR = f"""
CASE WHEN oai_identifier LIKE 'oai:lib.uoa.gr:uoadl:%'
      AND arrays_overlap(`ns0:metadata`.`ns1:dc`.`dc:type`,
                         array('born_digital_thesis', 'born_digital_postgraduate_thesis', 'born_digital_graduate_thesis'))
     THEN transform(
       transform(
         array(transform(`ns0:metadata`.`ns1:dc`.`dc:creator`,
                         n -> regexp_replace(trim(regexp_replace(n, '[\\\\s\u00a0]+', ' ')), ' *- *', '-'))),
         names -> CASE
           WHEN size(names) >= 2 AND size(names) % 2 = 0
                AND forall(sequence(1, greatest(size(names) div 2, 1)), i -> exists(
                  transform(array(named_struct('a', get(names, i - 1), 'b', get(names, i - 1 + size(names) div 2))),
                    p -> named_struct(
                      'one_alphabet', (p.a RLIKE '{PERGAMOS_GREEK_WORD}') = (p.b RLIKE '{PERGAMOS_GREEK_WORD}'),
                      'same', {_pergamos_plain_sql("p.a")} = {_pergamos_plain_sql("p.b")},
                      'a', {_pergamos_letters_sql("p.a")},
                      'a_reversed', {_pergamos_letters_sql("array_join(reverse(split(p.a, ' ')), ' ')")},
                      'a_family', {_pergamos_letters_sql("substring_index(p.a, ' ', 1)")},
                      'b', {_pergamos_letters_sql("p.b")},
                      'b_first', {_pergamos_letters_sql("substring_index(p.b, ' ', 1)")},
                      'b_last', {_pergamos_letters_sql("substring_index(p.b, ' ', -1)")})),
                  p -> p.b <> '' AND CASE
                    WHEN p.one_alphabet THEN p.same
                    ELSE (levenshtein(p.a, p.b) < 0.45 * greatest(length(p.a), length(p.b))
                          AND levenshtein(p.a_family, p.b_first) < 0.5 * greatest(length(p.a_family), length(p.b_first)))
                      OR (levenshtein(p.a_reversed, p.b) < 0.45 * greatest(length(p.a), length(p.b))
                          AND levenshtein(p.a_family, p.b_last) < 0.5 * greatest(length(p.a_family), length(p.b_last))) END))
           THEN slice(names, 1, size(names) div 2)
           ELSE names END)[0],
       n -> CASE WHEN n RLIKE '^[^ ,.]{{2,}} [^,]+$' THEN concat(substring_index(n, ' ', 1), ', ', substr(n, instr(n, ' ') + 1))
                 ELSE n END)
     ELSE ({HEP_CREATORS_EXPR}) END
"""


@F.pandas_udf(StringType())
def cc_licence_from_rights_udf(rights: pd.Series) -> pd.Series:
    return rights.apply(lambda r: None if r is None else cc_licence_from_rights(list(r)))


@F.pandas_udf(ArrayType(StringType()))
def iris_citation_udf(relations: pd.Series) -> pd.Series:
    return relations.apply(lambda r: None if r is None else iris_citation(list(r)))


@F.pandas_udf(ArrayType(StringType()))
def ojs_citation_udf(sources: pd.Series) -> pd.Series:
    return sources.apply(lambda s: None if s is None else ojs_citation(list(s)))


@F.pandas_udf(ArrayType(StringType()))
def identifier_citation_udf(identifiers: pd.Series) -> pd.Series:
    return identifiers.apply(lambda i: None if i is None else identifier_citation(list(i)))

# COMMAND ----------

# Items table
@dlt.table(
  name="repo_items",
  table_properties={'quality': 'bronze'}
)
#@dlt.expect("rescued_data_null", "_rescued_data IS NULL")
def repo_items():
  return (spark.readStream
      .format("cloudFiles")
      .option("cloudFiles.format", "xml")
      .option("rowTag", "ns0:record")
      .option("compression", "gzip")
      .option("ignorMissingFiles", "true")
      .schema(repository_schema)
      .option("cloudFiles.schemaLocation", "dbfs:/pipelines/repo/schema")
      # Discovery via UC managed file events on the openalex-ingest external location
      # (millions of tiny per-record gzips make directory listing take hours).
      .option("cloudFiles.useManagedFileEvents", "true")
      # oxjob #911: the default rate limit (maxFilesPerTrigger=1000) caps ingest at
      # ~600 files/s regardless of cluster size -- micro-batches complete every ~1.5-2s,
      # so 1000-file batches leave the executors idle (measured: identical ~12K rows/s
      # on 20 and 60 nodes). 50K-file batches amortize the per-batch overhead; steady
      # state nightly volume never approaches this, so it only matters for refreshes.
      .option("cloudFiles.maxFilesPerTrigger", "50000")
      .load("s3a://openalex-ingest/repositories/")
      # Named repository_id historically; renamed to endpoint_id in repo_parsed.
      # Kept here to avoid re-ingesting the entire streaming table.
      .withColumn("repository_id",
          F.regexp_extract(F.col("_metadata.file_path"), r"repositories/([^/]+)/", 1))
      # oxjob #911: S3 object mtime = when the harvester delivered the file, not when this
      # stream read it. Stable across re-reads, so a full refresh no longer restamps the
      # corpus (the #542 taxicab hazard). Rows before the cutover carry pipeline-read times.
      .withColumn("ingested_at", F.col("_metadata.file_modification_time"))
      .transform(fold_dc_wrapper)  # oxjob #227: the oai_dc wrapper under any prefix read as ns1:dc; stored shape unchanged
  )

# COMMAND ----------

# The abstract of an oai_dc record: its first dc:description, except on Project MUSE's own feed (oxjob #3788, 20 Dec 2026).
# MUSE (oai:muse.jhu.edu:/article/<n>, /book/<n>) describes every article by the issue it is in ("The Hopkins Review -
# Volume 10, Number 4, Fall 2017"; 784,557 of 784,557 on 20 Dec, the longest 179 characters) and every book by "-". A
# repository text outranks the landing page's and the backfill's in CreateSuperLocations, so 488K works served the line.
# Only a description of 300+ characters counts there, so a real abstract still gets in if MUSE ever sends one. Records
# parsed before this rule are caught by text in openalex.abstracts.not_abstract_texts (filter_commit '3788-...').
# Revert: back to try_element_at(..., 1) alone; records parsed meanwhile need a re-parse (RepoReparse.py) to get the line back.
DC_DESCRIPTION_ABSTRACT = """
CASE WHEN lower(native_id) LIKE 'oai:muse.jhu.edu:%'
          AND length(coalesce(try_element_at(`ns0:metadata`.`ns1:dc`.`dc:description`, 1), '')) < 300 THEN NULL
     ELSE try_element_at(`ns0:metadata`.`ns1:dc`.`dc:description`, 1) END"""

# oxjob #3855: urls for a record on Croatia's Dabar platform (use and why: parse_repo_records). SQL, so the test runs it as is.
# `urls` is named once, and the CASE reads it through the lambda's own variable: Spark copies a column's whole expression to
# every place that names it, and this one feeds many later columns. Written plainly (urls named twice) the reparse's plan
# passed Spark's 1 GB limit for the text of a plan ("UTF16 String size", RESOURCE_EXHAUSTED) after 14 minutes (22 Dec 2026).
DABAR_URN_URLS_EXPR = r"""transform(array(urls), own -> CASE
  WHEN exists(`ns0:metadata`.`ns1:dc`.`dc:identifier`, x -> x RLIKE '^urn:nbn:hr:[0-9]+:[0-9]+$')
       AND NOT exists(coalesce(own, array()), u -> NOT contains(u.url, 'doi.org'))
  THEN array(named_struct(
    'url', concat('https://urn.nsk.hr/',
                  filter(`ns0:metadata`.`ns1:dc`.`dc:identifier`, x -> x RLIKE '^urn:nbn:hr:[0-9]+:[0-9]+$')[0]),
    'content_type', 'html'))
  ELSE own END)[0]"""

# oxjob #954 (ZD 31214): Dnipro State University of Internal Affairs' repository (oai:er.dduvs.edu.ua:...) moved from
# er.dduvs.in.ua to er.dduvs.edu.ua. 11,117 of its 14,930 live records (27 Dec 2026) still give their page on the old host
# (http(s)://er.dduvs.in.ua[/jspui|/xmlui]/handle/123456789/<n>), which now sends every path to an unrelated news site
# (dduvs.com). The same handle on the new host is the item's page (8 of 8 read 27 Dec, the record's title on each). Only
# this repository's records change (by OAI host), and only the old host's prefix. `urls` is named once, as in
# DABAR_URN_URLS_EXPR (why: its note above). Revert: drop the step; records parsed meanwhile keep the new address until re-parsed.
DDUVS_OLD_HOST_URLS_EXPR = r"""transform(array(urls), own -> CASE
  WHEN _oai_host = 'er.dduvs.edu.ua'
  THEN transform(own, u -> named_struct(
    'url', regexp_replace(u.url, '^https?://er[.]dduvs[.]in[.]ua(/jspui|/xmlui)?/', 'https://er.dduvs.edu.ua/'),
    'content_type', u.content_type))
  ELSE own END)[0]"""


# oxjob #4515 (ZD 31939): a Sinaweb journal's record names no address at all: its oai_dc holds only the id (oai:article_<N>),
# title, creators, abstract and date, so the filters below dropped every one (jrrs.mui.ac.ir's 982 records, 1 Jan 2027).
# Sinaweb serves the article at <journal host>/article_<N>.html: jrrs.mui.ac.ir/article_31019.html is the record's own page
# (its title, byline and citation_doi). The host is the endpoint's, from the re-keyed native_id
# (oai_ids.with_rekeyed_native_id: oai:article_31019 -> oai:jrrs.mui.ac.ir:article_31019), and only a plain host (no install
# path). The key host drops a leading www.; a Sinaweb install on www. sends the bare host to www (checked 1 Jan 2027).
# Only a record left with no address of its own but doi.org. `urls` is named once, as in DABAR_URN_URLS_EXPR (why: its
# note above). Revert: drop the step; records parsed meanwhile keep the page until re-parsed.
SINAWEB_URLS_EXPR = r"""transform(array(urls), own -> CASE
  WHEN oai_identifier RLIKE '^oai:article_[0-9]+$'
       AND native_id RLIKE '^oai:[a-z0-9.-]+:article_[0-9]+$'
       AND NOT exists(coalesce(own, array()), u -> NOT contains(u.url, 'doi.org'))
  THEN array(named_struct(
    'url', concat('https://', regexp_extract(native_id, '^oai:([a-z0-9.-]+):article_[0-9]+$', 1), '/',
                  substring(oai_identifier, 5), '.html'),
    'content_type', 'html'))
  ELSE own END)[0]"""


def parse_repo_records(df, id_hosts, abstract=None, issue=None, volume=None, first_page=None, last_page=None,
                       dedupe=True, pdf_urls=None):
  """repo_parsed's column rules for any stream of oai_dc-shaped records (`ns0:header`, `ns0:metadata`.`ns1:dc`,
  repository_id, ingested_at): repo_items (the live harvest) and hal_tei_parsed (HAL rebuilt from its TEI, oxjob
  #1786). The keyword columns replace what oai_dc can't carry; with the defaults the plan is exactly repo_parsed's.
  dedupe=False skips the (native_id, datestamp) dedup, whose streaming state keeps the FIRST copy forever: the HAL
  TEI stream lets every copy through so the latest harvest (and a re-emitted CDF row, via _commit_version) wins
  in repo_works' _sequence instead. pdf_urls (oxjob #2429): a column of URLs the record itself says are PDFs; those
  urls are typed pdf whatever their text says."""
  no_doi = ~F.coalesce(F.expr("exists(ids, id -> id.namespace = 'doi')"), F.lit(False))
  # every dc:source value: only streams read from the raw files since oxjob #3361 carry dc_sources
  _sources = F.array(F.col("`ns0:metadata`.`ns1:dc`.`dc:source`"))
  if "dc_sources" in df.columns:
    _sources = F.coalesce(F.col("dc_sources"), _sources)
  # oxjob #1965 (from #954's ITM rule): a record that repeats dc:title takes its first usable one, the item's own
  # title; the later ones are its journal, series or a translation (repo_filters.first_title_sql). Only streams read
  # from the raw files since oxjob #3361 carry dc_titles; the others keep the stored (last) dc:title.
  _title = F.col("`ns0:metadata`.`ns1:dc`.`dc:title`")
  if "dc_titles" in df.columns:
    _title = F.expr(first_title_sql("dc_titles", "`ns0:metadata`.`ns1:dc`.`dc:title`"))
    # oxjob #1965 (23 Dec 2026): but an OJS record lists its titles by language code, so the first one is the English
    # translation of a Spanish article. Its own title is the one that reads as the language it declares
    # (title_language.declared_title: why, and how it was checked); NULL, so the rule above, for every other record.
    # Revert: drop this block; records parsed meanwhile keep their title until a RepoReparse of them (native_ids_table:
    # repo_items by OJS_ID_PATTERN and dc_titles IS NOT NULL). It skips a record whose raw fields its side table already
    # holds, so delete those rows there first; the re-insert is what re-emits them.
    _language = F.array(F.col("`ns0:metadata`.`ns1:dc`.`dc:language`"))  # the last value: all a row read before dc_languages has
    if "dc_languages" in df.columns:
      _language = F.coalesce(F.col("dc_languages"), _language)
    _is_ojs = F.col("`ns0:header`.`ns0:identifier`").rlike(OJS_ID_PATTERN)
    _title = F.coalesce(declared_title_udf(F.when(_is_ojs, F.col("dc_titles")), F.when(_is_ojs, _language)), _title)
  return (df
    .filter(F.col("ns0:metadata").isNotNull())  # doaj deleted articles have no metadata
    # oxjob #1407: native_id is the OAI header id, except that a placeholder host is replaced by the
    # endpoint's own host: oai:ojs.pkp.sfu.ca:article/1 -> oai:et.ippt.pan.pl:article/1. Without it,
    # journals that never set their repository identifier share one id space and apply_changes keeps
    # one record per id. Done BEFORE dropDuplicates so two journals' records with the same datestamp
    # don't drop each other. The raw id stays in oai_identifier for everything that parses the OAI
    # host; it is not carried past this table.
    .withColumn("oai_identifier", F.col("`ns0:header`.`ns0:identifier`"))
    .transform(lambda df: with_rekeyed_native_id(df, id_hosts, "repository_id"))
    .withColumn("updated_date", F.col("`ns0:header`.`ns0:datestamp`"))
    .transform(lambda d: d.dropDuplicates(["native_id", "updated_date"]) if dedupe else d)
    .withColumn("native_id_namespace", F.lit("pmh"))
    .withColumn("title", F.substring(_title, 0, MAX_TITLE_LENGTH))
    .withColumn("normalized_title", normalize_title_udf(F.col("title")))
    .withColumn(
        "authors",
        F.transform(
            F.expr(PERGAMOS_THESIS_CREATORS_EXPR),  # HEP_CREATORS_EXPR for every other record
            lambda auth: F.struct(
                F.lit(None).cast("string").alias("given"),
                F.lit(None).cast("string").alias("family"), 
                F.substring(auth, 0, MAX_AUTHOR_NAME_LENGTH).alias("name"),
                F.lit(None).cast("string").alias("orcid"),
                F.array(
                    F.struct(
                        F.lit(None).cast("string").alias("name"),
                        F.lit(None).cast("string").alias("department"),
                        F.lit(None).cast("string").alias("ror_id"),
                    )
                ).alias("affiliations"),
            ),
        ),
    )
    .withColumn(
        "ids",
        extract_ids_udf(
            F.col("`ns0:metadata`.`ns1:dc`.`dc:identifier`"),
            F.col("native_id")
        )
    )
    # oxjob #954: a KUG Phaidra thesis or project report gets a canonical 'thesis' / 'report' first (repo_filters.py,
    # kug_phaidra_types_sql); every other record's dc:type list is unchanged.
    .withColumn("raw_native_types", F.expr(kug_phaidra_types_sql(
        "native_id", "`ns0:metadata`.`ns1:dc`.`dc:type`", "`ns0:metadata`.`ns1:dc`.`dc:description`")))
    # oxjob #881: the repository's OWN classification of the record ("photographs", "theses",
    # "datasets") and the MIME type. Both were already parsed into repo_items and thrown away
    # here. setSpec is populated on 84.14% of 1,136,117,802 repo_items rows, dc:format on 47.71%.
    # They are dropped again before repo_works (see except_column_list) so they never enter the
    # cross-source union, where repo_works is the canonical schema donor.
    # oxjob #881: repo_items is not a CDF source, so every live record is an upsert. The column
    # exists so the three-way union is uniform and apply_as_deletes has something to test.
    .withColumn("_change_type", F.lit("upsert"))
    .withColumn("set_spec", F.col("`ns0:header`.`ns0:setSpec`"))
    .withColumn("dc_format", F.col("`ns0:metadata`.`ns1:dc`.`dc:format`"))
    # oxjob #537: choose the best element across the full dc:type array (not just the first).
    # raw_native_type = the winning element's ORIGINAL full string; type = its mapped value.
    .withColumn("_best", best_type_udf(F.col("raw_native_types")))
    .withColumn("raw_native_type", F.col("_best.raw_native_type"))
    # ingest no longer assigns type; the work-type cascade owns it (raw_native_type kept as evidence)
    .withColumn("type", F.lit(None).cast("string"))
    .drop("_best")
    # oxjob #881: one implementation, in openalex.dlt.repo_filters. Applied again on the union in
    # repo_enriched() -- idempotent -- so backfill and irdb get the same rules. Kept here too so
    # repo_parsed stays lean rather than materialising rows the union would drop.
    .transform(lambda d: apply_repo_policy_filters(language_archive_policy_title(d, "repository_id"), title_col="_policy_title")
               .drop("_policy_title"))
    # oxjob #954 (ZD 29250): KUG Phaidra keeps its theses, project reports and typed publications only; its scores,
    # parts, manuscripts and scanned prints share their OAI sets (repo_filters.py). Never NULL, so no row else is lost.
    .filter(~F.expr(kug_phaidra_drop_sql(
        "native_id", "`ns0:metadata`.`ns1:dc`.`dc:type`", "`ns0:metadata`.`ns1:dc`.`dc:description`")))
    .withColumn("metadata_string", F.col("`ns0:metadata`").cast("string"))
    .withColumn("version", F.coalesce(
        F.expr(PMC_VERSION_FROM_SET_SPEC_EXPR),
        detect_version_udf(F.col("metadata_string"), F.col("oai_identifier"))  # raw id, oxjob #1407
    ))
    .withColumn(
        "raw_license",
        F.when(
            F.expr(
                "size(filter(`ns0:metadata`.`ns1:dc`.`dc:rights`, x -> x like '%creativecommons.org%')) > 0"
            ),
            F.expr(
                "filter(`ns0:metadata`.`ns1:dc`.`dc:rights`, x -> x like '%creativecommons.org%')[0]"
            ),
        ).otherwise(F.col("`ns0:metadata`.`ns1:dc`.`dc:rights`")[0]),
    )
    # Fallbacks when the dc:rights pick normalises to nothing (e.g. a copyright line): the
    # alternative fields with the same creativecommons.org-first selection rule, then CC0 named
    # as text. Both are blocked by a restricting dc:rights value.
    .withColumn(
        "_alt_rights",
        F.concat(
            F.coalesce(F.col("`ns0:metadata`.`ns1:dc`.`ns4:accessRights`"), F.array().cast("array<string>")),
            F.coalesce(F.col("`ns0:metadata`.`ns1:dc`.`ns4:license`"), F.array().cast("array<string>")),
        ),
    )
    .withColumn(
        "raw_alt_license",
        F.when(
            F.expr("size(filter(_alt_rights, x -> x like '%creativecommons.org%')) > 0"),
            F.expr("filter(_alt_rights, x -> x like '%creativecommons.org%')[0]"),
        ).otherwise(F.expr("get(_alt_rights, 0)")),  # get(): null on an empty array under ANSI
    )
    .withColumn(
        "_rights_restricted",
        F.exists(
            F.coalesce(F.col("`ns0:metadata`.`ns1:dc`.`dc:rights`"), F.array().cast("array<string>")),
            # coalesce: exists() over a null element would return null, and ~null would then
            # block the fallbacks for a record that restricts nothing.
            lambda x: F.coalesce(F.regexp_replace(F.lower(x), "[ -]", "").rlike(RIGHTS_RESTRICTED_PATTERN), F.lit(False)),
        ),
    )
    .withColumn(
        "_cc0_text",
        F.exists(
            F.coalesce(F.col("`ns0:metadata`.`ns1:dc`.`dc:rights`"), F.array().cast("array<string>")),
            lambda x: F.coalesce(F.regexp_replace(F.regexp_replace(F.lower(F.trim(x)), r"\s+", " "), r"\.$", "").rlike(CC0_TEXT_PATTERNS), F.lit(False)),
        ),
    )
    .withColumn(
        "license",
        F.coalesce(
            normalize_license_udf(F.col("raw_license")),
            # oxjob #4085: a Gallica scan whose record says public domain (GALLICA_PUBLIC_DOMAIN_EXPR); is_oa follows below
            F.when(F.expr(GALLICA_PUBLIC_DOMAIN_EXPR.format(rights="`ns0:metadata`.`ns1:dc`.`dc:rights`")),
                   F.lit("public-domain")),
            F.when(
                ~F.col("_rights_restricted"),
                F.coalesce(
                    normalize_license_udf(F.col("raw_alt_license")),
                    F.when(F.col("_cc0_text"), F.lit("public-domain")),
                ),
            ),
        ),
    )
    .drop("_alt_rights", "raw_alt_license", "_rights_restricted", "_cc0_text")
    # oxjob #2516: the CC licence the record states in a code or in words (cc_by_4, "Creative Commons Attribution 4.0
    # International", or in a later dc:rights value; cc_licence_from_rights above) when the pick above found no licence
    # or only an open-access statement (other-oa). Not on a record that restricts access. is_oa below still reads the
    # pick above (_license_prior): an EPrints document carries its licence even while the file is restricted (4 of 11
    # closed copies checked, #2516), so a licence read here never opens a copy by itself; #2336's file check opens the
    # copies whose file is free. Revert: drop these two columns and read "license" in is_oa again.
    .withColumn("_license_prior", F.col("license"))
    .withColumn(
        "license",
        F.coalesce(
            cc_licence_from_rights_udf(F.when(
                (F.col("license").isNull() | (F.col("license") == "other-oa"))
                & ~F.exists(
                    F.coalesce(F.col("`ns0:metadata`.`ns1:dc`.`dc:rights`"), F.array().cast("array<string>")),
                    lambda x: F.coalesce(F.regexp_replace(F.lower(x), "[ -]", "").rlike(CC_RIGHTS_BLOCK_PATTERN),
                                         F.lit(False)),
                ),
                F.col("`ns0:metadata`.`ns1:dc`.`dc:rights`"),
            )),
            F.col("license"),
        ),
    )
    .withColumn("language", normalize_language_code_udf(F.col("`ns0:metadata`.`ns1:dc`.`dc:language`")))
    # oxjob #2939 (9 Dec 2026): the University of Padua's thesis repository (oai:thesis.unipd.it:...) gives only the deposit
    # date in dc:date (2022-12-21 for most theses its 2022 migration moved: on 9 Dec 2026, 74.2K of 101.4K records a year
    # off, 23.4K two to 65 years off); the thesis's own date (the degree session: '2021', '2015-05-15') is the dc:relation
    # value that is a year or a date. Those values join dc:date for these records, so the earliest (the session) wins.
    # Checked 9 Dec on the warehouse: every Padua record gets a date; a 0.05% sample of repo_items (683,500 records of
    # other feeds) gets the same date as before. Revert: back to `ns0:metadata`.`ns1:dc`.`dc:date` alone below.
    # oxjob #4570 (ZD 31992, 1 Jan 2027): Ca' Foscari Venezia's thesis repository UNItesi (oai:unitesi.unive.it:..., the same
    # CINECA platform) has the same shape: on 1 Jan 2027 each of its 28,050 live records carried exactly one dc:relation that is a
    # date (the degree session, e.g. '2022-10-27'), never later than its dc:date values, which are a year or more after the session
    # on 9,192 of them (33%). Revert: drop the unitesi OR below.
    # oxjob #954 (19 Dec 2026): a KUG Phaidra record with no dc:date takes the year that closes a line of its dc:description
    # (__KUG_YEARS__, repo_filters.kug_phaidra_year_sql): 3,003 of its 3,006 typed theses carry no dc:date.
    .withColumn(
        "published_date",
        F.expr("""
            array_min(
                filter(
                    transform(
                        concat(
                            coalesce(`ns0:metadata`.`ns1:dc`.`dc:date`, CAST(array() AS ARRAY<STRING>)),
                            CASE WHEN native_id LIKE 'oai:thesis.unipd.it:%' OR native_id LIKE 'oai:unitesi.unive.it:%'
                                 THEN transform(filter(coalesce(`ns0:metadata`.`ns1:dc`.`dc:relation`, CAST(array() AS ARRAY<STRING>)),
                                                       x -> trim(x) RLIKE '^(19|20)[0-9]{2}(-[0-9]{2}-[0-9]{2})?$'),
                                                x -> trim(x))
                                 ELSE CAST(array() AS ARRAY<STRING>) END,
                            __KUG_YEARS__),
                        date_str -> coalesce(
                            -- ISO format with timezone
                            to_date(to_timestamp(date_str, "yyyy-MM-dd'T'HH:mm:ss'Z'")),
                            -- ISO format without timezone
                            to_date(to_timestamp(date_str, "yyyy-MM-dd'T'HH:mm:ss")),
                            -- Regular date
                            to_date(date_str, "yyyy-MM-dd"),
                            -- Month and year
                            to_date(date_str, "yyyy-MM"),
                            -- Year only
                            to_date(
                                if(length(trim(date_str)) = 4, concat(date_str, "-01-01"), null),
                                "yyyy-MM-dd"
                            )
                        )
                    ),
                    d -> d is not null and year(d) >= 1900
                )
            )
        """.replace("__KUG_YEARS__", kug_phaidra_year_sql(
            "native_id", "`ns0:metadata`.`ns1:dc`.`dc:date`", "`ns0:metadata`.`ns1:dc`.`dc:description`")))
    )
    .withColumn("created_date", F.col("published_date"))
    .withColumn(
        "updated_date", F.col("updated_date").cast("date")
    )  # cast updated_date from timestamp to date
    # oxjob #2850: an IRIS record's journal or book, volume, issue and pages, from its dc:relation key:value strings
    # (iris citation block above): [container, volume, issue, first_page, last_page]. The keyword columns (HAL TEI,
    # oai_openaire) still win for biblio. Volume, issue and pages only from a record with no DOI: a DOI's own record
    # gives them, and where it gives an article number instead (Phys. Rev. 064602) IRIS's page-of-the-PDF ('1',
    # '064602-1') would outrank that fill in CreateWorksBase. Dry run 10 Dec 2026 (oxjob #2850 work/): 783,673 visible works
    # gain a volume or first page; the gate cuts first pages that replace a served one from 39,062 to 3,771.
    # Revert: back to F.lit(None) for the four columns and dc:source alone below.
    .withColumn("_iris", iris_citation_udf(F.when(
        F.exists(F.coalesce(F.col("`ns0:metadata`.`ns1:dc`.`dc:relation`"), F.array().cast("array<string>")),
                 lambda x: F.coalesce(x.rlike(IRIS_RELATION_GATE), F.lit(False))),
        F.col("`ns0:metadata`.`ns1:dc`.`dc:relation`"))))
    .withColumn("_iris_biblio", F.when(no_doi, F.col("_iris")))
    # oxjob #3361: the citation an OJS record states in dc:source, [volume, issue, first_page, last_page] (ojs citation block
    # above), from every dc:source value the record has (dc_sources; the one stored string where it has only one). Below
    # the IRIS values. Pages only from a record with no DOI, as for IRIS; volume and issue from any record: a DOI's own
    # record outranks a repository record in CreateWorksBase, so they fill only what it leaves empty.
    # Revert: drop _ojs and _ojs_pages and the four coalesces; the raw values stay in repo_items.dc_sources.
    .withColumn("_ojs", ojs_citation_udf(F.when(F.exists(_sources, lambda x: x.contains(";")), _sources)))
    .withColumn("_ojs_pages", F.when(no_doi, F.col("_ojs")))
    # oxjob #3589: the citation a DSpace or EPrints record states in dc:identifier, [volume, issue, first_page, last_page]
    # (identifier citation block above). Below the IRIS and OJS values, as #3361's: volume and issue from any record, the
    # page range only from a record with no DOI and no first page of its own (never one page from each).
    # Revert: drop _idc and _idc_pages and the identifier terms of the four columns.
    .withColumn("_idc", identifier_citation_udf(F.when(
        F.exists(F.coalesce(F.col("`ns0:metadata`.`ns1:dc`.`dc:identifier`"), F.array().cast("array<string>")),
                 lambda x: F.coalesce(x.rlike(CITATION_IDENTIFIER_GATE), F.lit(False))),
        F.col("`ns0:metadata`.`ns1:dc`.`dc:identifier`"))))
    .withColumn("_idc_pages", F.when(no_doi & F.col("_iris_biblio").getItem(3).isNull() & F.col("_ojs_pages").getItem(2).isNull(),
                                     F.col("_idc")))
    .withColumn("issue", F.coalesce(F.col("_iris_biblio").getItem(2), F.col("_ojs").getItem(1), F.col("_idc").getItem(1))
                if issue is None else issue)
    .withColumn("volume", F.coalesce(F.col("_iris_biblio").getItem(1), F.col("_ojs").getItem(0), F.col("_idc").getItem(0))
                if volume is None else volume)
    .withColumn("first_page", F.coalesce(F.col("_iris_biblio").getItem(3), F.col("_ojs_pages").getItem(2),
                                         F.col("_idc_pages").getItem(2))
                if first_page is None else first_page)
    .withColumn("last_page", F.coalesce(F.col("_idc_pages").getItem(3), F.col("_iris_biblio").getItem(4),
                                        F.col("_ojs_pages").getItem(3))
                if last_page is None else last_page)
    .withColumn("is_retracted", F.lit(None).cast("boolean"))
    .withColumn(
        "abstract",
        F.substring(F.expr(DC_DESCRIPTION_ABSTRACT) if abstract is None else abstract, 0, MAX_ABSTRACT_LENGTH)
    )
    # oxjob #2850: IRIS never sends dc:source; its journal or book name fills an empty one
    .withColumn("source_name", F.when(
        (F.coalesce(F.col("`ns0:metadata`.`ns1:dc`.`dc:source`"), F.lit("")) == "") & F.col("_iris").getItem(0).isNotNull(),
        F.col("_iris").getItem(0)).otherwise(F.col("`ns0:metadata`.`ns1:dc`.`dc:source`")))
    .withColumn("publisher", F.col("`ns0:metadata`.`ns1:dc`.`dc:publisher`"))
    .withColumn(
        "funders",
        F.array(
            F.struct(
                F.lit(None).cast("string").alias("doi"),
                F.lit(None).cast("string").alias("ror"),
                F.lit(None).cast("string").alias("name"),
                F.array(F.lit(None).cast("string")).alias("awards"),
            )
        ),
    )
    # oxjob #1700: OAI-PMH Dublin Core carries no references, so the list is NULL, typed as IRDB.py does. It was a one-entry
    # all-NULL list, which outranked the record's PDF list in CreateSuperLocations and made parse_work_references treat the
    # work as read (203M repository locations on 3 Nov 2026).
    .withColumn("references", F.lit(None).cast(ArrayType(StructType([
        StructField(n, StringType(), True) for n in ("doi", "pmid", "arxiv", "title", "authors", "year", "raw")]))))
    .withColumn(
        "has_pmcid",
        F.expr("exists(ids, id -> id.namespace = 'pmcid')")
    )
    .withColumn(
        "pmcid",
        F.expr("filter(ids, id -> id.namespace = 'pmcid')[0].id")
    )
    # oxjob #945: the two halves of the OAI identifier, used to test whether a dc:relation
    # URL is this record's own page. oai:eprints.lancs.ac.uk:11007 -> host, local id.
    # oxjob #1407: from the RAW id, so a re-keyed record's dc:relation handling is unchanged.
    .withColumn("_oai_host", F.regexp_extract(F.col("oai_identifier"), r"^oai:([^:]+):", 1))
    # oxjob #1226 (ZD 28773, Digital Commons Data UniCatt): an id with no second colon, oai:<host>/<local>
    # (oai:unicatt.digitalcommonsdata.com/6mgwyshjs5.1), got no host above, and its dc:relation landing page
    # (https://unicatt.digitalcommonsdata.com/datasets/6mgwyshjs5) lacks the local id, so every such record was
    # dropped. Its host is then the part before the first '/'. Only ids the rule above leaves hostless change: of the
    # 10.75M repo_items records of this shape (8 Dec 2026: PhilPapers, PhilArchive, UNCG, Dove Press, ASEE, ECU),
    # none gains a URL (all but ASEE's 13,745 have a dc:identifier URL; ASEE's dc:relation has none on its host).
    .withColumn("_oai_host", F.when(
        F.col("_oai_host") == "",
        F.regexp_extract(F.col("oai_identifier"), r"^oai:([^:/]+)/", 1)
    ).otherwise(F.col("_oai_host")))
    .withColumn("_oai_local", F.regexp_extract(F.col("oai_identifier"), r"([^:]+)$", 1))
    .withColumn(
        "_identifier_urls",
        F.filter(
            F.transform(
                # oxjob #2965: a spaced HEP page address is kept whole (why: hep_spaced_url)
                F.transform(F.coalesce(F.col("`ns0:metadata`.`ns1:dc`.`dc:identifier`"), F.array()), hep_spaced_url),
                lambda x: F.struct(
                    F.when(
                        F.regexp_extract(x, url_pattern, 0).startswith("www."),
                        F.concat(F.lit("https://"), F.regexp_extract(x, url_pattern, 0))
                    ).otherwise(F.regexp_extract(x, url_pattern, 0)).alias("url"),
                    F.when(x.rlike("(?i)pdf"), F.lit("pdf"))
                    .otherwise(F.lit("html"))
                    .alias("content_type"),
                ),
            ),
            lambda x: x["url"] != "",
        )
    )
    .withColumn(
        "_relation_urls",
        F.filter(
            F.transform(
                F.coalesce(F.col("`ns0:metadata`.`ns1:dc`.`dc:relation`"), F.array()),
                lambda x: F.struct(
                    F.when(
                        F.regexp_extract(x, url_pattern, 0).startswith("www."),
                        F.concat(F.lit("https://"), F.regexp_extract(x, url_pattern, 0))
                    ).otherwise(F.regexp_extract(x, url_pattern, 0)).alias("url"),
                    F.when(x.rlike("(?i)pdf"), F.lit("pdf"))
                    .otherwise(F.lit("html"))
                    .alias("content_type"),
                ),
            ),
            # oxjob #945: dc:relation is Dublin Core for a *related* resource -- cited
            # references, project pages, instrument manuals -- so it is only this record's
            # landing page when it identifies this record. EPrints-family repos legitimately
            # put the item URL here (4.5M records), so the field is not banned; the URL has to
            # carry the OAI local id or the OAI host. doi.org is excluded outright: those
            # landing pages are the crossref/datacite lane's job (100% of both, vs 2.4% of
            # repo). The length guards matter -- contains("") is true for every string.
            lambda x: (x["url"] != "")
            & (~F.lower(x["url"]).contains("doi.org/"))
            & (
                ((F.length("_oai_local") > 0)
                 & F.lower(x["url"]).contains(F.lower(F.col("_oai_local"))))
                | ((F.length("_oai_host") > 0)
                   & F.lower(x["url"]).contains(F.lower(F.col("_oai_host"))))
            ),
        )
    )
    .withColumn(
        "urls",
        F.when(
            F.col("has_pmcid"),
            F.array(
                F.struct(
                    F.regexp_replace(
                        F.concat(F.lit("https://www.ncbi.nlm.nih.gov/pmc/articles/"), F.col("pmcid")),
                        "PMC(\\d+)", "$1"
                    ).alias("url"),
                    F.lit("html").alias("content_type")
                )
            )
        ).otherwise(
            F.when(
                F.size(F.col("_identifier_urls")) > 0,
                F.col("_identifier_urls")
            ).otherwise(F.col("_relation_urls"))
        )
    )
    # oxjob #2266: Zenodo's oai_dc (since its 2023 move to InvenioRDM) lists only https://doi.org/<doi>, so the
    # doi.org filter below dropped 7.6M of Zenodo's 8.8M records. Those with Zenodo's own DOI (10.5281/zenodo.*) reach
    # their DataCite work as a Zenodo location already and stay out. The ~1.22M with a publisher's or funder's DOI were
    # the only Zenodo copy of their work: their record page, built from the OAI id, is the landing page. A second host
    # that lists only doi.org is the cue to move this into a per-host record-URL table.
    .withColumn(
        "urls",
        F.when(
            (F.col("_oai_host") == "zenodo.org")
            & F.col("_oai_local").rlike(r"^[0-9]+$")
            & ~F.exists("urls", lambda x: ~x["url"].contains("doi.org"))
            & ~F.exists("ids", lambda x: (x["namespace"] == "doi") & F.lower(x["id"]).startswith("10.5281/zenodo")),
            F.array(F.struct(
                F.concat(F.lit("https://zenodo.org/records/"), F.col("_oai_local")).alias("url"),
                F.lit("html").alias("content_type"),
            )),
        ).otherwise(F.col("urls"))
    )
    # oxjob #3855: the 64 repositories on Croatia's national platform, Dabar, name an item only by its national URN
    # (urn:nbn:hr:105:770652, never a link), so the filters below dropped all 268,103 of their live records (22 Dec 2026).
    # The National Library's resolver sends each URN to the item's page (12 of 12 random ones, 22 Dec), so that address is
    # the landing page. Only a record left with no address of its own: 11K others give the URN beside their page's link.
    # Revert: drop this step (stored rows: DELETE from repo_reparse_items does not remove them; see the job's README).
    .withColumn("urls", F.expr(DABAR_URN_URLS_EXPR))
    # oxjob #954 (ZD 31214): DDUVS's records named on its old host get the new host's page (why: DDUVS_OLD_HOST_URLS_EXPR)
    .withColumn("urls", F.expr(DDUVS_OLD_HOST_URLS_EXPR))
    # oxjob #4515 (ZD 31939): a Sinaweb record gets its article page on the journal's host (why: SINAWEB_URLS_EXPR)
    .withColumn("urls", F.expr(SINAWEB_URLS_EXPR))
    # oxjob #2429: an oai_openaire record names its files' mime types, so its PDFs are typed pdf even when the URL
    # doesn't say so (Wageningen's https://edepot.wur.nl/215208). Other streams skip this step: their plan is unchanged.
    .transform(lambda d: d if pdf_urls is None else d.withColumn("urls", F.transform(
        "urls", lambda u: F.struct(
            u["url"].alias("url"),
            F.when(F.array_contains(pdf_urls, u["url"]), F.lit("pdf"))  # a NULL array matches nothing
             .otherwise(u["content_type"]).alias("content_type")))))
    .drop("has_pmcid", "pmcid", "_identifier_urls", "_relation_urls", "_oai_host", "_oai_local")
    .filter(F.size(F.col("urls")) > 0)
    .filter(F.size(F.filter(F.col("urls"), lambda x: ~x.url.contains("doi.org"))) > 0)
    .withColumn("mesh", F.lit(None).cast("string"))
    .withColumn(
        "is_oa",
        # oxjob #2266: Zenodo is a trusted host (#933), but a Zenodo record can say its files are restricted, closed or
        # embargoed (dc:rights, beside a licence that applies once access is granted): not an open copy, whatever its
        # licence. A null test falls through to the rules below.
        F.when(
            F.col("oai_identifier").startswith("oai:zenodo.org:") & F.exists(
                "`ns0:metadata`.`ns1:dc`.`dc:rights`",
                lambda x: F.lower(x).rlike(r"info:eu-repo/semantics/(restricted|closed|embargoed)access")),
            F.lit(False)
        ).when(
            # oxjob #1165 (ZD 28396 Loughborough, 28596 Deakin): a figshare record (institutional portals: Loughborough,
            # Deakin, RMIT, Macquarie, ...) states the file's licence ("CC BY 4.0") next to a whole dc:rights value
            # "Embargoed" or "Restricted Access" while the file is under embargo or restricted: no public file, so not an
            # open copy, whatever its licence. figshare re-stamps the record without it when the file opens. Checked
            # 7 Dec 2026 on figshare's own METS: 1,383 of 1,383 Loughborough records with "embargoed access" list no
            # public file; 13,455 of 13,455 with "open access" list one. A null test falls through to the rules below.
            F.col("oai_identifier").startswith("oai:figshare.com:") & F.exists(
                "`ns0:metadata`.`ns1:dc`.`dc:rights`",
                lambda x: F.coalesce(F.lower(F.trim(x)).isin("embargoed", "restricted access"), F.lit(False))),
            F.lit(False)
        ).when(
            # oxjob #1773: an EPFL Infoscience record EPFL lists as holding a public file (INFOSCIENCE_PUBLIC_FILE_EXPR).
            # Any other Infoscience record falls through: open only by a licence below or a PDF we fetched.
            F.expr(INFOSCIENCE_PUBLIC_FILE_EXPR),
            F.lit(True)
        ).when(
            # oxjob #2516: the licence the pick gave, before cc_licence_from_rights (see "_license_prior" above).
            F.lower(F.col("_license_prior")).startswith("cc") |
            F.lower(F.col("_license_prior")).contains("other-oa") |
            F.lower(F.col("_license_prior")).contains("public-domain") |
            F.expr(TRUSTED_HOST_IS_OA_EXPR),
            F.lit(True)
        ).otherwise(F.lit(False))
    )
    .select(
        "native_id",
        "native_id_namespace",
        "title",
        "normalized_title",
        "authors",
        "ids",
        "raw_native_types",
        "raw_native_type",
        "set_spec",
        "dc_format",
        "_change_type",
        "type",
        "version",
        "license",
        "language",
        "published_date",
        "created_date",
        "updated_date",
        "issue",
        "volume",
        "first_page",
        "last_page",
        "is_retracted",
        "abstract",
        "source_name",
        "publisher",
        "funders",
        "references",
        "urls",
        "mesh",
        "is_oa",
        F.col("repository_id").alias("endpoint_id"),
        "ingested_at",
        *(["_commit_version"] if "_commit_version" in df.columns else []),  # CDF sources only (oxjob #1786)
    )
  )


def past_takedowns(table):
  """Stream one of this pipeline's own tables, passing over commits that delete rows: a promised deletion removes records
  here by hand, and dlt.read_stream would fail on that commit (oxjob #3834; tested: the checkpoint holds, nothing is re-read).
  Never UPDATE or MERGE into these tables: a commit that changes rows is passed over whole, its new rows too."""
  return spark.readStream.option("skipChangeCommits", "true").table(f"LIVE.{table}")


@dlt.table(
  name="repo_parsed"
)
def repo_parsed():
  # oxjob #1407: placeholder-host ids (ojs.pkp.sfu.ca, generic.eprints.org, localhost, ojs.localhost)
  # are keyed on the endpoint's own pmh_url host, from the endpoint registry read once per update and
  # inlined as a literal map (no join, so no stateful-plan change). Endpoints whose placeholder
  # records were already stored are excluded until Phase B moves them (oai_ids_excluded).
  # oxjob #3031: empty-host ids (oai::<local>, a blank repositoryIdentifier) re-key the same way on new endpoints.
  # oxjob #2705: so do bare GUIDs from AVESIS hosts (avesis.<uni>.edu.tr), which give a shared publication one GUID in
  # every university's feed: oai:avesis.<uni>.edu.tr:<GUID>, one row per university.
  id_hosts = read_endpoint_hosts(spark)
  return parse_repo_records(past_takedowns("repo_items"), id_hosts)


# oxjob #1786: HAL from its TEI. openalex.repo.hal_tei_parsed (HAL TEI pipeline, HalTei.py) holds, per harvested
# record, the oai_dc record HAL would serve for it, rebuilt from the TEI, so every derived column (ids, type, version,
# licence, dates, URLs) comes from the same rules as repo_parsed. Three columns come from the TEI instead: the abstract
# (the real one in the document's language; oai_dc led with HAL's 'International audience' flag, #1635) and the
# volume/issue/pages oai_dc has no field for. Same native_id (oai:HAL:<id>v<N>) and endpoint_id as the oai_dc row it
# replaces, so W-ids and sources stay put. Read through CDF like repo_parsed_irdb.
HAL_TEI_PARSED_TABLE = "openalex.repo.hal_tei_parsed"


@dlt.table(
    name="repo_parsed_hal_tei",
    temporary=True,
    comment="HAL records rebuilt from TEI (oxjob #1786), parsed with repo_parsed's rules"
)
def repo_parsed_hal_tei():
    return parse_hal_tei_records(
        spark.readStream
            .option("readChangeFeed", "true")
            .table(HAL_TEI_PARSED_TABLE)
            .filter(F.col("_change_type").isin("insert", "update_postimage"))
            .drop("_change_type", "_commit_timestamp")  # _commit_version feeds _sequence, as for backfill/IRDB
    )


def parse_hal_tei_records(df):
    """hal_tei_parsed rows -> repo_parsed rows. Shared with notebooks/maintenance/HalTeiCutoverDryRun.py. No endpoint
    registry ({}): it only re-keys placeholder hosts (ojs.pkp.sfu.ca, localhost, ...), never oai:HAL:."""
    return parse_repo_records(
        df, {}, dedupe=False,
        abstract=F.col("tei_abstract"),
        issue=F.col("tei_issue"),
        volume=F.col("tei_volume"),
        first_page=F.col("tei_first_page"),
        last_page=F.col("tei_last_page"),
    )


# oxjob #1828: raw files re-read with today's schema, for a field repo_items never stored (why and how to run it:
# notebooks/ingest/RepoReparse.py). Same shape as the HAL TEI flow: its own stream, no dedup, rank 2 in _sequence,
# its own CDC flow into repo_works. Deletes in the side table are not forwarded: a re-parse only replaces a record.
REPO_REPARSE_ITEMS_TABLE = "openalex.repo.repo_reparse_items"


@dlt.table(
    name="repo_parsed_reparse",
    temporary=True,
    comment="Raw repository files re-read with today's schema (oxjob #1828), parsed with repo_parsed's rules"
)
def repo_parsed_reparse():
    return parse_reparse_records(
        spark.readStream
            .option("readChangeFeed", "true")
            .table(REPO_REPARSE_ITEMS_TABLE)
            .filter(F.col("_change_type").isin("insert", "update_postimage"))
            .drop("_change_type", "_commit_timestamp"),  # _commit_version feeds _sequence: a re-run re-emits and wins
        read_endpoint_hosts(spark),
    )


def parse_reparse_records(df, id_hosts):
    """repo_reparse_items rows -> repo_parsed rows. Shared with RepoReparse.py's dry run. Same endpoint re-key as
    repo_parsed, so a record keeps its native_id."""
    return parse_repo_records(df, id_hosts, dedupe=False)


# COMMAND ----------

# oxjob #2429: repositories harvested in oai_openaire (OpenAIRE Guidelines for Literature Repositories v4). Many put no
# access statement and no file link in oai_dc (Wageningen's dc:rights names only the institution), so their open files
# read closed; the same record in oai_openaire carries the COAR access right and the file URLs. An endpoint switched to
# metadata_prefix oai_openaire keeps its id and lands in s3://openalex-ingest/openaire/<endpoint id>/ (harvester
# PREFIX_S3_FOLDER), not repositories/, which repo_items reads with a fixed oai_dc schema. Each record is rebuilt as the
# oai_dc record repo_parsed reads (same native_id, endpoint and rules; the access right written as the eu-repo statement
# those rules already read), then flows into repo_works like HAL TEI: its own stream, no dedup, rank 2 in _sequence, so
# on the same datestamp it replaces the oai_dc row harvested before the switch.
# The parser block is copied verbatim from oxjobs todo/openaire-format-repository-feeds/work/openaire_dc.py, where it
# is tested against both formats of the same records; edit both.
OPENAIRE_S3_PATH = "s3a://openalex-ingest/openaire/"
# Endpoints whose open records count as open copies without a file link: feeds that never list files, switched only
# after their landing pages pass the bar (oxjob #2429 ACCEPTANCE Test 1). Everyone else needs an open file.
OPENAIRE_OPEN_WITHOUT_FILE = set()
# Feeds _sequence's commit-version slot (this stream has no change feed): a parser fix bumps it, then a full refresh of
# the *_openaire tables re-emits every record at the new version, which outranks the stored row it ties with on date,
# rank and ingested_at. Without it the content hash decides those ties and about half the fixes are dropped (#880).
OPENAIRE_PARSER_VERSION = 1

# --- openaire_dc: begin (verbatim from oxjob #2429 work/openaire_dc.py) ---
import gzip
import io
import xml.etree.ElementTree as ET

OAI = "{http://www.openarchives.org/OAI/2.0/}"
OAIRE = "{http://namespace.openaire.eu/schema/oaire/}"
DATACITE = "{http://datacite.org/schema/kernel-4}"
DATACITE3 = "{http://datacite.org/schema/kernel-3}"  # a few DSpace crosswalks still bind kernel-3
DC = "{http://purl.org/dc/elements/1.1/}"
DCTERMS = "{http://purl.org/dc/terms/}"
XML_LANG = "{http://www.w3.org/XML/1998/namespace}lang"

COAR_ACCESS = {  # http://purl.org/coar/access_right/<code>
    "c_abf2": "open",
    "c_f1cf": "embargoed",
    "c_16ec": "restricted",
    "c_14cb": "closed",  # metadata only access
}
ACCESS_LABEL = {"open access": "open", "embargoed access": "embargoed", "restricted access": "restricted",
                "metadata only access": "closed", "closed access": "closed"}
EUREPO_ACCESS = {"open": "info:eu-repo/semantics/openAccess", "embargoed": "info:eu-repo/semantics/embargoedAccess",
                 "restricted": "info:eu-repo/semantics/restrictedAccess", "closed": "info:eu-repo/semantics/closedAccess"}
COAR_VERSION = {  # http://purl.org/coar/version/<code> -> Repo.py's version vocabulary
    "c_970fb48d4fbd8a85": "publishedVersion",   # VoR
    "c_ab4af688f83e57aa": "acceptedVersion",    # AM
    "c_e19f295774971610": "acceptedVersion",    # P (proof)
    "c_71e4c1898caa6e32": "submittedVersion",   # SMUR
    "c_b1a7d7d4d402bcce": "submittedVersion",   # AO (author's original)
    "c_dc82b40f9837b551": "publishedVersion",   # CVoR (corrected VoR)
    "c_be7fb7dd8ff6fe43": "publishedVersion",   # EVoR (enhanced VoR)
}
VERSION_LABEL = {"vor": "publishedVersion", "am": "acceptedVersion", "smur": "submittedVersion",
                 "ao": "submittedVersion", "p": "acceptedVersion", "cvor": "publishedVersion", "evor": "publishedVersion",
                 "publishedversion": "publishedVersion", "acceptedversion": "acceptedVersion",
                 "submittedversion": "submittedVersion"}


def _t(el):
    if el is None:
        return None
    return re.sub(r"\s+", " ", "".join(el.itertext())).strip() or None


def _dc(res, local):
    """Elements named `local` under either DataCite namespace."""
    return res.findall(f".//{DATACITE}{local}") + res.findall(f".//{DATACITE3}{local}")


def _coar_code(uri):
    m = re.search(r"/(c_[0-9a-f]+)/?\s*$", uri or "")
    return m.group(1) if m else None


def _access_of(uri):
    """A COAR access-right URI (or an eu-repo one, which some feeds put in accessRightsURI) -> open / embargoed / ..."""
    m = re.search(r"info:eu-repo/semantics/(\w+access)", uri or "", re.I)
    return COAR_ACCESS.get(_coar_code(uri)) or (EUREPO_TEXT.get(m.group(1).lower()) if m else None)


SAME_ITEM_RELATIONS = {"IsIdenticalTo", "IsVersionOf", "IsVariantFormOf", "IsOriginalFormOf"}
EUREPO_TEXT = {"openaccess": "open", "embargoedaccess": "embargoed", "restrictedaccess": "restricted",
               "closedaccess": "closed"}


def _access(res):
    """(access, source): the record's COAR access right (datacite:rights; a few feeds put the eu-repo statement in
    dc:rights instead), else the most open of its files'."""
    for r in _dc(res, "rights"):
        a = _access_of(r.get("rightsURI")) or ACCESS_LABEL.get((_t(r) or "").lower())
        if a:
            return a, "rights"
    for r in res.findall(f"{DC}rights"):
        m = re.search(r"info:eu-repo/semantics/(\w+access)", _t(r) or "", re.I)
        if m and m.group(1).lower() in EUREPO_TEXT:
            return EUREPO_TEXT[m.group(1).lower()], "dc_rights"
    order = ["open", "embargoed", "restricted", "closed"]
    files = [_access_of(f.get("accessRightsURI")) for f in res.findall(f"{OAIRE}file")]
    files = [f for f in files if f]
    if files:
        return min(files, key=order.index), "file"
    return None, None


def openaire_to_dc(res, open_needs_file=True):
    """One <oaire:resource> element -> dict: `dc` (Repo.py's ns1:dc fields) plus access, version, file URLs, ORCIDs.

    open_needs_file: an open record counts as an open copy only when it lists a file that is itself open (or carries no
    access right of its own). A record that is "open" with no file is usually a link to the publisher's copy or a
    news clipping (Wageningen, 6 of 45 open records sampled 19 Nov); feeds that never list files (TNO) are switched
    with it False only after their landing pages pass the bar."""

    titles = [(t.get("titleType"), _t(t)) for t in _dc(res, "title")]
    main = next((t for ty, t in titles if not ty and t), None) or next((t for _, t in titles if t), None)
    sub = next((t for ty, t in titles if ty == "Subtitle" and t), None)
    title = f"{main}: {sub}" if main and sub and sub.lower() not in main.lower() else main

    creators, orcids = [], []
    for c in _dc(res, "creator"):
        names = [x for x in (_t(n) for n in c.findall(f"{DATACITE}creatorName") + c.findall(f"{DATACITE3}creatorName")) if x]
        family = _t(c.find(f"{DATACITE}familyName")) or _t(c.find(f"{DATACITE3}familyName"))
        given = _t(c.find(f"{DATACITE}givenName")) or _t(c.find(f"{DATACITE3}givenName"))
        # "Family, Given" as oai_dc writes it, when the display name isn't (some feeds: "A.B. Family (Given)")
        if len(names) == 1 and family and given and "," not in names[0]:
            names = [f"{family}, {given}"]
        oid = next((_t(n) for n in c.findall(f"{DATACITE}nameIdentifier") + c.findall(f"{DATACITE3}nameIdentifier")
                    if (n.get("nameIdentifierScheme") or "").upper() == "ORCID"), None)
        m = re.search(r"(\d{4}-\d{4}-\d{4}-\d{3}[\dX])", oid or "")
        for name in names:  # some feeds (TNO) put every author's creatorName in one creator element
            creators.append(name)
            orcids.append(m.group(1) if m and len(names) == 1 else None)
    contributors = [x for x in (_t(c.find(f"{DATACITE}contributorName")) for c in _dc(res, "contributor")) if x]

    dates = {}
    for d in _dc(res, "date"):
        dates.setdefault(d.get("dateType"), _t(d))
    issued = dates.get("Issued") or dates.get("Accepted") or dates.get("Created") or _t(res.find(f"{DC}date"))

    # shortcut: an embargoed record stays closed until the repository re-stamps it open. Its "Available" date can't be
    # read as the embargo's end: some feeds give every record one in the past, closed ones included.
    access, access_from = _access(res)

    files, pdf_urls, files_seen = [], [], False
    for f in res.findall(f"{OAIRE}file"):
        u = _t(f)
        if not (u and re.match(r"https?://", u)):
            continue
        files_seen = True
        code = _access_of(f.get("accessRightsURI"))
        if code is None or code == "open":
            if u not in files:
                files.append(u)
                if "pdf" in (f.get("mimeType") or "").lower():
                    pdf_urls.append(u)
    # Rights in Repo.py's terms: a CC licence first only on an open copy (Repo.py picks the first creativecommons.org
    # value), then the eu-repo access statement (openAccess -> other-oa; the others restrict and block the fallbacks).
    # A closed copy's licence is left out, or Repo.py's licence fallback would reopen it.
    lic = [x for x in (l.get("uri") or _t(l) for l in res.findall(f"{OAIRE}licenseCondition")) if x]
    # An open record with a CC licence and no file stays open, as its oai_dc licence already made it (Repo.py's
    # licence rule).
    has_cc = any("creativecommons.org" in x for x in lic)
    is_open = access == "open" and (bool(files) or has_cc or not open_needs_file)
    if access == "open" and not is_open:
        access_from += "+no_open_file" if files_seen else "+no_file"
    if access is None:  # no access right at all: the licence decides, as in oai_dc (Repo.py's licence rule)
        is_open = has_cc
    if access is None:
        rights = [x for x in lic if "creativecommons.org" in x]
    elif is_open:
        rights = [x for x in lic if "creativecommons.org" in x] + [EUREPO_ACCESS["open"]]
    else:
        rights = [EUREPO_ACCESS[access]] if access in ("embargoed", "restricted", "closed") else []

    identifier = []
    for i in _dc(res, "identifier") + _dc(res, "alternateIdentifier"):
        typ = (i.get("identifierType") or i.get("alternateIdentifierType") or "").upper()
        val = _t(i)
        if not val:
            continue
        if typ == "DOI":
            d = re.search(r"10\.\d{4,9}/\S+", val)
            val = f"doi:{d.group(0)}" if d else None
        elif typ == "HANDLE" and not val.startswith("http"):
            val = f"http://hdl.handle.net/{val.removeprefix('hdl:')}"
        elif typ in ("PMID",):
            val = None  # a bare PMID matches nothing in extract_ids; skipped rather than faked into a URL
        if val and val not in identifier:
            identifier.append(val)
    # DSpace 7's crosswalk puts the item's own DOI in a relatedIdentifier (IsIdenticalTo; IsVersionOf for the published
    # version of an accepted manuscript), where its oai_dc has it in dc:identifier. Other relations
    # (IsPartOf, IsSupplementTo, References ...) name other things and stay out.
    for i in _dc(res, "relatedIdentifier"):
        if (i.get("relatedIdentifierType") or "").upper() == "DOI" and i.get("relationType") in SAME_ITEM_RELATIONS:
            d = re.search(r"10\.\d{4,9}/\S+", _t(i) or "")
            if d and f"doi:{d.group(0)}" not in identifier:
                identifier.append(f"doi:{d.group(0)}")
    identifier += [f for f in files if f not in identifier]  # open files only: a restricted file is no copy

    vers = res.find(f"{OAIRE}version")
    version = None
    if vers is not None:
        version = COAR_VERSION.get(_coar_code(vers.get("uri"))) or VERSION_LABEL.get((_t(vers) or "").lower().replace(" ", ""))
    # The eu-repo version goes where only Repo.py's version rule reads it (the text of the whole record): in dc:type,
    # where DSpace's oai_dc puts it, best_type_udf ranks it as an article and it became raw_native_type (dry run 19 Nov).
    rtype = res.find(f"{OAIRE}resourceType")
    dc_type = [x for x in [_t(rtype)] if x]
    subjects = [x for x in (_t(s) for s in _dc(res, "subject")) if x] + ([f"info:eu-repo/semantics/{version}"] if version else [])

    def texts(path):
        return [x for x in (_t(e) for e in res.findall(path)) if x]

    cit = {k: _t(res.find(f"{OAIRE}citation{k}")) for k in ("Title", "Volume", "Issue", "StartPage", "EndPage")}
    publisher = texts(f"{DC}publisher")
    lang = texts(f"{DC}language")
    return {
        "dc": {
            "dc:title": title,
            "dc:creator": creators,
            "dc:contributor": contributors,
            "dc:subject": subjects,
            "dc:description": texts(f"{DC}description"),
            "dc:source": cit["Title"],
            "dc:date": [issued] if issued else [],
            "dc:type": dc_type,
            "dc:identifier": identifier,
            "dc:language": lang[0] if lang else None,
            "dc:format": texts(f"{DC}format") or None,
            "dc:publisher": publisher[0] if publisher else None,
            "dc:rights": rights or None,
            "ns4:accessRights": None,
            "ns4:license": (lic or None) if is_open or access is None else None,
            "dc:relation": None,
        },
        "access": access,
        "access_from": access_from,
        "is_open": is_open,
        "version": version,
        "file_urls": files,
        "pdf_urls": pdf_urls,
        "creator_orcids": orcids,
        "volume": cit["Volume"], "issue": cit["Issue"], "first_page": cit["StartPage"], "last_page": cit["EndPage"],
    }


def parse_record(rec, open_needs_file=True):
    """One OAI <record> element -> dict with header fields and `p` (openaire_to_dc) or None."""
    h = rec.find(OAI + "header")
    out = {"oai_id": _t(h.find(OAI + "identifier")), "datestamp": _t(h.find(OAI + "datestamp")),
           "set_spec": [_t(s) for s in h.findall(OAI + "setSpec")], "is_deleted": h.get("status") == "deleted",
           "p": None}
    md = rec.find(OAI + "metadata")
    res = md[0] if md is not None and len(md) else None
    # local name only: a few feeds (TNO) write <resource> with no default namespace, its children still prefixed
    if out["is_deleted"] or res is None or res.tag.rsplit("}", 1)[-1] != "resource":
        return out
    out["p"] = openaire_to_dc(res, open_needs_file)
    return out
# --- openaire_dc: end ---


def parse_openaire_file(data, path):
    """Harvester file bytes (gzip or not) -> one row per record, streamed record by record as HalTei.py does. A file
    that fails to parse becomes one error row (counted by the expectation), never a failed update."""
    m = re.search(r"openaire/([^/]+)/", path or "")
    needs_file = not (m and m.group(1) in OPENAIRE_OPEN_WITHOUT_FILE)
    try:
        stream = gzip.GzipFile(fileobj=io.BytesIO(data)) if data[:2] == b"\x1f\x8b" else io.BytesIO(data)
        out = []
        for _, el in ET.iterparse(stream, events=("end",)):
            if el.tag == OAI + "record":
                r = parse_record(el, open_needs_file=needs_file)
                p = r.pop("p") or {}
                out.append({**r, **{k: p.get(k) for k in ("dc", "access", "access_from", "is_open", "version", "pdf_urls",
                                                          "creator_orcids", "volume", "issue", "first_page", "last_page")}})
                el.clear()
        return out
    except Exception as e:  # noqa: BLE001 -- surfaced as a row, never swallowed
        return [{"is_deleted": False, "parse_error": f"{type(e).__name__}: {e}"[:1000]}]


_openaire_row_type = StructType([
    StructField("oai_id", StringType()), StructField("datestamp", StringType()),
    StructField("set_spec", ArrayType(StringType())), StructField("is_deleted", BooleanType()),
    StructField("dc", _dc_record_struct),  # repository_schema's ns1:dc: same names and types
    StructField("access", StringType()), StructField("access_from", StringType()), StructField("is_open", BooleanType()),
    StructField("version", StringType()), StructField("pdf_urls", ArrayType(StringType())),
    StructField("creator_orcids", ArrayType(StringType())),
    StructField("volume", StringType()), StructField("issue", StringType()),
    StructField("first_page", StringType()), StructField("last_page", StringType()),
    StructField("parse_error", StringType()),
])
parse_openaire_file_udf = F.udf(parse_openaire_file, ArrayType(_openaire_row_type))


@dlt.table(
    name="repo_items_openaire",
    table_properties={"quality": "bronze"},
    comment="oai_openaire records as harvested (oxjob #2429), one row per record per file, rebuilt as oai_dc + access",
)
@dlt.expect("file_parsed", "parse_error IS NULL")
def repo_items_openaire():
    return openaire_files_as_items(
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("pathGlobFilter", "*.xml.gz")
        .option("cloudFiles.schemaLocation", "dbfs:/pipelines/repo/openaire_schema")
        .option("cloudFiles.useManagedFileEvents", "true")  # as repo_items
        # as repo_items (#911): a file holds one or a few records, so small batches leave the executors idle; the
        # byte cap bounds a batch of the big files a full-feed harvest can write (each <= ~4 MB of XML)
        .option("cloudFiles.maxFilesPerTrigger", "50000")
        .option("cloudFiles.maxBytesPerTrigger", "4g")
        .load(OPENAIRE_S3_PATH)
    )


def openaire_files_as_items(files):
    """binaryFile rows of openaire/<endpoint id>/ -> repo_items_openaire rows. Shared with the dry run
    (notebooks/maintenance/OpenAireDryRun.py)."""
    return (files
        .select(
            F.explode(parse_openaire_file_udf(F.col("content"), F.col("path"))).alias("r"),
            F.regexp_extract(F.col("path"), r"openaire/([^/]+)/", 1).alias("repository_id"),
            F.col("path").alias("file_path"),
            F.col("modificationTime").alias("ingested_at"),  # S3 object mtime: when the harvester delivered it (#911)
        )
        .select("r.*", "repository_id", "file_path", "ingested_at")
    )


def openaire_items_as_repo_items(df):
    """repo_items_openaire rows -> repo_items' shape (`ns0:header`, `ns0:metadata`.`ns1:dc`) plus their own columns."""
    return df.select(
        F.struct(
            F.col("oai_id").alias("ns0:identifier"),
            F.col("datestamp").cast("timestamp").alias("ns0:datestamp"),
            F.col("set_spec").alias("ns0:setSpec"),
        ).alias("ns0:header"),
        F.when(~F.col("is_deleted") & F.col("dc").isNotNull(), F.struct(F.col("dc").alias("ns1:dc"))).alias("ns0:metadata"),
        "repository_id", "ingested_at", "pdf_urls", "volume", "issue", "first_page", "last_page",
        F.lit(OPENAIRE_PARSER_VERSION).cast("long").alias("_commit_version"),
    )


def parse_openaire_records(df, id_hosts):
    """repo_items_openaire rows -> repo_parsed rows. Shared with the dry run."""
    return parse_repo_records(
        openaire_items_as_repo_items(df.filter(F.col("parse_error").isNull())), id_hosts, dedupe=False,
        volume=F.col("volume"), issue=F.col("issue"), first_page=F.col("first_page"), last_page=F.col("last_page"),
        pdf_urls=F.col("pdf_urls"),
    )


@dlt.table(
    name="repo_parsed_openaire",
    temporary=True,
    comment="oai_openaire records (oxjob #2429) parsed with repo_parsed's rules"
)
def repo_parsed_openaire():
    return parse_openaire_records(dlt.read_stream("repo_items_openaire"), read_endpoint_hosts(spark))

# COMMAND ----------


@dlt.table(
    name="repo_parsed_backfill",
    temporary=True,
    comment="Streaming read of repo backfill using CDF (automatically incremental in DLT)"
)
def repo_parsed_backfill():
    repo_schema = spark.table("openalex.repo.repo_works_backfill").schema
    return (
        spark.readStream
            .option("readChangeFeed", "true")
            .schema(repo_schema)
            .table("openalex.repo.repo_works_backfill")
            # oxjob #881: 'delete' is now FORWARDED, not dropped. Without it a record removed
            # from the source could never leave repo_works -- the pipeline had no delete path at
            # all. update_preimage stays excluded (it is the stale half of an update).
            .filter(F.col("_change_type").isin("insert", "update_postimage", "delete"))
            .drop("_commit_timestamp")  # _commit_version feeds _sequence (oxjob #837/#880)
    )


@dlt.table(
    name="repo_parsed_irdb",
    temporary=True,
    comment="Streaming read of IRDB parsed records using CDF (automatically incremental in DLT)"
)
def repo_parsed_irdb():
    irdb_schema = spark.table("openalex.repo.irdb_parsed").schema
    return (
        spark.readStream
            .option("readChangeFeed", "true")
            .schema(irdb_schema)
            .table("openalex.repo.irdb_parsed")
            # oxjob #881: 'delete' is now FORWARDED, not dropped. Without it a record removed
            # from the source could never leave repo_works -- the pipeline had no delete path at
            # all. update_preimage stays excluded (it is the stale half of an update).
            .filter(F.col("_change_type").isin("insert", "update_postimage", "delete"))
            .drop("_commit_timestamp")  # _commit_version feeds _sequence (oxjob #837/#880)
    )


@dlt.table(
    name="repo_parsed_cinii_books",
    temporary=True,
    comment="Streaming read of NACSIS-CAT (CiNii Books) records using CDF (oxjob #2631)"
)
def repo_parsed_cinii_books():
    # oxjob #2631: NII's catalogue records for MAG-only CiNii Books works, written by notebooks/ingest/CiniiBooks.py. Raw CDF
    # passthrough like repo_parsed_irdb; deletes forwarded (#881).
    schema = spark.table("openalex.repo.cinii_books_parsed").schema
    return (
        spark.readStream
            .option("readChangeFeed", "true")
            .schema(schema)
            .table("openalex.repo.cinii_books_parsed")
            .filter(F.col("_change_type").isin("insert", "update_postimage", "delete"))
            .drop("_commit_timestamp")
    )


@dlt.table(
    name="repo_parsed_zbmath",
    temporary=True,
    comment="Streaming read of zbMATH Open bibliographic records using CDF (oxjob #2938)"
)
def repo_parsed_zbmath():
    # oxjob #2938: zbMATH Open records for documents OpenAlex lacked, written by notebooks/ingest/ZbmathOpen.py. Raw CDF
    # passthrough like repo_parsed_cinii_books; deletes forwarded (#881). The table's zb_* columns (ISSNs, zbMATH's English
    # title, its citation string) are left behind by apply_walden_schema.
    schema = spark.table("openalex.repo.zbmath_parsed").schema
    return (
        spark.readStream
            .option("readChangeFeed", "true")
            .schema(schema)
            .table("openalex.repo.zbmath_parsed")
            .filter(F.col("_change_type").isin("insert", "update_postimage", "delete"))
            .drop("_commit_timestamp")
    )


@dlt.table(
    name="repo_parsed_kci",
    temporary=True,
    comment="Streaming read of Korea Citation Index records using CDF (oxjob #4562)"
)
def repo_parsed_kci():
    # oxjob #4562: Korean journal articles without a DOI, written by notebooks/ingest/KciOai.py. Raw CDF passthrough like
    # repo_parsed_cinii_books; deletes forwarded (#881). The table's kci_* columns are left behind by apply_walden_schema.
    schema = spark.table("openalex.repo.kci_parsed").schema
    return (
        spark.readStream
            .option("readChangeFeed", "true")
            .schema(schema)
            .table("openalex.repo.kci_parsed")
            .filter(F.col("_change_type").isin("insert", "update_postimage", "delete"))
            .drop("_commit_timestamp")
    )


@dlt.table(
    name="repo_parsed_cordis_deliverables",
    temporary=True,
    comment="Streaming read of CORDIS project deliverables using CDF (oxjob #2943)"
)
def repo_parsed_cordis_deliverables():
    # oxjob #2943: EU project deliverables from CORDIS, written by notebooks/ingest/CordisDeliverables.py. Raw CDF passthrough
    # like repo_parsed_cinii_books; deletes forwarded (#881).
    schema = spark.table("openalex.repo.cordis_deliverables_parsed").schema
    return (
        spark.readStream
            .option("readChangeFeed", "true")
            .schema(schema)
            .table("openalex.repo.cordis_deliverables_parsed")
            .filter(F.col("_change_type").isin("insert", "update_postimage", "delete"))
            .drop("_commit_timestamp")
    )


@dlt.table(
    name="repo_parsed_hexagon",
    temporary=True,
    comment="Streaming read of Hexagon (hexagonmath.org) papers using CDF (oxjob #2989)"
)
def repo_parsed_hexagon():
    # oxjob #2989: Hexagon's papers, written daily by notebooks/ingest/Hexagon.py from its public works API. Raw CDF
    # passthrough like repo_parsed_cinii_books; deletes forwarded (#881). The table's hx_* columns (Hexagon's AI-disclosure
    # fields and subject classes) are left behind by apply_walden_schema: kept there, not published.
    schema = spark.table("openalex.repo.hexagon_parsed").schema
    return (
        spark.readStream
            .option("readChangeFeed", "true")
            .schema(schema)
            .table("openalex.repo.hexagon_parsed")
            .filter(F.col("_change_type").isin("insert", "update_postimage", "delete"))
            .drop("_commit_timestamp")
    )


@dlt.table(
    name="repo_parsed_osti",
    temporary=True,
    comment="Streaming read of OSTI.GOV records from OSTI itself using CDF (oxjob #2651)"
)
def repo_parsed_osti():
    # oxjob #2651: OSTI's records from its own bulk export / API, written by notebooks/ingest/OSTI.py under the OAI copies' own
    # native ids (oai:osti.gov:<id>), so each replaces its copy in place. Raw CDF passthrough like repo_parsed_cinii_books;
    # deletes forwarded (#881). The table's os_* columns (research and sponsor orgs, contract numbers) are left behind by
    # apply_walden_schema: kept there for the organisation typing and the funding handoff, not published.
    schema = spark.table("openalex.repo.osti_parsed").schema
    return (
        spark.readStream
            .option("readChangeFeed", "true")
            .schema(schema)
            .table("openalex.repo.osti_parsed")
            .filter(F.col("_change_type").isin("insert", "update_postimage", "delete"))
            .drop("_commit_timestamp")
    )


@dlt.table(
    name="repo_parsed_eric",
    temporary=True,
    comment="Streaming read of ERIC records (US Department of Education) using CDF (oxjob #2571)"
)
def repo_parsed_eric():
    # oxjob #2571: ERIC's own records for MAG-only works whose MAG record is an ERIC page, written by notebooks/ingest/Eric.py.
    # Raw CDF passthrough like repo_parsed_cinii_books; deletes forwarded (#881).
    schema = spark.table("openalex.repo.eric_parsed").schema
    return (
        spark.readStream
            .option("readChangeFeed", "true")
            .schema(schema)
            .table("openalex.repo.eric_parsed")
            .filter(F.col("_change_type").isin("insert", "update_postimage", "delete"))
            .drop("_commit_timestamp")
    )


walden_works_schema_with_raw_type = StructType([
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
        StructField("endpoint_id", StringType(), True),
        StructField("ingested_at", TimestampType(), True),
        # oxjob #881: repo-local only. This is NOT the shared walden schema -- crossref, datacite,
        # pubmed and the rest are untouched. Sources that lack these get typed NULLs from
        # apply_walden_schema (transform.py:132), so backfill and irdb need no change until
        # RepoBackfill.py is re-run.
        StructField("set_spec", ArrayType(StringType()), True),
        StructField("dc_format", ArrayType(StringType()), True),
        # oxjob #881: drives apply_as_deletes below; dropped before repo_works
        StructField("_change_type", StringType(), True),
        # oxjob #837/#880: CDF commit version of the backfill/IRDB source row (NULL -> 0 for
        # repo_parsed); a re-emitted row must outrank the stored one. Dropped before repo_works.
        StructField("_commit_version", LongType(), True)
])


def finish_repo_enriched(combined_df, source_rank=None):
    """repo_enriched's rules after the union: policy and endpoint filters, the date guard, _sequence, the provenance
    restamp, enrichment and merge keys. Shared with repo_enriched_hal_tei (oxjob #1786). source_rank replaces the
    repo-over-backfill rank in _sequence, for a stream that must win ties on the same datestamp."""
    # oxjob #881: THE gate. repo_parsed_backfill and repo_parsed_irdb are raw CDF passthroughs
    # with no filtering of their own, so 20,874,419 records reached repo_works past rules we had
    # already agreed to -- 20,872,994 of them (99.99%) from backfill. Applying it on the union
    # covers all three streams and any stream added later.
    # oxjob #881: _IS_DELETE bypasses every filter between here and apply_changes. A delete event
    # carries the pre-image of a record we are removing *because* it is junk, so it fails these
    # very rules -- filter it and the deletion silently never happens.
    _IS_DELETE = F.col("_change_type") == "delete"
    combined_df = (apply_repo_policy_filters(language_archive_policy_title(combined_df, "endpoint_id"),
                                             title_col="_policy_title", keep_when=_IS_DELETE).drop("_policy_title"))
    # oxjob #881 round 2: endpoint denylist + setSpec carves. Union-only -- this is the one
    # place every stream carries endpoint_id and set_spec.
    combined_df = apply_endpoint_filters(combined_df, keep_when=_IS_DELETE)

    # a record with no usable URL can never become a location (no scrape seed, no landing page)
    combined_df = combined_df.filter(
        _IS_DELETE | F.expr("exists(urls, x -> x.url IS NOT NULL)"))

    for c in ["published_date", "updated_date", "created_date"]:
        combined_df = combined_df.withColumn(
            c,
            F.when(
                (F.col(c) < F.lit("1500-01-01").cast("date")) |
                (F.col(c) > F.date_add(F.current_date(), 30)),
                F.lit(None).cast("date")
            ).otherwise(F.col(c))
        )

    # Tiebreaker: updated_date first, then repo over backfill, then latest ingested_at,
    # then stable content hash — backfill has no ingested_at, leaving 110M rows fully
    # tied; without a total order every full refresh picks different winners
    # oxjob #880: a backfill/IRDB row re-emitted through CDF with only derived columns changed
    # (normalized_title, merge_key) used to tie on the first three terms and win or lose on the
    # content hash -- ~50% of re-keys were silently rejected by apply_changes. The source commit
    # version now ranks ahead of the hash, so a re-emit always outranks its stored version; the
    # hash stays the tiebreak for genuine duplicates. Same design as locations_parsed (#837 Phase 3).
    _hash_cols = [c for c in combined_df.columns if c != "_commit_version"]
    _seq_fields = [
        F.col("updated_date"),
        F.when(F.col("provenance") == "repo", F.lit(1)).otherwise(F.lit(0)),
        F.coalesce(F.col("ingested_at"), F.lit("1970-01-01").cast("timestamp")),
        F.coalesce(F.col("_commit_version"), F.lit(0)).cast("long"),
        F.xxhash64(*[F.col(c) for c in _hash_cols])
    ]
    if source_rank is not None:
        # oxjob #1786: Spark names the struct's fields after their expressions, and every CDC flow into repo_works must
        # carry one identical sequence type, so the replacement rank takes the default's field name.
        _names = combined_df.select(F.struct(*_seq_fields).alias("s")).schema["s"].dataType.fieldNames()
        _seq_fields = [c.alias(n) for c, n in zip(_seq_fields[:1] + [source_rank] + _seq_fields[2:], _names)]
    # Nullability is part of the type, and every CDC flow into repo_works must carry one identical sequence type, or
    # DLT refuses the update ("different sequencing types": #1786, 23 Oct 16:07 CT). The literals and coalesces above
    # are non-nullable. In an incremental update repo_works reads repo_enriched's struct back from the stored table,
    # all-nullable; when repo_enriched is rebuilt in the same update (a selective full refresh) it keeps the query's
    # non-nullable fields, and the refresh failed at analysis (oxjob #1828, 26 Oct). So cast on BOTH paths: the same
    # fields, every one nullable.
    _seq_type = combined_df.select(F.struct(*_seq_fields).alias("s")).schema["s"].dataType
    _nullable = StructType([StructField(f.name, f.dataType, True) for f in _seq_type.fields])
    combined_df = combined_df.withColumn("_sequence", F.struct(*_seq_fields).cast(_nullable))

    # backfill feed keeps its identity through _sequence above; the published
    # value is always repo. Restamped BEFORE merge-key computation ON PURPOSE
    # (Casey 08-07): short/bad-title fallback keys converge to the clean
    # native_id+'repo' form; existing locations_mapped keys were renamed in
    # place to match, preserving work_ids. (First attempt at this restamp
    # re-minted 14.7M works because locations_mapped still had the old keys.)
    combined_df = combined_df.withColumn("provenance", F.lit("repo"))

    # Apply enrichment (with fast Pandas UDFs)
    df_enriched = enrich_with_features_and_author_keys(combined_df, authors_udf=authors_row_udf)  # oxjob #2198: fits serverless

    return key_language_archive_records(apply_final_merge_key_and_filter(df_enriched, keep_when=_IS_DELETE))


# oxjob #3749: every record of The Language Archive (archive.mpi.nl, Max Planck Institute for Psycholinguistics) is its own
# work: a recording session or a collection node, made a component of its parent by CreateWorkParents. Its title key is its
# own record id, never its title: session titles are short and generic ('Session 17', 'Setup': 3 in 4 of the archive's keys
# are 20 characters or fewer, so a title key would park them for good, and same-titled sessions of one night would pool into
# one work), and the archive's only other copies in OpenAlex came from portals that no longer harvest. With this key a new
# record mints its own work in assign_work_ids (one work per title key), and the location matcher's frame leaves it out (no
# copy exists for it to find). Records the archive held on 19 Dec 2026 were bound before their first harvest
# (oxjob #3749 work/la_fold.py) and keep those pins. Same idea as the CORDIS deliverables' key (#2943). The rewrite titles
# every record with metadata (language_archive.py dc-18 on); one untitled would keep its empty key and be dropped above. Revert: return the inner call alone (rows already keyed keep their key
# until re-emitted; bound records keep their works either way).
LANGUAGE_ARCHIVE_ENDPOINT = "vhz35xysfiosw3jk2ihs"


def language_archive_policy_title(df, endpoint_col):
    """oxjob #3749: a Language Archive record whose title is shorter than MIN_TITLE_LENGTH ("R101", "Gwi": session codes,
    corpus and language names; 3,739 of 137,317 records on 19 Dec, 1,377 of them collections) still names a work and its
    place in its study's tree: the record keys on its own id (key_language_archive_records), and the length rule exists
    because a short title is nothing to key a work on. So the policy filters read a padded copy of its title, which
    skips that one rule and no other (types, archive.org, an empty or missing title); the record keeps its own title.
    Revert: pass title_col="title" again (and drop this helper)."""
    padded = F.when((F.col(endpoint_col) == F.lit(LANGUAGE_ARCHIVE_ENDPOINT)) & (F.length(F.trim(F.col("title"))) > 0),
                    F.concat(F.trim(F.col("title")), F.lit("_" * MIN_TITLE_LENGTH)))
    return df.withColumn("_policy_title", F.coalesce(padded, F.col("title")))


def key_language_archive_records(df):
    own = (F.col("endpoint_id") == F.lit(LANGUAGE_ARCHIVE_ENDPOINT)) & (F.length(F.col("merge_key.title_author")) > 0)
    return df.withColumn("merge_key", F.when(own, F.col("merge_key").withField(
        "title_author", F.concat(F.lit("language-archive:"), F.col("native_id")))).otherwise(F.col("merge_key")))


@dlt.table(name="repo_enriched",
           comment="repo data after full parsing and author/feature enrichment.")
def repo_enriched():
    df_parsed_backfill = dlt.read_stream("repo_parsed_backfill")
    df_parsed_input = past_takedowns("repo_parsed")
    df_parsed_irdb = dlt.read_stream("repo_parsed_irdb")

    # Apply consistent schema and transformations
    df_walden_works = apply_initial_processing(df_parsed_input, "repo", walden_works_schema_with_raw_type)
    df_backfill_walden_works = apply_initial_processing(df_parsed_backfill, "repo_backfill", walden_works_schema_with_raw_type)
    df_irdb_walden_works = apply_initial_processing(df_parsed_irdb, "repo", walden_works_schema_with_raw_type)

    # Combine all three streams
    combined_df = (
        df_walden_works
        .unionByName(df_backfill_walden_works, allowMissingColumns=True)
        .unionByName(df_irdb_walden_works, allowMissingColumns=True)
    )
    return finish_repo_enriched(combined_df)


# oxjob #1786: HAL rebuilt from TEI gets its own stream and its own CDC flow into repo_works (below), not a fourth branch
# of the union above: adding a source to repo_enriched's streaming query would invalidate its checkpoint. Rank 2 in
# _sequence: on the same datestamp the TEI row beats the oai_dc row (rank 1) for the same native_id, so the oai_dc HAL
# harvest can run alongside until its endpoints are retired; a newer oai_dc datestamp still wins until the TEI
# harvest delivers that datestamp too (the next day).
@dlt.table(name="repo_enriched_hal_tei",
           comment="HAL records rebuilt from TEI (oxjob #1786) after repo_enriched's rules; second CDC source of repo_works")
def repo_enriched_hal_tei():
    return enrich_hal_tei(dlt.read_stream("repo_parsed_hal_tei"))


def enrich_hal_tei(df):
    """repo_parsed_hal_tei rows -> repo_enriched_hal_tei rows. Shared with HalTeiCutoverDryRun.py."""
    return finish_repo_enriched(apply_initial_processing(df, "repo", walden_works_schema_with_raw_type),
                                source_rank=F.lit(2))


# oxjob #1828: the re-parse stream, rank 2 like HAL TEI: on the same datestamp the re-parsed row beats the stored
# repo_items row (rank 1) and the backfill row (rank 0) for the same native_id. A newer datestamp still wins whatever
# its rank, so a later harvest replaces it (and carries the new field itself); an older re-parsed copy changes nothing.
# So once re-parsed, a record no longer takes a refresh of repo_parsed / repo_enriched: refresh the two *_reparse tables
# with them (jobs/repo_pipeline.yaml).
@dlt.table(name="repo_enriched_reparse",
           comment="Re-parsed raw repository files (oxjob #1828) after repo_enriched's rules; third CDC source of repo_works")
def repo_enriched_reparse():
    return enrich_reparse(dlt.read_stream("repo_parsed_reparse"))


# The same rules and rank as HAL TEI, one body: every flow into repo_works must carry one identical _sequence type.
enrich_reparse = enrich_hal_tei  # shared with RepoReparse.py's dry run


# oxjob #2429: oai_openaire records, rank 2 like HAL TEI and the re-parse: on the same datestamp the openaire row beats the
# oai_dc row harvested before the endpoint was switched (same native_id); after the switch only this stream delivers.
@dlt.table(name="repo_enriched_openaire",
           comment="oai_openaire records (oxjob #2429) after repo_enriched's rules; fourth CDC source of repo_works")
def repo_enriched_openaire():
    return enrich_hal_tei(dlt.read_stream("repo_parsed_openaire"))

# oxjob #2631: NACSIS-CAT (CiNii Books) catalogue records, rank 2 like HAL TEI (one _sequence type for every flow). Its own
# stream and flow, not a branch of repo_enriched's union (#1786: a new branch invalidates that query's checkpoint).
@dlt.table(name="repo_enriched_cinii_books",
           comment="NACSIS-CAT (CiNii Books) records (oxjob #2631) after repo_enriched's rules; fifth CDC source of repo_works")
def repo_enriched_cinii_books():
    return enrich_hal_tei(dlt.read_stream("repo_parsed_cinii_books"))

# oxjob #2938: zbMATH Open bibliographic records, rank 2 like HAL TEI (one _sequence type for every flow); their own stream
# and flow (#1786). Ordinary merge keys: a record binds by DOI / arXiv id, else through the location matcher, else mints.
@dlt.table(name="repo_enriched_zbmath",
           comment="zbMATH Open records (oxjob #2938) after repo_enriched's rules; a CDC source of repo_works")
def repo_enriched_zbmath():
    return enrich_hal_tei(dlt.read_stream("repo_parsed_zbmath"))

# oxjob #4562: Korea Citation Index articles without a DOI, rank 2 like HAL TEI (one _sequence type for every flow); their own
# stream and flow (#1786). Ordinary title-and-author keys, except where the key is 20 characters or fewer:
# match_locations_by_identifier starts a work only from a longer key. In the dry run that was 4,289 of 99,444 records, mostly
# titles in Chinese characters (the key splits each Korean syllable into 2 or 3 letters, so few Korean titles are short); those
# key on their own KCI id ('kci-article:ART002936556'), as #2785's Chinese journal records do. The location matcher sees every
# record first, whatever its key.
@dlt.table(name="repo_enriched_kci",
           comment="Korea Citation Index records (oxjob #4562) after repo_enriched's rules; a CDC source of repo_works")
def repo_enriched_kci():
    df = enrich_hal_tei(dlt.read_stream("repo_parsed_kci"))
    key = F.col("merge_key")["title_author"]
    own = F.regexp_replace("native_id", "^kci:", "kci-article:")
    return df.withColumn("merge_key", F.col("merge_key").withField(
        "title_author", F.when(F.length(key) > 20, key).otherwise(own)))

# oxjob #2943: CORDIS project deliverables, rank 2 like HAL TEI (one _sequence type for every flow). Each record keys on its
# own CORDIS id, never its title: deliverables name no author and their titles are generic ('Data management plan' 9,273
# times, 'Project website' 1,866), so a title key would park the short ones and pool the rest of one night into one work
# (assign_work_ids mints one work per title key). Same idea as CreateLocationsWithTypes' 'openalex-series:<id>' key.
@dlt.table(name="repo_enriched_cordis_deliverables",
           comment="CORDIS project deliverables (oxjob #2943) after repo_enriched's rules; a CDC source of repo_works")
def repo_enriched_cordis_deliverables():
    df = enrich_hal_tei(dlt.read_stream("repo_parsed_cordis_deliverables"))
    # 'cordis-deliverable:<id>' (31+ characters): match_locations_by_identifier mints a title key only when it is longer than 20
    return df.withColumn("merge_key", F.col("merge_key").withField(
        "title_author", F.regexp_replace("native_id", "^cordis:", "cordis-deliverable:")))

# oxjob #2989: Hexagon's papers, rank 2 like HAL TEI (one _sequence type for every flow); their own stream and flow (#1786).
# Ordinary merge keys: a paper whose arXiv id passed Hexagon.py's title check binds to that arXiv paper's work, the rest go
# through the location matcher, else mint.
@dlt.table(name="repo_enriched_hexagon",
           comment="Hexagon papers (oxjob #2989) after repo_enriched's rules; a CDC source of repo_works")
def repo_enriched_hexagon():
    return enrich_hal_tei(dlt.read_stream("repo_parsed_hexagon"))

# oxjob #2651: OSTI.GOV records read from OSTI itself, rank 2 like HAL TEI (one _sequence type for every flow); their own stream
# and flow (#1786). Same native_id as the frozen OAI copy, and a newer updated_date (the export's date), so each row replaces
# its copy: same location, same work.
@dlt.table(name="repo_enriched_osti",
           comment="OSTI.GOV records from OSTI itself (oxjob #2651) after repo_enriched's rules; a CDC source of repo_works")
def repo_enriched_osti():
    return enrich_hal_tei(dlt.read_stream("repo_parsed_osti"))

# oxjob #2571: ERIC records, rank 2 like HAL TEI (one _sequence type for every flow); their own stream and flow (#1786).
@dlt.table(name="repo_enriched_eric",
           comment="ERIC records (oxjob #2571) after repo_enriched's rules; a CDC source of repo_works")
def repo_enriched_eric():
    return enrich_hal_tei(dlt.read_stream("repo_parsed_eric"))

dlt.create_streaming_table(
    name="repo_works",
    comment="Final repository works table with unique identifiers",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
        "quality": "gold"
    }
)

# Content-keyed dedup (same endpoint + identical URL set) was tried here and
# REVERTED 08-06: repo_enriched streams every historical version of a record,
# and URL-format drift between harvests (http->https, &amp; re-encoding, domain
# moves) gives old versions their own content keys — 33M stale variants
# resurrected. DLT cannot chain apply_changes (targets can't be streamed), so
# same-URL dedup lives in the batch layer (CreateSuperLocations), not here.
# One set of CDC settings for every flow into repo_works (oxjob #1786: two flows must agree on keys, sequence and
# columns, or they break or drift apart).
REPO_WORKS_CDC = dict(
    target="repo_works",
    keys=["native_id"],
    sequence_by="_sequence",
    # oxjob #881: the pipeline can finally express "this record went away". Previously deletes
    # were dropped in three separate places, so a record could never leave repo_works.
    apply_as_deletes=F.expr("_change_type = 'delete'"),
    except_column_list=["_sequence", "set_spec", "dc_format", "_change_type", "_commit_version"],
)


@dlt.view(name="repo_enriched_kept")
def repo_enriched_kept():
    return past_takedowns("repo_enriched")


dlt.apply_changes(source="repo_enriched_kept", **REPO_WORKS_CDC)

# oxjob #1786: the second flow, HAL from TEI (named; the flow above keeps its default name, "repo_works").
dlt.create_auto_cdc_flow(source="repo_enriched_hal_tei", name="repo_works_hal_tei", **REPO_WORKS_CDC)

# oxjob #1828: the third flow, raw files re-parsed with today's schema.
dlt.create_auto_cdc_flow(source="repo_enriched_reparse", name="repo_works_reparse", **REPO_WORKS_CDC)

# oxjob #2429: the fourth flow, repositories harvested in oai_openaire.
dlt.create_auto_cdc_flow(source="repo_enriched_openaire", name="repo_works_openaire", **REPO_WORKS_CDC)

# oxjob #2631: the fifth flow, NACSIS-CAT (CiNii Books) catalogue records.
dlt.create_auto_cdc_flow(source="repo_enriched_cinii_books", name="repo_works_cinii_books", **REPO_WORKS_CDC)

# oxjob #2938: zbMATH Open bibliographic records.
dlt.create_auto_cdc_flow(source="repo_enriched_zbmath", name="repo_works_zbmath", **REPO_WORKS_CDC)

# oxjob #4562: Korea Citation Index articles without a DOI.
dlt.create_auto_cdc_flow(source="repo_enriched_kci", name="repo_works_kci", **REPO_WORKS_CDC)

# oxjob #2943: CORDIS project deliverables.
dlt.create_auto_cdc_flow(source="repo_enriched_cordis_deliverables", name="repo_works_cordis_deliverables", **REPO_WORKS_CDC)

# oxjob #2989: Hexagon's papers.
dlt.create_auto_cdc_flow(source="repo_enriched_hexagon", name="repo_works_hexagon", **REPO_WORKS_CDC)

# oxjob #2651: OSTI.GOV records from OSTI itself (repo_enriched_osti above).
dlt.create_auto_cdc_flow(source="repo_enriched_osti", name="repo_works_osti", **REPO_WORKS_CDC)

# oxjob #2571: ERIC records for MAG-only works (repo_enriched_eric above).
dlt.create_auto_cdc_flow(source="repo_enriched_eric", name="repo_works_eric", **REPO_WORKS_CDC)
