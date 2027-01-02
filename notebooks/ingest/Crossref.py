# Databricks notebook source
# MAGIC %pip install /Volumes/openalex/default/libraries/openalex_dlt_utils-0.3.60-py3-none-any.whl

# COMMAND ----------

import dlt
import re
import unicodedata
from pyspark.sql.types import *
import pyspark.sql.functions as F
import pandas as pd

from openalex.dlt.normalize import normalize_title, normalize_license, walden_works_schema
from openalex.dlt.transform import apply_initial_processing, apply_final_merge_key_and_filter, enrich_with_features_and_author_keys

MAX_TITLE_LENGTH = 5000
MAX_ABSTRACT_LENGTH = 10000
MAX_AUTHOR_NAME_LENGTH = 500
MAX_AFFILIATION_STRING_LENGTH = 1000
unallowed_types = ["component", "grant"]
# oxjob #1135: a Protein Data Bank entry (10.2210/pdbXXXX/pdb) is a whole dataset record, not a piece of an article.
# wwPDB re-deposits each entry as Crossref type `dataset` when it revises it (every deposit since May 2025), and those
# are works (228K on Worldwide Protein Data Bank, S7407063902). The 80,025 entries not revised since still carry the old
# type `component` and were dropped with the figures (ZD 1129: 10.2210/pdb8ehb/pdb, 10.2210/pdb100d/pdb). Read them as
# the dataset deposit: type `dataset` here, and the source named from `publisher` below (their deposit has no container
# title). Untitled records (withdrawn entries, 5,354) and the old alternate DOIs of the same entries (/pdbx, /mmcif: 969)
# stay out. Records the stream already dropped come back by a one-time re-feed (oxjob #1135 PLAN.md). Revert: git revert.
PDB_COMPONENT_SQL = ("coalesce(type = 'component' AND lower(native_id) RLIKE '^10[.]2210/pdb[0-9a-z]{4}/pdb$' "
                     "AND exists(title, x -> trim(x) <> ''), false)")
# oxjob #1722: notices that carry the notice word as a trailing title element (Cureus: ["<article title>",
# "Correction"]). Keeping only title[0] gave the notice its article's exact title, so the type cascade
# typed it article and title keys joined it to the article. Lowercase, exact match on the trimmed element.
NOTICE_TITLE_ELEMENTS = ["correction", "retraction", "expression of concern"]
# oxjob #2800: Crossref keeps a generation mark in the author's own `suffix` field (given "Thomas E.", family
# "Van Metre", suffix "Jr."), and the printed name was built from given + family alone, so a father and son on one paper
# both read "Thomas E. Van Metre" and could be neither matched nor curated apart (W4240169136). A suffix that is a
# generation mark now ends the name. The field also carries degrees, titles, initials and junk ("PhD", "Dr.", "M.",
# "join(' '"): those stay out. So do Senior, 2nd/3rd/4th, Jun., Filho and Neto: nameparser 2.1.0 (author_key, in the
# dlt_utils wheel) reads them as the surname, while every mark below keeps author_key unchanged (upper case too:
# "JÚNIOR"; `u` makes Java's case folding Unicode-aware). Size (4 Dec 2026): 901,986 marked author entries, 851,444
# DOIs with a mark kept. Existing records change only when re-fed (oxjob #2800 PLAN.md). Revert: in
# create_author_struct use author["name"] again, then re-feed the same DOIs with a later `indexed` date.
GENERATIONAL_SUFFIX_RE = r"(?iu)^(jr|jnr|junior|júnior|sr|snr|ii|iii|iv)[.]?$"
# oxjob #2160: J-STAGE registrants (JSME, JSRT, Japanese Urological Association, ...) deposit the only title in
# original-title and leave title empty or [""]: 506,419 records, 503,329 visible works served no title (11 Nov 2026).
# When no title element has text, the first original-title element with text is the title. A record with any
# non-blank title element is unchanged, and one with neither keeps title[0] (dry run over 180.1M records: 506,419
# change, all to their original-title; 0 lose a title).
TITLE_BLANK_ORIGINAL_TITLE_SET_SQL = (
    "NOT coalesce(exists(title, x -> trim(x) <> ''), false) AND exists(`original-title`, x -> trim(x) <> '')")
ORIGINAL_TITLE_SQL = "get(filter(`original-title`, x -> trim(x) <> ''), 0)"
# oxjob #2684 (ZD 28479): some deposits put a placeholder before the real title: a year or a review number ("2019", "47"),
# a dash, dot or blank, or one lowercase word (a keyword or test text: "child", "tes", "sadfsafa"). title[0] made that
# the work's title. The title is the first element with a letter that isn't one all-lowercase ASCII word; a record with
# no such element keeps title[0], so a one-element array never changes. Dry run over crossref_deduplicated 4 Dec 2026:
# 544 records change (252 Data Trace years, 139 JSTOR review numbers, 49 dashes, 22 blanks, 33 lowercase words), all
# read: 541 to the real title, 3 junk to junk. Translated titles (["<Chinese>", "<English>"]) are unchanged.
TITLE_SKIP_PLACEHOLDER_SQL = (
    "coalesce(get(filter(title, x -> x RLIKE '\\\\p{L}' AND NOT trim(x) RLIKE '^[a-z]+$'), 0), get(title, 0))")
# oxjob #2187: an entry with no DOI, no text and no article-title gets its raw text from its fields; bare keys are dropped.
# Entries with an article-title keep raw NULL: #2054 carries their title matches by coalesce(raw, title).
# oxjob #2188 B / #2723: no text from whitespace alone (no-break and other Unicode spaces too: 1.63M entries) or from fields
# holding only a year or "0" (IEEE deposits {"year": "0"}: 3.4M entries); an entry left with nothing is dropped.
_WS = "\\t\\n\\r\\u00A0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200A\\u200B\\u202F\\u205F\\u3000\\uFEFF"
_UNSTRUCTURED_SQL = f"nullif(trim(translate(r.unstructured, '{_WS}', '{' ' * _WS.count(chr(92))}')), '')"
REFERENCES_SQL = """filter(transform(reference, r -> CASE
  WHEN coalesce(nullif(trim(r.DOI), ''), UNSTRUCTURED, nullif(trim(r.`article-title`), '')) IS NOT NULL
  THEN named_struct('doi', r.DOI, 'pmid', CAST(NULL AS STRING), 'arxiv', CAST(NULL AS STRING),
    'title', r.`article-title`, 'authors', r.author, 'year', r.year, 'raw', CASE WHEN UNSTRUCTURED IS NOT NULL THEN r.unstructured END)
  ELSE named_struct('doi', r.DOI, 'pmid', CAST(NULL AS STRING), 'arxiv', CAST(NULL AS STRING),
    'title', coalesce(nullif(trim(r.`volume-title`), ''), nullif(trim(r.`series-title`), '')),
    'authors', r.author, 'year', r.year,
    'raw', get(filter(array(nullif(concat_ws('. ', nullif(trim(TRAILING '.' FROM trim(r.author)), ''), nullif(trim(r.year), ''),
      nullif(trim(TRAILING '.' FROM trim(r.`volume-title`)), ''), nullif(trim(TRAILING '.' FROM trim(r.`series-title`)), ''),
      nullif(concat_ws(', ', nullif(concat_ws(' ', nullif(trim(r.`journal-title`), ''),
        nullif(concat(coalesce(trim(r.volume), ''), coalesce('(' || nullif(trim(r.issue), '') || ')', '')), '')), ''),
        nullif(trim(r.`first-page`), '')), '')), '')), t -> NOT t RLIKE '^[0-9]{1,4}[a-z]?$'), 0))
  END), x -> coalesce(nullif(trim(x.doi), ''), nullif(trim(x.title), ''), x.raw) IS NOT NULL)""".replace(
    "UNSTRUCTURED", _UNSTRUCTURED_SQL)

# oxjob #2240: page strings read the way NCBI reads them (its StartPage / EndPage). MEDLINE writes ranges short
# ("358-60" is 358-360, "C845-53" is C845-C853), lists as "27, 31-2, 34-7" (27-37) or "1001-6; discussion 1006-7"
# (1001-1007), and supplements as "Suppl 4:165-6" (165-166); Crossref deposits chapter pages as "17-1-17-28".
# Splitting at the first hyphen served last_page "60" for 358-360 on ~5.4M works.
# first_page = the first item's start; last_page = the end of the last item that reads as a page or range (leading
# words like "author reply" and a trailing "passim" / "contd" set aside; "2 pp." is a page count and doesn't read), its dropped leading digits put back and the
# start's letter prefix carried. A string whose first item doesn't read, or whose end would run backwards ("358-12"),
# keeps the old split at the first hyphen: never invent a page. Pure SQL, so the same text backfills existing rows.
# PubMed.py holds the same builder (the test checks the copies match). Tests: notebooks/ingest/tests/test_page_ranges.py.
_PG_ITEM = "^[A-Za-z]*[0-9]+(-[A-Za-z]*[0-9]+)?$"
_PG_RANGE = "^([A-Za-z]*)([0-9]+)-([A-Za-z]*)([0-9]+)$"
_PG_COMPOUND = "^([A-Za-z]*[0-9]+-[0-9]+)-([A-Za-z]*[0-9]+-[0-9]+)$"
# oxjob #3239: a page token whose letter prefix is joined by a hyphen ("S-418", "B-142", "P-T-363", Thieme's
# "s-0036-1583135") was split at that hyphen: first_page "S", last_page "418" (~94K Crossref works). Two such tokens with
# the same prefix are a range ("S-57-S-58" is S-57 to S-58); a lone token is one start page with no stated end (Jason,
# 4 Dec 2026, #2859: "201-"), unless its prefix is a roman numeral ("x-48", "II-461": front matter running into the
# text, or a part number) and keeps the old split. Only strings that nothing above reads change.
_PG_PREFIXED_PAIR = "^((?:[A-Za-z]+-)+[0-9]+(?:-[0-9]+)?)-((?:[A-Za-z]+-)+[0-9]+(?:-[0-9]+)?)$"
_PG_PREFIXED_ONE = "^([A-Za-z]+)-[0-9]+$"
_PG_ROMAN = "(?i)^(xl|l?x{0,3})(ix|iv|v?i{0,3})$"


def page_range_sql(page):
    """SQL for named_struct(first_page, last_page) read from a page-string SQL expression."""
    def end(x):  # last page of a readable item x; NULL when restoring the dropped digits would run it backwards
        p1, n1, p2, n2 = (f"regexp_extract({x}, '{_PG_RANGE}', {i})" for i in (1, 2, 3, 4))
        full = (f"CASE WHEN length({n2}) < length({n1}) "
                f"THEN concat(substr({n1}, 1, length({n1}) - length({n2})), {n2}) ELSE {n2} END")
        return (f"CASE WHEN {x} NOT RLIKE '{_PG_RANGE}' THEN {x} "
                f"WHEN length({n2}) < length({n1}) AND {full} < {n1} THEN NULL "
                f"ELSE concat(CASE WHEN {p2} <> '' THEN {p2} ELSE {p1} END, {full}) END")
    items = ("transform(split(regexp_replace(pg_s, '^[Ss][Uu][Pp][Pp][^:]*: *', ''), '[,;]'), (pg_x, pg_n) -> "
             "regexp_replace(CASE WHEN pg_n > 0 THEN regexp_replace(trim(pg_x), '^[A-Za-z][A-Za-z ]*[A-Za-z] +', '') "
             "ELSE trim(pg_x) END, '(?i) +(passim|contd|cont|continued)[.]?$', ''))")
    read = (f"get(transform(array({items}), pg_i -> CASE WHEN get(pg_i, 0) RLIKE '{_PG_ITEM}' THEN "
            f"get(transform(array(try_element_at(filter(pg_i, pg_x -> pg_x RLIKE '{_PG_ITEM}'), -1)), pg_l -> "
            f"CASE WHEN {end('pg_l')} IS NOT NULL THEN named_struct('first_page', "
            f"regexp_extract(get(pg_i, 0), '^([A-Za-z]*[0-9]+)', 1), 'last_page', {end('pg_l')}) END), 0) END), 0)")
    compound = (f"CASE WHEN pg_s RLIKE '{_PG_COMPOUND}' THEN named_struct("
                f"'first_page', regexp_extract(pg_s, '{_PG_COMPOUND}', 1), "
                f"'last_page', regexp_extract(pg_s, '{_PG_COMPOUND}', 2)) END")
    pair = [f"regexp_extract(pg_s, '{_PG_PREFIXED_PAIR}', {i})" for i in (1, 2)]
    prefix = [f"lower(regexp_extract({x}, '^((?:[A-Za-z]+-)+)', 1))" for x in pair]
    prefixed = (f"CASE WHEN pg_s RLIKE '{_PG_PREFIXED_PAIR}' AND {prefix[0]} = {prefix[1]} THEN named_struct("
                f"'first_page', {pair[0]}, 'last_page', {pair[1]}) "
                f"WHEN pg_s RLIKE '{_PG_PREFIXED_ONE}' AND regexp_extract(pg_s, '{_PG_PREFIXED_ONE}', 1) NOT RLIKE '{_PG_ROMAN}' "
                f"THEN named_struct('first_page', pg_s, 'last_page', CAST(NULL AS STRING)) END")
    old_first = f"get(split({page}, '-'), 0)"
    old = f"named_struct('first_page', {old_first}, 'last_page', coalesce(get(split({page}, '-'), 1), {old_first}))"
    return f"get(transform(array(trim({page})), pg_s -> coalesce({compound}, {read}, {prefixed}, {old})), 0)"


CROSSREF_PAGES_SQL = page_range_sql("page")

# Affiliation-as-Author Fix - Publishers excluded from filtering
# These publishers have < 0.1% affected rate and should not have their records modified
AFFILIATION_AS_AUTHOR_EXCLUDED_PUBLISHERS = [
    "ACM",
    "Acoustical Society of America (ASA)",
    "AIP Publishing",
    "American Chemical Society (ACS)",
    "American Geophysical Union (AGU)",
    "American Institute of Aeronautics & Astronautics",
    "American Society of Civil Engineers (ASCE)",
    "American Society of Mechanical Engineers",
    "Association for Computing Machinery (ACM)",
    "ASTM International",
    "Atlantis Press",
    "Bentham Science Publishers Ltd.",
    "BRILL",
    "CAIRN",
    "Cambridge University Press",
    "Center for Open Science",
    "CRC Press",
    "De Gruyter",
    "Duke University Press",
    "Edward Elgar Publishing",
    "Egyptian Knowledge Bank",
    "Egypts Presidential Specialized Council",
    "Elsevier",
    "Emerald",
    "ENCODE Data Coordination Center",
    "Georg Thieme Verlag KG",
    "H1 Connect",
    "Hans Publishers",
    "IEEE",
    "IGI Global",
    "Inderscience Publishers",
    "Informa UK Limited",
    "Institute of Electrical and Electronics Engineers (IEEE)",
    "Institution of Engineering and Technology (IET)",
    "International Union of Crystallography (IUCr)",
    "IUCN",
    "Japan Society of Mechanical Engineers",
    "Nomos Verlagsgesellschaft mbH & Co. KG",
    "OpenEdition",
    "Oxford University Press",
    "PERSEE Program",
    "Project MUSE",
    "Research Square Platform LLC",
    "Routledge",
    "Royal Society of Chemistry (RSC)",
    "SAE International",
    "Sciencedomain International",
    "Scientific Research Publishing, Inc.",
    "SPIE",
    "Springer Berlin Heidelberg",
    "Springer International Publishing",
    "Springer Nature Singapore",
    "Springer Nature Switzerland",
    "The Conversation",
    "The Electrochemical Society",
    "The Royal Society",
    "Trans Tech Publications, Ltd.",
    "transcript Verlag",
    "Universidade de Sao Paulo",
    "University of Chicago Press",
    "VS Verlag fur Sozialwissenschaften",
    "Walter de Gruyter GmbH",
    "World Scientific Pub Co Pte Lt",
]

# Institution keywords regex for detecting affiliation-as-author entries (case-insensitive)
# Uses a hybrid approach to avoid false positives from surnames containing institution keywords:
# - Long institution keywords: NO word boundaries (catches concatenated forms like "KazanUniversity")
# - Short corporate keywords: WITH word boundaries (avoids false positives like "Vincent" containing "Inc")
# - School/Center: Special handling in is_valid_author() to avoid surnames like Schooler, Centerwall

# Pattern for keywords EXCLUDING School and Center (used for family field)
INSTITUTION_KEYWORDS_PATTERN_NO_SCHOOL_CENTER = (
    r"(?i)("
    # Long institution keywords - no word boundaries needed
    r"University|Institute|College|Hospital|Department|Centre|"
    r"Laboratory|Faculty|Academy|"
    r"Universiteit|Universidade|Università|Uniwersytet|Üniversitesi|Universite|"
    r"Hochschule|Fakultät|Klinikum|Krankenhaus|Politecnico|Politechnika|"
    r"Consortium|Association|Collaboration|Committee|Council|Organization|Organisation|"
    r"Clinic|Museum|Library|Foundation|Polytechnic"
    r")"
    r"|"
    # Short corporate keywords - WITH word boundaries
    r"\b(Inc|LLC|Ltd|Corp|Corporation|Company|GmbH|Medical|Research)\b"
)

# Full pattern including School and Center (used for given field and name-only pattern)
INSTITUTION_KEYWORDS_PATTERN = (
    r"(?i)("
    r"University|Institute|College|Hospital|Department|School|Center|Centre|"
    r"Laboratory|Faculty|Academy|"
    r"Universiteit|Universidade|Università|Uniwersytet|Üniversitesi|Universite|"
    r"Hochschule|Fakultät|Klinikum|Krankenhaus|Politecnico|Politechnika|"
    r"Consortium|Association|Collaboration|Committee|Council|Organization|Organisation|"
    r"Clinic|Museum|Library|Foundation|Polytechnic"
    r")"
    r"|"
    r"\b(Inc|LLC|Ltd|Corp|Corporation|Company|GmbH|Medical|Research)\b"
)

@F.pandas_udf(StringType())
def normalize_license_udf(license_series: pd.Series) -> pd.Series:
    return license_series.apply(normalize_license)

@F.pandas_udf(StringType())
def normalize_title_udf(title_series: pd.Series) -> pd.Series:
    return title_series.apply(normalize_title)

# COMMAND ----------

def affiliation_string(aff):
    """oxjob #1242: the raw affiliation string is the publisher's whole affiliation, `name` then its `place` values.

    Crossref affiliation objects can carry the city / country in `place`, apart from `name` (ACS on ~88% of its records
    since mid-2025; also Taylor & Francis, OUP, IEEE, Emerald, Frontiers, PNAS, AIP ...: ~16% of 2025-26 records with
    affiliations, sample of 600 on 16 Nov 2026). Reading only `name` served "University of South Carolina" for
    name "University of South Carolina" + place ["Columbia, United States"], and the matcher lost the country.
    Format: name, then each place value not already in the name, joined by ", " (the "name, city, country" form of
    the matcher's own institution names, utils/affiliation_matcher/nightly.py names_for_dense). Trailing separators
    on the name (ACS: "Dresden University of Technology , , Nöthnitzer Str. 61 , ,") go before the join. A name
    with no letter, or no new place, keeps its bytes, so records without `place` are unchanged.
    Revert: return aff["name"] (then re-feed the same DOIs).
    """
    name = aff["name"]
    places = F.transform(
        F.filter(F.coalesce(aff["place"], F.array().cast("array<string>")), lambda p: F.trim(p) != ""),
        lambda p: F.trim(p))
    new_places = F.filter(places, lambda p: ~F.lower(name).contains(F.lower(p)))
    return F.when(
        name.rlike(r"\p{L}") & (F.size(new_places) > 0),
        F.concat_ws(", ", F.regexp_replace(name, r"[\s,;]+$", ""), F.array_join(new_places, ", "))
    ).otherwise(name)

def generation_mark_key(col):
    """A generation mark's spelling-free form, so "Junior" and "Jr." read as one mark (oxjob #2800)."""
    k = F.regexp_replace(F.lower(col), r"\.$", "")
    return F.regexp_replace(F.regexp_replace(k, r"^(jnr|junior|júnior)$", "jr"), r"^snr$", "sr")

def author_name(author):
    """Crossref's own `name` (organisations, consortia), else NULL as before, except for a person whose `suffix` is a
    generation mark: then given, family and the mark ("Thomas E. Van Metre Jr."; oxjob #2800, GENERATIONAL_SUFFIX_RE).
    A family that already ends with that mark, in any spelling ("Smith Jr," or "Smith Junior" + "Jr."), keeps its name.
    Downstream, a NULL name is read as given + family (dlt_utils _enrich_author, CreateWorksBase), so only the marked
    authors change; `base` is built the same way, so the name without its mark is exactly the name served before (the
    claims fallback in ApplyWorkAuthorCurations relies on it)."""
    suffix = F.regexp_replace(author["suffix"], r"^[\s,]+|[\s,]+$", "")
    base = F.trim(F.concat_ws(" ", author["given"], author["family"]))
    last_word = F.element_at(F.split(F.regexp_replace(base, r"[\s,]+$", ""), r"[\s,]+"), -1)
    return F.when(
        (F.coalesce(F.trim(author["name"]), F.lit("")) == "")
        & (F.coalesce(F.trim(author["family"]), F.lit("")) != "")
        & F.coalesce(suffix.rlike(GENERATIONAL_SUFFIX_RE), F.lit(False))
        & (generation_mark_key(last_word) != generation_mark_key(suffix)),
        F.concat_ws(" ", base, suffix),
    ).otherwise(author["name"])

def create_author_struct(author):
    """Transform raw Crossref author to normalized author struct."""
    return F.struct(
        F.substring(author["given"], 0, MAX_AUTHOR_NAME_LENGTH).alias("given"),
        F.substring(author["family"], 0, MAX_AUTHOR_NAME_LENGTH).alias("family"),
        F.substring(author_name(author), 0, MAX_AUTHOR_NAME_LENGTH).alias("name"),  # oxjob #2800
        F.regexp_extract(
            author["ORCID"], r"(\d{4}-\d{4}-\d{4}-\d{3}[\dXx])", 1
        ).alias("orcid"),
        F.transform(
            author["affiliation"],
            lambda aff: F.struct(
                F.substring(affiliation_string(aff), 0, MAX_AFFILIATION_STRING_LENGTH).alias("name"),  # oxjob #1242
                F.substring(F.get(aff["department"], 0), 0, MAX_AFFILIATION_STRING_LENGTH).alias("department"),
                F.when(
                    F.get(aff["id"]["id-type"], 0) == "ROR",
                    F.get(aff["id"]["id"], 0)
                ).alias("ror_id")
            )
        ).alias("affiliations")
    )

# oxjob #1963: the filter below dropped real people whose name holds an organisation word: Frédéric Hospital, Lawrence
# A. Corp, Jaume Company, Carolina Duarte-Hospital, Mary Centrella (Centre), Estelle Lhospital, Mustafa İnç ("Inc").
# INRAE found 13 such works (2 Nov 2026). A given/family entry the filter would drop is KEPT when it is shaped like a
# person and no organisation word in it is a whole word, except the surname-words Hospital/Company/Corp/Council/Center/
# Inc, and nothing in it reads as an organisation. "Kazan University", "Mayo Clinic", "Royal Free Hospital",
# "ResearchCenter", "Abbott Ltd" still drop. Only ever keeps more (an entry the filter keeps stays kept).
# Dry run on crossref_deduplicated, 4 Dec 2026: of the 51,833 given/family entries the filter drops, 7,595 on 7,567
# records are kept again; 192 of 200 random ones judged by hand are people (the rest organisations deposited as
# authors, e.g. "Abnova | Corp"). Tests: notebooks/ingest/tests/test_crossref_org_word_surnames.py. Revert: drop the
# `| is_person_with_org_word_name(author)` from is_valid_author, then re-feed the same DOIs (#1963 work/refeed_dois.txt).
PERSON_ORG_STRONG = (
    r"(?i:University|Institute|Department|Laboratory|Faculty|"
    r"Universiteit|Universidade|Università|Uniwersytet|Üniversitesi|Universite|"
    r"Hochschule|Fakultät|Klinikum|Krankenhaus|Politecnico|Politechnika|"
    r"Consortium|Association|Collaboration|Committee|Organization|Organisation|Polytechnic)"
    r"|(?i:\b(LLC|Ltd|Corporation|GmbH)\b)"
)
# Organisation words that are also (parts of) surnames: an organisation only as a whole word, or joined CamelCase
# ("RoyalHospital") or to "of" ("Schoolof"); "Centrella", "Lhospital", "Councilman", "Hospitaleche" are surnames.
_PERSON_AMBIGUOUS = (
    "Hospital|College|School|Center|Centre|Academy|Council|Clinic|Museum|Library|Foundation|Company|Corp|Inc|Medical|"
    "Research"
)
PERSON_ORG_JOINED = r"\p{Ll}(" + _PERSON_AMBIGUOUS + r")|(?i:(" + _PERSON_AMBIGUOUS + r")of)"
PERSON_ORG_WORD_ANY = r"(?i:\b(" + _PERSON_AMBIGUOUS + r")\b)"
# whole words that mark an organisation in a family field even next to a person-shaped given name; the rest of
# _PERSON_AMBIGUOUS (Hospital, Company, Corp, Council, Center, Inc) are real surnames and may stand in a family field
PERSON_ORG_WORD_FAMILY = r"(?i:\b(College|School|Centre|Academy|Clinic|Museum|Library|Foundation|Medical|Research)\b)"
PERSON_FAMILY_SHAPE = (
    r"^\p{Lu}[\p{L}\p{M}'’\-‐]*(\s+((i|y|e|de|del|da|do|dos|das|di|van|von|der|den|le|la)\s+)?\p{Lu}[\p{L}\p{M}'’\-‐]*){0,2}$"
)
_PERSON_GIVEN_TOKEN = (
    r"(\p{Lu}[\p{Ll}\p{M}'’]+([\-‐]\p{Lu}?[\p{Ll}\p{M}'’]+)*|(\p{Lu}\.[\-‐]?){1,3}|\p{Lu}{1,2}|"
    r"i|y|de|del|da|do|dos|das|di|van|von|der|den|le|la|Jr\.?)"
)
PERSON_GIVEN_SHAPE = r"^\s*" + _PERSON_GIVEN_TOKEN + r"((\s+|(?<=\.))" + _PERSON_GIVEN_TOKEN + r"){0,3}\s*$"
# words that make an otherwise person-shaped entry an organisation ("Royal Free | Hospital", "Campbell Soup | Company")
PERSON_ORG_CONTEXT = (
    r"(?i:\b(The|Editors?|Director|General|Regional|Royal|National|International|Federal|State|County|City|Area|Park|"
    r"Community|Village|Island|District|Central|Memorial|Military|Mental|Cancer|Eye|Children|Childrens|Children’s|Women|"
    r"Psychiatric|Psychopathic|Teaching|Space|Systems|Publishing|Instruments?|Electric|Films?|Aircraft|Broadcasting|"
    r"Opera|Theatre|Theater|Scientific|Manufacturing|Technology|Technologies|Associates|Health|Healthcare|Care|"
    r"Education|Educational|Advisory|Executive|Staff|Members|Safety|Planning|Welfare|Population|Judicial|Affairs|"
    r"Economic|Consumer|Cultural|Humanities|American|British|Canadian|European|Asian|African|Australian|Data|"
    r"Processing|Tool|Machine|Optical|Lens|Slide|Radio|Products|Software|Wireless|Solutions|Biological|Sciences?|"
    r"Genetics|Development|Transportation|Resources?|Wellness|Typing|Flight|Aerospace|Engineering|Engineers|Industrial|"
    r"Industries|Pharmaceuticals?|Pharmacy|Chemicals?|Energy|Power|Motors?|Steel|Mining|Insurance|Trust|Bank|Group|"
    r"Services?|Study|Project|Network|Programme|Program|Society|Unit|Agency|Board|Office|Ministry|Clinical|"
    r"Clinicians?|Clinics|Clinico|Policlinico|Hospitals|Hospitales|Hospitalar|Hospitalaria|Councils|Trials?|Coalition|"
    r"Bulletin|Information|Fondazione|Stroke|Pain|Adult|Simulation|Covid|Anesthesia|Perioperative|Burn|Endoscopy|"
    r"Relief|Renal|Janitorial|Call|Air|Force|Baptist|Annual|Social|Soup)\b)"
    r"|(?i:\p{L}{4,}(museum|center|centre)\b)|\p{L}{13,}"  # a 13+ letter word: "Cardiovascular", "Rigshospitalet"
)


def is_person_with_org_word_name(author):
    """oxjob #1963: True for a given/family entry that is a person although its name holds an organisation word."""
    family = F.coalesce(author["family"], F.lit(""))
    given = F.coalesce(author["given"], F.lit(""))
    has_orcid = F.coalesce(author["ORCID"], F.lit("")) != ""
    org_in_family = (
        family.rlike(PERSON_ORG_STRONG) | family.rlike(PERSON_ORG_WORD_FAMILY) | family.rlike(PERSON_ORG_JOINED)
    )
    org_in_given = given.rlike(PERSON_ORG_STRONG) | given.rlike(PERSON_ORG_WORD_ANY) | given.rlike(PERSON_ORG_JOINED)
    return (
        (F.trim(given) != "")
        & family.rlike(PERSON_FAMILY_SHAPE)
        & (has_orcid | given.rlike(PERSON_GIVEN_SHAPE))
        & ~org_in_family
        & ~org_in_given
        & ~family.rlike(PERSON_ORG_CONTEXT)
        & ~given.rlike(PERSON_ORG_CONTEXT)
    )


def is_valid_author(author):
    """
    Returns True if the author is NOT an affiliation-as-author entry.

    Detects two patterns:
    1. Institution keywords in given OR family fields (e.g., given="Kazan", family="University")
    2. Institution keywords in name field when given/family are empty
       (e.g., name="University of Professional Studies, Accra, Ghana")

    Special handling for School and Center keywords in family field to avoid
    false positives from surnames like Schooler, Schooling, Centerwall:
    - School: only matches if family is exactly "School" or contains "Schoolof"
    - Center: only matches if family ends with "Center" or contains "Centerof"
    """
    family = F.coalesce(author["family"], F.lit(""))
    given = F.coalesce(author["given"], F.lit(""))
    name = F.coalesce(author["name"], F.lit(""))

    # Pattern 1a: Non-School/Center keywords in family
    has_other_institution_in_family = family.rlike(INSTITUTION_KEYWORDS_PATTERN_NO_SCHOOL_CENTER)

    # Pattern 1b: School in family - only if exactly "School" or contains "Schoolof"
    # This avoids surnames like Schooler, Schooling, Schoolfield, etc.
    has_school_in_family = (
        family.rlike(r"(?i)^School$") |  # Exactly "School"
        family.rlike(r"(?i)Schoolof")     # Contains "Schoolof" (e.g., SchoolofMedicine)
    )

    # Pattern 1c: Center in family - only if ends with "Center" or contains "Centerof"
    # This avoids surnames like Centers, Centerwall
    has_center_in_family = (
        family.rlike(r"(?i)Center$") |    # Ends with "Center" (e.g., ResearchCenter)
        family.rlike(r"(?i)Centerof")     # Contains "Centerof" (e.g., CenterofRAS)
    )

    # Pattern 1d: Any institution keyword in given field (use full pattern)
    # School/Center in given is typically part of institution name, not surname
    has_institution_in_given = given.rlike(INSTITUTION_KEYWORDS_PATTERN)

    # Combined Pattern 1: institution in given or family
    has_institution_in_given_family = (
        has_other_institution_in_family |
        has_school_in_family |
        has_center_in_family |
        has_institution_in_given
    )

    # Pattern 2: Institution in name field when given/family are empty
    has_institution_in_name_only = (
        (F.trim(given) == "") &
        (F.trim(family) == "") &
        name.rlike(INSTITUTION_KEYWORDS_PATTERN)
    )

    return ~(has_institution_in_given_family | has_institution_in_name_only) | is_person_with_org_word_name(author)  # oxjob #1963

# oxjob #2183: name-only contributors (no given/family) that are affiliation or address lines, in any language.
# Publishers deposit affiliations as Crossref organisation contributors ("name" only); the English keyword list above
# missed ~97% of them (~500K seats on ~310K works, e.g. W4214559618: "中国科学院地理科学与资源研究所,...,北京100101").
# Applied ON TOP of is_valid_author (a contributor is kept only if both keep it), and only to name-only entries:
# widening the given/family branch dropped real people (Vietnamese "Trường", surnames Pusat/Balai/Hospedales).
# Words that are also surnames (AMBIGUOUS_LATIN) drop only a string that is not shaped like a person's name
# ("Jacqueline R. Center", "S. Centro" stay); CJK/Hangul words need 5+ characters (person names are 2-4).
# Tested read-only on crossref_parsed 13 and 25 Nov 2026: 507,575 drops on 311,981 records, 0 people in 450 Opus-judged
# drops (oxjob #2183 evidence/FILTER_DRAFT.md, evidence/SHIP.md). Revert: use is_valid_author alone in `authors`.
AFF_STRONG_LATIN = (
    r"(?i)("
    r"Universit|Universidad|Universidade|Universiteit|Universitet|Univerzit|Uniwersytet|Üniversite|"
    r"Institut|Instytut|Enstitü|Laborator|Laboratoire|Faculty|Facult|Fakult|Fakültesi|Department|Departament|"
    r"Département|Departemen|Hochschule|Klinikum|Krankenhaus|Politecnic|Politechnika|Polytechn|Politeknik|"
    r"Consortium|Association|Collaboration|Committee|Council|Organization|Organisation|Ministry|Ministerio|"
    r"Ministère|Kementerian|Akademi|Academia|Hôpital|Hospitais|Sekolah Tinggi|Program Studi|"
    r"Jurusan|Wydział|Katedra|Bölümü|Egyetem|Polyclinic|Đại học|Học viện|Viện Nghiên cứu|Viện Khoa học|"
    r"Pusat Penelitian|Pusat Studi|Balai Besar|Balai Penelitian|Lembaga Ilmu|Lembaga Penelitian"
    r")"
    r"|"
    r"\b(Inc|LLC|Ltd|Corp|Corporation|GmbH|Ospedale|Ústav|Fakulta|Unidad|Hastanesi|Viện|Szpital|Sveučilište|"
    r"Division of)\b"
    r"|"
    r"\b(Univ|Dept)\."
)
AFF_AMBIGUOUS_LATIN = (
    r"(?i)\b(Center|Centre|Centro|Centrum|Hospital|College|School|Escola|Academy|Clinic|Klinik|Klinika|Museum|"
    r"Library|Foundation|Company|Medical|Research)\b"
)
AFF_NON_LATIN = (
    r"(大学|大學|学院|學院|研究所|研究院|研究中心|实验室|實驗室|医院|醫院|科学院|科學院|有限公司|股份|"
    r"管理局|气象局|研究室|学校|学部|株式会社|대학교|대학원|연구소|연구원|병원|학과|센터|대학|"
    r"มหาวิทยาลัย|คณะ|สถาบัน|โรงพยาบาล|جامعة|كلية|معهد|مستشفى|دانشگاه|دانشکده|پژوهشگاه|"
    r"Πανεπιστήμιο|Τμήμα|אוניברסיטת|विश्वविद्यालय|संस्थान)"
)
AFF_CYRILLIC = (
    r"(?iU)(университет|інститут|институт|кафедр|лаборатор|академи|факультет|больниц|филиал|"
    r"\bцентр(а|е|у|ом)?\b)"
)
AFF_AMB_WORDS = r"(?i:Center|Centre|Centro|Centrum|Hospital|College|School|Escola|Academy|Clinic|Klinik|Klinika|Museum|Library|Foundation|Company|Medical|Research)"
AFF_PERSON_SHAPED = r"^\s*((?!" + AFF_AMB_WORDS + r"\b)\p{Lu}[\p{L}\x27\-]*\.?\s+){0,3}\p{Lu}[\p{L}\x27\-]*\s*$"
AFF_POSTCODE = r"[0-9]{4,6}"
AFF_CHAIN = r"[,;，；、]"


def is_not_affiliation_line(author):
    """oxjob #2183: False for a name-only contributor that is an affiliation or address line (see the patterns above)."""
    given = F.coalesce(author["given"], F.lit(""))
    family = F.coalesce(author["family"], F.lit(""))
    name = F.coalesce(author["name"], F.lit(""))
    name_only = (F.trim(given) == "") & (F.trim(family) == "")
    strong = (name.rlike(AFF_STRONG_LATIN) | name.rlike(AFF_CYRILLIC)
              | (name.rlike(AFF_NON_LATIN) & (F.length(name) >= 5)))
    address = name.rlike(AFF_POSTCODE) & name.rlike(AFF_CHAIN) & (F.length(name) >= 12)
    ambiguous = name.rlike(AFF_AMBIGUOUS_LATIN) & ~name.rlike(AFF_PERSON_SHAPED)
    return ~(name_only & (strong | address | ambiguous))


# oxjob #2894: name-only contributors that end in a country ("ENSFEA, INRA AGIR, France", "CIRAD, France",
# "Embrapa Forestry, Brazil"), on a record that also lists people. The #2183 patterns need an
# institution word, so acronym lines (Burleigh Dodds 10.19103: W2791594447 served 5 of its 7 deposited affiliation lines
# as seats, 4 Dec 2026) and company or agency lines got through. A comma or semicolon
# must come before the country (bare "Geological Survey (U.S.)" corporate headings stay); "Surname, Jordan" (a country
# that is also a given name, after one or two capitalised words) stays. Only next to people: an all-organisation byline
# is a corporate creator, not affiliation lines. Measured read-only on crossref_parsed 4 Dec 2026: 55,311 drops on
# 37,542 records (publishers the filter covers, OSTI left out), 0 people in 280 read by hand (oxjob #2894 work/). Revert: return
# `both` again in filter_valid_authors (then re-feed the same DOIs).
AFF_COUNTRIES = [
    "Afghanistan", "Albania", "Algeria", "Andorra", "Angola", "Argentina", "Armenia", "Australia", "Austria", "Azerbaijan",
    "Bahamas", "Bahrain", "Bangladesh", "Barbados", "Belarus", "Belgium", "Belize", "Benin", "Bhutan", "Bolivia",
    "Bosnia and Herzegovina", "Bosnia", "Herzegovina", "Botswana", "Brazil", "Brunei", "Brunei Darussalam", "Bulgaria",
    "Burkina Faso", "Burundi", "Cambodia", "Cameroon", "Canada", "Cape Verde", "Cabo Verde", "Central African Republic",
    "Chile", "China", r"P\.? ?R\.? China", r"People'?s Republic of China", "Colombia", "Comoros", "Congo", "DR Congo", "DRC",
    "Democratic Republic of (the )?Congo", "Costa Rica", "Côte d.Ivoire", "Cote d.Ivoire", "Ivory Coast", "Croatia",
    "Cuba", "Cyprus", "Czech Republic", "Czechia", "Denmark", "Djibouti", "Dominican Republic", "Ecuador", "Egypt",
    "El Salvador", "Eritrea", "Estonia", "Eswatini", "Swaziland", "Ethiopia", "Fiji", "Finland", "France", "Gabon",
    "Gambia", "The Gambia", "Germany", "Ghana", "Greece", "Grenada", "Guatemala", "Guinea", "Guinea-Bissau", "Guyana",
    "Haiti", "Honduras", "Hong Kong", "Hungary", "Iceland", "Indonesia", "Iran", "Islamic Republic of Iran", "Iraq",
    "Ireland", "Italy", "Jamaica", "Japan", "Kazakhstan", "Kosovo", "Kuwait", "Kyrgyzstan", "Kyrgyz Republic", "Laos",
    "Lao PDR", "Latvia", "Lebanon", "Lesotho", "Liberia", "Libya", "Liechtenstein", "Lithuania", "Luxembourg", "Macau",
    "Macao", "Madagascar", "Malawi", "Malaysia", "Maldives", "Mali", "Malta", "Mauritania", "Mauritius", "Mexico",
    "Moldova", "Monaco", "Mongolia", "Montenegro", "Morocco", "Mozambique", "Myanmar", "Namibia", "Nepal", "Netherlands",
    "The Netherlands", "New Zealand", "Nicaragua", "Niger", "Nigeria", "North Korea", "North Macedonia", "Macedonia",
    "Norway", "Oman", "Pakistan", "Palestine", "Panama", "Papua New Guinea", "Paraguay", "Peru", "Philippines", "Poland",
    "Portugal", "Puerto Rico", "Qatar", "Romania", "Russia", "Russian Federation", "Rwanda", "Saudi Arabia",
    "Kingdom of Saudi Arabia", "KSA", "Senegal", "Serbia", "Seychelles", "Sierra Leone", "Singapore", "Slovakia",
    "Slovak Republic", "Slovenia", "Somalia", "South Africa", "South Korea", "Korea", "Republic of Korea",
    "Korea, Republic of", "South Sudan", "Spain", "Sri Lanka", "Sudan", "Suriname", "Sweden", "Switzerland", "Syria",
    "Taiwan", "Taiwan, ROC", "ROC", "Tajikistan", "Tanzania", "Thailand", "Togo", "Trinidad and Tobago", "Tunisia",
    "Turkey", "Türkiye", "Turkiye", "Turkmenistan", "Uganda", "Ukraine", "United Arab Emirates", "UAE",
    "United Kingdom", "UK", r"U\.K\.", "England", "Scotland", "Wales", "Northern Ireland", "Great Britain",
    "United States", "United States of America", "USA", r"U\.S\.A\.", "US", r"U\.S\.", "Uruguay", "Uzbekistan",
    "Venezuela", "Vietnam", "Viet Nam", "Yemen", "Zambia", "Zimbabwe",
    # local-language forms seen on these lines
    "Brasil", "México", "España", "Deutschland", "Italia", "Polska", "România", "Srbija", "Hrvatska", "Maroc", "Algérie",
    "Tunisie", "Suisse", "Schweiz", "Svizzera", "Österreich", "Nederland", "Belgique", "België", "Sverige", "Norge",
    "Danmark", "Suomi", "Česká republika", "Slovensko", "Magyarország", "Perú", "Türkiye Cumhuriyeti",
    "Россия", "Российская Федерация", "Україна", "Беларусь", "Казахстан", "Узбекистан", "Кыргызстан",
    "Республика Беларусь", "Bénin", "The Philippines", "Republic of the Philippines",
    # also given names: guarded by AFF_PERSON_COMMA_COUNTRY
    "Jordan", "Chad", "Georgia", "India", "Israel", "Kenya",
]
AFF_GIVEN_NAME_COUNTRIES = ["Jordan", "Chad", "Georgia", "India", "Israel", "Kenya"]
# the last segment (after the last , or ;) is a country, bare or in brackets after a city/state: ", NM (United States)"
AFF_PLACE_LINE = r"(?i)[,;，；]\s*([^,;，；()]*\(\s*)?(" + "|".join(AFF_COUNTRIES) + r")\s*[).;,]*\s*$"
AFF_PERSON_COMMA_COUNTRY = (r"^\s*\p{Lu}[\p{Ll}'\-]+(\s+\p{Lu}[\p{Ll}'\-]+)?\s*,\s*("
                            + "|".join(AFF_GIVEN_NAME_COUNTRIES) + r")\s*$")
# OSTI (10.2172) deposits its research organisations and sponsors as Crossref authors; oxjob #2651 (Nick) owns those
# seats and holds the drop for OSTI's own record (typed organisation authors, sponsors to funders), so they stay here.
PLACE_LINE_EXCLUDED_PUBLISHERS = ["Office of Scientific and Technical Information (OSTI)"]


def is_not_place_line(author):
    """oxjob #2894: False for a name-only contributor whose last segment is a country (see the patterns above)."""
    given = F.coalesce(author["given"], F.lit(""))
    family = F.coalesce(author["family"], F.lit(""))
    name = F.coalesce(author["name"], F.lit(""))
    name_only = (F.trim(given) == "") & (F.trim(family) == "")
    return ~(name_only & name.rlike(AFF_PLACE_LINE) & ~name.rlike(AFF_PERSON_COMMA_COUNTRY))


def is_person_entry(author):
    """A contributor with a given or family name."""
    return ((F.trim(F.coalesce(author["given"], F.lit(""))) != "")
            | (F.trim(F.coalesce(author["family"], F.lit(""))) != ""))


def filter_valid_authors(authors, place_lines=None):
    """Contributors both filters keep; a work whose every contributor the #2183 rule drops keeps is_valid_author's
    result instead (an organisation as sole creator: IMF departments, court decisions, institutes issuing reports;
    16,333 works would otherwise lose all authors). oxjob #2894: when the kept list has a person, name-only lines
    ending in a country go too (never empties the list: the people stay), unless `place_lines` is false."""
    both = F.filter(authors, lambda a: is_valid_author(a) & is_not_affiliation_line(a))
    place_lines = F.lit(True) if place_lines is None else place_lines
    return (F.when(place_lines & F.exists(both, is_person_entry), F.filter(both, is_not_place_line))
            .when(F.size(both) > 0, both)
            .otherwise(F.filter(authors, is_valid_author)))

# COMMAND ----------

# oxjob #3790 (Jason, 1 Jan 2027; RULINGS § 3 "authorships"): whoever wrote a work is its author, and a peer review is no
# exception. Publishers (Wiley, Copernicus, PeerJ, F1000, Royal Society, Open Research Europe) deposit a review's writer in
# Crossref's `contributor` list with a reviewer role, never in `author`, so ~129K reviews served no author (W7125238023).
# On a peer-review record with no `author`, those people are its authors, in deposit order, with name, ORCID and
# affiliations. Never a `reader` (Copernicus: a commenter's or editor's role, not the writer's). A record that has an
# `author` keeps it, a review that names nobody stays without one, and a paper never gets its reviewers: only the review's
# own record is read. Existing records change when re-fed (oxjob #3790 PLAN.md). Revert: git revert, then the same re-feed.
REVIEW_WRITER_ROLES = ["reviewer", "reviewer-external", "stats-reviewer", "review-assistant"]


def with_contributor(items_schema):
    """crossref_items' fixed schema plus Crossref's `contributor` (the fields of `author`, and each person's `role`), which
    it lacked. Adds it only when missing, so the table's own schema carries it after the first run."""
    record = items_schema["items"].dataType.elementType
    if "contributor" in record.fieldNames():
        return items_schema
    role = ArrayType(StructType([StructField("role", StringType()), StructField("vocabulary", StringType())]))
    person = StructType(record["author"].dataType.elementType.fields + [StructField("role", role)])
    record = StructType(record.fields + [StructField("contributor", ArrayType(person))])
    return StructType([StructField("items", ArrayType(record), f.nullable) if f.name == "items" else f
                       for f in items_schema.fields])


def byline_entries():
    """The record's `author` list, or, on a peer review that has none, its `contributor` people with a reviewer role as
    author entries. NULL, as before, when nobody is named: downstream an empty list would outrank another source's byline."""
    writers = F.transform(
        F.filter("contributor", lambda c: F.exists(c["role"], lambda r: F.lower(r["role"]).isin(REVIEW_WRITER_ROLES))),
        lambda c: c.dropFields("role"))
    return F.when((F.col("type") == "peer-review") & (F.coalesce(F.size("author"), F.lit(0)) <= 0) & (F.size(writers) > 0),
                  writers).otherwise(F.col("author"))

# COMMAND ----------

# Raw data in single column as items table
@dlt.table(
  name="crossref_items",
  comment = "Reading in files from s3://openalex-ingest/crossref/",
  table_properties={'quality': 'bronze'}
)
@dlt.expect("rescued_data_null", "_rescued_data IS NULL")
def crossref_items():
  # use fixed schema - pipeline breaks with errors to replace structs with strings otherwise
  current_schema = with_contributor(spark.table("openalex.crossref.crossref_items").schema)  # oxjob #3790

  return ( spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiline", "true")
    .schema(current_schema)  # Explicitly use fixed schema to avoid errors and drift (it is 6k lines long)
    # Discovery via UC managed file events on the openalex-ingest external location (oxjob #585)
    .option("cloudFiles.useManagedFileEvents", "true")
    .load("s3a://openalex-ingest/crossref/")
    .withColumn("ingested_at", F.current_timestamp())
  )

# COMMAND ----------

# Exploded data to multiple columns
@dlt.table(
  name="crossref_exploded",
  cluster_by = ["native_id"],
  table_properties = {
    "delta.enableChangeDataFeed": "true",
    "delta.enableDeletionVectors": "true",
    "delta.autoOptimize.optimizeWrite": "true",
    "delta.autoOptimize.autoCompact": "true",
    "quality": "silver"
  }
)
def crossref_snapshots_exploded():
  return (dlt.read_stream("crossref_items")
    .select(F.explode(F.col("items")).alias("record"), F.col("ingested_at"))
    .select("record.*", "ingested_at")
    .withColumn("indexed_date", F.col("indexed.date-time"))
    .withColumnRenamed("DOI", "native_id")
    .withColumn("updated_date", F.make_date(
        F.get(F.col("indexed.`date-parts`")[0], 0),
        F.coalesce(F.get(F.col("indexed.`date-parts`")[0], 1), F.lit(1)),
        F.coalesce(F.get(F.col("indexed.`date-parts`")[0], 2), F.lit(1))
    ))
    .withColumn("type", F.when(F.expr(PDB_COMPONENT_SQL), F.lit("dataset")).otherwise(F.col("type")))  # oxjob #1135
    .filter(~F.col("type").isin(unallowed_types))
  )

# oxjob #837 (Casey, 17 Dec 2026; ZD 30140, 29782): crossref_deduplicated was sequenced by the DAY of `indexed`, and
# APPLY CHANGES keeps the stored row on a tie, so a version Crossref indexed later the same day never replaced the
# first one: 429,256 DOIs held an older same-day version on 17 Dec (10.1016/j.jval.2026.09.3130 lacked its CC BY-NC-ND
# licence), and ~100K more a month. Now the newest `indexed` date-time wins. When the same version is delivered again
# in a later harvest (53.5M DOIs; 99.9% of such copies are byte-identical), we keep the copy we got first, as before,
# so repeats change nothing downstream. Copies within one harvest are ordered by content hash. Every term is stored in
# crossref_exploded, so a full refresh keeps the same rows the incremental runs keep. A sequence_by change needs a full
# refresh of crossref_deduplicated, then of crossref_parsed and crossref_works (#837 PLAN.md). Revert: git revert,
# then the same refreshes.
def _with_version_sequence(df):
    hash_cols = sorted(c for c in df.columns if c != "ingested_at" and not c.startswith("_"))
    seq = F.struct(
        F.coalesce(F.try_to_timestamp(F.col("indexed.`date-time`")), F.col("updated_date").cast("timestamp")).alias("indexed"),
        (-F.coalesce(F.unix_micros(F.col("ingested_at")), F.lit(0))).alias("first_harvest"),
        F.xxhash64(*[F.col(f"`{c}`") for c in hash_cols]).alias("content_hash"),
    )
    seq_type = df.select(seq.alias("s")).schema["s"].dataType  # every field nullable on every path (PubMed.py, #1104)
    return df.withColumn("_sequence", seq.cast(StructType([StructField(f.name, f.dataType, True) for f in seq_type.fields])))


@dlt.view(name="crossref_exploded_sequenced", comment="crossref_exploded with the version order crossref_deduplicated keeps")
def crossref_exploded_sequenced():
    return _with_version_sequence(dlt.read_stream("crossref_exploded"))

# This table will be the target for your merge operation
dlt.create_streaming_table(
    name = "crossref_deduplicated",
    comment = "Deduplicated crossref data, keeping only the latest version.",
    cluster_by_auto = True,
    table_properties = {
        "delta.enableChangeDataFeed": "true",
        "delta.enableDeletionVectors": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
        "quality": "silver"
    }
)

# NOW, apply_changes reads from the new intermediate table by its string name.
dlt.create_auto_cdc_flow(
    target="crossref_deduplicated",
    source="crossref_exploded_sequenced",
    keys=["native_id"],
    sequence_by="_sequence",  # oxjob #837
    except_column_list=["_sequence"]
)


# COMMAND ----------

# MAGIC %md
# MAGIC ### `crossref_parsed`

# COMMAND ----------

# oxjob #2241: a date Crossref states only as a year (issued/published/published-print [2022], as Springer deposits its
# chapters) was padded to 1 January and, being the earliest date, beat the full online date later that same year:
# 3,283,097 visible works served a 1 January no source states (W4312963213: print [2022], online 2022-11-19, DOI created
# 2022-11-18, served 2022-01-01). Each publication date keeps its precision (its number of date-parts), and a year-only
# date is dropped when another publication date of the record states a month or a day in the same year. Then the
# earliest of the kept dates, created and deposited, exactly as before: no year changes, no source gains precedence, and
# a record whose only publication date is a year keeps 1 January (#1154 / #1709 own that case). try_to_date: an invalid
# online or print date (Feb 30) is NULL, never an error. The same strings run the backfill (oxjobs #2241 work/gen_sql.py).
# Dry run over all 180.2M records (14 Nov 2026): 3,439,694 change, 0 change year, 0 move earlier; every other record keeps
# its date. Revert: git revert, then #2241 work/10_revert.sql.
# oxjob #1157 (card D6, Jason 17 Nov 2026; RULINGS § 3 "Work dates"): a work's date is the earliest date the publisher
# states (issued, published, online, print, approved, posted). The DOI registration day (created) and the deposit day count
# only when the record states no online and no posted date: then they stand in for when the work went online (Elsevier and
# others deposit only a print date). Before, they always joined the least(), so a DOI registered months or years ahead of
# its stated online date dated the work (MIT Press 10.1162/rest_a_01152: registered 2021-12-22, online 2024-03-19). No
# month cutoff (Jason). The same strings run the backfill (oxjobs #1157 work/). Revert: git revert, then #1157's revert SQL.
# oxjob #3644: De Gruyter, and the ~16 university presses whose books it hosts, deposits a year-only book date as
# [YYYY, 12, 31] (their pages give only the year: 9 of 9 checked). A 31 December in a book-type record is read as stating
# the year only, like a [YYYY] deposit: 1 January, precision year, the year unchanged; a finer date in the same year still
# wins (#2241). The cost: books really published on 31 December show 1 January (a real day holds ~32K books).
# oxjob #3953: the same one level down. A date stated only to the month (print [2017, 7], as Wiley, Springer and OUP deposit
# it) was padded to the 1st and beat the day the record says it went online that month (online [2017, 7, 12]). It is now
# dropped, as a bare year is, so the work shows 12 July, precision day. Only an online or posted day counts: where the
# online date itself states just the month, a print day later that month would claim a precision nobody stated. Never
# another month or year. CreateWorkDatePrecision mirrors the rule. Revert: git revert, then #3953 work/39_revert.sql.
PUB_DATE_PARTS_FIELDS = ["issued", "published", "published-online", "published-print", "approved", "posted"]
BOOK_TYPES_SQL = ("('book', 'book-chapter', 'book-part', 'book-section', 'book-set', 'book-track', 'edited-book', "
                  "'monograph', 'reference-book', 'reference-entry')")


def _padded_date_sql(field):
    parts = f"get(`{field}`.`date-parts`, 0)"
    year_end = f"(raw_type IN {BOOK_TYPES_SQL} AND get({parts}, 1) = 12 AND get({parts}, 2) = 31)"
    return (f"named_struct('d', CASE WHEN {year_end} THEN try_to_date(format_string('%04d-01-01', get({parts}, 0))) "
            f"ELSE try_to_date(format_string('%04d-%02d-%02d', get({parts}, 0), coalesce(get({parts}, 1), 1), "
            f"coalesce(get({parts}, 2), 1))) END, 'p', CASE WHEN {year_end} THEN 1 ELSE size({parts}) END)")


PUB_DATES_SQL = "array(" + ", ".join(_padded_date_sql(f) for f in PUB_DATE_PARTS_FIELDS) + ")"
STATED_OR_REGISTRATION_DATE_SQL = (
    "least(array_min(transform(filter(_pub_dates, c -> c.d IS NOT NULL AND NOT coalesce((c.p = 1 AND "
    "exists(_pub_dates, f -> f.d IS NOT NULL AND f.p >= 2 AND year(f.d) = year(c.d))) OR (c.p = 2 AND "
    "exists(array(_pub_dates[2], _pub_dates[5]), f -> f.d IS NOT NULL AND f.p >= 3 AND trunc(f.d, 'MM') = c.d)), "
    "false)), c -> c.d)), "
    "CASE WHEN _pub_dates[2].d IS NULL AND _pub_dates[5].d IS NULL THEN least(created_date, deposited) END)")

# oxjob #2419 (25 Dec 2026, RULINGS § 3 "work dates"): a conference paper whose Crossref record
# states no publication date at all took the day its DOI was registered (D6's stand-in), and IEEE registered its
# older proceedings (1953-2005) in 2002-2006: 10.1109/icip.1996.559498, a 1996 paper, served 2002-12-23. The same record names
# its conference's date, so a proceedings-article that states no date takes, in this order: the event's start date,
# the year in an IEEE DOI (10.1109/<acronym>.<year>.<n>), the year in the proceedings title, the year in the event name;
# only when that year is before the year its DOI was registered (else the registration day stays, the last resort).
# Two guards, from the dry run of 25 Dec: an event start whose year the record's own title or event name contradicts is
# skipped (Global NEST deposits CEST2019's start as 2021-09-04: 515 papers); a title or event name that names a range
# of years, or more than one year, gives no year ("80 years since ... (1941-1945)", a 2021 conference: 127 papers).
# A year-only date is 1 January, precision year (#1709's CreateWorkDatePrecision reads CONFERENCE_DATES_SQL's p).
# Book chapters, components and every record that states any date are untouched. The same strings run the backfill
# (oxjobs #2419 work/). Revert: git revert, then #2419's revert MERGE.
_EVENT_START = "get(`event`.`start`.`date-parts`, 0)"
_YEAR_IN = "(?<![0-9])((?:19|20)[0-9]{2})(?![0-9])"
_YEAR_RANGE = "(19|20)[0-9]{2} *[-–/] *((19|20)?[0-9]{2})(?![0-9])"


def _year_date_sql(text_sql, pattern=_YEAR_IN, no_range=True):
    year = f"make_date(try_cast(nullif(regexp_extract({text_sql}, '{pattern}', 1), '') AS INT), 1, 1)"
    if no_range:
        year = (f"CASE WHEN size(array_distinct(regexp_extract_all({text_sql}, '{pattern}', 1))) = 1 "
                f"AND NOT {text_sql} RLIKE '{_YEAR_RANGE}' THEN {year} END")
    return f"named_struct('d', {year}, 'p', 1)"


# the candidates, in order: event start, IEEE DOI year, proceedings title year, event name year
CONFERENCE_DATES_SQL = (
    "array("
    f"named_struct('d', try_to_date(format_string('%04d-%02d-%02d', get({_EVENT_START}, 0), "
    f"coalesce(get({_EVENT_START}, 1), 1), coalesce(get({_EVENT_START}, 2), 1))), "
    f"'p', CASE WHEN get({_EVENT_START}, 1) IS NULL THEN 1 WHEN get({_EVENT_START}, 2) IS NULL THEN 2 ELSE 3 END), "
    + _year_date_sql("lower(native_id)", "^10\\\\.1109/[a-z0-9_-]+\\\\.((?:19|20)[0-9]{2})\\\\.", no_range=False) + ", "
    + _year_date_sql("get(`container-title`, 0)") + ", "
    + _year_date_sql("`event`.`name`") + ")")
# the first that parses, 1900 or later; the event start only when the title and event name name no other year
CONFERENCE_DATE_SQL = ("get(filter(_conference_dates, (c, i) -> c.d >= DATE'1900-01-01' AND NOT (i = 0 AND "
                       "exists(slice(_conference_dates, 3, 2), o -> o.d IS NOT NULL AND year(o.d) <> year(c.d)))), 0)")
CONFERENCE_RULE_SQL = ("(raw_type = 'proceedings-article' AND NOT exists(_pub_dates, c -> c.d IS NOT NULL) "
                       "AND year(_conference_date.d) < year(least(created_date, deposited)))")
PUBLISHED_DATE_SQL = (f"CASE WHEN {CONFERENCE_RULE_SQL} THEN _conference_date.d "
                      f"ELSE {STATED_OR_REGISTRATION_DATE_SQL} END")

# Transformed Table
@dlt.view(
    name="crossref_parsed_source",
    comment="Source of the crossref transformations to parse the data"
)
def crossref_parsed():
    def extract_issn_id_by_type(id_type):
        return F.expr(f"filter(`issn-type`, x -> x.type = '{id_type}').value")

    def extract_isbn_id_by_type(id_type):
        return F.expr(f"filter(`isbn-type`, x -> x.type = '{id_type}').value")

    def isbn_ids(id_type, namespace):
        # oxjob #3173: one id per distinct ISBN of this kind ([] when none; a NULL would null the whole concat)
        return F.transform(
            F.array_distinct(F.coalesce(extract_isbn_id_by_type(id_type), F.array().cast("array<string>"))),
            lambda v: F.struct(v.alias("id"), F.lit(namespace).alias("namespace"),
                               F.lit(None).cast("string").alias("relationship")))

    def extract_license_by_type(content_version):
        return F.expr(
            f"filter(license, x -> x.`content-version` != '{content_version}').URL"
        )

    def extract_url_by_type():
        return F.expr(
            f"filter(link, x -> !contains(x.`content-type`, 'plain') and !contains(x.`content-type`, 'xml'))"
        )

    def elsevier_oa_started(content_version):
        # Elsevier's Open Archive (vor) and Open Manuscript (am) programmes are
        # registered as elsevier.com/open-access/userlicense with a start date;
        # the file is free from that date. normalize_license maps the URL to None
        # (no reuse rights), so OA comes from the element itself. The host gate
        # drops journals that left Elsevier with the element still registered.
        # Oxjob #1118.
        return F.expr(
            "coalesce(resource.primary.URL like '%linkinghub.elsevier.com/%'"
            " and exists(license, x -> x.URL like '%elsevier.com/open-access/userlicense%'"
            f" and x.`content-version` = '{content_version}'"
            " and to_timestamp(x.start.`date-time`) <= current_timestamp()), false)"
        )

    def preprint_relation_ids():
        # Declared preprint <-> published links as ids entries; relationship is
        # Crossref's own key, verbatim. Appended AFTER the self DOI: merge_key.doi
        # is the first doi entry in ids. DOI-typed links only. Oxjob #1099.
        return F.array_distinct(F.concat(*[
            F.expr(
                rf"""filter(transform(filter(coalesce(relation.`{rel}`, array()), r -> r.`id-type` = 'doi'),
                    r -> named_struct('id', lower(regexp_replace(trim(r.id), '^https?://(dx\\.)?doi\\.org/', '')),
                                      'namespace', 'doi', 'relationship', '{rel}')),
                    x -> x.id rlike '^10\\.[0-9]{{4,}}/.+' and x.id <> native_id)"""
            )
            for rel in ("is-preprint-of", "has-preprint")
        ]))

    return (
        # spark.readStream
        # .option("skipChangeCommits", "true") 
        # .table("openalex.crossref.crossref_deduplicated")
        # dlt.read("crossref_deduplicated")
        spark.readStream
            .option("readChangeFeed", "true")
            .table("LIVE.crossref_deduplicated")
        .filter(F.col("_change_type").isin("insert", "update_postimage", "delete"))        
        .filter(~F.col("type").isin(unallowed_types))
        .withColumn("native_id_namespace", F.lit("doi"))
        .withColumn("title", F.substring(
            F.when((F.size("title") > 1) & F.lower(F.trim(F.get(F.col("title"), F.size("title") - 1))).isin(*NOTICE_TITLE_ELEMENTS),
                   F.concat_ws(": ", F.trim(F.get(F.col("title"), F.size("title") - 1)), F.get(F.col("title"), 0)))
             .when(F.expr(TITLE_BLANK_ORIGINAL_TITLE_SET_SQL), F.expr(ORIGINAL_TITLE_SQL))  # oxjob #2160
             .otherwise(F.expr(TITLE_SKIP_PLACEHOLDER_SQL)), 0, MAX_TITLE_LENGTH))  # oxjob #2684
        .withColumn("normalized_title", normalize_title_udf(F.col("title")))
        .withColumn("author", byline_entries())  # oxjob #3790: a peer review's writers
        .withColumn(
            "authors",
            F.when(
                F.col("publisher").isin(AFFILIATION_AS_AUTHOR_EXCLUDED_PUBLISHERS),
                # Excluded publishers: keep all authors unchanged
                F.transform("author", create_author_struct)
            ).otherwise(
                # Other publishers: filter out affiliation-as-author entries, then transform
                F.transform(
                    filter_valid_authors(F.col("author"),  # oxjob #2183
                                         ~F.col("publisher").isin(PLACE_LINE_EXCLUDED_PUBLISHERS)),  # oxjob #2894
                    create_author_struct
                )
            )
        )
        .withColumn(
            "ids",
            F.concat(F.filter(
                F.concat(F.array(
                    F.struct(
                        F.when(F.isnull(F.get(extract_issn_id_by_type("print"), 0)), None)
                        .otherwise(F.get(extract_issn_id_by_type("print"), 0))
                        .alias("id"),
                        F.lit("pissn").alias("namespace"),
                        F.lit(None).cast("string").alias("relationship")
                    ),
                    F.struct(
                        F.when(F.isnull(F.get(extract_issn_id_by_type("electronic"), 0)), None)
                            .otherwise(F.get(extract_issn_id_by_type("electronic"), 0))
                            .alias("id"),
                        F.lit("eissn").alias("namespace"),
                        F.lit(None).cast("string").alias("relationship")
                    ),
                ),
                # oxjob #3173: every print and every electronic ISBN of the record, in its order (was the first of each):
                # 94K Crossref book records state more (a set's volumes, hardback and paperback), 133K ISBNs once
                # normalised (9 Dec 2026). CreateWorksBase's work_isbns serves them as a book's ids.isbn. Existence is
                # unchanged (a record with any ISBN of a kind still carries one), so CreateLocationsWithTypes' cr_isbn is too.
                isbn_ids("print", "pisbn"),
                isbn_ids("electronic", "eisbn"),
                F.array(
                    F.struct(
                        F.when(F.isnull(F.col("native_id")), None).otherwise(F.col("native_id")).alias("id"),
                        F.lit("doi").alias("namespace"),
                        F.lit("self").alias("relationship")
                    )
                )),
                lambda x: x.id != ""
            ), preprint_relation_ids())  # Filter out empty ids
        )
        .withColumn("elsevier_open_archive", elsevier_oa_started("vor"))
        .withColumn("elsevier_open_manuscript", elsevier_oa_started("am"))
        .withColumn("version", 
            # oxjob #2094: posted content (preprints, working papers, posters, abstracts, blog posts) is posted, not
            # formally published: submittedVersion, as Unpaywall always served it. CreateLocationsMapped applies the
            # same rule to rows parsed before this line changed.
            F.when(F.col("type") == "posted-content", F.lit("submittedVersion"))
            # only the accepted manuscript is free (Open Manuscript)
            .when(
                F.col("elsevier_open_manuscript")
                & ~F.col("elsevier_open_archive")
                & ~F.expr("exists(license, x -> x.URL like '%creativecommons.org%')"),
                F.lit("acceptedVersion"),
            )
            .otherwise(F.lit("publishedVersion"))
        )
        .withColumn("raw_type", F.col("type"))
        # ingest no longer assigns type; the work-type cascade owns it (raw_type kept as evidence)
        .withColumn("type", F.lit(None).cast("string"))
        .withColumn("raw_license",  
            # Filter out content-version = "tdm", then prioritize the url containing "creativecommons.org", otherwise select the first url
            F.when(
                F.isnull(
                    F.get(
                        F.filter(
                            extract_license_by_type("tdm"),
                            lambda x: x.contains("creativecommons.org"),
                        ),
                        0,
                    )
                ),
                F.get(extract_license_by_type("tdm"), 0),
            ).otherwise(
                F.get(
                    F.filter(
                        extract_license_by_type("tdm"),
                        lambda x: x.contains("creativecommons.org"),
                    ),
                    0
                )
            )
        )
        .withColumn("license", normalize_license_udf(F.col("raw_license")))
        .withColumn("language", F.col("language"))
        .withColumn("created_date", F.to_date(F.col("created.`date-time`")))
        .withColumn("deposited", F.to_date(F.col("deposited.`date-time`")))
        # oxjob #2241: publication dates with their precision; a year-only date never beats a finer date in its own year
        .withColumn("_pub_dates", F.expr(PUB_DATES_SQL))
        .withColumn("_conference_dates", F.expr(CONFERENCE_DATES_SQL))  # oxjob #2419: a dateless conference paper
        .withColumn("_conference_date", F.expr(CONFERENCE_DATE_SQL))
        .withColumn("published_date", F.expr(PUBLISHED_DATE_SQL))
        .withColumn("issue", F.col("issue"))
        .withColumn("volume", F.col("volume"))
        .withColumn("first_page", F.expr(CROSSREF_PAGES_SQL).getField("first_page"))  # oxjob #2240: "17-1-17-28", "253-62"
        .withColumn("last_page", F.expr(CROSSREF_PAGES_SQL).getField("last_page"))
        # oxjob #1500 (Kyle 2026-10-02): a retraction notice is not retracted. A notice's own update-to names the paper it
        # retracts, so update-to flags a record only when it names the record itself (a self-stamp); updated-by (the
        # retracted paper's side, which Crossref and Retraction Watch fill) flags as before.
        .withColumn("is_retracted",
            F.coalesce(F.exists(F.col("updated-by"), lambda x: F.lower(x["label"]) == "retraction"), F.lit(False)) |
            F.coalesce(F.exists(F.col("update-to"), lambda x: (F.lower(x["label"]) == "retraction")
                                & (F.lower(x["DOI"]) == F.lower(F.col("native_id")))), F.lit(False))
        )
        .withColumn("abstract", F.substring(F.col("abstract"), 0, MAX_ABSTRACT_LENGTH))
        .withColumn("source_name", F.coalesce(F.col("`container-title`")[0], F.col("institution")[0]["name"],
            # oxjob #1135: wwPDB's old deposits name no container; its dataset deposits name "Worldwide Protein Data Bank",
            # which is also the deposits' publisher
            F.when(F.lower(F.col("native_id")).rlike("^10[.]2210/pdb[0-9a-z]{4}/pdb$"), F.col("publisher"))))
        .withColumn("publisher", F.col("publisher"))
        .withColumn("funders",
            F.transform(
                "funder",
                lambda fun: F.struct(
                    fun["DOI"].alias("doi"),
                    F.lit(None).cast("string").alias("ror"),
                    fun["name"].alias("name"),
                    fun["award"].alias("awards")
                )
            )
        )  # funders: no ror in crossref?
        .withColumn("references", F.expr(REFERENCES_SQL))
        # NULL, not []: CreateSuperLocations skips only a NULL list, so an empty one outranks the record's PDF list
        .withColumn("references", F.when(F.size("references") > 0, F.col("references")))
        .withColumn(
            "urls",
            F.array_union(
                F.array(
                    F.struct(
                        F.col("URL").alias("url"), F.lit("html").alias("content_type")
                    )
                ),  # url from items.url
                F.coalesce(
                    F.transform(
                        extract_url_by_type(),
                        lambda link: F.struct(
                            link["URL"].alias("url"),
                            F.when(
                                link["URL"].contains("pdf")
                                | link["content-type"].contains("pdf"),
                                F.lit("pdf"),
                            )
                            .otherwise(F.lit("html"))
                            .alias("content_type"),
                        ),
                    ),
                    F.array(
                        F.struct(
                            F.col("URL").alias("url"),
                            F.lit("html").alias("content_type"),
                        )
                    )
                )  # rest of the urls from items.link, except those that have content_type plain or xml. Coalesce used to preserve schema. array_union prevents duplicates.
            )
        )
        .withColumn("mesh", F.lit(None).cast("string"))
        # Does this col need to be same struct type as pubmed?
        .withColumn(
            "is_oa",
            F.when(
                F.lower(F.col("license")).startswith("cc")
                | F.lower(F.col("license")).contains("other-oa")
                | F.lower(F.col("license")).contains("public-domain")
                | (F.lower(F.col("publisher")) == "iucn")
                | F.col("elsevier_open_archive")
                | F.col("elsevier_open_manuscript"),
                F.lit(True),
            ).otherwise(F.lit(False))
        )
        .select(
            "native_id",
            "native_id_namespace",
            "title",
            "normalized_title",
            "authors",
            "ids",
            "raw_type",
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
            "ingested_at",
            "_change_type",
            "_commit_version",
            "_commit_timestamp"
        )
    )

    # This table will be the target for your merge operation
dlt.create_streaming_table(
    name="crossref_parsed",
    comment="Parsed crossref data, executing transforms after de-duplication",
    cluster_by = ["native_id"],
    cluster_by_auto = True,
    table_properties = {
        #"delta.enableRowTracking": "true",
        "delta.enableChangeDataFeed": "true",
        "delta.enableDeletionVectors": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
        "quality": "silver"
    }
)

# NOW, apply_changes reads from the new intermediate table by its string name.
dlt.create_auto_cdc_flow(
    target="crossref_parsed",
    source="crossref_parsed_source", # Use the name of the new table
    keys=["native_id"],
    # oxjob #837: crossref_parsed copies crossref_deduplicated, so it applies dedup's changes in the order dedup committed
    # them. updated_date (a DATE) tied a newer same-day version with the stored one, and the stored one stayed.
    sequence_by="_commit_version",
    except_column_list=["_change_type", "_commit_version", "_commit_timestamp"],
    apply_as_deletes="lower(_change_type) = 'delete'",  # 👈 Enable DELETE detection
    # oxjob #1918: every update is a whole Crossref record, so the newest deposit replaces the row.
    # With True, a field the registrant removed (NULL in the new parse) kept its old value forever:
    # 12,088 Springer reference entries kept bulk contributor lists Springer deleted on 13-14 Oct 2026
    # (933,872 authorships), plus 2,358 withdrawn abstracts. Same rule as #994 for landing pages.
    ignore_null_updates=False
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### `crossref_processed`

# COMMAND ----------

# Step 1
@dlt.view(name="crossref_processed",
           comment="Crossref data after initial schema application and processing.")
def crossref_processed():
    # Define schema with raw_type for Crossref
    walden_works_with_raw_type_schema = StructType([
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
        StructField("raw_type", StringType(), True), StructField("type", StringType(), True), StructField("version", StringType(), True),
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

    df_parsed_input = (spark.readStream
        .option("readChangeFeed", "true").table("LIVE.crossref_parsed")
        .filter(F.col("_change_type").isin("insert", "update_postimage", "delete"))
    )
    return apply_initial_processing(df_parsed_input, "crossref", walden_works_with_raw_type_schema)

# Step 2: Isolate the expensive enrichment step into its own table.
@dlt.view(name="crossref_features_and_authors",
           comment="Applies expensive author and feature enrichment UDFs.")
def crossref_features_and_authors():
    df_processed = dlt.read_stream("crossref_processed")
    # enrich_with_features_and_author_keys is the expensive operation
    return enrich_with_features_and_author_keys(df_processed)

# oxjob #837: total-order dedup sequence — ties on the lead value alone pick
# refresh-dependent winners. Same shape as DataCite/PubMed.
def _with_total_order_sequence(df, lead_col):
    hash_cols = [c for c, t in df.dtypes if not t.startswith("map") and not c.startswith("_")]
    return df.withColumn("_sequence", F.struct(
        lead_col.alias("lead"),
        F.coalesce(F.col("ingested_at"), F.lit("1970-01-01").cast("timestamp")).alias("harvested_at"),
        F.xxhash64(*[F.col(f"`{c}`") for c in hash_cols]).alias("content_hash"),
    ))

# Step 3: The final, quick step.
@dlt.view(name="crossref_works_source",
           comment="Applies merge_key and final filtering")
# oxjob #1099: ids also carries related DOIs; the record's own must stay merge_key.doi
@dlt.expect("merge_key_doi_is_self", "merge_key.doi = native_id")
def crossref_works_source():
    df_processed = dlt.read_stream("crossref_features_and_authors")
    return _with_total_order_sequence(
        apply_final_merge_key_and_filter(df_processed),
        F.col("updated_date").cast("timestamp"))

dlt.create_streaming_table(
    name = "crossref_works", # Final PUBLISHED table name
    comment = "Final Crossref works data including merge_key and filtering.",
    cluster_by = ["native_id"],
    cluster_by_auto = True,
    table_properties = {
        "delta.enableRowTracking": "true",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
        "quality": "gold"
    }
)

# NOW, apply_changes reads from the new intermediate table by its string name.
dlt.create_auto_cdc_flow(
    target="crossref_works",
    source="crossref_works_source", # Use the name of the new table
    keys=["native_id"],
    sequence_by="_sequence",
    except_column_list=["_sequence"]
)
