#!/usr/bin/env python3
"""oxjob #4274 (ZD 31577): on the repositories in RepoBackfill's LANG_TAG_DESC_ENDPOINTS, which tag every dc:description
with its language and never write an untagged one (IBN, ibn.idsi.md), a record whose own pick (the first untagged
description) yields nothing takes a description of MIN_ABSTRACT_LENGTH+ characters, tagged or not: the first in the
record's dc:language, else the first; IBN's entity names lose their '&', which goes back.

Runs the notebook's SQL (lang_tag_desc_sql: a byte-identical copy, checked) on DuckDB through sqlglot, on IBN's
record of W7042434144 as harvested (repo_items_backfill, pmh_id oai:ibn.idsi.md:166938, descriptions shortened), and
checks the column's wiring: gain-only, after the chooser, outside the dedupe hash. No warehouse, no network.

Run from any directory: python3 notebooks/ingest/tests/test_repo_lang_tag_descriptions.py   (also collected by pytest)
"""
import re
from pathlib import Path

import duckdb
import sqlglot

INGEST = Path(__file__).resolve().parents[1]
BACKFILL = (INGEST / "RepoBackfill.py").read_text()
IBN = "uwqjmzqvjt3eosrygfgb"

RO = ("În articol este analizată oportunitatea utilizării tehnologiilor informaționale în scopul monitorizării situației "
      "privind evenimentele științifice organizate în Republica Moldova. [...] pe durata implementării acesteia.")
EN = ("The paper examines the opportunity of using information technologies to enable the monitoring of scientific "
      "events organized in the Republic of Moldova. [...] during its implementation duration.")
IBN_RECORD = ('<record><header><identifier>oai:ibn.idsi.md:166938</identifier></header><metadata><oai_dc:dc>'
              '<dc:title>Platforma online</dc:title><dc:subject>platformă online</dc:subject>'
              f'<dc:description xml:lang="ro">{RO}</dc:description>'
              f'<dc:description xml:lang="en">{EN}</dc:description>'
              '<dc:language>ro</dc:language></oai_dc:dc></metadata></record>')


def _constant(name):
    m = re.search(rf"^{name} = (.+)$", BACKFILL, re.M)
    assert m, name
    return m.group(1)


MIN_ABSTRACT_LENGTH = 100  # the notebook's, checked below

# --- a copy of the notebook's block (LANG_TAG_ENTITY_NAMES and lang_tag_desc_sql), byte for byte; the first test checks it
LANG_TAG_ENTITY_NAMES = ("ndash", "mdash", "nbsp", "bdquo", "ldquo", "rdquo", "lsquo", "rsquo", "sbquo", "laquo",
                         "raquo", "hellip", "quot", "plusmn", "middot", "#39", "deg", "bull")


def lang_tag_desc_sql(xml):
    """SQL for the abstract of a record on LANG_TAG_DESC_ENDPOINTS, from its cleaned XML (`xml`, a column name): the
    first description of MIN_ABSTRACT_LENGTH+ characters in the record's dc:language, else the first one, tagged or
    not, with the '&' put back on LANG_TAG_ENTITY_NAMES. NULL when no description is that long. An empty self-closing
    <dc:description xml:lang="ro"/> is no opening tag (else it would swallow the description after it). Only the text up
    to a second <header> is the record's own: a few archived records with broken XML hold the records after them too."""
    own_xml = f"get(split({xml}, '<header'), 1)"
    elems = f"regexp_extract_all({own_xml}, '<dc:description(?: [^>]*[^>/])?>.*?</dc:description>', 0)"
    text = "regexp_extract({e}, '^<dc:description(?: [^>]*[^>/])?>(.*)</dc:description>$', 1)"
    lang = "lower(regexp_extract({e}, '^<dc:description[^>]* xml:lang=\"([^\"]*)\"', 1))"
    record_lang = f"nullif(lower(trim(regexp_extract({own_xml}, '<dc:language.*?>(.*?)</dc:language>', 1))), '')"
    long = f"filter({elems}, e -> length(trim({text.format(e='e')})) >= {MIN_ABSTRACT_LENGTH})"
    own = f"get(filter({long}, e -> {lang.format(e='e')} = {record_lang}), 0)"
    pick = text.format(e=f"coalesce({own}, get({long}, 0))")
    return f"regexp_replace({pick}, '&?({'|'.join(LANG_TAG_ENTITY_NAMES)});', '&$1;')"
# --- end of the copy


START, END = "LANG_TAG_ENTITY_NAMES = (", "'&$1;')\"\n"


def _block(text):
    return text[text.index(START):text.index(END) + len(END)]


SQL = lang_tag_desc_sql("cleaned_xml")


def _endpoints():
    block = BACKFILL[BACKFILL.index("LANG_TAG_DESC_ENDPOINTS = ("):]
    return re.findall(r'^\s+"([a-z0-9]+)",', block[:block.index(")")], re.M)


def pick(xml):
    """lang_tag_desc_sql on one record's cleaned_xml, as the notebook evaluates it (Spark's 0-based get as a macro, its $1
    in a replacement as DuckDB's \\1)."""
    con = duckdb.connect()
    con.execute("CREATE MACRO get(arr, i) AS arr[i + 1]")
    con.execute("CREATE TABLE r (cleaned_xml VARCHAR)")
    con.execute("INSERT INTO r VALUES (?)", [xml])
    sql = sqlglot.transpile(f"SELECT {SQL} FROM r", read="spark", write="duckdb")[0].replace("'&$1;'", r"'&\1;'")
    return con.execute(sql).fetchone()[0]


def test_this_copy_is_the_notebooks_rule():
    assert _block(Path(__file__).read_text()) == _block(BACKFILL)
    assert int(_constant("MIN_ABSTRACT_LENGTH")) == MIN_ABSTRACT_LENGTH


def test_ibn_is_on_the_list():
    assert _endpoints() == [IBN]


def test_ibn_record_yields_nothing_on_the_untagged_pick():
    assert re.findall(r"<dc:description>(.*?)</dc:description>", IBN_RECORD) == []  # abstract_raw's regex


def test_ibn_record_takes_its_first_description_whole():
    """W7042434144 served only the page-21 tail of its Rezumat (a PDF parse); the feed's Romanian description is whole."""
    assert pick(IBN_RECORD) == RO


def test_a_short_first_description_gives_way_to_the_next_long_one():
    xml = IBN_RECORD.replace(RO, "Rezumat scurt.")
    assert pick(xml) == EN


def test_no_long_description_gives_nothing():
    xml = IBN_RECORD.replace(RO, "Rezumat scurt.").replace(EN, "Short.")
    assert pick(xml) is None
    assert pick('<record><header></header><dc:title>t</dc:title></record>') is None


def test_untagged_descriptions_count_too():
    xml = IBN_RECORD.replace('<dc:description xml:lang="ro">', "<dc:description>")
    assert pick(xml) == RO


def test_the_record_language_comes_first():
    """8 of 100 sampled IBN records list another language's description before the one in their own language."""
    xml = IBN_RECORD.replace(f'<dc:description xml:lang="ro">{RO}</dc:description>', "").replace(
        "<dc:language>ro</dc:language>", f'<dc:description xml:lang="ro">{RO}</dc:description><dc:language>ro</dc:language>')
    assert xml.index(EN) < xml.index(RO) and pick(xml) == RO
    assert pick(xml.replace("<dc:language>ro</dc:language>", "<dc:language>en</dc:language>")) == EN
    assert pick(xml.replace("<dc:language>ro</dc:language>", "<dc:language>de</dc:language>")) == EN  # none in it: the first
    assert pick(xml.replace("<dc:language>ro</dc:language>", "")) == EN


def test_no_record_language_takes_the_first_even_beside_an_untagged_one():
    xml = IBN_RECORD.replace('<dc:description xml:lang="en">', "<dc:description>").replace("<dc:language>ro</dc:language>", "")
    assert pick(xml) == RO


def test_an_empty_self_closing_description_swallows_nothing():
    """oai:ibn.idsi.md:189889 has <dc:description xml:lang="ro"/> right before its real description."""
    empty = '<dc:description xml:lang="ro"/>'
    first = '<dc:description xml:lang="ro">'
    assert pick(IBN_RECORD.replace(first, empty + first, 1)) == RO
    assert pick(IBN_RECORD.replace(f"{first}{RO}</dc:description>", empty)) == EN
    assert pick(f"<record><header></header>{empty}<dc:source>s</dc:source><dc:language>ro</dc:language></record>") is None


def test_another_record_in_the_same_xml_gives_nothing():
    """oai:ibn.idsi.md:128811 (broken XML, 1 of 627 such IBN records) holds 14 more records after its own, and its one
    description is not in its dc:language: the first English one is another paper's, on caries."""
    other = IBN_RECORD.replace(RO, "Another paper's abstract. " + "y" * 100)
    alone = IBN_RECORD.replace(f'<dc:description xml:lang="ro">{RO}</dc:description>', "")
    assert pick(alone + other) == EN
    none = alone.replace(f'<dc:description xml:lang="en">{EN}</dc:description>', "")
    assert pick(none + other) is None


def test_a_short_description_in_the_record_language_is_passed_over():
    xml = IBN_RECORD.replace(RO, "Rezumat scurt.")
    assert pick(xml) == EN


def test_entity_names_get_their_ampersand_back():
    for raw, want in [
        ("Platforma online bdquo;Evenimente științifice în Republica Moldovardquo; ndash; vizibilitate",
         "Platforma online &bdquo;Evenimente științifice în Republica Moldova&rdquo; &ndash; vizibilitate"),
        ("Scientific researchnbsp;on heterostructured", "Scientific research&nbsp;on heterostructured"),
        ("at 25deg;C, NObull; radicals", "at 25&deg;C, NO&bull; radicals"),
        ("the teacher#39;s moral values", "the teacher&#39;s moral values"),
        ("lrsquo;enrichissement de la langue, jusqursquo;au", "l&rsquo;enrichissement de la langue, jusqu&rsquo;au"),
        ("already &ndash; decoded and &amp; kept", "already &ndash; decoded and &amp; kept"),
        ("three times; 0 le; x plus minus; alpha; beta;", "three times; 0 le; x plus minus; alpha; beta;"),
    ]:
        assert pick(IBN_RECORD.replace(RO, raw + " " + "x" * 100)) == want + " " + "x" * 100


def test_gain_only_after_the_chooser_and_on_the_list_only():
    col = BACKFILL[BACKFILL.index('.withColumn("_abstract_desc",'):BACKFILL.index('.drop("_descs", "_desc_first", "_desc_chosen")')]
    chooser = col.index('when(col("abstract").isNull() & (col("_desc_chosen") != col("_desc_first")),')
    lang_tag = col.index('.when(col("abstract").isNull() & col("endpoint_id").isin(*LANG_TAG_DESC_ENDPOINTS),')
    assert chooser < lang_tag and 'substring(expr(lang_tag_desc_sql("cleaned_xml")), 0, MAX_ABSTRACT_LENGTH)' in col[lang_tag:]


def test_the_dedupe_hash_never_sees_it():
    """#1800's lesson: hashing a new abstract switched 174,783 tied duplicates to another endpoint's copy."""
    assert 'c not in ("_abstract_desc", "_cc_licence", "_iris", "_idc", "_gallica_pd")' in BACKFILL
    assert ('parsed_df = parsed_df.withColumn("abstract", coalesce(col("abstract"), col("_abstract_desc")))'
            '.drop("_abstract_desc")') in BACKFILL


if __name__ == "__main__":
    import pytest
    raise SystemExit(pytest.main([__file__, "-q", "-p", "no:cacheprovider"]))
