#!/usr/bin/env python3
"""Offline checks for oxjob #2872: an AVESIS book chapter (bookPart) serves the chapter title its own page states in
<meta name="citation_title">, not the book title its record gives in dc:title (CreateLocationsMappedInputs cell
openalex.works.avesis_chapter_titles; the CreateLocationsMapped rebuild serves title_out). No warehouse, no network.

The cell's regexes are read from the notebook itself and run here with Python's re (Java's \\p{L} and \\x{00A0} written
the Python way), so the cell and these checks can't drift apart. The cases are real AVESIS pages (4 Dec 2026).

Run from any directory: python3 notebooks/end2end/tests/test_avesis_chapter_title_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
INPUTS = HERE / 'CreateLocationsMappedInputs.ipynb'
MAPPED = HERE / 'CreateLocationsMapped.ipynb'
TABLE = 'openalex.works.avesis_chapter_titles'


def cells(nb):
    return [''.join(c['source']) for c in json.loads(nb.read_text())['cells']]


CELL = next(c for c in cells(INPUTS) if 'CREATE OR REPLACE TABLE ' + TABLE in c)
REBUILD = next(c for c in cells(MAPPED) if 'CREATE OR REPLACE TABLE openalex.works.locations_mapped\n' in c)


def py(rx):
    """A SQL regex literal as Python's re reads it."""
    rx = rx.replace('\\\\', '\\')
    return rx.replace('\\p{L}', '[^\\W\\d_]').replace('\\p{N}', '\\d').replace('\\x{00A0}', '\\u00a0')


def literal(start):
    """The cell's one SQL string literal that starts with `start` (comments left out)."""
    sql = '\n'.join(line.split('--')[0] if not line.lstrip().startswith('--') else '' for line in CELL.split('\n'))
    found = [l for l in re.findall(r"'((?:[^'\\]|\\.|'')*)'", sql) if l.startswith(start)]
    assert len(found) == 1, (start, found)
    return py(found[0])


CONTENT_RX = literal('(?is)^<meta')
ATTR_RX = literal('"\\\\s+[A-Za-z_:]')
CHAPTER_RX = literal('(?iu)^(bölüm|chapter)')


def content(tag):
    m = re.search(CONTENT_RX, tag)
    return m.group(1) if m else ''


def chapter_stripped(title):
    return re.sub(CHAPTER_RX, '', title)


def test_inner_double_quotes_kept():
    # AVESIS prints a title's own double quotes unescaped inside content="..."; the content runs to the last quote
    tag = '<meta name="citation_title" content="Tevrat\'ın Tanrısı "Ötekiler"e Nasıl Davranıyor? Fenomenolojik Bir Değerlendirme">'
    assert content(tag) == 'Tevrat\'ın Tanrısı "Ötekiler"e Nasıl Davranıyor? Fenomenolojik Bir Değerlendirme'
    assert content('<meta name="citation_title" content=""Ayşe Şasa ile Söyleşi"">') == '"Ayşe Şasa ile Söyleşi"'


def test_plain_and_multiline_tags():
    assert content('<meta name="citation_title" content="Stres ile ilişkili Yeme Davranışı">') == \
        'Stres ile ilişkili Yeme Davranışı'
    assert content('<meta name="citation_title" content="Part one\nPart two" />') == 'Part one\nPart two'
    assert content('<meta name="citation_title">') == ''


def test_other_tag_shapes_are_not_read():
    # only AVESIS's shape is read: name first, content last; anything else is 'malformed_tag', never a guessed title
    assert content('<meta content="A chapter" name="citation_title">') == ''
    trailing = content('<meta name="citation_title" content="A chapter" data-extra="v">')
    assert trailing == 'A chapter" data-extra="v' and re.search(ATTR_RX, trailing)
    assert not re.search(ATTR_RX, 'Tevrat\'ın Tanrısı "Ötekiler"e Nasıl Davranıyor?')


def test_chapter_number_dropped_only_before_a_title():
    assert chapter_stripped('Bölüm 6: Stability of Nanofluids') == 'Stability of Nanofluids'
    assert chapter_stripped('BÖLÜM 52. YARALAR') == 'YARALAR'
    assert chapter_stripped('Bölüm 23-Hepatoselüler Karsinom') == 'Hepatoselüler Karsinom'
    assert chapter_stripped('Chapter 11- Artificial Intelligence in the Internet of Things') == \
        'Artificial Intelligence in the Internet of Things'
    assert chapter_stripped('CHAPTER 309. CARDIOPULMONARY RESUSCITATION') == 'CARDIOPULMONARY RESUSCITATION'
    # no title after the number, or the word is part of the title: kept
    assert chapter_stripped('Bölüm 3.1 Giriş') == 'Bölüm 3.1 Giriş'
    assert chapter_stripped('Chapters of a Life') == 'Chapters of a Life'
    assert chapter_stripped('Kapitel 2: Einleitung') == 'Kapitel 2: Einleitung'


def test_entities_decoded_amp_last():
    # &amp; last, so a double-escaped '&amp;nbsp;' becomes '&nbsp;' and is not decoded twice
    order = re.findall(r"'(&[a-z#0-9]+;)'", CELL)
    assert order[-1] == '&amp;' and {'&nbsp;', '&quot;', '&#39;'} <= set(order)


def test_skips_and_one_row_per_key():
    for reason in ('no_page', 'malformed_tag', 'no_title', 'pages_disagree', 'too_short', 'too_long', 'same_as_record',
                   'new_tonight', 'fused_chapters', 'work_holds_book_title'):
        assert f"'{reason}'" in CELL
    # letters compared after lower(): Turkish İ lower-cases to i + a combining dot, which the letter filter then drops
    assert "regexp_replace(lower(p.page_title), '[^\\\\p{L}\\\\p{N}]', '')" in CELL
    assert "t1 RLIKE '[^0-9]\"$'" in CELL  # an inch mark after a digit is not a stray quote
    assert 'SELECT DISTINCT provenance, native_id, title AS title_in' in CELL  # unique join key, so no fan-out


def test_rebuild_serves_it_for_repository_records_only():
    assert 'COALESCE(spt.title_out, cct.title_out, pte.title_out, sub.title_out, act.title_out, t.title)' in REBUILD  # #1161's spt first
    join = REBUILD[REBUILD.index('LEFT JOIN ' + TABLE + ' act'):]
    join = join[:join.index('),')]
    assert "t.provenance IN ('repo', 'repo_backfill')" in join and 't.title = act.title_in' in join
    assert "lower(t.raw_type) = 'info:eu-repo/semantics/bookpart'" in join and 'avesis' in join
    assert 'ELSE t.normalized_title END AS normalized_title' in REBUILD  # matching keys keep the record's title


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
