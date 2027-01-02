#!/usr/bin/env python3
"""Offline checks for oxjob #1161 (ZD 31416): a SHAFR Guide Online entry (Crossref DOI 10.1163/2468-1733_shafr*) serves the
title its own Brill page states in <meta name="citation_title">, not the 2017 title Crossref still carries for the DOI
(CreateLocationsMappedInputs cell openalex.works.shafr_page_titles; the CreateLocationsMapped rebuild serves title_out).
No warehouse, no network.

The cell's regexes and entity list are read from the notebook itself and run here with Python's re (Java's \\p{L} and
\\x{00A0} written the Python way), so the cell and these checks can't drift apart. The cases are real Brill pages
(landing_page.meta_tags, read 28 Dec 2026).

Run from any directory: python3 notebooks/end2end/tests/test_shafr_page_title_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
INPUTS = HERE / 'CreateLocationsMappedInputs.ipynb'
MAPPED = HERE / 'CreateLocationsMapped.ipynb'
TABLE = 'openalex.works.shafr_page_titles'


def cells(nb):
    return [''.join(c['source']) for c in json.loads(nb.read_text())['cells']]


CELL = next(c for c in cells(INPUTS) if 'CREATE OR REPLACE TABLE ' + TABLE in c)
REBUILD = next(c for c in cells(MAPPED) if 'CREATE OR REPLACE TABLE openalex.works.locations_mapped\n' in c)


def py(rx):
    """A SQL regex literal as Python's re reads it."""
    rx = rx.replace('\\\\', '\\')
    return rx.replace('\\p{L}', '[^\\W\\d_]').replace('\\p{N}', '\\d').replace('\\x{00A0}', '\\u00a0')


def code():
    """The cell without its comments."""
    return '\n'.join(line.split('--')[0] if not line.lstrip().startswith('--') else '' for line in CELL.split('\n'))


def literal(start):
    """The cell's one SQL string literal that starts with `start`."""
    found = [l for l in re.findall(r"'((?:[^'\\]|\\.|'')*)'", code()) if l.startswith(start)]
    assert len(found) == 1, (start, found)
    return py(found[0])


CONTENT_RX = literal('(?is)^<meta')
BRILL_RX = literal('\\\\s(&mdash;')
ENTITY_LEFT_RX = literal('&#?[A-Za-z0-9]')
PERIOD_RX = literal('(?<![.')
ENTITIES = [(e, c.replace("''", "'")) for e, c in
            re.findall(r"named_struct\('e', '([^']+)', 'c', '((?:[^']|'')*)'\)", code())]


def content(tag):
    m = re.search(CONTENT_RX, tag)
    return m.group(1) if m else ''


def decoded(raw):
    """Mirror of the cell's decoding: the named entities in order, then &amp;, then white space collapsed."""
    for e, c in ENTITIES:
        raw = raw.replace(e, c)
    return re.sub('[\\s\\u00a0]+', ' ', raw.replace('&amp;', '&')).strip()


def unquoted(t1):
    """Mirror of the cell's unquoting: quotes around the whole title dropped with the period just inside them."""
    if re.search('^“[^“”]+”$', t1) or re.search('^"[^"]+"$', t1):
        return re.sub(PERIOD_RX, '', t1[1:-1]).strip()
    return t1.strip()


def title_out(tag):
    return unquoted(decoded(content(tag)))


def test_ticket_example():
    # ZD 31416: W2887617917 (10.1163/2468-1733_shafr_sim290020048) read 'Is the American Century Over?' (Crossref, 2017)
    tag = ('<meta name="citation_title" content="“Trump’s ‘America First’ Trade Policy and the Politics of U.S. '
           'International Investment Agreements.”">')
    assert title_out(tag) == ('Trump’s ‘America First’ Trade Policy and the Politics of U.S. International Investment '
                              'Agreements')  # the same value as the ticket's curation cur-Dj2vnJvpF6o4


def test_entities_decoded_once():
    assert title_out('<meta name="citation_title" content="Mexican Lobby: Mat&iacute;as Romero in Washington, 1861-1867">') \
        == 'Mexican Lobby: Matías Romero in Washington, 1861-1867'
    assert title_out('<meta name="citation_title" content="The American Mission and the &quot;Evil Empire&quot;: The '
                     'Crusade for a &quot;Free Russia&quot; since 1881">') == \
        'The American Mission and the "Evil Empire": The Crusade for a "Free Russia" since 1881'
    assert title_out('<meta name="citation_title" content="Zona Libre: Trade &amp; Diplomacy">') == 'Zona Libre: Trade & Diplomacy'
    assert decoded('Tom &amp;quot;x&amp;quot;') == 'Tom &quot;x&quot;'  # &amp; last: never decoded twice
    assert re.search(ENTITY_LEFT_RX, decoded('Tom &amp;quot;x&amp;quot;'))  # and then skipped as entity_left
    # every entity Brill's SHAFR pages carried on 28 Dec 2026 is decoded
    seen = ('&quot; &eacute; &amp; &oacute; &iacute; &ntilde; &aacute; &uuml; &uacute; &Eacute; &ouml; &egrave; &auml; '
            '&ocirc; &agrave; &iquest; &Aacute; &ccedil; &shy; &euml; &igrave; &ecirc; &Iacute; &iexcl; &aelig; &Auml; &iuml;')
    for e in seen.split():
        assert not re.search(ENTITY_LEFT_RX, decoded('x' + e + 'y')), e
    assert decoded('Inter&shy;national') == 'International'


def test_article_quotes_dropped_only_around_the_whole_title():
    assert unquoted('“Culture, Gender, and Foreign Policy: A Symposium.”') == 'Culture, Gender, and Foreign Policy: A Symposium'
    assert unquoted('“Can the Blacks Do for Africa What the Jews Did for Israel?”') == \
        'Can the Blacks Do for Africa What the Jews Did for Israel?'
    assert unquoted('“Trade Policy and the U.S.”') == 'Trade Policy and the U.S.'  # an initial's period stays
    assert unquoted('"Alfred Thayer Mahan."') == 'Alfred Thayer Mahan'
    # an essay in a book: the quotes close inside the title, which Crossref writes the same way; kept as it is
    essay = ('“Keeping Community, Challenging Boundaries: Indigenous Migrants, Internationalist Workers, and Mexican '
             'Revolutionaries, 1900/1920.” In Mexico and Mexicans in the Making of the United States, John Tutino, ed., 208-35')
    assert unquoted(essay) == essay


def test_only_brills_own_page_and_tag_shape():
    assert re.search(BRILL_RX, 'Money On The Move: The Revolution In International Finance Since 1980 &mdash; Brill')
    assert not re.search(BRILL_RX, 'ERROR: The request could not be satisfied')
    assert content('<meta content="A title" name="citation_title">') == ''  # another shape: malformed_tag, never guessed
    assert content('<meta name="citation_title" content="Part one\nPart two" />') == 'Part one\nPart two'
    assert title_out('<meta name="citation_title" content="Part one\nPart two" />') == 'Part one Part two'


def test_cell_guards_in_place():
    sql = code()
    assert "provenance = 'crossref' AND lower(native_id) LIKE '10.1163/2468-1733\\\\_shafr\\\\_%'" in sql
    assert "native_id_namespace = 'doi' AND status = 'ok'" in sql
    assert "THEN 'same_as_record'" in sql and "THEN 'work_holds_other_records'" in sql and "THEN 'new_tonight'" in sql
    assert 'ln.n_records = 1 THEN j.page_title END AS title_out' in sql
    assert 'QUALIFY ROW_NUMBER() OVER (PARTITION BY j.provenance, j.native_id, j.title_in ORDER BY ln.work_id) = 1' in sql
    assert ENTITIES[-1][0] != '&amp;' and '&amp;' not in [e for e, _ in ENTITIES]  # &amp; is decoded after the list


def test_rebuild_serves_title_out_first():
    assert 'COALESCE(spt.title_out, cct.title_out, pte.title_out, sub.title_out, act.title_out, t.title)' in REBUILD
    join = REBUILD[REBUILD.index('LEFT JOIN openalex.works.shafr_page_titles spt'):]
    join = join[:join.index('LEFT JOIN', 10)]
    for cond in ("t.provenance = 'crossref'", 't.native_id = spt.native_id', 't.title = spt.title_in'):
        assert cond in join, cond
    # the record's matching keys keep the deposit's title (#807): no work changes identity
    assert 'ELSE t.normalized_title END AS normalized_title' in REBUILD


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
    print('ok: SHAFR page titles decoded and unquoted as the cell does; ZD 31416 gets its curated title; rebuild serves spt first')
