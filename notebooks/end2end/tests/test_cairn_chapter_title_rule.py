#!/usr/bin/env python3
"""Offline checks for oxjob #3955: a Cairn book chapter (Crossref 10.3917, book-chapter) serves the chapter's own title from
Cairn's OAI feed record or page, not the book title its Crossref record gives (CreateLocationsMappedInputs cell
openalex.works.cairn_chapter_titles; the CreateLocationsMapped rebuild serves title_out). No warehouse, no network.

The cell's regexes are read from the notebook itself and run here with Python's re (Java's \\p{L} and \\x{00A0} written the
Python way), so the cell and these checks can't drift apart. The cases are real Cairn records and pages (2 Jan 2027).

Run from any directory: python3 notebooks/end2end/tests/test_cairn_chapter_title_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
INPUTS = HERE / 'CreateLocationsMappedInputs.ipynb'
MAPPED = HERE / 'CreateLocationsMapped.ipynb'
TABLE = 'openalex.works.cairn_chapter_titles'


def cells(nb):
    return [''.join(c['source']) for c in json.loads(nb.read_text())['cells']]


CELL = next(c for c in cells(INPUTS) if 'CREATE OR REPLACE TABLE ' + TABLE in c)
REBUILD = next(c for c in cells(MAPPED) if 'CREATE OR REPLACE TABLE openalex.works.locations_mapped\n' in c)
CODE = '\n'.join(line for line in CELL.split('\n') if not line.lstrip().startswith('--'))


def literal(start):
    """The cell's one SQL string literal that starts with `start`, as Python's re reads it."""
    found = {l for l in re.findall(r"'((?:[^'\\]|\\.)*)'", CODE) if l.startswith(start)}
    assert len(found) == 1, (start, found)
    rx = found.pop().replace('\\\\', '\\').replace('\\p{L}\\p{N}', '\\w')
    return re.sub(r'\\x\{([0-9A-F]{4})\}', r'\\u\1', rx)


TAG_RX = literal('(?is)^<meta')
JOINT_RX = literal('\\\\s*:+(?=')
SUBTITLE_RX = literal('^ ?:\\\\s*[')
SPACE_RX = literal('[\\\\s\\\\x{00A0}')
DECODES = re.findall(r"""'(&[^']+;)', (?:'([^']*)'|"([^"]*)")\)""", CODE)


def page_title(tag):
    """Mirror of the cell's page CTE and decoding."""
    m = re.search(TAG_RX, tag)
    t = m.group(1) if m else ''
    for entity, single, double in DECODES:
        t = t.replace(entity, single or double)
    return re.sub(SPACE_RX, ' ', t).strip()


def picked(feed, page):
    """Mirror of the cell's pick."""
    if not feed:
        return re.sub(JOINT_RX, ' : ', page) if page else None
    rest = page[len(feed):] if page and page.startswith(feed) else ''
    if re.search(SUBTITLE_RX, rest):
        return re.sub(r'\s*:$', '', feed) + ' : ' + re.sub(r'^ ?:\s*', '', rest)
    return feed


def tag(content, lang=''):
    return f'<meta name="citation_title"{lang} content="{content}">'


def test_apostrophes_survive():
    # four single quotes are an EMPTY string in Databricks SQL: written so, every apostrophe was dropped ('laction')
    assert "''''" not in CODE
    assert ('&#039;', '', "'") in DECODES and ('&#39;', '', "'") in DECODES
    assert page_title(tag('Chapitre 5. Au service de l&#039;action sociale : le BEQS:Documentation, Formation, Recherche')) == \
        "Chapitre 5. Au service de l'action sociale : le BEQS:Documentation, Formation, Recherche"


def test_page_tag_shapes():
    assert page_title(tag('XVI. La mystique psychanalysée', ' lang="fr"')) == 'XVI. La mystique psychanalysée'
    assert page_title(tag('Justice and public opinion&amp;#160;: what criteria&amp;#160;?')) == \
        'Justice and public opinion : what criteria ?'
    assert page_title('<meta content="A chapter" name="citation_title">') == ''  # another shape: never guessed


def test_feed_record_wins_and_page_adds_only_a_subtitle():
    feed = 'Le sport, instrument géopolitique'
    assert picked(feed, 'Le sport, instrument géopolitique:De l’Ukraine en 2022 à Paris 2024') == \
        'Le sport, instrument géopolitique : De l’Ukraine en 2022 à Paris 2024'
    assert picked("L'annonce du handicap, acte de nomination ?", "L'annonce du handicap, acte de nomination ?:(1988)") == \
        "L'annonce du handicap, acte de nomination ? : (1988)"
    # the page tag is another chapter's, or longer without a ':' joint: the feed record's title stays as it is
    assert picked('Fiche 14. Fonctions puissances entières', 'Chapitre 4. Comportements perturbateurs') == \
        'Fiche 14. Fonctions puissances entières'
    assert picked('Le corps romanesque exposé au regard médical',
                  'Le corps romanesque exposé au regard médical La chaleur du corps au XVIIIe siècle') == \
        'Le corps romanesque exposé au regard médical'
    assert picked(feed, None) == feed


def test_page_alone_gets_its_joint_spaced():
    assert picked(None, 'Chapitre 15. Analyse des réseaux') == 'Chapitre 15. Analyse des réseaux'
    assert picked(None, 'Décivilisation:Comment nous sommes devenus des datas') == \
        'Décivilisation : Comment nous sommes devenus des datas'
    assert picked('', 'Chapitre 7. Gouverner l’hôpital ::Enseignements et perspectives') == \
        'Chapitre 7. Gouverner l’hôpital : Enseignements et perspectives'
    # a colon already spaced, a time or ratio, an address
    for t in ('Annexe n° 10 : programme de formation', 'De 12:30 à 14:00', 'Voir http://www.cairn.info'):
        assert picked(None, t) == t
    assert picked(None, None) is None


def test_join_by_the_id_built_from_the_doi():
    assert "concat('oai:cairn.info:', replace(upper(substr(native_id, 9)), '.', '_'))" in CODE
    doi = '10.3917/puf.gode.2011.01.0137'  # ZD 31173's chapter
    assert 'oai:cairn.info:' + doi[8:].upper().replace('.', '_') == 'oai:cairn.info:PUF_GODE_2011_01_0137'


def test_guards_in_place():
    for reason in ('no_source', 'entity_left', 'broken_text', 'too_short', 'too_long', 'same_as_record'):
        assert f"'{reason}'" in CODE
    assert 'SELECT DISTINCT native_id, title AS title_in' in CODE  # unique join key, so no fan-out
    assert CODE.count('GROUP BY native_id') == 2  # one feed record and one page per chapter


def test_rebuild_serves_it_before_the_subtitle():
    assert 'COALESCE(spt.title_out, cct.title_out, pte.title_out, sub.title_out, act.title_out, t.title)' in REBUILD
    join = REBUILD[REBUILD.index('LEFT JOIN ' + TABLE + ' cct'):]
    join = join[:join.index('LEFT JOIN', 10)]
    for cond in ("t.provenance = 'crossref'", "t.native_id_namespace = 'doi'", "t.raw_type = 'book-chapter'",
                 't.native_id = cct.native_id', 't.title = cct.title_in'):
        assert cond in join, cond
    assert 'ELSE t.normalized_title END AS normalized_title' in REBUILD  # matching keys keep the record's title


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
