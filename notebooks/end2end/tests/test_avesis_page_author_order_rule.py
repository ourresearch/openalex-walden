#!/usr/bin/env python3
"""Offline checks for oxjob #3841: an AVESIS record's authors take the order its own page prints (<meta
name="citation_author">), names unchanged (CreateRepoSuperAuthorships cell openalex.works.avesis_page_author_order; the
main statement reorders by its seats). No warehouse, no network. The regexes and letter maps are read from the notebook,
so the cell and these checks can't drift apart. The tags are real AVESIS pages (23 Dec 2026).

Run from any directory: python3 notebooks/end2end/tests/test_avesis_page_author_order_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateRepoSuperAuthorships.ipynb'
TABLE = 'openalex.works.avesis_page_author_order'
CELLS = [''.join(c['source']) for c in json.loads(NB.read_text())['cells']]
RULE = next(i for i, c in enumerate(CELLS) if 'CREATE OR REPLACE TABLE ' + TABLE in c)
MAIN = next(i for i, c in enumerate(CELLS) if c.startswith('CREATE OR REPLACE TABLE openalex.works.repo_super_authorships AS'))
CELL = CELLS[RULE]
MAPS = re.findall(r"'İI', 'ii'\)\), '([^']+)', '([^']+)'\)", CELL)


def key(part):
    """The cell's lettering of one name part."""
    part = part.translate(str.maketrans('İI', 'ii')).lower().translate(str.maketrans(*MAPS[0]))
    return re.sub(r'[\W\d_]', '', part)


def seats(feed, page):
    """The cell's rule in Python: seats[i] = 0-based place in the feed's list of the page's i-th author, or None (feed order kept)."""
    if len(feed) != len(page) or not 2 <= len(feed) <= 200:
        return None

    def keys(names):
        fam = [key(n.split(',')[0]) for n in names]
        giv = [key((n.split(',') + [''])[1].strip().split(' ')[0]) for n in names]
        return [f if fam.count(f) == 1 else f + '|' + g for f, g in zip(fam, giv)]
    f, p = keys(feed), keys(page)
    if f == p or sorted(f) != sorted(p) or len(set(f)) != len(f) or any(k == '' or k[0] == '|' or k[-1] == '|' for k in f):
        return None
    return [f.index(k) for k in p]


def test_letter_maps():
    assert len(MAPS) == 4 and len(set(MAPS)) == 1, MAPS
    assert len(MAPS[0][0]) == len(MAPS[0][1])
    assert key('KÖRPINAR') == key('Körpınar') == 'korpinar'


def test_tag_reading():
    is_tag, content = r'(?i)^<meta\s+name\s*=\s*"citation_author"\s', r'(?is)content\s*=\s*"(.*)"'
    assert is_tag.replace('\\', '\\\\') in CELL and content.replace('\\', '\\\\') in CELL
    tag = '<meta name="citation_author" content="Eskin, ÜMİT" />'
    assert re.search(is_tag, tag) and re.search(content, tag).group(1) == 'Eskin, ÜMİT'
    assert not re.search(is_tag, '<meta name="citation_author_institution" content="İstanbul Üniversitesi" />')


def test_order():
    # ZD 30604, W7241840907
    assert seats(['Eskin, Ümit', 'Argun, Selim'], ['Argun, Selim', 'Eskin, ÜMİT']) == [1, 0]
    # the page cuts second given names
    assert seats(['BURŞUK, Evren', 'KÖRPINAR, Mehmet Ali'], ['KÖRPINAR, Mehmet', 'BURŞUK, Evren']) == [1, 0]
    # one family name twice: told apart by the first given name
    assert seats(['Sahin, S', 'Sever, MS', 'Sahin, GM'], ['Sahin, GM', 'Sahin, S', 'Sever, MS']) == [2, 0, 1]
    # already in page order, other people, two people alike, another count: the feed's order stays
    assert seats(['Eskin, Ümit', 'Argun, Selim'], ['Eskin, ÜMİT', 'Argun, Selim']) is None
    assert seats(['Eskin, Ümit', 'Argun, Selim'], ['Argun, Selim', 'Ezici, Osman']) is None
    assert seats(['Yılmaz, A', 'Yılmaz, A', 'Kaya, B'], ['Kaya, B', 'Yılmaz, A', 'Yılmaz, A']) is None
    assert seats(['Eskin, Ümit', 'Argun, Selim'], ['Argun, Selim']) is None


def test_wiring():
    assert RULE < MAIN, 'the table must be built before the main statement reads it'
    main = CELLS[MAIN]
    assert main.count(TABLE) == 1
    # reordered only while the record still lists the names the table matched; otherwise its own list
    assert 'CASE WHEN transform(authors, a -> a.name) = apo_feed_names THEN transform(apo_seats, i -> get(authors, i))' in main
    assert re.search(r'ELSE authors END AS authors', main)


if __name__ == '__main__':
    for name, f in list(globals().items()):
        if name.startswith('test_'):
            f()
            print('ok', name)
