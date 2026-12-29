#!/usr/bin/env python3
"""Checks for oxjob #4000: a record that declares en but is written in Indonesian or Malay gets an id / ms label.

Offline (pytest, no warehouse): reads the labeller cell of CreateLocationsMapped and runs its own regexes (Python's re reads
them as Java does once \\p{L} is spelled out) on titles from our data; checks the guards the reviews asked for are in place.

Run from any directory: python3 notebooks/end2end/tests/test_indonesian_declared_en_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateLocationsMapped.ipynb'
CELL = next(''.join(c['source']) for c in json.loads(NB.read_text())['cells']
            if 'oxjob #1871: label every location' in ''.join(c['source']))


def words(start):
    """The (?<!\\p{L})(...)(?!\\p{L}) regex whose word list starts with `start`."""
    m = re.search(r"'\(\?<!\\\\p\{L\}\)\((" + start + r"\|[^)]*)\)\(\?!\\\\p\{L\}\)'", CELL)
    assert m, start
    return re.compile(r'(?<![^\W\d_])(' + m.group(1) + r')(?![^\W\d_])')


TITLE_ID, TITLE_EN = words('dan'), words('the')
MALAY, INDONESIAN, MALAY_ONLY = words('iaitu\\|ialah'), words('yaitu'), words('iaitu\\|kerana')
DECLARED = re.compile(re.search(r"RLIKE '(\^\(en\|eng\|english\)[^']*)'", CELL).group(1))


def title_is_indonesian(t):
    return bool(TITLE_ID.search(t.lower())) and not TITLE_EN.search(t.lower())


def test_titles():
    assert title_is_indonesian('PENGARUH BRAND EXPERIENCE TERHADAP BRAND LOYALTY DENGAN PERAN MEDIASI BRAND LOVE DAN BRAND TRUST')
    assert title_is_indonesian('Pendampingan Program Posyandu Sebagai Upaya Pengentasan Keterbatasan')
    assert not title_is_indonesian('The Effect of Work Discipline on Employee Performance')
    assert not title_is_indonesian('Structure of bis(2,2\'-bipyridine)dicyanoiron(III) perchlorate')


def test_malay_spelling():
    malay = 'seramai 380 pelajar daripada universiti ini telah dipilih kerana kualiti kajian'
    indonesian = 'penelitian ini mengkaji kajian, kajian dan kajian karena metode yang ialah kualitas'
    assert MALAY_ONLY.search(malay) and len(MALAY.findall(malay)) > len(INDONESIAN.findall(malay))
    assert not MALAY_ONLY.search(indonesian)


def test_only_english_declarations():
    for v in ('en', 'eng', 'english', 'en-us', 'en_us'):
        assert DECLARED.search(v), v
    for v in ('enm', 'end', 'enc', 'englisch', 'id'):
        assert not DECLARED.search(v), v


def test_guards():
    assert "substr(t.abstract, 1, 1500) ILIKE '% yang %'" in CELL and ' t.abstract ILIKE' not in CELL
    assert 'ORDER BY (t.language IS NULL) DESC, t.updated_date DESC) = 1' in CELL
    case = CELL[CELL.index('CASE WHEN lc IS NULL THEN NULL'):CELL.index('AS language_classification\n')]
    # both declares_en branches come before the undeclared one, so a declared record never takes an arbitrary label
    assert case.count('WHEN declares_en') == 2 and case.rindex('WHEN declares_en') < case.index('NOT no_language_text')
    # the extra detector reads get NULL for undeclared records
    assert CELL.count('classify_language_lid176(CASE WHEN c.declares_en') == 2


if __name__ == '__main__':
    for name, f in list(globals().items()):
        if name.startswith('test_'):
            f()
            print('ok', name)
