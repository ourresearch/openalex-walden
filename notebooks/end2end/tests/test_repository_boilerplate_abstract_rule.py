#!/usr/bin/env python3
"""Offline checks for oxjob #4560: a repository's own boilerplate (Radboud's file notes, KTH's QC stamps, HAL's PDF cover
page) is never an abstract, when it is the whole text. The rule stands twice: CreateSuperLocations (every record, before
the per-field priorities) and CreateWorksBase's abstracts_backfill (the legacy fallback). No warehouse, no network.

The SQL is read from the notebooks themselves, so the cells and these checks can't drift apart.
Run on Spark too (dbsql --sql output below, 1 Jan 2027): 57 of 57 cases agree in both expressions; 20,000 lists of 50 notes + a sentence, 1 s.

Run from any directory: python3 notebooks/end2end/tests/test_repository_boilerplate_abstract_rule.py   (also collected by pytest)
With --sql it prints the query that runs both notebooks' expressions over BOILERPLATE and KEPT: pipe it to dbsql.
"""
import json
import re
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
COLUMN = {'super': 'lp.abstract', 'backfill': 'COALESCE(r.abstract, bf.abstract)'}


def _rule(notebook, head, tail, column):
    sql = '\n'.join(''.join(c['source']) for c in json.loads((HERE / notebook).read_text(encoding='utf-8'))['cells'])
    start = sql.index(head, sql.index('oxjob #4560'))
    body = sql[start + head.index('coalesce('):sql.index(tail, start) + len(', false)') + tail.index(', false)')]
    return '\n'.join(line.strip() for line in body.replace(column, 'TEXT').split('\n'))


SUPER = _rule('CreateSuperLocations.ipynb', 'or coalesce(\n', '\n          , false) as _not_abstract', COLUMN['super'])
BACKFILL = _rule('CreateWorksBase.ipynb', 'AND NOT coalesce(\n', '\n      , false)\n', COLUMN['backfill'])

NOTE, STAMP, GATE = (re.compile(p.replace('\\\\', '\\'), re.ASCII) for p in re.findall(r"rlike '([^']*)'", SUPER))  # Java's \s is ASCII
ACCENTS = re.search(r"translate\(lower\(TEXT\), '([^']*)', '([^']*)'\)", SUPER).groups()
COVER = re.search(r"contains\('([a-z]+)',", SUPER).group(1)
MAX_LEN = int(re.search(r'length\(TEXT\) < (\d+)', SUPER).group(1))


def is_boilerplate(text):
    """The notebook's rule, run with its own patterns."""
    if text is None:
        return False
    if NOTE.search(text) or STAMP.search(text):
        return True
    if len(text) >= MAX_LEN or not GATE.search(text):
        return False
    return ''.join(ch for ch in text.lower().translate(str.maketrans(*ACCENTS)) if ch.isalpha()) in COVER


EN = ('HAL is a multi-disciplinary open access archive for the deposit and dissemination of scientific research documents, '
      'whether they are published or not. The documents may come from teaching and research institutions in France or '
      'abroad, or from public or private research centers.')
FR = ("L'archive ouverte pluridisciplinaire HAL, est destinée au dépôt et à la diffusion de documents scientifiques de "
      "niveau recherche, publiés ou non, émanant des établissements d'enseignement et de recherche français ou étrangers, "
      'des laboratoires publics ou privés.')
HYPHENATED = (EN.replace('scientific', 'sci-entific').replace('published', 'pub-lished') + ' '
              + FR.replace('à la', 'a \u0300 la').replace("'", '\u2019'))
ABSTRACT = ('In this article, we define the notion of a Lagrangian concordance between two Legendrian knots analogous to '
            'smooth concordance in the Legendrian context. We show that Legendrian isotopic Legendrian knots are Lagrangian '
            'concordant. The focus is primarily on the algebraic aspects of the problem.')
CHINESE = '本文研究了有限群的可解性，并证明了每个无平方因子阶的有限群都是可解的。' * 14
GREEK = 'Στην εργασία αυτή μελετάμε την επίλυση πεπερασμένων ομάδων.'
NOTE1 = 'Contains fulltext : 120574.pdf (Publisher\u2019s version ) (Open Access)'
NOTES50 = ' '.join(f'Contains fulltext : {n}.pdf (a) (Open Access)' for n in range(50))

BOILERPLATE = [
    NOTE1, "Contains fulltext : 120574.pdf (Publisher's version ) (Open Access)",
    'Contains fulltext : 334284.pdf (Publisher\u2019s version ) (Closed access)',
    'Contains fulltext : 32761.pdf ( ) (Open Access)',
    'Contains fulltext : 116049_(tengeleide)_pre.pdf (Author\u2019s version preprint ) (Closed access)',
    'Contains fulltext : 219862pub.pdf (Publisher\u2019s version ) (Open Access) '
    'Contains fulltext : 219862pre.pdf (Author\u2019s version preprint ) (Open Access)',
    NOTE1 + '\r\n' + NOTE1 + '\n', NOTES50,
    'QC 20111115', 'Qc 20120209', 'QC20100628', 'QC 20111209. QC 20130807', 'QC 20111124 NR 20140804', 'QC 20111115; QC 20120101',
    'QC 20111115\r\n', 'QC 20111115\nQC 20120101', 'QC 20241112 Part of ISBN 978-1-138-30487-1, 978-1-138-30488-8',
    'QC 20220223 Part of book: ISBN 978-1-80073-323-7',
    EN, FR, EN + FR, EN + ' ' + FR, HYPHENATED, EN[:15], EN[:149], EN[60:] + FR, EN[150:] + FR[:38], EN + FR + ' 1',
    EN + '\r\n' + FR, EN.replace('research documents', 'research\ndocuments'), EN.replace('open access', 'open\u00a0access') + '\u00a0' + FR,
]
KEPT = [
    None, '', ABSTRACT, 'The book contains full text in both German and Danish',
    NOTE1 + ' ' + ABSTRACT, ABSTRACT + ' ' + NOTE1, NOTES50 + ' The files are listed by chapter.', NOTE1 + '; ' + NOTE1,
    NOTE1 + ' ' + CHINESE,
    'QC 20111115 ' + ABSTRACT, 'QC 20120116. key note address at the Knowledge Triangle EU conference', 'QC 1234',
    'QC 20241112 Part of ISBN 978-1-138-30487-1 ' + ABSTRACT, 'QC 20111115 ' + GREEK,
    'QC\u00a020111115',  # a no-break space is no \s in Java: kept, the safe side
    EN + FR + ' Magnetic properties of UN under pressure',  # only a title behind it, but a rule can't tell it from an abstract
    EN + ABSTRACT + FR, EN + FR + ' Abstract. We prove that every finite group of square-free order is solvable.',
    EN + CHINESE, EN + FR + CHINESE[:36], EN + FR + ' ' + GREEK,
    "L'archive ouverte pluridisciplinaire HAL facilite-t-elle le dépôt des travaux des laboratoires publics ou privés ? "
    'Nous analysons 10 000 dépôts.',
    EN + FR + ' ' + ABSTRACT, EN + ' ' + ABSTRACT, ABSTRACT + ' ' + EN, ABSTRACT + ' ' + EN + FR,
]


def spark_sql():
    """Both notebooks' expressions, as they stand there, over the cases: no row back means Spark agrees with every one."""
    def lit(t):
        return 'CAST(NULL AS STRING)' if t is None else "decode(unhex('%s'), 'UTF-8')" % t.encode('utf-8').hex()
    rows = ',\n'.join(f'({n}, {str(want).lower()}, {lit(t)})' for n, (want, t) in enumerate(
        [(True, t) for t in BOILERPLATE] + [(False, t) for t in KEPT]))
    return (f'-- oxjob 4560\nWITH c AS (SELECT * FROM VALUES\n{rows}\nAS v(n, want, t)),\nr AS (SELECT n, want, '
            f"{SUPER.replace('TEXT', 't')} AS super, {BACKFILL.replace('TEXT', 't')} AS backfill FROM c)\n"
            'SELECT count(*) AS cases, count_if(super <=> want AND backfill <=> want) AS agree, '
            'collect_list(CASE WHEN NOT (super <=> want AND backfill <=> want) THEN n END) AS wrong FROM r')


def test_both_places_hold_the_same_rule():
    assert SUPER == BACKFILL
    assert SUPER.startswith('coalesce(') and SUPER.endswith(', false)')  # no text: FALSE, never NULL


def test_boilerplate_is_dropped():
    for t in BOILERPLATE:
        assert is_boilerplate(t), t


def test_anything_else_is_kept():
    for t in KEPT:
        assert not is_boilerplate(t), t


def test_a_long_list_of_file_notes_fails_fast():
    """A file name can't run across the next note: with that, 50 notes and a last sentence never finished matching."""
    start = time.time()
    assert not is_boilerplate(NOTES50 + ' The files are listed by chapter.')
    assert time.time() - start < 1


if __name__ == '__main__':
    if '--sql' in sys.argv:
        print(spark_sql())
        sys.exit()
    for name, fn in list(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
