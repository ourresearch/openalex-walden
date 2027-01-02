#!/usr/bin/env python3
"""Offline checks for oxjob #4560: a repository's own boilerplate (Radboud's file notes, KTH's QC stamps, HAL's PDF cover
page) is never an abstract, when it is the whole text. The rule stands twice: CreateSuperLocations (every record, before
the per-field priorities) and CreateWorksBase's abstracts_backfill (the legacy fallback). No warehouse, no network.

The SQL is read from the notebooks themselves, so the cells and these checks can't drift apart.

Run from any directory: python3 notebooks/end2end/tests/test_repository_boilerplate_abstract_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]


def _rule(notebook, head, tail, column):
    sql = '\n'.join(''.join(c['source']) for c in json.loads((HERE / notebook).read_text(encoding='utf-8'))['cells'])
    start = sql.index(head, sql.index('oxjob #4560')) + len(head)
    body = sql[start:sql.index(tail, start)].replace(column, 'TEXT')
    return '\n'.join(line.strip() for line in body.strip().split('\n'))


SUPER = _rule('CreateSuperLocations.ipynb', '          or (\n', '\n          ) as _not_abstract', 'lp.abstract')
BACKFILL = _rule('CreateWorksBase.ipynb', '      AND NOT (\n', '\n      )\n', 'COALESCE(r.abstract, bf.abstract)')

NOTE, STAMP, GATE = (p.replace('\\\\', '\\') for p in re.findall(r"rlike '([^']*)'", SUPER))
ACCENTS = re.search(r"translate\(lower\(TEXT\), '([^']*)', '([^']*)'\)", SUPER).groups()
COVER = re.search(r"contains\('([a-z]+)', left\(k, 20\)\)", SUPER).group(1)
COVER_END = re.search(r"regexp_replace\(k, '([^']*)', ''\)", SUPER).group(1)
MAX_TAIL = int(re.search(r'least\((\d+), length\(k\)\)', SUPER).group(1))


def is_boilerplate(text):
    """The notebook's rule, run with its own patterns."""
    if re.search(NOTE, text) or re.search(STAMP, text):
        return True
    if not re.search(GATE, text):
        return False
    k = re.sub('[^a-z]', '', text.lower().translate(str.maketrans(*ACCENTS)))
    return k[:20] in COVER and (k in COVER or len(re.sub(COVER_END, '', k)) < min(MAX_TAIL, len(k)))


EN = ('HAL is a multi-disciplinary open access archive for the deposit and dissemination of scientific research documents, '
      'whether they are published or not. The documents may come from teaching and research institutions in France or '
      'abroad, or from public or private research centers.')
FR = ("L'archive ouverte pluridisciplinaire HAL, est destinée au dépôt et à la diffusion de documents scientifiques de "
      "niveau recherche, publiés ou non, émanant des établissements d'enseignement et de recherche français ou étrangers, "
      'des laboratoires publics ou privés.')
ABSTRACT = ('In this article, we define the notion of a Lagrangian concordance between two Legendrian knots analogous to '
            'smooth concordance in the Legendrian context. We show that Legendrian isotopic Legendrian knots are Lagrangian '
            'concordant. The focus is primarily on the algebraic aspects of the problem.')


def test_both_places_hold_the_same_rule():
    assert SUPER == BACKFILL
    assert SUPER.count("contains('" + COVER) == 2


def test_radboud_file_notes():
    for t in ("Contains fulltext : 120574.pdf (Publisher's version ) (Open Access)",
              'Contains fulltext : 334284.pdf (Publisher’s version ) (Closed access)',
              'Contains fulltext : 32761.pdf ( ) (Open Access)',
              'Contains fulltext : 116049_(tengeleide)_pre.pdf (Author’s version preprint ) (Closed access)',
              'Contains fulltext : 219862pub.pdf (Publisher’s version ) (Open Access) '
              'Contains fulltext : 219862pre.pdf (Author’s version preprint ) (Open Access)'):
        assert is_boilerplate(t), t
    for t in ('Contains fulltext : 120574.pdf (Publisher’s version ) (Open Access) ' + ABSTRACT,
              ABSTRACT + ' Contains fulltext : 120574.pdf (Publisher’s version ) (Open Access)',
              'The book contains full text in both German and Danish'):
        assert not is_boilerplate(t), t


def test_kth_stamps():
    for t in ('QC 20111115', 'Qc 20120209', 'QC20100628', 'QC 20111209. QC 20130807', 'QC 20111124 NR 20140804',
              'QC 20241112 Part of ISBN 978-1-138-30487-1, 978-1-138-30488-8', 'QC 20220223 Part of book: ISBN 978-1-80073-323-7'):
        assert is_boilerplate(t), t
    for t in ('QC 20111115 ' + ABSTRACT, 'QC 20120116. key note address at the Knowledge Triangle EU conference',
              'QC 20241112 Part of ISBN 978-1-138-30487-1 ' + ABSTRACT, 'QC 1234'):
        assert not is_boilerplate(t), t


def test_hal_cover_page():
    hyphenated = (EN.replace('scientific', 'sci-entific').replace('published', 'pub-lished') + ' '
                  + FR.replace('à la', 'a ̀ la').replace("'", '’'))
    for t in (EN, EN + FR, EN + ' ' + FR, hyphenated, EN[:15], EN[:149], EN[60:] + FR, EN[150:] + FR[:38],
              EN + FR + ' Magnetic properties of UN under pressure',
              EN + FR + ' An inverse problem for an electroseismic model Eric Bonnetier, Faouzi Triki'):
        assert is_boilerplate(t), t
    for t in (EN + FR + ' ' + ABSTRACT, EN + ' ' + ABSTRACT, ABSTRACT, ABSTRACT + ' ' + EN, ABSTRACT + ' ' + EN + FR,
              "L'archive ouverte pluridisciplinaire HAL est étudiée ici : " + ABSTRACT):
        assert not is_boilerplate(t), t


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
