#!/usr/bin/env python3
"""Offline checks for oxjob #3496: a record's volume, issue or page that is no value of the field.

CreateWorksBase's base CTE reads each location's volume / issue / first_page / last_page through four CASEs:
- Crossref records under 10.2165 with volume '&NA;': the issue's leading number is the volume, the issue is 1
  (the DOI's own SpringerLink page);
- a placeholder ('null', 'none', 'n/a', '-', '&NA;' ...) in volume or issue becomes '' (the record states the field
  empty, so no lower record fills it; the final biblio STRUCT serves '' as NULL), in a page NULL;
- a page range whose dash arrived as '???' is split, the abbreviated end written out ('408???12' -> 408-412);
- IEEE's volume label in the pages ('3871-3875 Vol. 6') moves into an empty volume;
- a page count ('464 p.', '6 pp.', '227 pages') is no first page.

The patterns are read from the notebook and modelled here (Spark's RLIKE and REGEXP_EXTRACT search like re.search and
return '' when nothing matches), so the notebook and these checks can't drift apart. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_biblio_nonvalue_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateWorksBase.ipynb'


def cell():
    return next(src for src in (''.join(c['source']) for c in json.loads(NB.read_text())['cells'])
                if "oxjob #3496: a record's volume, issue or page" in src)


SRC = cell()
BASE = SRC[SRC.index("oxjob #3496: a record's volume, issue or page"):SRC.index('ELSE a.last_page END AS last_page,')]

PLACEHOLDERS = ('&na;', 'null', 'none', 'n/a', 'na', 'n.a.', 'nan', 'undefined', '-', '--', '—', '–', '?', '??', '???',
                'nil', 'unknown', 'not applicable')
VOL_LABEL = r'(?i)^[a-z]*[0-9]+ *,? *vol[.]? *([0-9][0-9a-z]*|[ivxlc]+)$'
PAGE_COUNT = r'(?i)^[0-9]+ *(pp|pages?|str|blz)[.]?$|^[0-9]+( +[ps][.]?|[ps][.])$'
QQQ_START = r'^[0-9A-Za-z]+[?]{2,}[0-9A-Za-z]'
QQQ_START_X = r'^([0-9A-Za-z]+)[?]{2,}'
QQQ_ANY = r'[0-9A-Za-z][?]{2,}[0-9A-Za-z]'
QQQ_SX = r'^([A-Za-z]*)([0-9]+)[?]{2,}'
QQQ_Y = r'^[0-9A-Za-z]+[?]{2,}([0-9A-Za-z]+)$'
PAGE_HEAD = r'^([A-Za-z]*[0-9]+)'


def x(pattern, s, group=1):
    """Spark REGEXP_EXTRACT: the group of the first match, '' when none."""
    m = re.search(pattern, s)
    return (m.group(group) or '') if m else ''


def ph(s):
    return s is not None and s.strip().lower() in PLACEHOLDERS


def norm(prov, nid, v, i, fp, lp):
    """The four CASEs of base, modelled."""
    t = lambda s: s.strip() if s is not None else None
    adis = prov == 'crossref' and nid is not None and nid.lower().startswith('10.2165/') and v is not None and t(v).upper() == '&NA;'
    # volume
    if adis:
        nv = x(r'^([0-9]+)', t(i)) if i is not None else None
    elif v is None or ph(v):
        nv = (x(VOL_LABEL, t(lp)) if lp is not None else '') or (x(VOL_LABEL, t(fp)) if fp is not None else '') or None
        if nv is None and v is not None:
            nv = ''
    else:
        nv = v
    # issue
    if adis and i is not None and re.search(r'^[0-9]+', t(i)):
        ni = '1'
    elif ph(i):
        ni = ''
    else:
        ni = i
    # first page
    if ph(fp):
        nfp = None
    elif fp is not None and re.search(QQQ_START, t(fp)):
        nfp = x(QQQ_START_X, t(fp))
    elif fp is not None and re.search(VOL_LABEL, t(fp)):
        nfp = x(PAGE_HEAD, t(fp))
    elif fp is not None and re.search(PAGE_COUNT, t(fp)) and (lp is None or t(lp) in ('', t(fp))):
        nfp = None
    else:
        nfp = fp
    # last page
    if ph(lp):
        nlp = None
    elif lp is not None and re.search(QQQ_ANY, t(lp)):
        s_, x_, y_ = x(QQQ_SX, t(lp), 1), x(QQQ_SX, t(lp), 2), x(QQQ_Y, t(lp))
        if y_ == '':
            nlp = None
        elif x_ == '' or not re.search(r'^[0-9]+$', y_):
            nlp = y_
        elif len(y_) < len(x_) and y_ >= x_[len(x_) - len(y_):]:  # SQL: pg.y >= RIGHT(pg.x, LENGTH(pg.y)), text, no CAST
            nlp = s_ + x_[:len(x_) - len(y_)] + y_
        elif len(y_) < len(x_):
            nlp = None
        else:
            nlp = s_ + y_
    elif lp is not None and re.search(VOL_LABEL, t(lp)):
        nlp = x(PAGE_HEAD, t(lp))
    elif lp is not None and fp is not None and t(lp) == t(fp) and re.search(PAGE_COUNT, t(fp)):
        nlp = None
    else:
        nlp = lp
    return nv, ni, nfp, nlp


def served(v, i, fp, lp, prov='crossref', nid='10.1/x'):
    """One record's biblio as the final STRUCT serves it ('' volume / issue -> NULL)."""
    nv, ni, nfp, nlp = norm(prov, nid, v, i, fp, lp)
    return (None if nv == '' else nv), (None if ni == '' else ni), nfp, nlp


def test_shape():
    for p in (VOL_LABEL, PAGE_COUNT, QQQ_START, QQQ_START_X, QQQ_ANY, QQQ_SX, QQQ_Y, PAGE_HEAD):
        assert f"'{p}'" in BASE, p
    assert BASE.count("IN ('&na;', 'null', 'none', 'n/a', 'na', 'n.a.', 'nan', 'undefined', '-', '--', '—', '–', '?', '??', '???', 'nil', 'unknown', 'not applicable')") == 4
    assert "WHEN a.provenance = 'crossref' AND LOWER(a.native_id) LIKE '10.2165/%' AND UPPER(TRIM(a.volume)) = '&NA;'" in BASE
    for alias in ('END AS volume,', 'END AS issue,', 'END AS first_page,'):
        assert alias in BASE
    assert BASE.count('(') == BASE.count(')')
    # the raw columns are no longer passed straight through
    assert '      a.volume,\n      a.issue,\n' not in SRC
    # the final STRUCT serves a placeholder's '' as NULL and lets nothing fill it
    # the record's value comes first, '' included, and '' is served NULL; what fills a NULL is test_repo_page_volume_rule's
    flat = ' '.join(re.sub(r'(?m)--.*', '', SRC).split())
    for field in ('volume', 'issue'):
        assert re.search(r"NULLIF\(COALESCE\(s\.%s, (?:(?!AS volume|AS issue).)*, ''\) AS %s\b" % (field, field), flat), field


def test_no_numeric_cast_in_base():
    # a 21+ digit page before '???' would overflow a DECIMAL CAST and, under ANSI, stop Works_Base (outside review 16 Dec)
    assert 'CAST(' not in BASE.replace('TRY_CAST(', '')
    assert "WHEN LENGTH(pg.y) < LENGTH(pg.x) AND pg.y >= RIGHT(pg.x, LENGTH(pg.y))" in BASE
    # the text comparison is the numeric one for same-length digit strings
    for start, end, want in (('408', '12', '412'), ('408', '07', None), ('0999', '05', None), ('123456789012345678901', '0', None),
                             ('123456789012345678901', '9', '123456789012345678909'), ('S11', '16', 'S16')):
        assert served(None, None, None, f'{start}???{end}')[3] == want, (start, end)


def test_tie_prefers_a_real_value_to_the_placeholder():
    # same priority, same own-DOI preference: '' (a placeholder) sorts after any real value, so '1-2' beats it
    # (Indiana Theory Review 10.2979: three Crossref records of one work, one with a placeholder issue; dry run 16 Dec: 7 works)
    for f in ('volume', 'issue'):
        assert (f"WHEN (x.{f} = '') <> (y.{f} = '') THEN IF(x.{f} = '', 1, -1)") in SRC, f
        tie = SRC.index(f"WHEN (x.{f} = '') <> (y.{f} = '')")
        assert SRC.index(f"WHEN x.{f} <> y.{f} THEN IF(x.{f} < y.{f}, -1, 1)", tie) > tie


def test_adis_na_volume():
    # W4250839493: Crossref volume '&NA;', issue '699'; the page says volume 699, issue 1
    assert served('&NA;', '699', '1', '1', nid='10.2165/00128415-199806990-00021') == ('699', '1', '1', '1')
    assert served('&NA;', '1044-1045', '21', '21', nid='10.2165/00128413-199610440-00045') == ('1044', '1', '21', '21')
    assert served('&NA;', '1371/1372', '3', '3', nid='10.2165/x') == ('1371', '1', '3', '3')
    assert served(' &na; ', '1418', '4', '4', nid='10.2165/X') == ('1418', '1', '4', '4')
    assert served('&NA;', None, '4', '4', nid='10.2165/x') == (None, None, '4', '4')
    assert served('&NA;', '&NA;', '4', '4', nid='10.2165/x') == (None, None, '4', '4')
    # real 10.2165 volumes are untouched; a non-Crossref record's '&NA;' is a plain placeholder
    assert served('65', 'Supplement 1', '59???66', '59???66', nid='10.2165/x') == ('65', 'Supplement 1', '59', '66')
    assert served('&NA;', '699', '1', '1', prov='mag', nid='123') == (None, '699', '1', '1')
    # LWW's '&NA;' (Clin Orthop has issues only): no volume
    assert served('&NA;', '437', '12', '19', nid='10.1097/01.blo.x') == (None, '437', '12', '19')


def test_placeholders():
    assert norm('crossref', '10.1/x', 'null', '19', '1', '59') == ('', '19', '1', '59')   # '' blocks MAG's copy of the issue
    assert served('null', '19', '1', '59') == (None, '19', '1', '59')
    assert served('73', 'null', '283', '302') == ('73', None, '283', '302')
    assert served('14', 'none', '1', '12') == ('14', None, '1', '12')
    assert served('6/1', '-', '15', '17') == ('6/1', None, '15', '17')
    assert served('38', '22', 'n/a', 'n/a') == ('38', '22', None, None)
    assert served('1', '5', 'NA', 'NA') == ('1', '5', None, None)
    assert served('81', '3', 'UNKNOWN', 'UNKNOWN', prov='pubmed') == ('81', '3', None, None)
    assert served(None, None, '-', '169', prov='repo') == (None, None, None, '169')
    assert served(None, None, '123', '???') == (None, None, '123', None)
    assert norm('repo', 'oai:x', None, None, 'none', None) == (None, None, None, None)       # pages: NULL, so others fill


def test_qqq_ranges():
    assert served('53', '5', '765???771', '765???771') == ('53', '5', '765', '771')
    assert served('9', '1', '408???12', '408???12') == ('9', '1', '408', '412')
    assert served('9', '1', '22???8', '22???8') == ('9', '1', '22', '28')
    assert served('9', '1', '187???8', '187???8') == ('9', '1', '187', '188')
    assert served('9', '1', '9???11', '9???11') == ('9', '1', '9', '11')
    assert served('9', '1', '9???9', '9???9') == ('9', '1', '9', '9')
    assert served('9', '1', 'S11???16', 'S11???16') == ('9', '1', 'S11', 'S16')
    assert served('9', '1', 'S106???S113', 'S106???S113') == ('9', '1', 'S106', 'S113')
    assert served('9', '1', 'A13???A14', 'A13???A14') == ('9', '1', 'A13', 'A14')
    assert served('9', '1', '10S???15S', '10S???15S') == ('9', '1', '10S', '15S')
    assert served('9', '1', 'ix???x', 'ix???x') == ('9', '1', 'ix', 'x')
    assert served('3', '4', '49', '49???50') == ('3', '4', '49', '50')                       # '49-49???50'
    assert served('3', '4', '599', '618???618') == ('3', '4', '599', '618')
    assert served('9', '1', '99???2', '99???2') == ('9', '1', '99', None)                    # 92 < 99: no end
    assert served('9', '1', '26???29,32', '26???29,32') == ('9', '1', '26', None)            # no single end: others fill
    assert served('9', '1', '359???368???371', '359???368???371') == ('9', '1', '359', None)


def test_ieee_volume_label():
    assert served(None, None, '1101', '1104 vol.2') == ('2', None, '1101', '1104')           # W2121375588
    assert served(None, None, '3871', '3875 Vol. 6') == ('6', None, '3871', '3875')
    assert served(None, None, '108', '108 vol. 1B') == ('1B', None, '108', '108')
    assert served(None, None, '337', '337, vol. I') == ('I', None, '337', '337')
    assert served(None, None, 'oo813', 'oo813 Vol.3') == ('3', None, 'oo813', 'oo813')
    assert served(None, None, '1101 vol.2', None) == ('2', None, '1101', None)
    assert served('null', None, '1101', '1104 vol.2') == ('2', None, '1101', '1104')
    # a record's own volume stays; the label only leaves the page
    assert served('5', None, '1101', '1104 vol.2') == ('5', None, '1101', '1104')
    # 'volume(s)' is a word, not a label
    assert served(None, None, '2 volumes', None) == (None, None, '2 volumes', None)
    assert served(None, None, '1 volume', '1 volume') == (None, None, '1 volume', '1 volume')


def test_page_counts():
    for fp in ('464 p.', '464p.', '464 p', '7 P.', '6 pp.', '9pp', '12 PP.', '10 pages', '227 pages.', '1 page',
               '10 s.', '9 S', '225S.', '45 str.', '10 blz.'):
        assert served(None, None, fp, None, prov='repo') == (None, None, None, None), fp
        assert served(None, None, fp, fp) == (None, None, None, None), fp                    # IET '6 pp.' as both
    # a count beside a real last page is left alone (not a count we can tell)
    assert served(None, None, '12 p.', '19') == (None, None, '12 p.', '19')


def test_real_pages_unchanged():
    for fp, lp in (('1', '12'), ('e1234', None), ('100000P', '100000P'), ('10P', '10P'), ('9p', None), ('15S', '15S'),
                   ('9s', None), ('S1', 'S1'), ('ifc', None), ('iii', 'x'), ('V001T01A001', None), ('353-356', None),
                   ('51_11', None), ('L22301', None), ('', '')):
        assert served('7', '3', fp, lp) == ('7', '3', fp, lp), (fp, lp)
    for v, i in (('3(45)', 'S 01'), ('2017.26', None), ('Volume 12', 'no. 3'), ('0', '0'), (None, None)):
        assert served(v, i, '1', '2') == (v, i, '1', '2'), (v, i)
    # an empty volume or issue string reads as the empty field it is (no record holds one, Dec 2026)
    assert served('', '', '1', '2') == (None, None, '1', '2')


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
