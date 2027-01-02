#!/usr/bin/env python3
"""Offline checks for oxjob #4159: a record's volume or issue that carries its label word ('Volume 14', 'Issue 6').

CreateWorksBase's base CTE builds `biblio_label` (v, i, issue_is_volume: only what the rule changes), and the volume and
issue CASEs of #3496 read it. The patterns are taken from the notebook, in the order they stand there, and the logic is
modelled here (Spark's RLIKE and REGEXP_EXTRACT search like re.search and return '' when nothing matches).

Run from any directory: python3 notebooks/end2end/tests/test_biblio_label_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateWorksBase.ipynb'
SRC = next(src for src in (''.join(c['source']) for c in json.loads(NB.read_text())['cells'])
           if "oxjob #3496: a record's volume, issue or page" in src)
RULE = SRC[SRC.index("CASE WHEN a.volume RLIKE '[^0-9]' OR a.issue RLIKE '[^0-9]' THEN"):SRC.index('END AS biblio_label,')]
PLACEHOLDERS = ('&na;', 'null', 'none', 'n/a', 'na', 'n.a.', 'nan', 'undefined', '-', '--', '—', '–', '?', '??', '???',
                'nil', 'unknown', 'not applicable')

# the distinct patterns, in the order the notebook first names them
PATTERNS = list(dict.fromkeys(re.findall(r"'(\(\?i\)\^[^']*\$)'", RULE)))
BOTH, BARE, VOL1, VOLY, VOLR, VWORD, NUMERAL, ISS1, WORD, ISSY = PATTERNS


def x(pattern, s, group=1):
    m = re.search(pattern, s) if s is not None else None
    return (m.group(group) or '') if m else ''


def hit(pattern, s):
    return s is not None and re.search(pattern, s) is not None


def near(a, y):
    return a != '' and y is not None and abs(int(a) - y) <= 1


def label(v, i, y=None):
    """biblio_label: (v, i, issue_is_volume), None where the rule changes nothing."""
    if not (hit('[^0-9]', v) or hit('[^0-9]', i)):
        return None, None, False
    tv, ti = (s.replace('\u00a0', ' ').strip(' ') if s is not None else None for s in (v, i))
    v1 = x(BOTH, tv, 1) or x(BARE, tv, 1) or None
    i1 = x(BOTH, tv, 2) or x(BARE, tv, 2) or None
    v2, i2 = x(BOTH, ti, 1) or None, x(BOTH, ti, 2) or None
    if hit(VOL1, tv):
        sv = x(VOL1, tv, 1) + x(VOL1, tv, 2)
    elif near(x(VOLY, tv, 2), y):
        sv = x(VOLY, tv, 1)
    elif hit(VOLR, tv) and int(x(VOLR, tv, 2)) == int(x(VOLR, tv, 1)) + 1:
        sv = x(VOLR, tv, 1) + '-' + x(VOLR, tv, 2)
    elif hit(VWORD, tv) and hit(NUMERAL, ti):
        sv = ti
    elif hit(ISS1, tv):
        sv = '' if ti is None else x(ISS1, tv, 1) + x(ISS1, tv, 2)
    else:
        sv = '' if hit(WORD, tv) else None
    if near(x(ISSY, ti, 2), y):
        si = x(ISSY, ti, 1)
    elif hit(ISS1, ti):
        si = x(ISS1, ti, 1) + x(ISS1, ti, 2)
    elif hit(WORD, ti):
        si = ''
    else:
        si = x(ISS1, tv, 1) + x(ISS1, tv, 2) if ti is None and hit(ISS1, tv) else None
    if v1 is None and v2 is None and sv is None and si is None:
        return None, None, False
    cv, ci = (sv if sv is not None else tv), (si if si is not None else ti)
    if v1 is not None:
        nv = v1
    elif v2 is not None and (tv is None or not hit('^[0-9]+$', cv) or cv == i2):
        nv = v2
    else:
        nv = sv
    if i2 is not None:
        ni = i2
    elif i1 is not None and (ti is None or ci == v1):
        ni = i1
    else:
        ni = si
    return nv, ni, hit(VWORD, tv) and ti is not None and ti == sv


def read(v, i, y=None):
    """The record's volume and issue after the two CASEs, as served ('' -> NULL)."""
    lv, li, shifted = label(v, i, y)
    ph = lambda s: '' if s is not None and s.strip().lower() in PLACEHOLDERS else s
    nv = lv if lv is not None else ph(v)
    ni = None if shifted else li if li is not None else ph(i)
    return nv or None, ni or None


def test_shape():
    assert len(PATTERNS) == 10
    assert '\\' not in RULE                      # no escapes: the same text in SQL, JSON and Python
    assert 'CAST(' not in RULE.replace('TRY_CAST(', '')
    for line in ('WHEN biblio_label.v IS NOT NULL THEN biblio_label.v', 'WHEN biblio_label.issue_is_volume THEN NULL',
                 'WHEN biblio_label.i IS NOT NULL THEN biblio_label.i'):
        assert SRC.count(line) == 1, line
    # a label never hides #3496's '&NA;' rule (10.2165), which comes first in both CASEs
    assert SRC.index("THEN REGEXP_EXTRACT(TRIM(a.issue), '^([0-9]+)', 1)") < SRC.index('WHEN biblio_label.v IS NOT NULL')
    assert SRC.index("THEN '1'\n") < SRC.index('WHEN biblio_label.issue_is_volume')


def test_one_label():
    assert read('Volume 14', None) == ('14', None)                 # 10.2147, Dove
    assert read('Vol. 115', '1') == ('115', '1')
    assert read('Volume-3', 'Issue-4') == ('3', '4')
    assert read('Tome LVI', '2') == ('LVI', '2')
    assert read('vol.\u00a07', None) == ('7', None)
    assert read('Volume 32-33', None) == ('32-33', None)
    assert read('97', 'No. 1') == ('97', '1')
    assert read('14', 'Issue 4B') == ('14', '4B')
    assert read('35', 'Issue 3/4') == ('35', '3/4')
    assert read(None, '№2 (274)') == (None, '2 (274)')
    assert read(None, 'n° 684') == (None, '684')


def test_year_of_publication_goes():
    assert read(None, '№4 2025', 2025) == (None, '4')
    assert read('64', '№5, 2023', 2023) == ('64', '5')
    assert read('Vol 58, 2026', None, 2026) == ('58', None)
    assert read('Volume 47 (2018)', 'Issue 1', 2018) == ('47', '1')
    assert read('Volume 47 (2018)', None, 1990) == ('Volume 47 (2018)', None)   # not the year of publication: as stated
    assert read(None, '№4 2025', None) == (None, '№4 2025')
    assert read('61 N° 1-2026', None, 2026) == ('61', '1')         # a range never ends in a year


def test_both_in_one():
    assert read('Volume 3 Issue 6', None) == ('3', '6')
    assert read('Volume 4 Issue 3', '4') == ('4', '3')             # Turkish Studies: the issue field repeats the volume
    assert read('vol. 47/n° 177', '2') == ('47', '2')              # Cairn: the running number is not the issue
    assert read('Volume 16 Issue 1', 'Volume 16 Issue 1') == ('16', '1')
    assert read('13', 'Volume 13 Issue 11') == ('13', '11')
    assert read(None, 'Volume 8 No. 3 September 2023') == ('8', '3')
    assert read('volume-9-2020', 'volume-9-issue-4-october-2020', 2020) == ('9', '4')
    assert read('1', 'Volume 5 Issue 1') == ('5', '1')             # the volume field repeats the issue
    assert read('29, n. 3', None) == ('29', '3')
    assert read('16 (Number 61)', '2') == ('16', '2')


def test_issue_label_in_the_volume():
    assert read('N° 97', '4') == ('97', '4')                       # 10.3917, Cairn: cited as vol. 97, n° 4
    assert read('n° 72-73', '2') == ('72-73', '2')
    assert read('Numéro 77', '1') == ('77', '1')
    assert read('No. 109', None) == (None, '109')                  # no issue beside it: the label is taken at its word
    assert label('No. 109', None) == ('', '109', False)            # '' keeps MAG's copy of the issue out of the volume


def test_label_without_a_number():
    assert read('No.', None) == (None, None)
    assert read(None, 'OF') == (None, None)                        # 10.18805: Online First
    assert read('44', 'jg') == ('44', None)                        # De Gruyter: Jahrgang
    assert label('44', 'jg')[1] == ''                              # '' keeps MAG's copy of the volume out of the issue
    assert read('Volume', '13') == ('13', None)                    # 10.2741
    assert label('Volume', '13') == ('13', None, True)             # NULL, not '': PubMed's issue may fill


def test_real_values_stay():
    for v, i in (('14', '3'), ('S1', 'Pt 2'), ('T115', None), ('MA2025-02', '5'), ('20', 'Suppl 1'), ('33 Spec No', None),
                 ('Hors-série n° 7', '1'), ('12', 'Nov'), ('12', 'nov07'), (None, 'Special Issue 3'), ('E94-A', '4'),
                 ('2003', 'Novembre'), ('12', 'Number'[:3]), ('IV', 'I')):
        assert label(v, i, 2025) == (None, None, False), (v, i)


def test_what_3496_did_still_happens():
    assert label(None, 'No. 3')[0] is None                         # so the volume in IEEE's pages is still read
    assert read('null', 'Issue 3') == (None, '3')
    assert read('Volume 5', '-') == ('5', None)
    assert label('&NA;', '699') == (None, None, False)


if __name__ == '__main__':
    for name, fn in sorted(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
