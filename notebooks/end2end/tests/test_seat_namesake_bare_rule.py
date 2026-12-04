#!/usr/bin/env python3
"""Offline checks for oxjob #1803: CreateWorkAuthorshipsPrep (the rule) and CreateWorkAuthorships (its use) drop a same-name pair's institution that a seat gets only from
bare-name pieces ("Northeastern University") when another string on the seat gives the other school of that name
(step 4b), and, for Northeastern University only, Boston where the seat or the work places the author in Shenyang and
nothing on the work places Boston (step 4c). No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_seat_namesake_bare_rule.py   (also collected by pytest)
"""
import json
import re
from pathlib import Path

NB = Path(__file__).resolve().parents[1] / 'CreateWorkAuthorships.ipynb'
PREP = Path(__file__).resolve().parents[1] / 'CreateWorkAuthorshipsPrep.ipynb'  # the MV refresh + the rule (oxjob #2198)
DROPS = 'openalex.works.seat_namesake_bare_drops'

# Listed pairs (both directions): Northeastern Shenyang / Boston, Korea Kodaira / Seoul, Western Phnom Penh and
# Kanchanaburi / London, Ontario.
PAIRS = {(9224756, 12912129), (4210161052, 197347611), (4210116551, 125749732), (4405277831, 125749732)}


def norm(s):
    """Python mirror of the SQL bare-name key: lowercase, 'univ'/'univ.' -> 'university', letters only, single spaces."""
    s = re.sub(r'\buniv\b\.?', 'university', s.lower())
    return re.sub(r' +', ' ', re.sub(r'[^a-z]+', ' ', s).strip())


BARE = ['Northeastern University', 'northeastern Univ', 'Northeastern Univ.', '(Northeastern University),',
        'NORTHEASTERN UNIVERSITY', ' Northeastern University; ', 'Northeastern University 2',  # digits (footnote marks) drop
        'Korea University', 'Western University']
NOT_BARE = ['School of Metallurgy, Northeastern University, Shenyang, China', 'Northeastern University, Boston, MA',
            'Northeastern University (USA)', 'Northeastern University at Qinhuangdao', 'Korea University, Seoul',
            'Western University, Cambodia', 'Northeastern Universe', 'Northeastern University CHINA']


def cells(nb=NB):
    return [''.join(c['source']) for c in json.loads(nb.read_text())['cells']]


def test_examples():
    names = {'northeastern university', 'korea university', 'western university'}
    for s in BARE:
        assert norm(s) in names, s
    for s in NOT_BARE:
        assert norm(s) not in names, s


def test_notebook_carries_the_rule():
    cs, ps = cells(), cells(PREP)
    i = next(k for k, c in enumerate(ps) if c.startswith('-- oxjob #1803') and f'CREATE OR REPLACE TABLE {DROPS} AS' in c)
    refresh = next(k for k, c in enumerate(ps) if 'REFRESH MATERIALIZED VIEW openalex.works.work_author_affiliations_mv' in c)
    main = next(k for k, c in enumerate(cs) if c.startswith('CREATE OR REPLACE TABLE openalex.works.work_authorships'))
    assert refresh < i  # reads the refreshed MV; Authorships_Prep runs before Authorships (jobs/walden_end2end.yaml)
    assert not any(f'CREATE OR REPLACE TABLE {DROPS}' in c for c in cs)  # built once, in the prep only
    rule = ps[i]
    pairs = {tuple(int(x) for x in m) for m in re.findall(r'\((\d+), (\d+)\)', rule)}
    assert pairs == PAIRS | {(b, a) for a, b in PAIRS}  # every pair, both directions
    assert "'\\\\buniv\\\\b\\\\.?', 'university'" in rule and "'[^a-z]+', ' '" in rule
    assert 'WHERE a.only_bare AND NOT b.only_bare' in rule
    m = cs[main]
    assert m.count(DROPS) == 2
    assert f'LEFT ANTI JOIN {DROPS} nb' in m  # step 1: the seat's institutions
    assert 'CASE WHEN nb.work_id IS NULL THEN w0.institution_id END AS institution_id' in m  # step 3: the string's ids


SHENYANG, BOSTON = 9224756, 12912129


def rule_cell():
    return next(c for c in cells(PREP) if c.startswith('-- oxjob #1803') and f'CREATE OR REPLACE TABLE {DROPS} AS' in c)


def sql_regex(name):
    """The RLIKE pattern the cell names `name`, as Python sees it (Spark unescapes '\\\\' in a string literal)."""
    m = re.search(r"raw_affiliation_string RLIKE '((?:[^']|'')*)' AS " + name + r'\b', rule_cell())
    assert m, name
    return m.group(1).replace('\\\\', '\\')


def bare_key(s):
    return norm(s)


def ssrn_key(s):
    s = re.sub(r'\(usa\)|220 b rp|boston|\bma\b|02115|united states', ' ', s.lower())
    return norm(s)


def flags(s, ids):
    says = {k: bool(re.search(sql_regex(k), s)) for k in ('says_shenyang', 'says_china', 'says_us')}
    is_ssrn = bool(re.search(r'(?i)\(usa\)|220 b rp', s)) and ssrn_key(s) == 'northeastern university'
    return dict(gives_shenyang=SHENYANG in ids, gives_boston=BOSTON in ids, is_bare=bare_key(s) == 'northeastern university',
                is_ssrn_name=is_ssrn, **says)


def step_4c(work):
    """Python mirror of the cell's neu_seat / neu_work / UNION branch. work: {seat: [(string, ids)]} -> seats losing Boston."""
    rows = {seat: [flags(s, ids) for s, ids in strs] for seat, strs in work.items()}
    allr = [r for rs in rows.values() for r in rs]
    shenyang_placed = any(r['gives_shenyang'] and (r['says_shenyang'] or r['says_china']) and not r['says_us'] for r in allr)
    boston_placed = any(r['gives_boston'] and r['says_us'] and not (r['says_shenyang'] or r['says_china'])
                        and not r['is_ssrn_name'] for r in allr)
    out = set()
    for seat, rs in rows.items():
        b = [r for r in rs if r['gives_boston']]
        if not b:
            continue
        here = any(r['gives_shenyang'] and r['says_shenyang'] and not r['says_us'] for r in rs)
        unplaced = all(not r['says_us'] or r['is_ssrn_name'] for r in b)
        bare = all(r['is_bare'] or r['is_ssrn_name'] for r in b)
        if (here and unplaced) or (shenyang_placed and not boston_placed and bare):
            out.add(seat)
    return out


S, B, SB = [SHENYANG], [BOSTON], [SHENYANG, BOSTON]
SSRN = 'Northeastern University (USA), 220 B RP, Boston, MA 02115, United States'


def test_step_4c_words():
    assert re.search(sql_regex('says_shenyang'), 'School of Metallurgy, Northeastern University, Shenyang 110819, China')
    assert re.search(sql_regex('says_shenyang'), 'Northeastern University at Qinhuangdao')
    assert not re.search(sql_regex('says_shenyang'), 'Electrical and Computer Engineering Department, Northeastern University, China')
    assert re.search(sql_regex('says_china'), 'Northeastern University, China')
    assert re.search(sql_regex('says_us'), 'Northeastern University, Boston, MA 02115, USA')
    assert re.search(sql_regex('says_us'), SSRN)
    assert not re.search(sql_regex('says_us'), 'Northeastern University')
    assert not re.search(sql_regex('says_us'), 'School of Mechanical Engineering and Automation, Northeastern University')
    for s in (SSRN, 'Northeastern University (USA)', 'Northeastern University, 220 B RP, Boston, MA 02115, United States'):
        assert flags(s, B)['is_ssrn_name'], s
    for s in ("Northeastern University (USA) - D'Amore-McKim School of Business, 360 Huntington Ave., Boston, MA 02115",
              'Northeastern University, Boston, MA 02115, United States', 'Northeastern University, United States'):
        assert not flags(s, B)['is_ssrn_name'], s


def test_step_4c_cases():
    # (b) a Shenyang paper whose other seat holds only the bare piece, and SSRN's normalized address on every seat
    assert step_4c({0: [('School of Metallurgy, Northeastern University, Shenyang 110819, China', S)],
                    1: [('Northeastern University', B)],
                    2: [(SSRN, B), ('Northeastern University (USA)', B)]}) == {1, 2}
    # (a) the same seat holds a Shenyang-placed string and an unplaced variant linked to Boston
    assert step_4c({0: [('School of Physics, Northeastern University, Shenyang, 110000, China', S),
                        ('School of Physics, Northeastern University', B)]}) == {0}
    # a real collaboration: a string on the work places Boston, so a bare piece elsewhere stays
    assert step_4c({0: [('College of Information Science and Engineering, Northeastern University, Shenyang, China', S)],
                    1: [('Department of Physics, Northeastern University, Boston, MA 02115, USA', B)],
                    2: [('Northeastern University', B)]}) == set()
    # an unplaced department string linked to Boston on another seat is not a bare piece: it stays
    assert step_4c({0: [('Northeastern University, Shenyang, China', S)],
                    1: [('Department of Electrical and Computer Engineering, Northeastern University', B)]}) == set()
    # 'China' alone places the work in Shenyang (b) but not the seat (a): IEEE gave ', China' to Boston's ECE
    assert step_4c({0: [('Electrical and Computer Engineering Department, Northeastern University, China', S),
                        ('Department of Electrical and Computer Engineering, Northeastern University', B)]}) == set()
    # a Boston paper: nothing places Shenyang, nothing drops
    assert step_4c({0: [('Northeastern University', B)], 1: [('Northeastern University, Boston, MA', B)]}) == set()
    # Boston never removes Shenyang: the IEEE 'Boston, MA' on Shenyang's college leaves the seat as it is
    assert step_4c({0: [('Coll. of Inf. Sci. & Eng., Northeastern Univ., Boston, MA', B),
                        ('College of Information Science and Engineering, Northeastern University, Shenyang, China', S)]}) == set()


def test_step_4c_in_cell():
    c = rule_cell()
    for cte in ('neu_strings AS (', 'neu_seat AS (', 'neu_work AS ('):
        assert cte in c, cte
    assert c.count('\nUNION\n') == 1 and 'CAST(12912129 AS BIGINT) AS institution_id' in c
    assert 'CAST(9224756 AS BIGINT)' not in c  # only Boston yields
    assert '(s.shenyang_here AND s.boston_unplaced)' in c
    assert '(w.shenyang_placed AND NOT w.boston_placed AND s.boston_bare)' in c


if __name__ == '__main__':
    test_examples()
    test_notebook_carries_the_rule()
    test_step_4c_words()
    test_step_4c_cases()
    test_step_4c_in_cell()
    print('ok')
