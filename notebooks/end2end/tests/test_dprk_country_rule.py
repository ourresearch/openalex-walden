#!/usr/bin/env python3
"""Offline checks for oxjob #3824 (ZD 30682): CreateWorkAuthorshipsPrep's affiliation_string_countries cell reads North
Korean strings as KP, not KR. The cleaning turns a curly apostrophe into a space, so 'Democratic People’s Republic of
Korea' missed the KP name and ended in 'republic of korea'; 'DPR Korea', 'D.P.R. of Korea' and 'PR Korea' end in
'korea'. A KR read is KP when the last segment ends in a North Korean form of the name, the segment before it is one,
or the string names Pyongyang, unless the string also names a South Korean city, province or company. This mirrors the
cell's last-segment read with the cell's own names list (test_saint_country_names_rule.country) and the cell's own
KP regexes. No warehouse, no network.

Run from any directory: python3 notebooks/end2end/tests/test_dprk_country_rule.py   (also collected by pytest)
"""
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_saint_country_names_rule import cell, clean, country, lit, names, lc_guard  # noqa: E402


def kp_rules():
    """The four RLIKE patterns of the cell's oxjob #3824 branch: last segment, segment before, Pyongyang, guard."""
    c = cell()
    i = c.index('-- oxjob #3824: North Korea')
    block = c[i:c.index("THEN 'KP'", i)]
    pats = [lit(p) for p in re.findall(r"RLIKE '([^']+)'", block)]
    assert len(pats) == 4, pats
    return pats


NM, GUARD, (X_END, X_PREV, PYONG, SK) = names(), lc_guard(), kp_rules()


def x_of(s):
    return re.sub(r'[^a-z]+', ' ', s or '').strip()


def read(r):
    """The cell's country for one string: the name match, then the oxjob #3824 KR -> KP branch."""
    cc = country(r, NM, GUARD)
    if cc != 'KR':
        return cc
    parts = [p for p in re.split(r'[,;|\n\r()\[\]]', r) if p.strip()]
    sg = clean(parts[-1])
    sg_prev = clean(parts[-2]) if len(parts) > 1 else ''
    if (re.search(X_END, x_of(sg)) or re.search(X_PREV, x_of(sg_prev)) or re.search(PYONG, r)) \
            and not re.search(SK, r):
        return 'KP'
    return cc


def test_ticket_examples():
    # ZD 30682: W7236834872 seats 2 and 5, W2885309195 seat 4 (curly apostrophe; KR before)
    assert read('Forest Institute, Pyongyang, Democratic People’s Republic of Korea') == 'KP'
    assert read('Information Technology Institute, University of Sciences, Pyongyang, 950003, '
                'Democratic People’s Republic of Korea') == 'KP'
    # the straight apostrophe already matched the KP name
    assert read("Kim Il Sung University, Pyongyang, Democratic People's Republic of Korea") == 'KP'


def test_north_korean_forms():
    for s in [
        'ICU, Pyongyang General Hospital, Pyongyang, Democratic People′s Republic of Korea',
        'Institute of Mathematics, Academy of Sciences, Democratic Peopleʼs Republic of Korea',
        'Department of Physics , University of Sciences , Unjong district , Pyongyang , Democratic People`s Republic of Korea',
        'Department of Obstetrics, Pyongyang Maternity Hospital, Democratic Peoples Republic of Korea',
        "Faculty of Resource Science , Kim II Sung University , Pyongyang , Democratic Peoples' Republic of Korea",
        "Institute of Microbiology, State Academy of Sciences, Pyongyang, Democatic People's Republic of Korea",
        'Department of Horticulture,Sariwon Agricultural University,Democractic Peoples Republic of Korea',
        'Pharmaceutical Institute of Hanhong, Hanhong, Democratic People’s Republic Korea',
        "The People's Democratic Republic of Korea",
        'Okryu Children\'s Hospital, Ministry of Public Health. Democratic People’s Republic of Korea',
        'Department of Pathology, Pyongyang University of Medical Sciences, DPR Korea',
        'Pyongyang University of Agriculture, Pyongyang, 950003, DPR of Korea',
        'School of Mathematics, University of Mechanical Engineering, Pyongyang, D.P.R. Korea',
        'Faculty of Mathematics , University of Sciences , Pyongyang , D. P. R. Korea',
        'Middle School Number 2 , PyongYang , 999093 , D.P.R of Korea',
        'Institute of Mechanics, State Academy of Sciences, Pyongyang, D.P.R.Korea',
        'Pyongyang,DRP Korea)',
        'College of Life Science, Kim Hyong Jik University of Education, Pyongyang, 99903, PR Korea',
        'University of Natural Science, P. R. Korea',
        'Institute of Lasers, Academy of Sciences; Unjong District; Pyongyang DPR Korea',
        # the segment before names the country
        'Institute of Lasers, Academy of Sciences, Unjong District, Pyongyang, DPR, Korea',
        'Faculty of Electronics and Automation, Kim II Sung University, Pyongyang, Democratic People’s, Republic of Korea',
        'Information Faculty , Pyongbuk University , 999095 Sinuiju , DPRK , Korea',
        'Pyongyang Astronomical Observatory, (D.P.R.), Korea',
        # Pyongyang with a bare or wrong Korea
        'Department of Physics, University of Science, Pyongyang, Korea',
        'Institute of Geology, State Academy of Sciences, Pyongyang 3812100, Republic of Korea',
        'Cloning Center, Biology Branch, Academy of Sciences, Pyong Yang, Korea',
        'Mathematical faculty, Kim II Sung University, Pyongyang, South Korea',
    ]:
        assert read(s) == 'KP', s


def test_south_korea_stays_kr():
    for s in [
        'Department of Chemistry, Seoul National University, Seoul, Republic of Korea',
        'Korea Institute of Science and Technology, Seoul, South Korea',
        'Orion Electric Co., Ltd. PDP R.D team, 257, Gongdan-Dong, Gumi, Kyung-Buk, 730-030, Korea',
        'Department of Radiology, Rep. of Korea',
        'Unitech3DP R&D Center, Unitech3DP Inc., Daejeon 34051, the Republic of Korea',
        # Pyongtaek, Taepyong, Eunpyong, Bupyong are South Korean places, not Pyongyang
        'Winner Technology Co., LTD., Pyongtaek 451-881, Korea',
        'Plastic Surgery Department Inha General Hospital 7336, Taepyong-dong Sujong-ku, Songnam-si Kyongki-do, 461-192, Korea',
        'Department of Psychiatry, Seoul Metropolitan Eunpyong Hospital, Seoul, Korea',
        'Incheon Ilshin Elementary School, Bupyonggu Incheon 403-110, Korea',
        # a North Korean name with a South Korean place: the place wins (the KR read stays)
        "Department of Obstetrics and Gynecology, Hamchoon Women's Clinics, Seoul, Democratic Peoples Republic of Korea",
        "Graduate School of Business, Keimyung University, People's Republic of Korea",
        'Young-In PlaChem, Ansan-City, Kyonggi-Do, Democratic People’s Republic of Korea',
        'Memory Research & Development Division, Hynix semiconductor Inc., Icheon-Si, Democratic People’s Republic of Korea',
        'Inje Univ Paik Hosp, Koyang, Democratic People’s Republic of Korea',
        'When Beijing Chose Seoul over Pyongyang: China-South Korea',
    ]:
        assert read(s) == 'KR', s


def test_left_out():
    # 'Korea (the Democratic People's Republic of)' is a submission form's pick, mostly by South Korean authors: still
    # no country, as before
    assert read("BORA Eye Hospital, Gwang-Ju Metropolitan City, Korea (the Democratic People's Republic of)") is None
    assert read('Pyongyang University of Architecture') is None
    # other countries are untouched
    assert read('Novartis, Dubai, United Arab Emirates') == 'AE'
    assert read('Creative Solutions Inc., Castries, St. Lucia') == 'LC'


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn()
            print('ok', name)
