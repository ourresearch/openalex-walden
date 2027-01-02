#!/usr/bin/env python3
"""Offline check for oxjob #4247: no name we show (raw_author_name on works, a profile's display name, other names and full_name)
carries a birth or death year, and matching still reads the names as printed. Runs the function body as it stands in
CreateWorkAuthorshipsPrep. No warehouse, no network. Every name here is made up.

Run from any directory: python3 notebooks/authors/tests/test_undated_names.py   (also collected by pytest)
"""
import json
import re
import unicodedata
from pathlib import Path

NOTEBOOKS = Path(__file__).resolve().parents[2]


def cells(path):
    return [''.join(c['source']) for c in json.loads((NOTEBOOKS / path).read_text())['cells']]


PREP, WORKS, AUTHORS = cells('end2end/CreateWorkAuthorshipsPrep.ipynb'), cells('end2end/CreateWorkAuthorships.ipynb'), cells('authors/CreateAuthors.ipynb')


def load():
    cell = next(c for c in PREP if 'CREATE OR REPLACE FUNCTION openalex.authors.undated_names' in c)
    body = cell.split('AS $$\n')[1].split('\n$$')[0]
    ns = {}
    exec('def undated_names(names, cleaned):\n' + '\n'.join('    ' + line for line in body.split('\n')), ns)
    return ns['undated_names']


undated = load()


FILTER = '[0-9]{4}|[0-9][. ][0-9]{3}|[A-Z][0-9]{3}[A-Z]'   # a name reaches the function only when it matches


def one(n, c=None, others=()):
    return undated([n, *others], [c if c is not None else n, *others])[0]


def test_catalogue_string_takes_the_cleaners_reading():
    assert one('Doe, Jane 1989-', 'Jane Doe') == 'Jane Doe'
    assert one('Doe, Jane,\n    1732-1799.', 'Jane Doe') == 'Jane Doe'

def test_birth_dates_the_cleaner_leaves():
    for raw, want in [('Doe, Jane 1989–', 'Doe, Jane'), ('Doe Ada (1920– )', 'Doe Ada'), ('Jane 1979- Doe', 'Jane Doe'),
                      ('Doe, Jane N. 11/10/1998-', 'Doe, Jane N.'), ('Jane 05/01/2000- Doe', 'Jane Doe'),
                      ('Doe, Jane, n. 1931', 'Doe, Jane'), ('Doe, Jane, b. 1985', 'Doe, Jane'), ('Doe, Jane, born 1824', 'Doe, Jane'),
                      ('Jane Doe, 197811022005012003', 'Jane Doe'), ('NIP. 197809262008011003 Jane Doe', 'Jane Doe'),
                      ('Jane Doe, M.Ag, 19781102 200501 2 003', 'Jane Doe, M.Ag'), ('Иванова И. И. 1985 г.р.', 'Иванова И. И.'),
                      ('Иосифовна [1925 - ] Иванова', 'Иосифовна Иванова')]:
        assert one(raw) == want, (raw, one(raw))

def test_open_year_with_a_record_number_a_day_or_in_angle_brackets():
    for raw in ['Doe, Jane,    1983-    15176    thesis advisor', 'Doe, Jane,    1983-    143201', 'Doe, Jane <1978>', 'Doe, Jane &lt;1978&gt;',
                'Doe, Jane, 1958 Jan. 10-', 'Doe, Jane,    1881 July 9-1963']:
        assert one(raw) == 'Doe, Jane', (raw, one(raw))
    for raw in ['Tagung 1998- 1999 Berlin', 'Symposium on Zeolites <1978>', 'Pugwash (1980 April 2-5 : Reno, Nev.)', 'White House (1961 Jan 9-12 : Reno)']:
        assert one(raw) == raw, (raw, one(raw))

def test_bare_year_or_range_goes_only_when_the_rest_is_another_name():
    assert one('Jón Jónsson 1993', others=['Jón Jónsson']) == 'Jón Jónsson'
    assert one('Doe, Jane, 1984', others=['Jane Doe']) == 'Doe, Jane'
    assert one('EMERALD 2023') == 'EMERALD 2023'
    assert one('Jane (1726–1791) Doe', others=['Jane Doe']) == 'Jane Doe'

def test_lives_and_places():
    for raw, want in [('Doe, Jane (1882\u20131958)', 'Doe, Jane'), ('Jane (1727-post 1773) Doe', 'Jane Doe'), ('Doe, Jane (ok. 1720-ok. 1780)', 'Doe, Jane'),
                      ('Jane (30.10.1830-30.04.1903) Doe', 'Jane Doe'), ('Doe, Jane (Lugar de nacimiento: Sevilla, 02/09/1993)', 'Doe, Jane'),
                      ('Doe, Jane (Lugar de nacimiento: Roma, 1815 - Lugar de defunci\u00f3n: Madrid (m), 1894)', 'Doe, Jane'),
                      ('Doe, Jane, 1937-, committee member', 'Doe, Jane, committee member'), ('Doe, Jane, 1941- (author)', 'Doe, Jane (author)'),
                      ('Doe, Jane, 1818-1869. [from old catalog]', 'Doe, Jane.'), ('Doe, Jane de n. 1805?', 'Doe, Jane de'), ('Doe, Jane 1964- ..', 'Doe, Jane'),
                      ('Doe, Jane (1960-...)', 'Doe, Jane'), ('Doe, Jane, d. 1585.', 'Doe, Jane.'), ('Doe, Jane (10/9/1933)', 'Doe, Jane')]:
        assert one(raw) == want, (raw, one(raw))

def test_forenames_spelled_out_in_brackets_stay():
    assert one('Doe, J. A.\n    (Jane Anne),\n    1909-', 'J. A. Doe') == 'J. A. Doe (Jane Anne)'
    assert one('Doe, Jane (painter), 1909-', 'Jane Doe') == 'Jane Doe'
    assert one('Doe, Jane (Jane), 1909-', 'Jane Doe') == 'Jane Doe'

def test_initials_are_not_birth_words():
    assert one('Doe, Gary B. 1944\u20132002') == 'Doe, Gary B.'
    assert one('Doe, Jane M. 1985', others=['Jane M. Doe']) == 'Doe, Jane M.'
    assert one('Doe, Jane D. 1950-') == 'Doe, Jane D.'

def test_half_a_date_is_never_served():
    assert one('Jane (b. 3/14/1896 - 05/?/1987) Doe', others=['Jane Doe']) == 'Jane Doe'
    assert one('Jane (b. 1896 - 05/?/1987) Doe', others=['Jane Doe']) is None
    assert one('Jane (b. 1896 - 05/?/1987) Doe') == 'Jane (b. 1896 - 05/?/1987) Doe'

def test_a_full_date_inside_a_flipped_name():
    for raw, want in [('Jane Doe - 12/03/1961 Doe', 'Jane Doe Doe'), ('DOE 12.03.1981, JANE', 'DOE, JANE'), ('DOE 12.03.1981 ROETOWN, JANE', 'DOE ROETOWN, JANE'),
                      ('JANE ANN DOE 123.456.789-00 12/03/1991', 'JANE ANN DOE'), ('Doe Jane Born 12.03.1971, b. Roetown.', 'Doe Jane, b. Roetown.')]:
        assert one(raw) == want, (raw, one(raw))
    for n in ['Zeitung vom 12.03.1998 Berlin', 'Lei 9.123, de 12.03.1996', 'Jane Doe 12.03.2015 Doe', 'Jane Doe\x3b 12-03-1991']:
        assert one(n) == n, (n, one(n))


def test_full_dates_in_every_form():
    for raw in ['Doe, Jane 14 januari 1914-20 februari 1953', 'Doe, Jane 1831-2 december 1858', 'Doe, Jane 21.08.1941-15.02.2015', 'Doe, Jane (1909 - 2/14/1996)',
                'Doe, Jane ( - 8/15/1991)', 'Doe, Jane (b. 1/1/1883 - d. 08//1978)', 'Doe, Jane (July 4, 1805 - November 15, 1871)', 'Doe, Jane, 1964 June 1st-',
                'Doe, Jane, 1972, Mar. 31-', 'Doe, Jane, 1962 June 18', 'Doe, Jane 1997-11-09-', 'Doe, Jane 06071986-', 'Doe, Jane 31 december 1951',
                'Doe(State ID: 12, DOB: 05/21/2002), Jane', 'Doe, Jane, born December 2, 1979', 'Doe, Jane, 02.12.1979 \u0433. \u0440\u043e\u0436\u0434\u0435\u043d\u0438\u044f', 'Doe, Jane 1XXX-1567',
                'Doe, Jane, 19790319 200312 2 00', 'Doe, Jane 23 april 1949-', 'Doe, Jane, July 1, 1860-1927?', 'Doe, Jane, d. 1645 Jan. 2', 'Doe, Jane (1464/5-1558)',
                'Doe, Jane, approximately 1611-1686', 'Doe, Jane 1642/62-1683/1703', 'Doe, Jane (active 1794-5)', 'Doe, Jane (January 18, 1954 - ...)']:
        assert one(raw) == 'Doe, Jane', (raw, one(raw))
    for raw, want in [('Doe, Jane (23.8.1840-1903) Fotograf', 'Doe, Jane Fotograf'), ('Doe, Jane, -1570 October 2.', 'Doe, Jane.'), ('jane 05/22/2004', 'jane'), ('Jamar 14 1897-1987', 'Jamar 14'),
                      ('05/22/2004, jane', 'jane'), ('Jane Doe 16 10 1984', 'Jane Doe'), ('Doe & Co.|Doe, Jane (C.1816-13.11.1864) Fotograf', 'Doe & Co.|Doe, Jane Fotograf')]:
        assert one(raw) == want, (raw, one(raw))

def test_full_dates_that_are_not_a_life_stay():
    for n in ['United States. Treaties, etc. Bolivia, Nov. 24, 1977.', 'Great Britain <1783 Sept. 3>', 'BGH, Urt. v. 19.4.2018', 'Daily News, Selasa 29 Juni 2010',
              'Spain, 1898 December 10', 'Jane Doe; 01-JUL-1996', 'Parliament. Proceedings. 1642-04-01.', 'Petit (June 4, 1890)', '2021-09-08', 'jane05221992',
              'Portugal. Lei, de 17 de agosto de 1758', 'Conference on Zeolites 1 June 1990-3 June 1990', 'State Office 01.01.2019 -', 'Doe, Jane (07/2016-09/2016)', 'Workshop (1995 Sept. 18-21 : Reno)']:
        assert one(n) == n, (n, one(n))

def test_events_bodies_and_plain_names_keep_their_text():
    for n in ['Summer School on Zeolites 1989', 'Montana. Constitutional Convention (1971-1972). Legislative Committee', 'Jane Doe', 'Doe, J.',
              'Congrès international des containers (1951-04-14)', 'Group 1989-', 'Great Britain. Sovereign (1685-1688 : James II)', 'Schiedsspruch v. 2.6.2025', 'Republican Party (U.S. : 1854- ) National committee', 'Jane Doe 12345', 'orcid 0000-0002-1985-1234 Doe', '王光强', '']:
        assert one(n) == n, (n, one(n))

def test_nothing_left_is_dropped():
    assert one('b. 1964', others=['Jane Doe']) is None
    assert one('b. 1964') == 'b. 1964'

def test_parallel_output():
    assert undated(['A Doe', 'Doe, A 1950-', None], ['A Doe', 'A Doe', None]) == ['A Doe', 'A Doe', None]

def test_no_stray_punctuation():
    for raw, want in [('Doe, Jane, 1943-;', 'Doe, Jane'), ('Doe, A, 1948-; Roe, B, 1931-', 'Doe, A; Roe, B'), ('Jane ([1930-]) Doe', 'Jane Doe'), ('Doe, Jane (French, b. 1949)', 'Doe, Jane (French)'),
                      ('Doe, Jane, d. 1756 or 7.', 'Doe, Jane.'), ('Doe, Jane 1770-1836??', 'Doe, Jane'), ('Jane fl. 1680-1706 Doe', 'Jane Doe'), ('Doe, Jane, ca. 1634-ca. 1707.', 'Doe, Jane.')]:
        assert one(raw) == want, (raw, one(raw))

def test_rulings_user_names_and_events_keep_their_dates():
    for n in ['Beschl. v. 12.8.2025 \u2013 8 Ob 65/25d OGH', 'Urt. v. 12.8.1999 \u2013 S 49 KA', 'janedoe2009-stack', 'ALP 2002-radna grupa', 'Doe operosa 24.07.2021-25.07.2021 Doe']:
        assert one(n, others=['Jane Doe']) == n, (n, one(n, others=['Jane Doe']))
    assert one('Michigan. Constitutional Convention (1907-1908)', 'Michigan. Constitutional Convention') == 'Michigan. Constitutional Convention (1907-1908)'

def test_a_heading_needs_no_other_name():
    for raw, want in [('Doe, Jane, 1968', 'Doe, Jane'), ('Doe, Jane, , 1967', 'Doe, Jane'), ('Doe, Jane,    fl. 1600.', 'Doe, Jane.'),
                      ('Doe, Jane,    b. ca. 1750.', 'Doe, Jane.'), ('Doe, Jane, 1586 or 1587-1652', 'Doe, Jane')]:
        assert one(raw) == want, (raw, one(raw))
    for n in ['REVIEWERS 2009', 'Doe Editorial (2014)']:
        assert one(n) == n, (n, one(n))

def test_living_people_in_every_form_found():
    for raw, want in [('Doe, Jane 1972', 'Doe, Jane'), ('Doe, Jane 28.08.1981', 'Doe, Jane'), ('Doe, Jane Anne, 10-14-1972-', 'Doe, Jane Anne'), ('Doe, Jane ca. 1954', 'Doe, Jane'), ('Doe, Jane (1963), Artist', 'Doe, Jane, Artist'),
                      ('Doe, Jane de Oliveira1953-', 'Doe, Jane de Oliveira'), ('Law, Jane 1946-', 'Law, Jane'), ('Muse, Jane V. 1966-', 'Muse, Jane V.'), ('Doe, Jane, 1932- 1932-', 'Doe, Jane'), ('Doe, Jane ca. 1986/87-', 'Doe, Jane'),
                      ('Doe, Jane, D. 1951', 'Doe, Jane, D.')]:
        assert one(raw) == want, (raw, one(raw))
    for n in ['WASHINGTON 1989', 'MLDM 2009 Leipzig', 'Art Cologne 2015', 'Tagung Doe 1990', 'Law Group 1989-', 'janedoe1990', 'Doe (1954-68)']:
        assert one(n) == n, (n, one(n))

def test_no_stray_marks():
    for raw, want in [('Doe, Jane, 1569-?', 'Doe, Jane'), ('fl. 1590. J. D.', 'J. D.'), ('Doe, J. R., 1940-', 'Doe, J. R.')]:
        assert one(raw) == want, (raw, one(raw))

def test_more_forms_seen_in_the_leftovers():
    import unicodedata
    for raw, want in [('Doe, Jane, 1933', 'Doe, Jane'), ('Doe, Jané, 1933', 'Doe, Jané'), ('Doe, Jane E. (Jane Evans), 1928', 'Doe, Jane E. (Jane Evans)'),
                      ('Doe, Jane Anne - 1954', 'Doe, Jane Anne'), ('Doe, Jane\x3b 1955', 'Doe, Jane'), ('Doe, Jane -1984', 'Doe, Jane'), ('Doe, Jane (b. 6/26/1933 - d. 11/26/2002)', 'Doe, Jane'), ('Doe, Jane ca. 1934/35-1982/83', 'Doe, Jane'),
                      ('Jane ya Doe, 1947-1947-', 'Jane ya Doe'), ('Doe, Jane, 1895 or 1896- editor', 'Doe, Jane, editor'), ('Doe, Jane, Active 1567', 'Doe, Jane'), ('Doe, Jane, f. 1870', 'Doe, Jane'), ('Doe, Jane, 1845.', 'Doe, Jane')]:
        got = one(unicodedata.normalize('NFD', raw))
        assert got == unicodedata.normalize('NFC', want), (raw, got)
    for n in ['Fachtagung Baustatik, Baupraxis 2002 Braunschweig', 'Darmstädter Kunststofftage 1996', 'Himmeroder Kolloquium 1990', 'Kölner Trainingstagung 1995', 'Berliner Sommerseminar 1979', 'Journée de Strasbourg 1988',
              'Doe von Roe, seit 1506 Bischof von Straßburg']:
        assert one(n) == n, (n, one(n))

def test_name_and_year_without_a_comma_needs_evidence():
    """Skemman (Iceland's thesis archive) prints 'Anna Doe 1990'. Elsewhere that form is an event or a club."""
    for raw, bare in [('Anna Doe 1990', 'Anna Doe'), ('Anna Doe van der Berg 1991', 'Anna Doe van der Berg'), ('Anna Doe 1957, ritstj.', 'Anna Doe, ritstj.'), ('Anna Doe 1984 (artist)', 'Anna Doe (artist)'), ('J. Snaefríður Doe 1977', 'J. Snaefríður Doe')]:
        assert undated([raw, bare], [None, None])[0] == bare, raw
        assert one(raw) == raw

def test_a_surname_or_a_title_is_not_an_event():
    for raw, want in [('Doe-Armitage, Jane, 1858-1933.', 'Doe-Armitage, Jane.'), ('Armytage, Jane (Jane Armytage), 1905-', 'Armytage, Jane (Jane Armytage)'), ('Doe, Jane, 1840-1902. Quatre journées de Roe.', 'Doe, Jane. Quatre journées de Roe.'), ('Doe, Jane, Active 1673-1674', 'Doe, Jane')]:
        assert one(raw) == want, (raw, one(raw))

def test_feeds_with_their_own_format():
    for raw, want in [('Doe$h1945-, J.J.', 'Doe, J.J.'), ('DOE (Jane) [1954]', 'DOE (Jane)'), ('Doe, Jane ca.1980-', 'Doe, Jane'), ('Doe, Jane 1936*', 'Doe, Jane'), ('Doe, Jane *1936', 'Doe, Jane'),
                      ('Doe, Jane C.,    1940-    1546    author', 'Doe, Jane C., author'), ('Doe, Jane,    1947 July 6-    100345    aut', 'Doe, Jane, 100345 aut')]:
        assert one(raw) == want, (raw, one(raw))

def test_circa_goes_with_its_year():
    import unicodedata
    for raw, want in [('Jane ca. 1987/88- Doe', 'Jane Doe'), ('Jane ca. um 1544-nach 1619 Doe', 'Jane Doe'), ('Doe, Jané, c.1759-1795', 'Doe, Jané'), ('Doe, Jané, ca.1476-ca.1524', 'Doe, Jané'), ('J. D., 1609-1678.', 'J. D.')]:
        got = one(unicodedata.normalize('NFD', raw))
        assert got == want, (raw, got)

def test_a_term_of_office_keeps_its_years():
    for n in ['Catholic Church. Diocese of Doe. Bishop (1861-1883 : Roe)', 'Great Britain. Sovereign (1837-1901 : Doe)', 'Connecticut. Governor (2019- : Doe)', 'Doe (Diócesis). Obispo (1633-1649: Jane Roe)']:
        assert one(n) == n, (n, one(n))
    assert one('Doe XVI (1754-1793 \x3b roi de France)') == 'Doe XVI (roi de France)'

def test_the_open_year_after_a_name_goes_whatever_follows_it():
    for raw, want in [('Doe, Jane, 1945- Uppsala universitet. Institutionen f\u00f6r freds- och konfliktforskning', 'Doe, Jane, Uppsala universitet. Institutionen f\u00f6r freds- och konfliktforskning'),
                      ('Doe Jane (1991-) (programtervez\u0151 informatikus)', 'Doe Jane (programtervez\u0151 informatikus)'), ('Doe, Jane, 1948-\x3b Roe, Bruce\x3b Oregon State University', 'Doe, Jane\x3b Roe, Bruce\x3b Oregon State University'),
                      ('Connecticut. Governor (2019- : Doe)\x3b Doe, Jane, 1954-', 'Connecticut. Governor (2019- : Doe)\x3b Doe, Jane'), ('Doe, Jane C.,    1947-    Roe Site (11-Ms-1177).    1985.', 'Doe, Jane C., Roe Site (11-Ms-1177). 1985.'),
                      ('Doe, Jane 1926-XXXX', 'Doe, Jane'), ('Doe, Jane L.1965-', 'Doe, Jane L.'), ('\uae40\uba85\uad001968-', '\uae40\uba85\uad00'), ('Jane 1955- Musella', 'Jane Musella'), ('Doe, Jane 2016-', 'Doe, Jane'), ('Doe, Jane 21.08.1941-15.02.2015', 'Doe, Jane'),
                      ('Doe, Jane, 1535 or 6-1604.', 'Doe, Jane.'), ('Doe, Jane, 1869- or 70-1940.', 'Doe, Jane.'), ('Doe, Jane, 1737 or 8-1812 or 13.', 'Doe, Jane.'), ('Doe, Jane, 1809-1879, surveyor.', 'Doe, Jane, surveyor.'),
                      ('Doe, Jane, 1808-1866. Report of the company', 'Doe, Jane. Report of the company'), ('Doe, Jane H., 1828?-1897. Report', 'Doe, Jane H. Report')]:
        assert one(raw) == want, (raw, one(raw))
    for n in ['1933-, Uppsala universitet. Pedagogiska programgruppen', 'J\u00fcdisches Museum Berlin (1999-)', 'Mus\u00e9e Doe (1999-)', 'Academia Rom\u00e2n\u0103 (1990- ). Biblioteca', 'France. Minist\u00e8re de la culture (1997-....). D\u00e9partement des \u00e9tudes',
              'Connecticut. Governor (2004- : Doe)', 'Doe, Mary 2026-pdf', 'Italien 1947 - Deutschland 1949 (Veranstaltung) 2019 Berlin',
              'United States. Treaties, etc. Germany (Federal Republic, 1949- ), Mar. 12, 1955', 'Portugal Tratados, etc. Espa\u00f1a, 1750', 'Artikel, Prosiding Roe IV 2018 - UMI', 'Tagung Roe 21.08.2015-23.08.2015 Berlin']:
        assert one(n) == n, (n, one(n))

def test_a_body_or_a_ruling_keeps_its_years():
    for n in ['Canada. Mines Branch (1950- )', 'Great Britain. Parliament, 1640-1660.', 'Republican Party (N.Y. : 1792-1828)', 'Iowa. Governor, 1968- (Doe)', 'Great Britain. Treaties, etc., 1910-1936 (George V)',
              'Decision of the Supreme Court 13 May 2013 \u2013 Case No. 11-796', '\u00c9glise catholique. Dioc\u00e8se de Montr\u00e9al. Vicaire g\u00e9n\u00e9ral (1840- 1872 : Doe)', 'Roe Archives Centre (1953-)', 'Third Roe Foundation, 2006-']:
        assert one(n) == n, (n, one(n))
    for raw, want in [('Doe, Jane, 1881-1960. Treaties and agreements', 'Doe, Jane. Treaties and agreements'), ('Doe, Jane (Jane Board), 1950-', 'Doe, Jane (Jane Board)'), ('Doe, Jane, 1880-1950. Report to the board', 'Doe, Jane. Report to the board'),
                      ('Bureau, Jane (1952-....). Auteur du texte', 'Bureau, Jane. Auteur du texte'), ('Opera adaptation of (work): Doe, Jane, 1803-1870. Roe', 'Opera adaptation of (work): Doe, Jane. Roe')]:
        assert one(raw) == want, (raw, one(raw))


def test_a_letter_straight_after_the_hyphen():
    for raw, want in [('Doe, Jane, 1968-Roe, Richard', 'Doe, Jane, Roe, Richard'), ('Doe, Jane, 1968-Roe, Richard, 1970-', 'Doe, Jane, Roe, Richard'), ('Doe, Jane, 1868-l945.', 'Doe, Jane'),
                      ('Doe, Jane A. (Jane Anne), 1868-l945', 'Doe, Jane A. (Jane Anne)'), ('Doe, Jane Ann , 1941-et al', 'Doe, Jane Ann, et al'), ('Doe, Jane, 1848-joint author.', 'Doe, Jane, joint author.')]:
        assert undated([raw], [None]) == [want], raw
    for n in ['Roe Summer School 1998-Doe', 'BVerfG, 1998-BvR', 'janedoe1998-web', 'University of Roe, Library 1968-Annex']:
        assert undated([n], [None]) == [n], n


def test_a_brazilian_tax_number_goes():
    for raw, want in [('JANE ANN DOE 123.456.789-00', 'JANE ANN DOE'), ('JANE ANN DOE123.456.789-00', 'JANE ANN DOE'), ('123.456.789-00 Jane Doe', 'Jane Doe'), ('Doe, Jane (CPF: 123.456.789-00)', 'Doe, Jane'),
                      ('JANE ANN DOE 123.456.789-00 12/03/1991', 'JANE ANN DOE')]:
        assert one(raw) == want, (raw, one(raw))
    for n in ['123.456.789-00', 'Jane Doe 12.345.678/0001-90', 'Roe Collaboration 1123.456.789-001']:   # alone: CreateWorkAuthorships drops the line
        assert one(n) == n, (n, one(n))
    gate = FILTER
    assert sum(c.count(gate) for c in WORKS) == 2 and sum(c.count(gate) for c in AUTHORS) == 4


def test_a_student_staff_or_national_number_goes():
    for raw, want in [('Jane Doe, NIM.: 12345678901', 'Jane Doe'), ('Jane Doe, NIM. 1234 5678', 'Jane Doe'), ('ROE, NIM, 12345678', 'ROE'), ('Jane Doe, NIM123456789', 'Jane Doe'), ('Dra.Jane Doe, M.Si., NIDN. 0123456789', 'Dra.Jane Doe, M.Si.'),
                      ('JANE DOE , 1234567890', 'JANE DOE'), ('1234567890, JANE DOE', 'JANE DOE'), ('NIM.: 12345678901 Jane Doe', 'Jane Doe'), ('Jane Doe, 123456789 N', 'Jane Doe'), ('Jane Doe, 123456789/M', 'Jane Doe'), ('Doe, Jane (12345678)', 'Doe, Jane'), ('Jane Doe (1968-) (12345678)', 'Jane Doe'),
                      ('Doe, Jane\x3b-DOEJ900101MDFRRN09', 'Doe, Jane'), ('JANE DOE DOEJNA90A41F205X', 'JANE DOE'), ('Jane Doe (123-45-6789)', 'Jane Doe'), ('123-45-6789, Jane Doe', 'Jane Doe')]:
        assert one(raw) == want, (raw, one(raw))
    for n in ['NIM. 12345678', '12345678901', 'Doe, Jane\x3b 123456', 'user12345678', '1234567890-lab', 'jane-k-123456789', 'Universitas Roe 12345678', 'Jane Doe (Scopus ID 12345678901)', 'http://x.org/12345678',
              'Doe, Jane 0000-0002-1825-0097', 'Doe, Jane (gnd: 123456789)', 'Nim Doe']:   # lines without a name, accounts, bodies, ORCID and library numbers
        assert one(n) == n, (n, one(n))


def test_the_filter_lets_every_number_through():
    """It asked for four digits in a row, so an Italian fiscal code and grouped student numbers never reached the rule."""
    for raw, want in [('JANE DOE DOEJNA90A41F205X', 'JANE DOE'), ('Jane Doe, NIM. 12 345 678', 'Jane Doe'), ('Jane Doe, NIM.: 12.345.678', 'Jane Doe'), ('NIM. 12 345 678 Jane Doe', 'Jane Doe'), ('J. Doe, NIM.: 12 3 456', 'J. Doe'),
                      ('JANE DOE 123.456.789-00', 'JANE DOE'), ('Jane Doe (123-45-6789)', 'Jane Doe')]:
        assert re.search(FILTER, raw) and one(raw) == want, (raw, one(raw))


def test_a_stray_comma_at_the_end():
    for raw, want in [('Doe, Jane, 1968,', 'Doe, Jane'), ('Doe, Jane Ann, tr. d 1868,', 'Doe, Jane Ann, tr.'), ('Doe, J. Roe, -1868,', 'Doe, J. Roe')]:
        assert one(raw) == want, (raw, one(raw))
    for n in ['Doe, Jane,', 'Doe, Jane, , editor, 1968']:   # no year, no change; a college's class year is not a birth
        assert one(n) == n, (n, one(n))


def test_where_it_runs():
    assert not [c for c in AUTHORS if 'FUNCTION openalex.authors.undated_names' in c]   # one definition, in Prep
    at = {k: next(i for i, c in enumerate(AUTHORS) if k in c) for k in (
        'TABLE openalex.authors.author_undated_names AS', 'CREATE OR REPLACE TABLE openalex.authors.openalex_authors\nCLUSTER',
        'TABLE openalex.authors.authors_for_matching\n')}
    assert list(at.values()) == sorted(at.values())
    main, match = AUTHORS[list(at.values())[1]], AUTHORS[list(at.values())[2]]
    assert main.index('undated_agg AS (') < main.index('served_agg AS (') and 'FROM undated_agg m' in main   # undated, then hidden (#1107)
    assert 'ARRAY_UNION(un.names_before' in match and match.count('un.full_name_before, oa.full_name') == 2   # matching reads the names as printed
    assert sum('openalex.authors.undated_names(' in c for c in WORKS) == 2   # the byline map and the fallback names


if __name__ == '__main__':
    for name, test in list(globals().items()):
        if name.startswith('test_'):
            test()
    print('ok')
