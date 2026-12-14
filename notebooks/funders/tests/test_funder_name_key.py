"""The one normal form of a written funder name (notebooks/funders/resolver/funder_name_key.py, oxjob #2373)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'resolver'))
from funder_name_key import funder_leaf_key, funder_name_key as key, funder_printed_name  # noqa: E402


def test_escaped_names_are_one_key():
    want = 'austrian science fund fwf'
    for name in ('Austrian Science Fund (FWF)', 'Austrian Science Fund &#x28;FWF&#x29;', 'Austrian Science Fund &amp;#x28;FWF&amp;#x29;',
                 'AUSTRIAN SCIENCE FUND (FWF)', ' The Austrian Science Fund - FWF '):
        assert key(name) == want, name


def test_ampersand_apostrophe_and_initials():
    assert key('National Key R&amp;D Program of China') == key('National Key R&D Program of China') == 'national key r and d program of china'
    assert key('Ministry of Education of the People&apos;s Republic of China') == key("Ministry of Education of the People’s Republic of China")
    assert key('U.S. Department of Energy') == key('US Department of Energy') == key('U. S. Department of Energy')
    assert key('N.I.H.') == 'nih'


def test_accents_width_and_markup():
    assert key('Fundação de Amparo à Pesquisa') == 'fundacao de amparo a pesquisa'
    assert key('Else Kr&amp;#x00F6;ner-Fresenius-Stiftung') == key('Else Kröner-Fresenius-Stiftung') == 'else kroner fresenius stiftung'
    assert key('ＮＳＦＣ') == 'nsfc' and key('Deutsche Forschungsgemeinschaft <i>(DFG)</i>') == 'deutsche forschungsgemeinschaft dfg'
    assert key('Narodowe Centrum Nauki') == 'narodowe centrum nauki' and key('Łódź') == 'lodz' and key('Straße') == 'strasse'
    assert key('国家自然科学基金') == '国家自然科学基金'                       # other scripts are kept as they are


def test_empty_and_none():
    assert key(None) is None and key('') == '' and key(' the ') == ''


def test_leaf_of_a_piped_name():
    assert funder_leaf_key('HHS | NIH | National Cancer Institute') == 'national cancer institute'
    assert funder_leaf_key('NWO ∣ Exacte en Natuurwetenschappen') == 'exacte en natuurwetenschappen'
    assert funder_leaf_key('National Cancer Institute') is None and funder_leaf_key('NIH |') is None and funder_leaf_key(None) is None


# Printed names from the Crossref and DataCite deposits staged on 9 Dec 2026 (registry-identity q17): the registry DOI leaves,
# the words stay, and a name with no registry DOI is untouched.
PRINTED = {
    'MCIN/AEI/10.13039/501100011033': 'MCIN/AEI',
    'MCIN/AEI/10.13039/501100011033/': 'MCIN/AEI',
    'MCIN/AEI//10.13039/501100011033': 'MCIN/AEI',
    'MCIN/AEI/ 10.13039/501100011033': 'MCIN/AEI',
    'MICIU/AEI /10.13039/501100011033': 'MICIU/AEI',
    'MCIN/AEI/10.13039/ 501100011033': 'MCIN/AEI',
    'MCIN/AEI/10.13039/501100011033.': 'MCIN/AEI',
    'MCIN/AEI/10.13039/50110001103': 'MCIN/AEI',
    'MCIN/AEI/10.13039/501100011033/FEDER': 'MCIN/AEI FEDER',
    "MCIN/AEI/10.13039/501100011033 y por FEDER 'Una manera de hacer Europa, UE'.": "MCIN/AEI y por FEDER 'Una manera de hacer Europa, UE'",
    'MICIU\\/AEI\\/10.13039\\/501100011033': 'MICIU\\/AEI',
    'MCIN&#x5c;&#x2f;AEI&#x5c;&#x2f;10.13039&#x5c;&#x2f;501100011033&#x5c;&#x2f; FEDER, UE': 'MCIN\\/AEI FEDER, UE',
    'Agencia Estatal de Investigación (Funder ID 10.13039/501100011033)': 'Agencia Estatal de Investigación',
    'Agencia Estatal de Investigación (AEI/10.13039/501100011033) (Spain)': 'Agencia Estatal de Investigación (AEI) (Spain)',
    'Spanish Ministry of Science, Innovation and Universities (MCIN/AEI/10.13039/501100011033/) FEDER EU':
        'Spanish Ministry of Science, Innovation and Universities (MCIN/AEI) FEDER EU',
    'State Research Agency (AEI) – 10.13039/501100011033': 'State Research Agency (AEI)',
    'Spanish Government 10.13039/501100011033 jointly with the European Regional Development Fund (EU)':
        'Spanish Government jointly with the European Regional Development Fund (EU)',
    'research grant PID2019-106802GB-I00/AEI/10.13039/501100011033 (AEI/FEDER, UE)': 'research grant PID2019-106802GB-I00/AEI (AEI/FEDER, UE)',
    'U.S. National Science Foundation: Graduate Research Fellowship to B. E. Sherman (Funder ID 10.13039/100000001)':
        'U.S. National Science Foundation: Graduate Research Fellowship to B. E. Sherman',
    'https://doi.org/10.13039/100000001': '',
    '10.13039/501100000780': '',
    # no registry DOI: exactly as printed
    'Austrian Science Fund (FWF).': 'Austrian Science Fund (FWF).',
    'JSPS KAKENHI 23K13039': 'JSPS KAKENHI 23K13039',
    'Fonds de recherche du Québec &amp; FRQNT': 'Fonds de recherche du Québec &amp; FRQNT',
    'Wellcome Trust 10.13039 Centre': 'Wellcome Trust 10.13039 Centre',
}


# Forms the outside reviews of 9 Dec named (Gemini 4 Neon, GPT-6 Astra). None is in the 677 staged mentions of 9 Dec (q24), all
# are plausible in deposits: every one is cut, and an id glued to a digit or a dot before it is not one.
FORMS = {
    'https:\\/\\/doi.org\\/10.13039\\/501100011033': '',
    'NSF doi.org/10.13039/100000001': 'NSF',
    'NSF https://www.doi.org/10.13039/100000001': 'NSF',
    'NSF http://id.crossref.org/fundingdata/funder/10.13039/100000001': 'NSF',
    'AEI 10.13039%2F501100011033': 'AEI',
    'AEI https://doi.org/10.13039%2F501100011033': 'AEI',
    'NSF (Crossref Funder ID: 10.13039/100000001)': 'NSF',
    'NSF (FunderID: 10.13039/100000001)': 'NSF',
    'NSF (Funder Registry ID: 10.13039/100000001)': 'NSF',
    'NSF (DOI 10.13039/100000001)': 'NSF',
    'AEI [10.13039/501100011033]': 'AEI',
    'MCIN/AEI//10.13039/501100011033/FEDER': 'MCIN/AEI FEDER',
    'NSF https://doi.org/10.13039/100000001?source=crossref': 'NSF',
    'A110.13039/123456 Fund': 'A110.13039/123456 Fund',
    'Grant 2.10.13039/501100011033': 'Grant 2.10.13039/501100011033',
    'Fund 10.13039/1234': 'Fund 10.13039/1234',
}


def test_printed_name_cuts_every_form_the_reviews_named():
    for printed, want in FORMS.items():
        assert funder_printed_name(printed) == want, printed


def test_printed_name_drops_the_registry_doi():
    for printed, want in PRINTED.items():
        assert funder_printed_name(printed) == want, printed
    assert funder_printed_name(None) is None
    assert key(funder_printed_name('MCIN/AEI/10.13039/501100011033')) == key('MCIN/AEI') == 'mcin aei'

