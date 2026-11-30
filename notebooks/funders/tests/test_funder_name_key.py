"""The one normal form of a written funder name (notebooks/funders/resolver/funder_name_key.py, oxjob #2373)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'resolver'))
from funder_name_key import funder_leaf_key, funder_name_key as key  # noqa: E402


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
