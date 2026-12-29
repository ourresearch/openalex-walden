"""oxjob #1965: an OJS record's title is the one that reads as the language the record declares.
Every case is a live record read 23 Dec 2026, unless it says otherwise."""
import re

import pytest

from openalex.dlt.title_language import OJS_ID_PATTERN, declared_title, language_code

EN, ES = "End of unnecessary waiting: hemoglobin stabilizes in 60 minutes", "Fin de la espera innecesaria: la hemoglobina se estabiliza en 60 minutos"
URP = ["Articulations between complex thinking and postmodern thought",
       "Articulaciones entre el pensamiento complejo y el pensamiento posmoderno"]
AR = ["الضمانات الأساسية لحماية اللاجئ", "Basic Guarantees for the Protection of Refugees"]
TR = ["Effects of education on the health of older adults", "Eğitimin yaşlı yetişkinlerin sağlığı üzerindeki etkileri"]


@pytest.mark.parametrize("titles, declared, expected", [
    (URP, ["spa"], URP[1]),  # oai:revistas.urp.edu.pe:article/4342: a Spanish article, its English translation listed first
    (URP, ["eng"], URP[0]),
    (AR, ["ar"], AR[0]),  # oai:journals.imist.ma:article/17494: Arabic first and declared
    ([EN, ES], ["spa", "eng"], ES),  # oai:revmultimed.sld.cu:article/3290: a Spanish and an English file; Spanish is named first
    ([EN, ES], ["tha", "spa"], ES),  # a declared language no title reads as is passed over (made up)
    (TR, ["eng"], TR[0]),  # as ZD 29481 (RESP): a Turkish article whose record says eng keeps English (titles made up)
    (TR, ["tur"], TR[1]),
    (["When heritage is a marvel", "Cuando el patrimonio es un prodigio"], ["es", "en"], "Cuando el patrimonio es un prodigio"),
    # markup is no language: the title comes back as it is stored
    (["Growth of <i>Escherichia coli</i> in raw milk", "Crecimiento de <i>Escherichia coli</i> en leche cruda"], ["spa"],
     "Crecimiento de <i>Escherichia coli</i> en leche cruda"),
    # prose between < and > is no tag (Gemini's review; made up)
    (["Risk of BMI < 18.5: a cohort study of patients with BMI > 30", "Riesgo de IMC < 18.5: estudio de cohorte de pacientes con IMC > 30"],
     ["spa"], "Riesgo de IMC < 18.5: estudio de cohorte de pacientes con IMC > 30"),
    # two titles in one language: the first stays
    (["The colour of the sea in northern winters", "The color of the sea in northern winters, and other long essays on the ocean"], ["eng"],
     "The colour of the sea in northern winters"),
    # a declared language the model does not know (Tibetan): no guess, whatever is declared next
    ([EN, ES], ["bod", "spa"], None),
    # a title with no letters is in no language
    (["Introducción a la biología molecular", "12345"], ["nor"], None),
    # an unusable title is no candidate (repo_filters._usable_title), and one usable title is no choice
    (["-", EN, ES], ["spa"], ES),
    (["-", ES], ["spa"], None),
    ([None, ES], ["spa"], None),
    # nothing to go by: the caller's own rule (the first usable title) stands
    ([EN, ES], ["tha"], None),
    ([EN, ES], ["xyz"], None),
    ([EN, ES], [None], None),
    ([EN, ES], [""], None),
    ([EN, ES], None, None),
    (None, ["spa"], None),
])
def test_declared_title(titles, declared, expected):
    assert declared_title(titles, declared) == expected


def test_language_code():
    for same in (("spa", "es-ES", "es_ES", "es", "SPA "), ("ces", "cze", "cs-CZ"), ("nor", "nb-NO", "nn", "no"), ("ell", "gre", "el"),
                 ("ron", "rum", "ro-RO"), ("fas", "per", "fa-IR"), ("srp", "sr@latin", "sr-RS@cyrillic"), ("ind", "id-ID", "in"),
                 ("kir", "kyr", "ky"), ("zho", "chi", "zh-Hans"), ("eus", "baq", "eu-ES"), ("tgl", "fil", "tl")):
        assert len({language_code(c) for c in same}) == 1, same
    assert language_code("ast") == "ast"  # no two-letter code: its own
    assert [language_code(c) for c in (None, "", "und", "mul", "zxx", "English", "En français", "No disponible", "No. 1", "1")] == [None] * 10


def test_ojs_ids_only():
    ojs = lambda i: bool(re.search(OJS_ID_PATTERN, i))
    assert ojs("oai:revistas.urp.edu.pe:article/4342") and ojs("oai:ojs.pkp.sfu.ca:article/7535")
    assert not any(map(ojs, ("oai:muse.jhu.edu:/article/1000001", "oai:doaj.org/article:02127f7cf0e446309f4378bd6e3b30a3", "oai:HAL:hal-01327122v1")))
