"""Tests for the licence a PDF states for itself (oxjob #3362). The texts are cut from GROBID output of real papers."""

from openalex.dlt.pdf_license import pdf_license


def tei(*paragraphs, refs=(), figures=()):
    body = "".join(f"<p><s>{p}</s></p>" for p in paragraphs)
    figs = "".join(f"<figure><figDesc>{f}</figDesc></figure>" for f in figures)
    bibl = "".join(f"<biblStruct><note>{r}</note></biblStruct>" for r in refs)
    return f"<TEI><teiHeader/><text><body>{body}{figs}</body><back><listBibl>{bibl}</listBibl></back></text></TEI>"


def test_own_statement_names_the_licence():
    cases = [
        ("This is an open access article under the CC BY license (http://creativecommons.org/licenses/by/4.0/).", "cc-by"),
        ("This article is distributed under the terms of the Creative Commons Attribution-NonCommercial-NoDerivatives 4.0 "
         "International License.", "cc-by-nc-nd"),
        ("© 2024 The Authors. Published by Elsevier B.V. This is an open access article under the CC BY-NC-SA license.", "cc-by-nc-sa"),
        ("Este artículo está publicado bajo una licencia Creative Commons Atribución 4.0 Internacional.", "cc-by"),
        ("© 2026 by A. Soloviov is licensed under CC BY 4.0", "cc-by"),
    ]
    for text, want in cases:
        assert pdf_license(tei("Patients were enrolled in 2019.", text)) == want, text


def test_own_statement_without_a_named_licence():
    assert pdf_license(tei("This is an open access article distributed without restriction.")) == "other-oa"
    assert pdf_license(tei("This article is a U.S. Government work and is in the public domain in the USA.")) == "public-domain"


def test_letters_that_only_look_like_a_licence():
    for text in ("Patients were sent to the PFCC by the breast specialist.", "EGF promotes HNSCC by inducing EMT.",
                 "Phosphorylation of ACC by AMP kinase was measured.", "Open access gastroscopy was offered to all.",
                 "Values and beliefs entered the public domain in 1998."):
        assert pdf_license(tei(text)) is None, text


def test_licence_of_something_else():
    for text in ("The data set is available under a CC BY 4.0 license.",
                 "The resulting hr500k corpus was published under CC BY-SA 4.0 (Ljubešić et al., 2018b).",
                 "Authors may publish your article under a CC BY license supporting you in complying with your funder."):
        assert pdf_license(tei(text)) is None, text
    assert pdf_license(tei("Results.", figures=["Cover image. Credit: Wellcome Collection. CC BY."])) is None
    assert pdf_license(tei("Results.", refs=["World Bank. World Development Report 2019. Licence: CC BY 3.0 IGO."])) is None


def test_repository_copies():
    cover = "This article is brought to you for free and open access by the College of Law at Digital Commons."
    assert pdf_license(tei(cover), "10.1234/abc") == "other-oa"
    assert pdf_license(tei(cover)) is None  # the repository's cover line, not the paper's
    statement = "This is an open access article under the CC BY license (http://creativecommons.org/licenses/by/4.0/)."
    thesis = tei(statement, "Patients were enrolled in 2019. " * 8000)
    assert pdf_license(thesis) is None  # a thesis reprints articles with their licence lines
    assert pdf_license(thesis, "10.1234/abc") == "cc-by"


def test_another_papers_statement():
    mdpi = "© 2020 by the authors. Licensee MDPI, Basel, Switzerland. This article is an open access article distributed under the terms of the Creative Commons Attribution (CC BY) license."
    assert pdf_license(tei(mdpi), "10.3390/ijms21010001") == "cc-by"
    assert pdf_license(tei(mdpi), "10.1016/b978-1-4377-1604-7.00307-9") is None
    assert pdf_license(tei("The name of the license (e.g., CC BY 4.0) should be included for each asset.")) is None


def test_two_licences_never_add_up_to_a_third():
    text = "This article is licensed under CC BY-NC. Figures are licensed under CC BY-SA."
    assert pdf_license(tei(text), "10.1234/abc") != "cc-by-nc-sa"
    assert pdf_license(tei("This article: https://creativecommons.org/licenses/by-n345667c-nd/4.0"), "10.1234/abc") != "cc-by"


def test_nothing_to_read():
    assert pdf_license(None) is None
    assert pdf_license("") is None
    assert pdf_license(tei("Patients were enrolled in 2019.")) is None
