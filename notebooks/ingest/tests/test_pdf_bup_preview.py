"""Bristol University Press preview PDFs no longer open a work (oxjob #3883).

`_front_matter_url` in notebooks/ingest/PDF.py is the SQL that stops a PDF row from attesting OA (and from being
extracted) when its URL is a file that is not the work: Springer's bfm: front matter, Taylor & Francis's googlepdf book
preview and, since 22 Dec 2026, Bristol University Press's /previewpdf/ link, which serves the first two pages of an
article or chapter. The LIKE patterns are read from PDF.py and re-run here in Python on real URLs, so the notebook and
these checks can't drift apart. No warehouse, no network.

    python3 notebooks/ingest/tests/test_pdf_bup_preview.py     # or: pytest -q this file
"""
import ast
import os
import re

HERE = os.path.dirname(__file__)
PDF_PY = os.path.join(HERE, "..", "PDF.py")


def notebook():
    return open(PDF_PY, encoding="utf-8").read()


def patterns():
    for node in ast.parse(notebook()).body:
        if isinstance(node, ast.FunctionDef) and node.name == "_front_matter_url":
            src = ast.get_source_segment(notebook(), node)
            return re.findall(r"LIKE '([^']*)'", src)
    raise AssertionError("_front_matter_url is missing from PDF.py")


def like_regex(pattern):
    """A SQL LIKE pattern as a Python regex (% any run, _ one character)."""
    return "^" + "".join(".*" if c == "%" else "." if c == "_" else re.escape(c) for c in pattern) + "$"


def front_matter(url):
    """The rule, evaluated the way Spark SQL evaluates it on lower(column)."""
    if url is None:
        return False
    return any(re.match(like_regex(p), url.lower(), re.S) for p in patterns())


def test_wired_into_pdf_combined_and_extraction():
    text = notebook()
    assert '~_front_matter_url("native_id")' in text, "pdf_combined's is_oa no longer reads the rule"
    assert '~_front_matter_url("url")' in text, "grobid_raw no longer skips extraction of such files"


def test_bup_preview_files_do_not_attest_oa():
    # ZD 30796: W7169771169, 10.1332/23986808Y2026D000000142, pages 1-2 of a 24-page article
    assert front_matter("https://bristoluniversitypressdigital.com/previewpdf/view/journals/jgbv/aop/"
                        "article-10.1332-23986808Y2026D000000142/article-10.1332-23986808Y2026D000000142.xml")
    # a book chapter's preview (Policy Press eBooks)
    assert front_matter("https://bristoluniversitypressdigital.com/previewpdf/book/9781447366584/ch002.xml")


def test_bup_full_files_still_attest_oa():
    # the whole article or chapter, as an open one serves it
    assert not front_matter("https://bristoluniversitypressdigital.com/downloadpdf/journals/jgbv/aop/"
                            "article-10.1332-23986808Y2026D000000142/article-10.1332-23986808Y2026D000000142.pdf")
    assert not front_matter("https://bristoluniversitypressdigital.com/downloadpdf/edcollchap/book/9781447339151/ch002.pdf")
    assert not front_matter("https://bristoluniversitypressdigital.com/view/journals/jgbv/aop/"
                            "article-10.1332-23986808Y2026D000000142/article-10.1332-23986808Y2026D000000142.xml")


def test_other_pubfactory_previews_untouched():
    # Elgar's /previewpdf/ link sometimes serves a whole free chapter: left to its own check
    assert not front_matter("https://www.elgaronline.com/previewpdf/book/9781800377059/book-part-9781800377059-6.xml")
    assert not front_matter("https://brill.com/previewpdf/journals/rjt/1/1/article-p1_1.xml")


def test_earlier_shapes_unchanged():
    assert front_matter("https://link.springer.com/content/pdf/bfm:978-3-319-33419-6/1")
    assert front_matter("https://api.taylorfrancis.com/content/books/mono/download?identifierName=doi"
                        "&identifierValue=10.4324/9780429428173&type=googlepdf")
    assert not front_matter("https://link.springer.com/content/pdf/10.1007/978-3-319-33419-6_11.pdf")
    assert not front_matter(None)


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print("ok", name)
