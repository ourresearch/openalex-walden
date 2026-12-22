"""Emerald prelims filed under another work no longer open it (oxjob #1152).

`_prelims_of_another_work` in notebooks/ingest/PDF.py is the SQL that stops a PDF row from attesting OA when its URL is
Emerald's old Insight link to a book's prelims (front matter) and the row is filed under a different DOI (the book) or
under no DOI (a library catalogue record). A row filed under the prelims DOI itself is that work's whole file and stays
open, and so does a row whose file states a licence (an open access book's copyright page). The SQL text is read from PDF.py, and its two tests (a LIKE pattern, a substring of the URL) are re-run here in
Python on real rows of 22 Dec 2026, so the notebook and these checks can't drift apart. No warehouse, no network.
The same cases ran on a Databricks SQL warehouse on 22 Dec 2026 with the same answers.

    python3 notebooks/ingest/tests/test_pdf_emerald_prelims.py     # or: pytest -q this file
"""
import ast
import os
import re

HERE = os.path.dirname(__file__)
PDF_PY = os.path.join(HERE, "..", "PDF.py")


def notebook():
    return open(PDF_PY, encoding="utf-8").read()


def rule_sql():
    for node in ast.parse(notebook()).body:
        if isinstance(node, ast.FunctionDef) and node.name == "_prelims_of_another_work":
            return ast.literal_eval(node.body[-1].value.args[0])
    raise AssertionError("_prelims_of_another_work is missing from PDF.py")


def like_regex(pattern):
    """A SQL LIKE pattern as a Python regex (% any run, _ one character)."""
    return "^" + "".join(".*" if c == "%" else "." if c == "_" else re.escape(c) for c in pattern) + "$"


def guarded(native_id, ids, license=None):
    """The rule, evaluated the way Spark SQL evaluates rule_sql() (coalesce(..., false) on NULLs)."""
    sql = rule_sql()
    assert "nullif(trim(license), '') IS NULL" in sql
    like = re.search(r"lower\(native_id\) LIKE '([^']*)'", sql).group(1)
    own = re.search(r"contains\(lower\(native_id\), concat\('([^']*)', lower\(x\.id\), '([^']*)'\)\)", sql)
    if native_id is None:
        return False
    url = native_id.lower()
    if not re.match(like_regex(like), url, re.S):
        return False
    if license is not None and license.strip():
        return False
    dois = [i["id"] for i in (ids or []) if i["namespace"] == "doi" and i["id"] is not None]
    return not any(own.group(1) + d.lower() + own.group(2) in url for d in dois)


OLD = "https://www.emerald.com/insight/content/doi/{}/full/pdf?title={}"


def doi(x):
    return {"id": x, "namespace": "doi", "relationship": "None"}


def pmh(x):
    return {"id": x, "namespace": "pmh", "relationship": "None"}


def test_sql_shape():
    sql = rule_sql()
    assert "emerald.com/insight/content/doi/%/full/pdf?title=prelims" in sql
    assert sql.startswith("coalesce(") and sql.endswith(", false)")


def test_wired_into_pdf_combined_is_oa():
    text = notebook()
    m = re.search(r"\.withColumn\(\s*\"is_oa\",\s*(.*?)\s*,\s*\)", text, re.S)
    assert m and "~_prelims_of_another_work()" in m.group(1), "pdf_combined's is_oa no longer reads the rule"


def test_prelims_filed_under_the_book_do_not_attest_oa():
    # ZD 30158: W2591246646, The School to Prison Pipeline (10.1108/s2051-231720174); Crossref: Prelims, pp. i-xi
    assert guarded(OLD.format("10.1108/S2051-231720160000004001", "prelims"), [doi("10.1108/s2051-231720174")])
    assert guarded(OLD.format("10.1108/978-1-78743-799-920181002", "prelims"), [doi("10.1108/9781787437999")])


def test_prelims_on_a_catalogue_record_do_not_attest_oa():
    assert guarded(OLD.format("10.1108/978-1-78714-567-220171002", "prelims"), [pmh("oai:aleph.bib-bvb.de:BVB01-034111850")])
    assert guarded(OLD.format("10.1108/978-1-78714-567-220171002", "prelims"), None)


def test_the_prelims_work_itself_stays_open():
    # filed under its own DOI, any case
    assert not guarded(OLD.format("10.1108/S2051-231720160000004001", "prelims"), [doi("10.1108/S2051-231720160000004001")])
    assert not guarded(OLD.format("10.1108/S2051-231720160000004001", "prelims"), [doi("10.1108/s2051-231720160000004001")])


def test_a_licensed_prelims_stays_open():
    # the copyright page of an open access book states its licence: the book is open on that statement
    assert not guarded(OLD.format("10.1108/978-1-80117-127-420221016", "prelims"), [doi("10.1108/9781801171274")], "cc-by")
    assert not guarded(OLD.format("10.1108/978-1-80382-283-920231023", "prelims"), [doi("10.1108/9781803822839")], "other-oa")
    assert guarded(OLD.format("10.1108/978-1-78743-799-920181002", "prelims"), [doi("10.1108/9781787437999")], " ")


def test_other_files_are_untouched():
    assert not guarded(OLD.format("10.1108/S2051-231720160000004002", "chapter-1"), [doi("10.1108/s2051-231720174")])
    assert not guarded("https://www.emerald.com/books/edited-volume/1234/chapter-pdf/5678/978-1-83608-482-220251017en.pdf",
                       [doi("10.1108/978-1-83608-482-2")])
    assert not guarded(None, [doi("10.1108/x")])


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print("ok", name)
