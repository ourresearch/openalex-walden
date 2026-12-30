"""oxjob #1773: EPFL Infoscience copies open on EPFL's own per-record label (OAI set 'fulltext-public').

No Spark here: Python's own parser reads the rule's SQL expression out of Repo.py (ast, so the string is exactly what
F.expr receives), and the checks below hold its regex, its set and type tests, and its place in is_oa: after the
restricted / embargoed branches, before the licence rule, returning True. The rule itself was run on the warehouse on
16 Dec 2026 against EPFL's records in repo_items (endpoint 7760ae59248d04d82fd): 56,168 records open, 2,647 public master
theses, lectures and books held back; on oxjob #1165's 30 Nov sample of 80, 32/32 closed records stay closed and 24/24
records it opens serve a free PDF (none of the 6 open records whose file is an image or slides).
"""
import ast
import re
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "Repo.py").read_text()


def _expr():
    for node in ast.walk(ast.parse(SRC)):
        if isinstance(node, ast.Assign) and any(getattr(t, "id", None) == "INFOSCIENCE_PUBLIC_FILE_EXPR" for t in node.targets):
            return node.value.value
    raise AssertionError("INFOSCIENCE_PUBLIC_FILE_EXPR not found")


def test_expression_reads_the_raw_id_the_set_and_the_type():
    e = _expr()
    assert "lower(oai_identifier) RLIKE '^oai:infoscience[.](epfl[.]ch|tind[.]io):'" in e
    assert "array_contains(coalesce(set_spec, CAST(array() AS ARRAY<STRING>)), 'fulltext-public')" in e
    assert "AND NOT arrays_overlap(" in e and "array('master thesis', 'lecture', 'book')" in e
    assert "\\" not in e  # no escaping for Spark's string-literal setting to read differently


def test_regex_matches_both_hosts_only():
    pattern = re.search(r"RLIKE '([^']*)'", _expr()).group(1)  # no backslash: Spark's literal is the Java regex
    assert re.match(pattern, "oai:infoscience.epfl.ch:20.500.14299/269825")
    assert re.match(pattern, "oai:infoscience.tind.io:128006")
    assert not re.match(pattern, "oai:infoscienceXepfl.ch:1")
    assert not re.match(pattern, "oai:infoscience.epflXch:1")
    assert not re.match(pattern, "oai:zenodo.org:1")


def test_applied_once_after_the_closed_branches_and_before_the_licence_rule():
    use = 'F.expr(INFOSCIENCE_PUBLIC_FILE_EXPR),\n            F.lit(True)'
    assert SRC.count("F.expr(INFOSCIENCE_PUBLIC_FILE_EXPR)") == 1 and SRC.count(use) == 1
    at = SRC.index(use)
    assert SRC.index('F.col("oai_identifier").startswith("oai:zenodo.org:")') < at
    assert SRC.index('isin("embargoed", "restricted access")') < at
    assert at < SRC.index('F.lower(F.col("_license_prior")).startswith("cc")')


# 22 Dec 2026 (oxjob #1773 flag-off step f): a record whose listed files (dc:relation .../record/N/files/<name>) are all
# images does not open on the set, unless it is a poster or a still image. On the warehouse, the expression as written here
# (read with ast, run over the 154,477 EPFL records of 21 Dec in repo_items): 56,285 open without this block, 56,041 with it,
# 244 held, 0 newly open; e.g. record 190086 (W3023279060, a chapter) lists only Cover.JPG.
IMAGE_RE = r"[.](jpe?g|png|gif|tiff?|bmp|webp|svg)([?#].*)?$"
FILES_RE = r"/record/[^/]+/files/"


def _images_only_block():
    e = _expr()
    return e[e.index("AND NOT (\n      size("):]


def test_images_only_block_reads_dc_relation_files_and_spares_posters():
    b = _images_only_block()
    assert "`ns0:metadata`.`ns1:dc`.`dc:relation`" in b
    assert f"RLIKE '{FILES_RE}'" in b and f"RLIKE '{IMAGE_RE}'" in b
    assert "size(filter(" in b and ") > 0" in b  # a record that lists no file is not held (forall of nothing is true)
    assert "array('conference poster', 'still image')" in b
    assert b.rstrip().endswith("array('conference poster', 'still image')))")


def _held(files, types):
    """The block's logic in Python, on the same regexes (Spark RLIKE = Java find; these patterns read the same in re)."""
    listed = [f for f in files if re.search(FILES_RE, f.lower())]
    return (len(listed) > 0 and all(re.search(IMAGE_RE, f.lower()) for f in listed)
            and not {t.strip().lower() for t in types} & {"conference poster", "still image"})


def test_images_only_cases():
    rec = "https://infoscience.epfl.ch/record/190086/files/"
    assert _held([rec + "Cover.JPG"], ["book part or chapter"])
    assert _held([rec + "a.png", rec + "b.gif", "https://doi.org/10.1/x"], ["research article"])
    assert not _held([rec + "Cover.jpg", rec + "chapter.pdf"], ["book part or chapter"])
    assert not _held([rec + "poster.jpg"], ["Conference Poster"])
    assert not _held([rec + "photo.tif"], ["still image"])
    assert not _held([], ["research article"])
    assert not _held(["https://doi.org/10.1/x.png"], ["research article"])  # not one of the record's files
    assert not _held([rec + "paper.ps"], ["research article"])
    assert not _held([rec + "jpg_notes.pdf"], ["other"])
