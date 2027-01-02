"""oxjob #2198: Work_Related_Works drops related ids by the type Works_Enriched serves tonight; both must use one rule."""
import json
import pathlib
import re

D = pathlib.Path(__file__).resolve().parents[1]


def code(name):
    cells = json.loads((D / f"{name}.ipynb").read_text())["cells"]
    return "\n".join(c["source"] if isinstance(c["source"], str) else "".join(c["source"]) for c in cells if c["cell_type"] == "code")


def test_live_type_is_the_merge_type():
    merge = re.findall(r"target\.type = (CASE WHEN .*? END),", code("CreateWorksEnriched"))
    live = re.findall(r"\((CASE WHEN d\.type_decision\.served .*? END)\)", code("CreateWorkRelatedWorks"))
    assert len(merge) == 2 and len(live) == 1
    as_one = lambda s, a, b: re.sub(rf"\b{b}\.", "T.", re.sub(rf"\b{a}\.", "S.", s))
    assert {as_one(m, "source", "target") for m in merge} == {as_one(live[0], "d", "b")}


def test_titled_works_only_on_both_sides():
    """oxjob #3901: a work with no title tonight has no list and is on no other work's list."""
    sql = code("CreateWorkRelatedWorks")
    live = re.search(r"\nlive AS \((.*?)\n\),", sql, re.S).group(1)
    assert "AND b.title IS NOT NULL AND LENGTH(TRIM(b.title)) > 0" in live
    assert re.search(r"titled AS \(\s*SELECT id FROM openalex\.works\.openalex_works_base "
                     r"WHERE title IS NOT NULL AND LENGTH\(TRIM\(title\)\) > 0\s*\)", sql)
    assert "JOIN titled s ON s.id = e.work_id" in sql
