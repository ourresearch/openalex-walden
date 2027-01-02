"""A Crossref peer review's named reviewer is its author (oxjob #3790; RULINGS § 3 "authorships", 1 Jan 2027).

Structure only: the scratch pipeline run in #3790's PLAN.md checks the behaviour (the new column reaching tables that
already hold rows, and the served names).

    python3 notebooks/ingest/tests/test_crossref_review_writers.py   # or: pytest -q this file
"""
import ast
import os

NB = os.path.join(os.path.dirname(__file__), "..", "Crossref.py")
SRC = open(NB).read()
TREE = ast.parse(SRC)


def _source(name):
    return next(ast.get_source_segment(SRC, n) for n in TREE.body if isinstance(n, ast.FunctionDef) and n.name == name)


def test_reviewer_roles_only():
    roles = next(ast.literal_eval(n.value) for n in TREE.body
                 if isinstance(n, ast.Assign) and n.targets[0].id == "REVIEW_WRITER_ROLES")
    assert roles == ["reviewer", "reviewer-external", "stats-reviewer", "review-assistant"]  # never 'reader'


def test_only_a_peer_review_without_author_reads_contributor():
    body = _source("byline_entries")
    assert 'F.col("type") == "peer-review"' in body
    assert '(F.coalesce(F.size("author"), F.lit(0)) <= 0)' in body
    assert body.rstrip().endswith('.otherwise(F.col("author"))')


def test_contributor_reaches_the_parse():
    assert "with_contributor(spark.table(" in _source("crossref_items")
    parse = _source("crossref_parsed")
    assert parse.index("byline_entries()") < parse.index('"authors",')


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
