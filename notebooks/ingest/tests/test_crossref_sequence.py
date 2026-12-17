"""Crossref's two version-picking flows keep a total order (oxjob #837).

crossref_deduplicated keeps the newest `indexed` date-time (first harvest, then content hash, on a tie);
crossref_parsed applies crossref_deduplicated's changes in commit order. A DATE sequence let an older same-day version
win (429,256 DOIs on 17 Dec 2026, ZD 30140). Structure only: the dry run in #837's PLAN.md checks the behaviour.

    python3 notebooks/ingest/tests/test_crossref_sequence.py   # or: pytest -q this file
"""
import ast
import os

NB = os.path.join(os.path.dirname(__file__), "..", "Crossref.py")


def _flows():
    tree = ast.parse(open(NB).read())
    flows = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "create_auto_cdc_flow":
            kw = {k.arg: ast.literal_eval(k.value) for k in node.keywords if isinstance(k.value, (ast.Constant, ast.List))}
            flows[kw["target"]] = kw
    return flows


def _sequence_fields():
    tree = ast.parse(open(NB).read())
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_with_version_sequence")
    struct = next(n for n in ast.walk(fn) if isinstance(n, ast.Call) and getattr(n.func, "attr", "") == "struct")
    return [a.args[0].value for a in struct.args]


def test_dedup_sequences_on_full_indexed_time():
    f = _flows()["crossref_deduplicated"]
    assert f["source"] == "crossref_exploded_sequenced"
    assert f["sequence_by"] == "_sequence"
    assert f["except_column_list"] == ["_sequence"]
    assert _sequence_fields() == ["indexed", "first_harvest", "content_hash"]


def test_parsed_follows_dedup_commit_order():
    f = _flows()["crossref_parsed"]
    assert f["sequence_by"] == "_commit_version"
    assert "_commit_version" in f["except_column_list"]


def test_no_flow_sequences_on_a_bare_date():
    assert all(f.get("sequence_by") != "updated_date" for f in _flows().values())


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
