#!/usr/bin/env python3
"""Fail when CreateWorksEnriched gains logic (oxjob #2198, Casey 10 Dec 2026: "createworksenriched is a simple combination
of prebuilt data. I want to keep it that way").

Works_Enriched copies the works base, joins per-work tables other steps built (one MERGE), and stamps the hash and dates.
A new field arrives as a prebuilt per-work table plus one source in that MERGE, built by the step that owns its data.

Logic is counted per code cell: regular expressions, Python or SQL function calls, window functions, function
definitions, CASE expressions and lambdas. The cells that still hold logic are listed in
scripts/works_enriched_logic_budget.json with today's counts and where the logic is moving. This fails when a listed
cell's count goes up or a cell that isn't listed holds any. When a move lands, lower or delete the cell's entry.
A cell is known by the start of its first comment line, so a new first line means a new entry.

usage: check_works_enriched_simple.py [REPO_ROOT]   (default: .)
       check_works_enriched_simple.py --self-test
"""
import json
import os
import re
import sys

NOTEBOOK = "notebooks/end2end/CreateWorksEnriched.ipynb"
BUDGET = "scripts/works_enriched_logic_budget.json"
KEY_CHARS = 60
MARKERS = {
    "regex": r"\bRLIKE\b|\bREGEXP\b|\bregexp_\w+\s*\(",
    "function_call": r"\bopenalex\.\w+\.\w+\s*\(",
    "window": r"\bOVER\s*\(",
    "function_definition": r"\bCREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\b|\bLANGUAGE\s+PYTHON\b",
    "case": r"\bCASE\b",
    "lambda": r"->",
}


def cells(nb_text):
    for c in json.loads(nb_text)["cells"]:
        if c["cell_type"] == "code":
            yield "".join(c["source"]) if isinstance(c["source"], list) else c["source"]


def key(src):
    first = next((l.strip() for l in src.split("\n") if l.strip().startswith("--")), src.strip().split("\n")[0])
    return first[:KEY_CHARS]


def counts(src):
    body = re.sub(r"--[^\n]*", "", src)
    return {m: len(re.findall(p, body, re.I)) for m, p in MARKERS.items()}


def check(nb_text, budget):
    errors = []
    for src in cells(nb_text):
        n = counts(src)
        if not any(n.values()):
            continue
        k = key(src)
        allowed = budget.get(k)
        if allowed is None:
            errors.append(f"new logic in CreateWorksEnriched cell '{k}': {n}. Build it as a per-work table in the step that "
                          f"owns the data and add one source to the MERGE (oxjob #2198); or list the cell in {BUDGET}.")
            continue
        over = {m: (n[m], allowed.get(m, 0)) for m in MARKERS if n[m] > allowed.get(m, 0)}
        if over:
            errors.append(f"cell '{k}' gained logic {over} (count, allowed); move it out instead (planned: {allowed.get('move', '?')})")
    return errors


def self_test():
    nb = lambda *srcs: json.dumps({"cells": [{"cell_type": "code", "source": s} for s in srcs]})
    plain = "-- join a prebuilt table\nMERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.x = s.x"
    rule = "-- a rule\nSELECT CASE WHEN title RLIKE 'x' THEN 1 END FROM t"
    assert check(nb(plain), {}) == []
    assert len(check(nb(rule), {})) == 1
    budget = {key(rule): {"regex": 1, "case": 1, "move": "upstream"}}
    assert check(nb(rule), budget) == []
    assert len(check(nb(rule + " WHERE b RLIKE 'y'"), budget)) == 1
    assert check(nb("-- RLIKE in a comment only\nSELECT 1"), {}) == []
    print("self-test ok")


def main():
    if sys.argv[1:] == ["--self-test"]:
        return self_test()
    root = sys.argv[1] if len(sys.argv) > 1 else "."
    budget = json.load(open(os.path.join(root, BUDGET)))["cells"]
    errors = check(open(os.path.join(root, NOTEBOOK)).read(), budget)
    for e in errors:
        print("FAIL:", e)
    if errors:
        sys.exit(1)
    print(f"CreateWorksEnriched: no new logic ({len(budget)} cells still on the move list)")


if __name__ == "__main__":
    main()
