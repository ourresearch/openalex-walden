#!/usr/bin/env python3
"""Every .ipynb under the given folders is a notebook Databricks can open: valid JSON, nbformat 4, and every code cell
carries "outputs"; under notebooks/end2end (the nightly) also "execution_count", as nbformat 4 requires. Three notebooks
elsewhere lack only execution_count (sources/CreateSourcesApi, topics/CreateTopicHierarchyApi,
snapshot/export_common_entities); they are left as they are.

Why (oxjob #1642, night 2026-12-17): CreateWorkCitationMetrics.ipynb was committed with code cells that had neither key.
Git and the SQL checks were happy; the End 2 End's Work_Citation_Metrics task failed in its first second with
"Unexpected failure while fetching notebook ... The Jupyter file may not be a valid notebook", and the night waited on a
repair. Skips notebooks/_deprecated.

    check_notebook_format.py notebooks      # exit 1 and one line per bad notebook
    check_notebook_format.py --self-test
"""
import json
import os
import sys


def problems(text, strict=True):
    """The reasons one notebook's text can't be opened, [] when it can. strict: execution_count is required too."""
    try:
        d = json.loads(text)
    except ValueError as e:
        return [f"not valid JSON ({e})"]
    if d.get("nbformat") != 4:
        return [f"nbformat {d.get('nbformat')!r}, not 4"]
    out = []
    for i, c in enumerate(d.get("cells") or []):
        if c.get("cell_type") == "code":
            missing = sorted(({"outputs", "execution_count"} if strict else {"outputs"}) - set(c))
            if missing:
                out.append(f"code cell {i} lacks {', '.join(missing)}")
        if not isinstance(c.get("source"), (str, list)):
            out.append(f"cell {i} has no source")
    return out


def self_test():
    good = {"nbformat": 4, "nbformat_minor": 0, "metadata": {},
            "cells": [{"cell_type": "markdown", "metadata": {}, "source": "# x"},
                      {"cell_type": "code", "execution_count": 0, "metadata": {}, "outputs": [], "source": ["SELECT 1"]}]}
    bad = json.loads(json.dumps(good))
    del bad["cells"][1]["outputs"], bad["cells"][1]["execution_count"]
    assert problems(json.dumps(good)) == [], problems(json.dumps(good))
    assert problems(json.dumps(bad)) == ["code cell 1 lacks execution_count, outputs"], problems(json.dumps(bad))
    assert problems("{") and problems(json.dumps({"nbformat": 3, "cells": []}))
    del good["cells"][1]["execution_count"]
    assert problems(json.dumps(good), strict=False) == [] and problems(json.dumps(good)) == ["code cell 1 lacks execution_count"]
    print("self-test ok")


def main(roots):
    bad = 0
    for root in roots:
        for d, dirs, files in os.walk(root):
            dirs[:] = [x for x in dirs if x != "_deprecated"]
            for f in sorted(files):
                if f.endswith(".ipynb"):
                    p = os.path.join(d, f)
                    strict = os.path.normpath(p).split(os.sep)[:2] == ["notebooks", "end2end"]
                    for why in problems(open(p, encoding="utf-8").read(), strict):
                        print(f"{p}: {why}")
                        bad += 1
    if bad:
        print(f"{bad} problem(s): Databricks can't open such a notebook (add \"execution_count\": 0 and \"outputs\": [] "
              "to each code cell)")
    return 1 if bad else 0


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
        sys.exit(0)
    sys.exit(main(sys.argv[1:] or ["notebooks"]))
