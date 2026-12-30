"""The trials snapshot follows main's newest contract, even when the release was built on an older one (oxjob #3261): a field
that contract stopped naming, at the top or inside a list, is refused. Offline.
Run: python3 -m pytest notebooks/snapshot/tests/test_trials_contract_guard.py"""
import copy
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "clinical_trials", "index"))
import trials_mapping as tm

FIELDS, _ = tm.load_fields()


def struct(*fields):
    return {"type": "struct", "fields": [{"name": n, "type": t, "nullable": True, "metadata": {}} for n, t in fields]}


SITES = {"type": "array", "containsNull": True, "elementType": struct(("raw_institution_name", "string"), ("city", "string"))}
GOLD = struct(("id", "long"), ("display_name", "string"), ("sites", SITES))


def without(path):
    f = copy.deepcopy(FIELDS)
    n = len(f["fields"])
    f["fields"] = [e for e in f["fields"] if e["path"].replace("[]", "") != path and not e["path"].replace("[]", "").startswith(path + ".")]
    assert len(f["fields"]) < n, path
    return f


def test_todays_contract_takes_the_release():
    assert tm.schema_outside_contract(GOLD, FIELDS) == []


def test_a_nested_field_the_contract_dropped_is_refused():
    assert tm.schema_outside_contract(GOLD, without("sites.city")) == ["sites.city"]


def test_a_top_level_field_the_contract_dropped_is_never_projected():
    assert "display_name" in tm.top_level_fields(FIELDS) and "display_name" not in tm.top_level_fields(without("display_name"))
