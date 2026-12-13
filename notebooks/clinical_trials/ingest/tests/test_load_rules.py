"""The loader's refusal rules and canary (oxjob #3257). Run: python3 -m pytest notebooks/clinical_trials/ingest/tests"""
import json
import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lib"))
import load_rules as lr  # noqa: E402


def m(**kw):
    base = {"registry": "nct", "run_id": "nct-1", "mode": "incremental", "records": 100, "expected_records": 100,
            "complete": True}
    base.update(kw)
    return base


def test_sources_csv_reads():
    rows = lr.read_sources(os.path.join(HERE, "..", "sources.csv"))
    by = {r["registry"]: r for r in rows}
    assert by["nct"]["served"] and by["nct"]["row_floor_pct"] == 98
    # ISRCTN cleared every record, the pre-2019 ones too (#3243, 11 Dec 2026)
    assert by["isrctn"]["enabled"] and by["isrctn"]["served"]
    assert by["isrctn"]["rights_cleared"] == ["cc0", "isrctn-permission"]


def test_an_interrupted_pull_is_refused():
    assert "stopped" in lr.refusal(m(complete=False), "nct", 100, 100, 0, 98)
    assert lr.refusal(m(complete=False), "nct", 100, 100, 0, 98, allow_partial=True) is None


def test_files_short_of_the_manifest_are_refused():
    assert "manifest says" in lr.refusal(m(), "nct", 99, 99, 0, 98)


def test_a_full_run_short_of_the_registry_or_bronze_is_refused():
    assert "registry said" in lr.refusal(m(mode="full", records=600_000, expected_records=615_622), "nct",
                                          600_000, 600_000, 0, 98)
    ok = m(mode="full", records=615_700, expected_records=615_622)
    assert lr.refusal(ok, "nct", 615_700, 615_650, 615_000, 98) is None  # records added mid-pull, a page repeated
    assert "under 98" in lr.refusal(m(mode="full", records=500, expected_records=500), "nct", 500, 500, 615_000, 98)


def test_an_incremental_run_has_no_floor():
    assert lr.refusal(m(records=3, expected_records=3), "nct", 3, 3, 615_000, 98) is None


def test_wrong_registry_is_refused():
    assert "registry" in lr.refusal(m(registry="isrctn"), "nct", 100, 100, 0, 98)


def test_removals_over_the_fuse_are_refused():
    assert lr.removal_refusal(10, 615_000) is None
    assert "fuse" in lr.removal_refusal(7_000, 615_000)


def test_canary_reaches_every_prose_field_and_keeps_the_facts():
    raw = json.load(open(os.path.join(HERE, "..", "..", "trial_build", "tests", "golden", "raw", "NCT01131676.json")))
    planted = json.loads(lr.plant_canary(json.dumps(raw)))
    text = json.dumps(planted)
    assert text.count(lr.CANARY) >= 8
    p, q = planted["protocolSection"], raw["protocolSection"]
    assert p["identificationModule"]["nctId"] == q["identificationModule"]["nctId"]
    assert p["statusModule"]["overallStatus"] == q["statusModule"]["overallStatus"]
    assert p["designModule"] == q["designModule"]


def test_every_registry_has_its_credit_line(tmp_path):
    here = os.path.join(HERE, "..")
    sources = lr.read_sources(os.path.join(here, "sources.csv"))
    rows = lr.read_credits(os.path.join(here, "credits.csv"), sources)
    assert {s["registry"] for s in sources} <= {r["registry"] for r in rows}
    with pytest.raises(ValueError, match="newreg"):
        lr.read_credits(os.path.join(here, "credits.csv"), sources + [{"registry": "newreg"}])
