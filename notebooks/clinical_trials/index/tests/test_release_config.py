"""The release notebook reads these config keys with cfg[...] (oxjob #3255): a missing one would raise only on the
first night works carry clinical_trials (Launch B), keeping yesterday's release every night after."""
import json
import re
from pathlib import Path

INDEX = Path(__file__).resolve().parent.parent
CFG = json.loads((INDEX / "config.prod.json").read_text())


def test_every_key_the_release_reads_exists():
    src = (INDEX / "ReleaseClinicalTrials.py").read_text()
    keys = set(re.findall(r"cfg\[[\"']([a-z_]+)[\"']\]", src))
    assert "link_works_growth_fuse" in keys
    assert sorted(k for k in keys if k not in CFG) == []


def test_link_works_fuses_are_sane():
    assert 1.0 < CFG["link_works_growth_fuse"] <= 1.5
    assert 0 < CFG["link_works_first_max"] < 7_500_000
