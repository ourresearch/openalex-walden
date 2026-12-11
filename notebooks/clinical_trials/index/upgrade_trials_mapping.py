#!/Users/jasonpriem/.venvs/desk/bin/python3
"""Before a contract lands: can the live clinical-trials index take it in place? (oxjob #3261)

The nightly sync puts a contract that only adds fields (or changes no mapped field) on the live index itself, in the
first run whose gold carries it (sync_clinical_trials.check_index(upgrade=True)), and refuses anything else. This
prints, from desk, what that run will put, so a contract that is not additive is found before the merge, not at the
nightly: then rebuild instead (notebooks/elastic/BuildClinicalTrialsV1, next version, swap_alias true). Read-only.
Exit 0: current or additive; 2: not additive. Reads the cluster URL from ES_URL_WALDEN.
  upgrade_trials_mapping.py --fields <a branch's trial_build/contract/fields.json>
"""
import argparse
import json
import os
import sys

import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import trials_mapping as tm  # noqa: E402


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--fields", default=tm.FIELDS_PATH, help="the contract to check (default: this checkout's)")
    ap.add_argument("--alias", default="clinical-trials", help="the index this alias points at (exactly one)")
    ap.add_argument("--index", help="a named index instead of the alias target")
    ap.add_argument("--show-body", action="store_true", help="print the put_mapping body the sync would send")
    a = ap.parse_args()

    base = os.environ["ES_URL_WALDEN"].rstrip("/")             # requests takes the credentials from the URL
    get = lambda path: requests.get(base + path, timeout=120).json()
    targets = [a.index] if a.index else list(get(f"/_alias/{a.alias}"))
    if len(targets) != 1:
        sys.exit(f"ALIAS_NOT_ONE_INDEX: {a.alias} -> {targets}")
    index = targets[0]
    fields, sha = tm.load_fields(a.fields)
    expected = tm.build_mapping(fields, sha)
    idx = get(f"/{index}")[index]
    sdiff = tm.settings_diff(idx["settings"], expected["settings"])
    if sdiff:
        print(f"NOT_ADDITIVE: settings differ (rebuild): {sdiff}")
        sys.exit(2)
    live = idx["mappings"]
    body, added, refusals = tm.additive_patch(live, expected["mappings"])
    old = (live.get("_meta") or {}).get("contract_sha256", "")
    if refusals:
        print(f"NOT_ADDITIVE: {index} (contract {old[:12]}) can't take {sha[:12]} in place (rebuild): {refusals[:10]}")
        sys.exit(2)
    if not tm.mapping_diff(live, expected["mappings"]):
        print(f"{index} already has contract {sha[:12]}")
        return
    print(f"ADDITIVE: the first sync on gold built from {sha[:12]} puts {len(added)} paths and _meta on {index} "
          f"(now {old[:12]}): {added}")
    if a.show_body:
        print(json.dumps(body, indent=1, sort_keys=True))


if __name__ == "__main__":
    main()
