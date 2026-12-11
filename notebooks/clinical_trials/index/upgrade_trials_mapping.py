#!/Users/jasonpriem/.venvs/desk/bin/python3
"""Put a contract change that only ADDS fields on the live clinical-trials index, in place (oxjob #3261).

The nightly sync refuses to write unless the live mapping is exactly the one generated from the contract gold was built
from (trials_mapping.mapping_diff, `_meta.contract_sha256` included). So when a commit vendors a contract that adds
fields, run this after that commit is on main and before the next sync: it puts the added fields and the new `_meta`,
then reads the mapping back and checks it equals the generated one. Anything that is not an addition (a changed type, a
removed field) is refused: rebuild instead (notebooks/elastic/BuildClinicalTrialsV1, next version, swap_alias true).

Added fields can't be removed in place. Revert = revert the contract commit, let gold rebuild on it, then rebuild the
index from it with BuildClinicalTrialsV1 (next version; ~10 min) and delete this one; until then the sync refuses the
index (INDEX_MAPPING_NOT_CONTRACT) and yesterday's documents stay served.

Dry by default. Reads the cluster URL from ES_URL_WALDEN.
  upgrade_trials_mapping.py --expect-sha <sha of the fields.json on main>            # what it would put
  upgrade_trials_mapping.py --expect-sha <sha> --apply                                # put, then verify
"""
import argparse
import base64
import json
import os
import sys
import urllib.request
from urllib.parse import urlsplit

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import trials_mapping as tm  # noqa: E402


class Cluster:
    def __init__(self, url):
        u = urlsplit(url.rstrip("/"))
        self.base = f"{u.scheme}://{u.hostname}" + (f":{u.port}" if u.port else "")
        self.auth = base64.b64encode(f"{u.username}:{u.password}".encode()).decode() if u.username else None

    def call(self, method, path, body=None):
        req = urllib.request.Request(self.base + path, method=method,
                                     data=json.dumps(body).encode() if body is not None else None)
        req.add_header("Content-Type", "application/json")
        if self.auth:
            req.add_header("Authorization", "Basic " + self.auth)
        with urllib.request.urlopen(req, timeout=120) as r:
            return json.load(r)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--fields", default=tm.FIELDS_PATH, help="the contract to bring the index to (default: this checkout's)")
    ap.add_argument("--expect-sha", required=True, help="sha256 of that fields.json (12+ chars): the one on main")
    ap.add_argument("--alias", default="clinical-trials", help="the index this alias points at (exactly one)")
    ap.add_argument("--index", help="a named index instead of the alias target")
    ap.add_argument("--apply", action="store_true", help="put the mapping (default: print what would be put)")
    ap.add_argument("--show-body", action="store_true")
    a = ap.parse_args()

    fields, sha = tm.load_fields(a.fields)
    if len(a.expect_sha) < 12 or not sha.startswith(a.expect_sha):
        sys.exit(f"CONTRACT_NOT_EXPECTED: {a.fields} is {sha[:12]}, expected {a.expect_sha[:12]}")
    es = Cluster(os.environ["ES_URL_WALDEN"])
    if a.index:
        index = a.index
    else:
        targets = list(es.call("GET", f"/_alias/{a.alias}"))
        if len(targets) != 1:
            sys.exit(f"ALIAS_NOT_ONE_INDEX: {a.alias} -> {targets}")
        index = targets[0]
    expected = tm.build_mapping(fields, sha)
    sdiff = tm.settings_diff(es.call("GET", f"/{index}/_settings")[index]["settings"], expected["settings"])
    if sdiff:
        sys.exit(f"SETTINGS_NOT_CONTRACT (rebuild): {sdiff}")
    live = es.call("GET", f"/{index}/_mapping")[index]["mappings"]
    live_sha = (live.get("_meta") or {}).get("contract_sha256", "")
    if not tm.mapping_diff(live, expected["mappings"]):
        print(f"{index} already has contract {sha[:12]}: nothing to put")
        return
    body, added, refusals = tm.additive_patch(live, expected["mappings"])
    if refusals:
        sys.exit(f"NOT_ADDITIVE (rebuild with BuildClinicalTrialsV1 instead): {refusals[:10]}")
    print(f"{index}: contract {live_sha[:12]} -> {sha[:12]}, {len(added)} added paths: {added}")
    if a.show_body or not a.apply:
        print(json.dumps(body, indent=1, sort_keys=True))
    if not a.apply:
        print("dry run: nothing put (add --apply)")
        return
    ack = es.call("PUT", f"/{index}/_mapping", body)
    if not ack.get("acknowledged"):
        sys.exit(f"PUT_NOT_ACKNOWLEDGED: {ack}")
    after = es.call("GET", f"/{index}/_mapping")[index]["mappings"]
    diff = tm.mapping_diff(after, expected["mappings"])
    if diff:
        sys.exit(f"NOT_CURRENT_AFTER_PUT: {diff[:10]}")
    print(f"PUT OK: {index} mapping equals the generated one for contract {sha[:12]} ({len(added)} paths added)")


if __name__ == "__main__":
    main()
