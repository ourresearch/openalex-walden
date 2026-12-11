"""Offline checks of the clinical-trials mapping generator (oxjob #3261): every contract field is mapped with the
type the API needs, and the diff the sync uses catches a drifted index."""
import copy
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import trials_mapping as tm  # noqa: E402

FIELDS, SHA = tm.load_fields()
BODY = tm.build_mapping(FIELDS, SHA)
FLAT = tm.flatten(BODY["mappings"]["properties"])


def test_every_contract_path_is_mapped():
    missing = [e["path"] for e in FIELDS["fields"]
               if e["path"] != "ids.<registry>" and tm._es_path(e["path"]) not in FLAT]
    assert not missing


def test_filters_and_groups_read_lower_or_are_not_strings():
    for e in FIELDS["fields"]:
        if not (e.get("filter") or e.get("group_by")) or e["path"] == "ids.<registry>":
            continue
        m = FLAT[tm._es_path(e["path"])]
        if m.get("type") in ("keyword", "text") and not e["path"].endswith("_date"):
            assert m.get("fields", {}).get("lower", {}).get("normalizer") == "lower", e["path"]


def test_types():
    assert FLAT["id"] == tm.KEYWORD_LOWER
    assert FLAT["start_date"] == {"type": "date"}
    assert FLAT["start_year"] == {"type": "integer"}
    assert FLAT["enrollment"] == {"type": "long"}
    assert FLAT["eligibility.minimum_age_years"] == {"type": "float"}
    assert FLAT["display_name"]["type"] == "text" and "keyword" in FLAT["display_name"]["fields"]
    assert FLAT["interventions.type.id"] == tm.KEYWORD_LOWER          # a code inside a searched list
    assert FLAT["primary_outcomes.measure"]["type"] == "text"         # a label inside a searched list
    assert FLAT["sites"] == {"type": "nested", "include_in_root": True}
    assert FLAT["investigators.institutions"] == {}                    # lists inside an entry: plain objects
    assert FLAT["topics.domain.id"] == tm.KEYWORD_LOWER                 # leafless contract object: works' shape
    assert BODY["mappings"]["dynamic"] == "strict" and BODY["mappings"]["_meta"]["contract_sha256"] == SHA
    assert all(m.get("ignore_above") for m in FLAT.values() if m.get("type") == "keyword")   # no Lucene term-limit failure


def test_generation_is_deterministic():
    assert tm.build_mapping(FIELDS, SHA) == BODY


def test_diff_catches_drift():
    live = copy.deepcopy(BODY["mappings"])
    live["dynamic"] = "strict"
    live["properties"]["ids"]["dynamic"] = "true"                       # ES echoes these as strings
    live["properties"]["ids"]["properties"]["nct"] = tm.KEYWORD_LOWER   # added by the template: allowed
    assert tm.mapping_diff(live, BODY["mappings"]) == []
    live["properties"]["status"]["properties"]["id"] = {"type": "text"}
    live["properties"]["surprise"] = {"type": "text"}
    live["dynamic_templates"] = []
    assert {d[0] for d in tm.mapping_diff(live, BODY["mappings"])} == {"status.id", "surprise", "dynamic_templates"}


def test_settings_diff():
    assert tm.settings_diff({"index": copy.deepcopy(BODY["settings"])}, BODY["settings"]) == []
    assert tm.settings_diff({"index": {"analysis": {}}}, BODY["settings"]) != []


def test_gold_schema_outside_contract():
    def struct(**kw):
        return {"type": "struct", "fields": [{"name": k, "type": v} for k, v in kw.items()]}
    arr = lambda t: {"type": "array", "elementType": t}
    inst = struct(id="string", display_name="string", ror="string", country_code="string", type="string", lineage=arr("string"))
    sponsor = struct(institution=inst, raw_institution_name="string")
    ok = struct(id="long", lead_sponsor=sponsor, ids={"type": "map", "keyType": "string", "valueType": "string"},
                content_hash="string")
    assert tm.schema_outside_contract(ok, FIELDS) == []
    prose = struct(institution=inst, raw_institution_name="string", description="string")
    bad = struct(lead_sponsor=prose, sites=arr(struct(institution=inst, contacts="string")))
    out = tm.schema_outside_contract(bad, FIELDS)
    assert "lead_sponsor.description" in out and "sites.contacts" in out and len(out) == 2


def _es_put(live, body):
    """What Elasticsearch does with a put_mapping body: adds new fields, merges objects, refuses a changed type."""
    out = copy.deepcopy(live)

    def merge(dst, src):
        for name, node in src.items():
            if name not in dst:
                dst[name] = copy.deepcopy(node)
                continue
            attrs = lambda m: {k: v for k, v in m.items() if k != "properties"}
            assert attrs(dst[name]) == attrs(node), f"ES would refuse: {name} {attrs(dst[name])} != {attrs(node)}"
            merge(dst[name].setdefault("properties", {}), node.get("properties", {}))
    merge(out["properties"], body["properties"])
    out["_meta"] = body["_meta"]
    return out


def _contract_without(prefixes):
    """FIELDS as it was before `prefixes` were added (a top-level object, a top-level scalar, a leaf in a nested list)."""
    old = copy.deepcopy(FIELDS)
    old["fields"] = [e for e in old["fields"] if not any(e["path"] == p or e["path"].startswith(p + ".")
                                                         or e["path"].startswith(p + "[]") for p in prefixes)]
    return old


def test_additive_patch_brings_an_older_index_to_the_contract():
    gone = ("eligibility", "acronym", "sites[].raw_institution_name")
    old = tm.build_mapping(_contract_without(gone), "0" * 64)["mappings"]
    body, added, refusals = tm.additive_patch(old, BODY["mappings"])
    assert refusals == []
    assert "eligibility" in added and "acronym" in added and "sites.raw_institution_name" in added
    assert body["properties"]["sites"]["type"] == "nested"            # the existing nested parent keeps its type
    assert set(body["properties"]["sites"]["properties"]) == {"raw_institution_name"}
    assert body["_meta"]["contract_sha256"] == SHA
    assert tm.mapping_diff(_es_put(old, body), BODY["mappings"]) == []
    assert tm.additive_patch(BODY["mappings"], BODY["mappings"])[1:] == ([], [])


def test_additive_patch_refuses_anything_but_additions():
    live = copy.deepcopy(BODY["mappings"])
    live["properties"]["status"]["properties"]["id"] = {"type": "text"}      # a changed type
    live["properties"]["surprise"] = {"type": "text"}                        # a field the contract dropped
    del live["properties"]["acronym"]                                         # an addition is still fine
    _, added, refusals = tm.additive_patch(live, BODY["mappings"])
    assert added == ["acronym"] and {r[0] for r in refusals} == {"status.id", "surprise"}
