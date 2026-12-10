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
