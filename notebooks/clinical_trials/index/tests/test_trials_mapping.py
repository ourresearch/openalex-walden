"""Offline checks of the clinical-trials mapping generator (oxjob #3261): every contract field is mapped with the
type the API needs, and the diff the sync uses catches a drifted index."""
import copy
import re
import sys
from pathlib import Path

import pytest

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
    assert FLAT["sites"] == FLAT["sponsors"] == {"type": "nested", "include_in_root": True}
    assert FLAT["sponsors.is_lead"] == FLAT["is_masked"] == FLAT["has_content.markdown"] == {"type": "boolean"}
    assert FLAT["phases"] == FLAT["masking"] == {"type": "long"}         # contract v2: levels are numbers
    assert FLAT["secondary_ids"]["type"] == "text" and FLAT["secondary_ids"]["fields"]["lower"] == tm.LOWER
    assert FLAT["registrations.license"] == tm.KEYWORD_LOWER
    assert FLAT["investigators.institutions"] == {}                    # lists inside an entry: plain objects
    assert FLAT["topics.domain.id"] == tm.KEYWORD_LOWER                 # leafless contract object: works' shape
    assert BODY["mappings"]["dynamic"] == "strict" and BODY["mappings"]["_meta"]["contract_sha256"] == SHA
    assert all(m.get("ignore_above") for m in FLAT.values() if m.get("type") == "keyword")   # no Lucene term-limit failure


def test_v1_fields_are_gone():
    tops = set(tm.top_level_fields(FIELDS))
    assert not tops & {"lead_sponsor", "collaborators", "registration_works", "registration_works_count", "design_details"}
    assert not {p for p in FLAT if p.startswith("phases.") or p in ("institutions.roles", "arms.type")}


def test_v3_drops_the_protocol_link():
    """Contract v3: a protocol paper is a paper that cites the trial, so the trial has no protocol list."""
    assert not {p for p in FLAT if p.startswith("protocol_works")}
    assert {"results_works", "results_works_count", "referenced_works", "cited_by_count"} <= set(FLAT)


WORKS_SIDE = {"works_side": [                # contract v3: one entry per trial, with a yes or no on its results
    {"path": "works.clinical_trials", "type": "list<object>", "nullable": False, "nested": True},
    {"path": "works.clinical_trials[].id", "type": "string", "nullable": True, "filter": True, "group_by": True},
    {"path": "works.clinical_trials[].registration_numbers", "type": "list<string>", "nullable": False, "filter": True},
    {"path": "works.clinical_trials[].reports_results", "type": "boolean", "nullable": False, "filter": True, "group_by": True},
    {"path": "works.cited_by_clinical_trial_count", "type": "integer", "nullable": False, "filter": True, "sort": True}]}


def test_works_list_each_trial_once_with_a_yes_or_no():
    """The works index's new fields, the release's shape check and its entry check all come from the contract."""
    assert tm.works_side_types(WORKS_SIDE) == {
        "clinical_trials": "array<struct<id:string,registration_numbers:array<string>,reports_results:boolean>>",
        "cited_by_clinical_trial_count": "int"}
    props = tm.works_side_mapping(WORKS_SIDE)["properties"]
    assert props["clinical_trials"] == {"type": "nested", "include_in_root": True, "properties": {
        "id": tm.KEYWORD_LOWER, "registration_numbers": tm.KEYWORD_LOWER, "reports_results": {"type": "boolean"}}}
    assert props["cited_by_clinical_trial_count"] == {"type": "long"}
    sql = tm.work_links_check_sql(WORKS_SIDE, "t")
    assert "work_id IS NULL OR clinical_trials IS NULL OR cited_by_clinical_trial_count IS NULL" in sql
    assert "x IS NULL OR x.registration_numbers IS NULL OR x.reports_results IS NULL OR" in sql       # `id` may be null
    assert set(tm.works_side_types(FIELDS)) == set(tm.works_side_mapping(FIELDS)["properties"])      # the vendored contract's too


def test_closed_lists_are_checked_in_gold():
    """Every `enum` of the contract is checked by the sync, each list read at its own depth, and only where gold has it."""
    assert tm.values_sql("status.id") == "array(CAST(`status`.`id` AS STRING))"
    assert tm.values_sql("phases[]") == "CAST(`phases` AS ARRAY<STRING>)"
    assert tm.values_sql("interventions[].type.id") == "CAST(`interventions`.`type`.`id` AS ARRAY<STRING>)"
    assert tm.values_sql("investigators[].contributor_roles[].id") == \
        "CAST(flatten(filter(`investigators`.`contributor_roles`, z -> z IS NOT NULL)).`id` AS ARRAY<STRING>)"
    tops = set(tm.top_level_fields(FIELDS))
    sql = tm.values_outside_enums_sql(FIELDS, "gold", tops)
    closed = {e["path"]: e["enum"] for e in FIELDS["fields"] if e.get("enum")}
    assert {"status.id", "last_known_status.id", "registrations[].status.id", "interventions[].type.id", "phases[]",
            "investigators[].contributor_roles[].id"} <= set(closed)
    for path, vals in closed.items():
        assert f"struct('{path}' AS path" in sql and all(f"'{v}'" in sql for v in vals), path
    assert "'interventions[].type.id'" not in tm.values_outside_enums_sql(FIELDS, "gold", tops - {"interventions"})


def test_email_gate_finds_only_what_the_renderers_cut():
    """The gate's test is the renderers', written for Spark: an address is found, and nothing they leave trips it."""
    sys.path.insert(0, str(HERE.parent.parent / "trial_build" / "lib"))
    sys.path.insert(0, str(HERE.parent.parent / "sources" / "isrctn"))
    import render_ctgov
    import parse_isrctn
    as_python = tm.EMAIL_RE.replace(r"\p{L}\p{N}_", r"\w")      # Python's \w is letters, digits and _ in any script
    assert as_python == render_ctgov.EMAIL.pattern == parse_isrctn.EMAIL.pattern
    gate = lambda s: bool(re.search(as_python, re.sub(r"\\(u[0-9a-fA-F]{4}|.)", " ", s)))
    assert "(u[0-9a-fA-F]{4}|.)" in tm.email_in_json_sql("j") and gate('{"a":"José@clinica.es"}')
    assert gate('{"a":"Site, j.doe+x@uni-koeln.de"}') and gate('{"a":"Müller@uni.de x@y.org"}')
    for s in ('{"a":"Team@Home"}', r'{"a":"line\n@home.org"}', r'{"a":"tab\u000b@home.org"}', '{"a":"1 mg @ 2.5 ml"}', '{"a":"a@","b":"c.d"}'):
        assert not gate(s), s
    for s in ("j.doe@uni.de", "x@y.org and z@q.net", "José@clinica.es", "a@b.c.d"):
        assert not gate(render_ctgov.scrub_emails({"t": s})["t"] or "")


def test_gold_versions_come_from_the_build_row():
    import json
    import sync_clinical_trials as sct
    row = {"api_table_version": 8, "entities_table_version": 28, "aliases_table_version": None,
           "details": json.dumps({"gold": {"input_versions": {"trial_lookup": 6}}})}
    assert sct.pinned_versions(row) == {"api_version": 8, "entities_version": 28, "lookup_version": 6}
    with pytest.raises(sct.SyncError, match="GOLD_VERSIONS_NOT_RECORDED.*lookup"):     # never a later build's version
        sct.pinned_versions({**row, "details": None})


def test_registry_redirect_ids():
    import sync_clinical_trials as sct
    for ok in ("nct:NCT00000123", "isrctn:ISRCTN12345678", "euctr:2004-000446-20", "ctri:CTRI/2020/01/022789"):
        assert re.match(sct.REGISTRY_ID, ok), ok
    for bad in ("https://openalex.org/R5", "NCT00000123", "nct:", "nct:NCT00000123 ", "nct:nct00000123"):
        assert not re.match(sct.REGISTRY_ID, bad), bad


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
    ok = struct(id="long", sponsors=arr(sponsor), ids={"type": "map", "keyType": "string", "valueType": "string"},
                content_hash="string")
    assert tm.schema_outside_contract(ok, FIELDS) == []
    prose = struct(institution=inst, raw_institution_name="string", description="string")
    bad = struct(sponsors=arr(prose), sites=arr(struct(institution=inst, contacts="string")))
    out = tm.schema_outside_contract(bad, FIELDS)
    assert "sponsors.description" in out and "sites.contacts" in out and len(out) == 2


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
    gone = {tm._es_path(p) for p in prefixes}
    old = copy.deepcopy(FIELDS)
    old["fields"] = [e for e in old["fields"] if not ({tm._es_path(e["path"])} | set(tm._ancestors(tm._es_path(e["path"])))) & gone]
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
