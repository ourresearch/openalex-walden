"""The clinical-trials Elasticsearch index, generated from the schema contract (oxjob #3261).

The contract is `../trial_build/contract/fields.json`, the copy of oxjob #3244's contract that gold is built from. The
schema may still change before launch, so the mapping is never hand-written: change the contract, vendor it there,
regenerate, rebuild (615K docs, minutes). A contract change that only adds fields can instead be put on the live index
in place: the first sync on gold built from it puts them (`additive_patch`; check one before it lands with
`upgrade_trials_mapping.py`).

Rules (each one a line below, so a review reads them in one place):
- The root is `dynamic: strict`: Elasticsearch rejects any document carrying a field the contract doesn't name, at
  any depth, so nothing outside the contract (sponsor prose above all) can reach `_source`, and no dynamic guess
  (strings become `text`, which breaks the API's term filters) can happen. The sync also checks gold's schema against
  the contract before it writes, and refuses an index whose `_meta.contract_sha256` differs from gold's contract.
- `ids` is the one open object: each registry's key (`nct`, `eudract`, `isrctn`, ...) maps by a template, so a new
  registry needs no mapping change.
- A string the API filters, groups or sorts on: `keyword` with a `lower` copy (the house shape; the API's TermField
  and OpenAlexIDField query `<path>.lower`, group_by reads the bare keyword). Every keyword has `ignore_above`, so a
  registrant's oversized value is kept in `_source` but not indexed, instead of failing the document (Lucene's term
  limit is 32,766 bytes).
- A string the API searches: `text` (standard analyzer, as awards' display_name), with `keyword` for sort and, when
  it is also a filter, `lower`. The unflagged label leaves of a searched list of objects (outcome measures,
  intervention names) are text too; its codes (`interventions.type.id`) stay keywords.
- A path ending in `_date`: `date`. Years: `integer`. Other integers (counts, enrollment): `long`. Numbers: `float`.
- Other strings: facts `keyword`; labels (short registrant phrases) `text` with a `keyword` copy.
- A list the contract marks `nested` is `nested` with `include_in_root`, so the API filters and groups on the
  contract's dotted path as on any object, and a same-entry filter (SCHEMA.md § 10) is a nested query on the same
  index, with no `_full` copy doubling the source. Other lists, and lists inside a nested entry, are plain objects.
- An object the contract lists without leaves yet (topics, keywords, SDGs: filled later) borrows the works index's
  shape (WORKS_TWINS); leaves the contract names later replace it.
"""
import copy
import hashlib
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
# One contract in the repo: the copy gold is built from (#3257 vendors #3244's contract there), so the index, the sync's
# contract check and gold's contract_sha256 always name the same file.
FIELDS_PATH = os.path.join(os.path.dirname(HERE), "trial_build", "contract", "fields.json")

LOWER = {"type": "keyword", "normalizer": "lower", "ignore_above": 1024}
KEYWORD_LOWER = {"type": "keyword", "ignore_above": 1024, "fields": {"lower": LOWER}}
SETTINGS = {
    "number_of_shards": 1,                       # ~615K docs, ~10 GB: one shard (awards: 53M docs on 2)
    "number_of_replicas": 1,
    "refresh_interval": "60s",
    "mapping": {"nested_objects": {"limit": 100000}},   # EMPA-REG alone has 615 sites (the v1 build prints the largest)
    "analysis": {"normalizer": {"lower": {"type": "custom", "filter": ["lowercase"]}}},
}
_TOPIC = {"properties": {"id": KEYWORD_LOWER, "display_name": {"type": "keyword"},
                         **{k: {"properties": {"id": KEYWORD_LOWER, "display_name": {"type": "keyword"}}}
                            for k in ("subfield", "field", "domain")},
                         "score": {"type": "float"}}}
# works-v43's shapes for the objects the contract lists before their leaves exist ("later" fields)
WORKS_TWINS = {
    "primary_topic": _TOPIC,
    "topics": _TOPIC,
    "keywords": {"properties": {"id": KEYWORD_LOWER, "display_name": KEYWORD_LOWER, "score": {"type": "float"}}},
    "sustainable_development_goals": {"properties": {
        "id": KEYWORD_LOWER, "score": {"type": "float"},
        "display_name": {"type": "text", "fields": {"keyword": {"type": "keyword"}, "lower": LOWER}}}},
}


# An email address, by the test the renderers cut them with (render_ctgov.EMAIL, parse_isrctn.EMAIL; contract v2.1), in
# ASCII: what this finds, they would have cut, so a scrubbed string never trips it.
EMAIL_RE = r"[\p{L}\p{N}_.+-]+@[\p{L}\p{N}_-]+(?:\.[\p{L}\p{N}_-]+)+"


def email_in_json_sql(col):
    """SQL: the JSON string in `col` holds an email-shaped string. Nothing public may carry one (SCHEMA § 7), so the
    index sync and the snapshot export refuse to write when any document does. JSON escapes (`\\n`, `\\"`, `\\u000b`) are
    blanked first, so an escape's letter is never read as part of an address."""
    return f"instr({col}, '@') > 0 AND regexp_replace({col}, r'\\\\(u[0-9a-fA-F]{{4}}|.)', ' ') RLIKE r'{EMAIL_RE}'"


def works_side_types(fields):
    """{column: Spark type} of the works fields, as the contract's `works_side` names them: what `work_clinical_trials`
    must hold, and what CreateWorksBase seeds. `clinical_trials` is
    array<struct<id:string,registration_numbers:array<string>,reports_results:boolean>> since contract v3."""
    scalar = {"string": "string", "boolean": "boolean", "integer": "int", "list<string>": "array<string>"}
    out, leaves = {}, {}
    for w in fields["works_side"]:
        col, _, leaf = w["path"][len("works."):].partition("[].")
        if leaf:
            leaves.setdefault(col, []).append(f"{leaf}:{scalar[w['type']]}")
        else:
            out[col] = scalar.get(w["type"])
    return {c: t or f"array<struct<{','.join(leaves[c])}>>" for c, t in out.items()}


# Delta operations that change a table's rows. Databricks' own upkeep (VACUUM START, VACUUM END, OPTIMIZE) also takes
# version numbers, so two tables written by the same build do not keep equal numbers.
REAL_WRITES = ("WRITE", "CREATE TABLE AS SELECT", "CREATE OR REPLACE TABLE AS SELECT", "REPLACE TABLE AS SELECT", "MERGE",
               "UPDATE", "DELETE", "STREAMING UPDATE")


def links_gold_read(links_history, counts_history=(), counts_version=None):
    """The work_clinical_trials commit that belongs to the trial_link_counts version gold read (trial_build_runs records
    that one as links_table_version). BuildTrialWorkLinks writes the works' side, then the trials' side, so it is the
    last real write of the works' side at or before that write of the trials' side; without a recorded version, the last
    real write. Histories: rows with version, timestamp and operation, any order. None when there is no such commit."""
    def last(rows):
        return max((h for h in rows if h.operation in REAL_WRITES), key=lambda h: h.version, default=None)
    if counts_version is None:
        return last(links_history)
    counts = last(h for h in counts_history if h.version <= int(counts_version))
    return counts and last(h for h in links_history if h.timestamp <= counts.timestamp)


def work_links_check_sql(fields, table):
    """SQL, one row over `work_clinical_trials`: its entries, those that report results, and two counts that must be 0.
    works_with_a_bad_entry: a column or a field the contract says is never null is empty (`reports_results` above all: every
    pair is judged before it is served), an entry names no registration number, or an entry with no trial yet names more than
    one (they collapse only once the trial resolves). works_listing_a_trial_twice: a trial, or a number with no trial yet, in
    two entries."""
    never_null = [w["path"][len("works."):] for w in fields["works_side"] if not w.get("nullable")]
    column = " OR ".join(f"{c} IS NULL" for c in ["work_id"] + [c for c in never_null if "[]." not in c])
    entry = " OR ".join(f"x.{c.split('[].')[1]} IS NULL" for c in never_null if "[]." in c)
    return f"""SELECT coalesce(sum(size(clinical_trials)), 0) AS entries,
        coalesce(sum(size(filter(clinical_trials, x -> x.reports_results))), 0) AS entries_reporting_results,
        count_if({column} OR exists(clinical_trials, x -> x IS NULL OR {entry} OR size(x.registration_numbers) = 0
            OR exists(x.registration_numbers, n -> coalesce(trim(n), '') = '')
            OR (x.id IS NULL AND size(x.registration_numbers) <> 1))) AS works_with_a_bad_entry,
        count_if(size(array_distinct(transform(clinical_trials, x -> coalesce(x.id, get(x.registration_numbers, 0))))) <> size(clinical_trials))
            AS works_listing_a_trial_twice
        FROM {table}"""


def values_sql(path):
    """SQL: every value at a contract path as one array<string> per row (`interventions[].type.id`,
    `investigators[].contributor_roles[].id`, `phases[]`, `status.id`)."""
    expr, is_list = "", False
    for seg in path.split("."):
        name = seg.replace("[]", "")
        expr = f"{expr}.`{name}`" if expr else f"`{name}`"
        if seg.endswith("[]"):                     # a list inside a list's entries: one flat list, missing ones skipped
            expr = f"flatten(filter({expr}, z -> z IS NOT NULL))" if is_list else expr
            is_list = True
    return f"CAST({expr} AS ARRAY<STRING>)" if is_list else f"array(CAST({expr} AS STRING))"


def values_outside_enums_sql(fields, table, columns):
    """SQL over gold: (path, value, trials) for every value a contract enum doesn't list: a retired or misspelt status,
    treatment type, contributor role or phase. The lists are the contract's (`enum` in fields.json), so a new contract
    changes the check with no code. Null is never outside a list: it means the registry gave none."""
    enums = [(e["path"], e["enum"]) for e in fields["fields"]
             if e.get("enum") and e["path"].split(".")[0].replace("[]", "") in columns]
    lit = lambda v: "'" + str(v).replace("'", "\\'") + "'"
    checks = ", ".join(f"""struct('{p}' AS path, filter({values_sql(p)}, v -> v IS NOT NULL
        AND NOT array_contains(array({", ".join(lit(v) for v in vals)}), v)) AS vals)""" for p, vals in enums)
    return f"""SELECT c.path, v AS value, count(DISTINCT id) trials FROM
        (SELECT id, explode(array({checks})) c FROM {table}) LATERAL VIEW explode(c.vals) x AS v GROUP BY 1, 2"""


def load_fields(path=FIELDS_PATH):
    with open(path, "rb") as f:
        raw = f.read()
    return json.loads(raw), hashlib.sha256(raw).hexdigest()


def _es_path(path):
    return path.replace("[]", "")


def _flagged(e):
    return bool(e.get("filter") or e.get("group_by") or e.get("sort"))


def _string_mapping(path, e, searched_parent):
    leaf = path.split(".")[-1]
    if leaf.endswith("_date"):
        return {"type": "date"}
    flagged = _flagged(e)
    # a searched list's unflagged labels are searched with it (outcome measures); its codes stay keywords
    searched = bool(e.get("search")) or (searched_parent and not flagged and e.get("class") == "label")
    if searched:
        fields = {"keyword": {"type": "keyword", "ignore_above": 1024}}   # whole titles (ClinicalTrials.gov: up to 600)
        if flagged:
            fields["lower"] = copy.deepcopy(LOWER)
        return {"type": "text", "fields": fields}
    if flagged:
        return copy.deepcopy(KEYWORD_LOWER)
    if e.get("class") == "label":
        return {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 1024}}}
    return {"type": "keyword", "ignore_above": 1024}


def _scalar_mapping(path, e, searched_parent):
    t = e["type"].replace("list<", "").rstrip(">")
    if t == "string":
        return _string_mapping(path, e, searched_parent)
    if t == "integer":
        return {"type": "integer" if path.split(".")[-1].endswith("year") else "long"}
    if t == "number":
        return {"type": "float"}
    if t == "boolean":
        return {"type": "boolean"}
    raise ValueError(f"UNKNOWN_CONTRACT_TYPE {path}: {e['type']}")


def merged_entries(fields):
    """One entry per ES path: a list's entry and its element's entry (`conditions`, `conditions[]`) are one field;
    flags OR together, the most specific type wins (object over scalar)."""
    out = {}
    for e in fields["fields"]:
        p = _es_path(e["path"])
        if p == "ids.<registry>":
            continue                                  # the ids template
        cur = out.setdefault(p, {"path": p, "type": e["type"], "class": e.get("class"), "nested": False})
        cur["nested"] |= bool(e.get("nested"))
        for k in ("filter", "group_by", "sort", "search"):
            cur[k] = bool(cur.get(k)) or bool(e.get(k))
        if "object" in e["type"]:
            cur["type"] = e["type"]
        elif "object" not in cur["type"]:
            cur["type"] = e["type"].replace("list<", "").rstrip(">")
        cur["class"] = cur["class"] or e.get("class")
    return out


def build_mapping(fields, sha):
    entries = merged_entries(fields)
    root = {}
    nodes = {"": root}

    def props(parent):
        return nodes[parent].setdefault("properties", {})

    for p in sorted(entries, key=lambda x: (x.count("."), x)):
        e = entries[p]
        parent, _, name = p.rpartition(".")
        if parent not in nodes:
            raise ValueError(f"CONTRACT_PATH_WITHOUT_PARENT {p}")
        searched_parent = any(entries.get(a, {}).get("search") and "object" in entries.get(a, {}).get("type", "")
                              for a in _ancestors(p))
        if "object" in e["type"]:
            node = {}
            if e["nested"]:
                if parent != "" and any(entries.get(a, {}).get("nested") for a in _ancestors(p)):
                    raise ValueError(f"NESTED_INSIDE_NESTED {p}: include_in_root covers one level; flatten it or map it")
                node = {"type": "nested", "include_in_root": True}
            if p == "ids":
                node["dynamic"] = True
            props(parent)[name] = node
            nodes[p] = node
        else:
            props(parent)[name] = _scalar_mapping(p, e, searched_parent)
    for p, node in nodes.items():                       # leafless objects borrow works' shape, or the build stops
        if p and p != "ids" and not node.get("properties"):
            twin = _twin(p)
            if twin is None:
                raise ValueError(f"CONTRACT_OBJECT_WITHOUT_LEAVES {p}: add its leaves to the contract or a WORKS_TWINS shape")
            node["properties"] = copy.deepcopy(twin["properties"])
    root["dynamic"] = "strict"
    root["dynamic_templates"] = [{"registry_ids": {"path_match": "ids.*", "match_mapping_type": "string",
                                                   "mapping": copy.deepcopy(KEYWORD_LOWER)}}]
    root["_meta"] = {"contract_sha256": sha, "contract_generated": fields.get("generated"),
                     "built_by": "notebooks/clinical_trials/index/trials_mapping.py (oxjob #3261)"}
    return {"settings": copy.deepcopy(SETTINGS), "mappings": root}


def _twin(p):
    """WORKS_TWINS' shape at dotted path p (`primary_topic.domain` -> the topic shape's `domain`), or None."""
    head, *rest = p.split(".")
    node = WORKS_TWINS.get(head)
    for seg in rest:
        node = (node or {}).get("properties", {}).get(seg)
    return node if node and node.get("properties") else None


def _ancestors(p):
    parts = p.split(".")
    return [".".join(parts[:i]) for i in range(1, len(parts))]


def top_level_fields(fields):
    """The document's top-level fields in contract order: the allowlist a payload is projected from."""
    out = []
    for e in fields["fields"]:
        top = e["path"].split(".")[0].replace("[]", "")
        if top not in out:
            out.append(top)
    return out


def works_side_mapping(fields):
    """The works index's new fields (SCHEMA.md § 9), by the same rules from the contract's `works_side` entries. PUT
    on the live works index only before the first End 2 End that sends them (Launch B)."""
    entries = merged_entries({"fields": [{**w, "path": w["path"][len("works."):]} for w in fields.get("works_side", [])]})
    assert entries, "WORKS_SIDE_MISSING"
    return {"properties": build_mapping({"fields": [{**e, "path": e["path"]} for e in _as_fields(entries)]}, "")["mappings"]["properties"]}


def _as_fields(entries):
    """merged_entries' rows back as contract rows (their merged type and flags)."""
    return [{"path": p, **{k: v for k, v in e.items() if k != "path"}} for p, e in entries.items()]


def flatten(mapping_props, prefix=""):
    """{dotted path: leaf mapping} for every field (object nodes carry their type/dynamic/include_in_root)."""
    out = {}
    for name, m in (mapping_props or {}).items():
        p = prefix + name
        out[p] = {k: v for k, v in m.items() if k != "properties"}
        if "properties" in m:
            out.update(flatten(m["properties"], p + "."))
    return out


def _norm(flat):
    """ES echoes `dynamic: true` back as the string "true"."""
    return {p: {k: (str(v).lower() if k == "dynamic" else v) for k, v in m.items()} for p, m in flat.items()}


def mapping_diff(live_mappings, expected_mappings):
    """Differences between a live index's mappings and the generated ones: [(path, expected, live)]. Registry keys
    under `ids` (added by the template) must have the template's shape; nothing else may be extra."""
    exp = _norm(flatten(expected_mappings.get("properties")))
    live = _norm(flatten(live_mappings.get("properties")))
    out = []
    for p, m in exp.items():
        if live.get(p) != m:
            out.append((p, m, live.get(p)))
    for p, m in live.items():
        if p in exp:
            continue
        if p.startswith("ids.") and p.count(".") == 1 and m == KEYWORD_LOWER:
            continue
        out.append((p, None, m))
    for k in ("dynamic", "_meta", "dynamic_templates"):
        e, l = expected_mappings.get(k), live_mappings.get(k)
        if k == "dynamic":
            e, l = str(e).lower(), str(l).lower()
        if e != l:
            out.append((k, e, l))
    return out


def additive_patch(live_mappings, expected_mappings):
    """The put_mapping body that brings a live index to the generated mappings when the contract only ADDED fields
    (Elasticsearch adds a field in place; it never changes or removes one). Returns (body, added, refusals): `body` is
    {"properties": the added subtrees, with their ancestors' type, "_meta": the generated _meta}; `refusals` is every
    difference that is not an added path or _meta (a changed type, a removed field, dynamic, templates). Any refusal
    means rebuild instead (BuildClinicalTrialsV1 with the next version). Mapped fields can't be removed in place, so
    a later contract that drops them also needs a rebuild."""
    exp = flatten(expected_mappings.get("properties"))
    added, refusals = [], []
    for p, e, l in mapping_diff(live_mappings, expected_mappings):
        if p == "_meta":
            continue
        if l is None and p in exp:
            added.append(p)
        else:
            refusals.append((p, e, l))

    def missing(exp_props, live_props):
        """Expected nodes absent from live, whole; an existing object keeps its own type (nested) so ES merges."""
        out = {}
        for name, node in exp_props.items():
            if name not in live_props:
                out[name] = copy.deepcopy(node)
            elif "properties" in node:
                sub = missing(node["properties"], live_props[name].get("properties", {}))
                if sub:
                    out[name] = {**{k: copy.deepcopy(v) for k, v in node.items() if k != "properties"}, "properties": sub}
        return out
    props = missing(expected_mappings.get("properties", {}), live_mappings.get("properties", {}))
    return {"properties": props, "_meta": copy.deepcopy(expected_mappings.get("_meta"))}, sorted(added), refusals


def settings_diff(live_settings, expected_settings):
    """The settings the mapping depends on (the `lower` normalizer), live vs generated: [] when they agree."""
    e = expected_settings["analysis"]["normalizer"]["lower"]
    l = ((live_settings.get("index") or live_settings).get("analysis") or {}).get("normalizer", {}).get("lower")
    return [] if l == e else [("analysis.normalizer.lower", e, l)]


def gold_schema_paths(schema, top_fields):
    """Every path of gold's schema under the contract's top-level fields, as ES paths (`a.b`, no `[]`). `schema` is a
    Spark StructType or its jsonValue(); map-typed columns (`ids`) are left out (the registry template's job)."""
    schema = schema.jsonValue() if hasattr(schema, "jsonValue") else schema

    def walk(t, p):
        while isinstance(t, dict) and t.get("type") == "array":
            t = t["elementType"]
        out = [p]
        if isinstance(t, dict) and t.get("type") == "struct":
            for f in t["fields"]:
                out += walk(f["type"], f"{p}.{f['name']}")
        return out
    out = []
    for f in schema["fields"]:
        t = f["type"]
        if f["name"] in top_fields and f["name"] != "ids" and not (isinstance(t, dict) and t.get("type") == "map"):
            out += walk(t, f["name"])
    return out


def schema_outside_contract(spark_schema, fields):
    """Gold paths the contract doesn't name (each would be refused by the strict mapping, or leak if it weren't)."""
    known = set(merged_entries(fields)) | {"id"}
    return sorted(p for p in gold_schema_paths(spark_schema, top_level_fields(fields))
                  if p not in known and not p.startswith("ids."))


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(description="Print the clinical-trials index body generated from fields.json")
    ap.add_argument("--fields", default=FIELDS_PATH)
    ap.add_argument("--works-side", action="store_true", help="print the works index patch instead")
    a = ap.parse_args()
    f, sha = load_fields(a.fields)
    print(json.dumps(works_side_mapping(f) if a.works_side else build_mapping(f, sha), indent=1, sort_keys=True))
