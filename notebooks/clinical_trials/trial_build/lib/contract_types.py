"""The contract's JSON Schema (contract/schema.json) as Spark types, so gold is typed by the contract (oxjob #3257).

`from_json(record, record_ddl(schema))` turns a rendered record into one typed struct whose fields are the contract's,
in its order; `clinical_trials_api` selects them as columns. A schema change is a re-vendor, never a code change.
Covers what schema.json uses: object (struct, or map when it allows extra keys), array, string, integer, number,
boolean, each optionally nullable. Anything else fails loudly.
"""
import json

SCALARS = {"string": "STRING", "integer": "BIGINT", "number": "DOUBLE", "boolean": "BOOLEAN"}


def _kind(s):
    t = s.get("type")
    kinds = [t] if isinstance(t, str) else [x for x in (t or []) if x != "null"]
    if len(kinds) != 1:
        raise ValueError(f"unsupported type {t!r}")
    return kinds[0]


def spark_type(s):
    if any(k in s for k in ("anyOf", "oneOf", "allOf", "$ref")):
        raise ValueError(f"unsupported schema construct: {sorted(s)}")
    k = _kind(s)
    if k in SCALARS:
        return SCALARS[k]
    if k == "array":
        return f"ARRAY<{spark_type(s['items'])}>"
    if k == "object":
        extra = s.get("additionalProperties")
        if extra not in (None, False):  # e.g. ids: fixed keys plus one per registry
            return f"MAP<STRING, {spark_type(extra)}>"
        props = s.get("properties") or {}
        if not props:
            raise ValueError("object without properties")
        return "STRUCT<" + ", ".join(f"`{n}`: {spark_type(v)}" for n, v in props.items()) + ">"
    raise ValueError(f"unsupported kind {k!r}")


def record_ddl(schema):
    """The top-level object as a from_json DDL string: `id` STRING, `doi` STRING, ..."""
    return ", ".join(f"`{n}` {spark_type(v)}" for n, v in schema["properties"].items())


def top_fields(schema):
    return list(schema["properties"])


def load(path):
    with open(path) as f:
        return json.load(f)
