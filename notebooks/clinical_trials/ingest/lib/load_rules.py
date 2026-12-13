"""The loader's rules, pure (oxjob #3257): which landed runs to read, when a run is refused, the canary.

LoadRaw.py applies them with Spark; tests/ check them here.
"""
import csv
import json

SOURCE_COLUMNS = ["registry", "folder", "fetcher", "parser", "cadence", "row_floor_pct", "enabled", "served",
                  "rights_cleared"]
EXPECTED_SLACK = 0.005   # a full run may differ from the registry's own count by 0.5% (records added mid-pull)
REMOVED_FUSE = 0.01      # a full run that would tombstone more than 1% of a registry's rows is refused
CANARY = "OPENALEX-CANARY-3257"
CANARY_TEXT = (f"{CANARY} sponsor-written prose planted by the loader: if this text is anywhere in OpenAlex, the "
               "clinical-trials allowlist failed (oxjob #3257).")
CANARY_RECORD = ("nct", "NCT00000102")


def read_sources(path):
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    if not rows or list(rows[0].keys()) != SOURCE_COLUMNS:
        raise ValueError(f"sources.csv columns must be {SOURCE_COLUMNS}")
    seen = set()
    for r in rows:
        if r["registry"] in seen:
            raise ValueError(f"sources.csv: registry {r['registry']} twice (one source per row)")
        seen.add(r["registry"])
        r["row_floor_pct"] = float(r["row_floor_pct"])
        r["enabled"] = r["enabled"].strip().lower() == "true"
        r["served"] = r["served"].strip().lower() == "true"
        r["rights_cleared"] = [x for x in r["rights_cleared"].split("|") if x]
    return rows


CREDIT_COLUMNS = ["registry", "name", "holder", "licence", "licence_url", "credit"]


def read_credits(path, sources):
    """credits.csv: how each registry asks to be credited. Every registry sources.csv lists must have its row."""
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    if not rows or list(rows[0].keys()) != CREDIT_COLUMNS:
        raise ValueError(f"credits.csv columns must be {CREDIT_COLUMNS}")
    have = [r["registry"] for r in rows]
    missing = {s["registry"] for s in sources} - set(have)
    if missing or len(set(have)) != len(have) or any(not v for r in rows for v in r.values()):
        raise ValueError(f"credits.csv: registries without a row {sorted(missing)}, or a row twice or with an empty cell")
    return rows


def refusal(manifest, registry, rows_read, distinct, raw_rows, row_floor_pct, allow_partial=False):
    """Why a landed run must not be loaded, or None. raw_rows = the registry's live rows in bronze now."""
    if manifest.get("registry") != registry:
        return f"manifest registry {manifest.get('registry')!r} is not {registry!r}"
    if not manifest.get("complete", True) and not allow_partial:
        return "the fetch stopped before the last page (complete=false)"
    if rows_read != manifest.get("records"):
        return f"read {rows_read} rows, the manifest says {manifest.get('records')}"
    if manifest.get("mode") == "full":
        expected = manifest.get("expected_records")
        if expected and abs(distinct - expected) > EXPECTED_SLACK * expected and not allow_partial:
            return f"full run holds {distinct} distinct records; the registry said {expected}"
        if raw_rows and distinct < row_floor_pct / 100.0 * raw_rows and not allow_partial:
            return f"full run holds {distinct} records, under {row_floor_pct}% of bronze's {raw_rows}"
    return None


def removal_refusal(removed, raw_rows):
    if raw_rows and removed > REMOVED_FUSE * raw_rows:
        return f"full run would mark {removed} of {raw_rows} records removed (fuse {REMOVED_FUSE:.0%})"
    return None


def plant_canary(raw_json):
    """The study with CANARY_TEXT in every prose field a registry writes and in a field nobody has seen."""
    s = json.loads(raw_json)
    p = s.setdefault("protocolSection", {})
    p.setdefault("descriptionModule", {}).update(briefSummary=CANARY_TEXT, detailedDescription=CANARY_TEXT)
    p.setdefault("eligibilityModule", {})["eligibilityCriteria"] = CANARY_TEXT
    p.setdefault("statusModule", {})["whyStopped"] = CANARY_TEXT
    for a in p.get("armsInterventionsModule", {}).get("armGroups", []):
        a["description"] = CANARY_TEXT
    for i in p.get("armsInterventionsModule", {}).get("interventions", []):
        i["description"] = CANARY_TEXT
    for k in ("primaryOutcomes", "secondaryOutcomes", "otherOutcomes"):
        for o in p.get("outcomesModule", {}).get(k, []):
            o["description"] = CANARY_TEXT
    p.setdefault("identificationModule", {})["openalexCanaryField"] = CANARY_TEXT
    p["openalexCanaryModule"] = {"text": CANARY_TEXT}
    return json.dumps(s, ensure_ascii=False, separators=(",", ":"))
