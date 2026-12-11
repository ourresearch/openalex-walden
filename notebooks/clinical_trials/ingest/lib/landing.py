"""Landing files for clinical-trial registries (oxjob #3257): one convention for every registry, so one loader.

A fetch run writes a folder <prefix><YYYY-MM-DD>/<run_id>/ holding parquet files whose columns are BRONZE_COLUMNS,
then _MANIFEST.json last: its presence says the run is complete. LoadRaw.py merges every complete run it has not
seen into openalex.clinical_trials.clinical_trials_raw. Stdlib plus pyarrow (on Databricks serverless) only.
"""
import hashlib
import json
from datetime import datetime, timezone

# (name, pyarrow type name). The loader adds first_fetched_at and loaded_at.
BRONZE_COLUMNS = [
    ("registry", "string"),               # the `ids` key: nct, isrctn, ...
    ("registration_number", "string"),    # with its prefix: NCT01131676, ISRCTN50189673
    ("raw_format", "string"),             # json | xml
    ("raw", "string"),                    # the registry's record, contact details stripped (SCHEMA.md § 7)
    ("registry_last_updated", "timestamp"),
    ("registry_version", "string"),
    ("rights", "string"),                 # per-record terms where a registry has them; null otherwise
    ("fetched_at", "timestamp"),
    ("content_hash", "string"),           # sha256 hex of raw
    ("source_object", "string"),          # the landing file's S3 path
    ("fetch_run_id", "string"),
]
MANIFEST = "_MANIFEST.json"


def sha256(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def utcnow():
    return datetime.now(timezone.utc).replace(microsecond=0)


def run_id(registry, now=None):
    return f"{registry}-{(now or utcnow()).strftime('%Y%m%dT%H%M%SZ')}"


def arrow_schema():
    import pyarrow as pa
    types = {"string": pa.string(), "timestamp": pa.timestamp("us", tz="UTC")}
    return pa.schema([(n, types[t]) for n, t in BRONZE_COLUMNS])


def write_parquet(rows, path):
    """Rows (dicts with BRONZE_COLUMNS keys) to one parquet file; returns the row count."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    schema = arrow_schema()
    table = pa.Table.from_pylist([{n: r.get(n) for n, _ in BRONZE_COLUMNS} for r in rows], schema=schema)
    pq.write_table(table, path, compression="zstd")
    return table.num_rows


def manifest(registry, run, mode, since, records, expected, files, started_at, finished_at, source_timestamp,
             extra=None):
    body = {"registry": registry, "run_id": run, "mode": mode, "since": since, "records": records,
            "expected_records": expected, "files": files, "started_at": started_at.isoformat(),
            "finished_at": finished_at.isoformat(), "source_timestamp": source_timestamp}
    body.update(extra or {})
    return json.dumps(body, indent=1, sort_keys=True)
