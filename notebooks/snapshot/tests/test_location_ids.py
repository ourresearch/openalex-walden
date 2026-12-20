#!/usr/bin/env python3
"""Offline checks for oxjob #3765: the snapshot's location id is the id the API serves.

notebooks/snapshot/export_works.ipynb writes locations[].id, primary_location.id and best_oa_location.id with
location_id_sql(). The API builds the same id in openalex-elastic-api works/schemas.py LocationSchema.get_id from the
location's provenance and native_id. Until 20 Dec 2026 the snapshot's CASE named Crossref and DataCite one arm each, so
when the API learned the other DOI registration agencies (#2955: mEDRA, KISTI, EU Publications Office, Airiti) the
snapshot wrote a null id on ~1.74M of their copies while the API served doi:<doi>.

API_PREFIX_MAP below is a copy of get_id's prefix_map. When the API's map changes, change it here and in export_works
(the DOI agencies through notebooks/utils/doi_ra_provenances.py --write). When an agency is added to
DOI_RA_PROVENANCES, the snapshot follows at once and test_snapshot_ids_equal_the_apis fails until the API serves it too
and this copy says so. No warehouse, no network.

Run from any directory: python3 notebooks/snapshot/tests/test_location_ids.py   (also collected by pytest)
"""
import json
import re
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
NOTEBOOK = ROOT / "notebooks" / "snapshot" / "export_works.ipynb"

# openalex-elastic-api works/schemas.py LocationSchema.get_id, prefix_map (b327d9c5, oxjob #2955, 13 Dec 2026)
API_PREFIX_MAP = {
    "crossref": "doi",
    "datacite": "doi",
    "medra": "doi",
    "kisti": "doi",
    "op": "doi",
    "airiti": "doi",
    "pubmed": "pmid",
    "mag": "mag",
    "repo": "pmh",
    "repo_backfill": "pmh",
}

# provenances the snapshot holds that the API gives no id (it drops the key; the snapshot writes null)
OTHER_PROVENANCES = ("pdf", "landing_page", "ncid", "zbmath", "cordis", "volume", "jalc", "", None)


def api_get_id(provenance, native_id):
    """get_id, as the API runs it."""
    if not native_id or not provenance:
        return None
    prefix = API_PREFIX_MAP.get(provenance)
    return f"{prefix}:{native_id}" if prefix else None


def _cell_sources():
    nb = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
    for c in nb["cells"]:
        src = c["source"]
        yield "".join(src) if isinstance(src, list) else src


def location_id_sql(x="x"):
    """export_works' own location_id_sql(x), read from the notebook as written: the f-string pieces of its return
    statement joined, with {x} set to the alias (the function is nothing but that template)."""
    src = next(s for s in _cell_sources() if "def location_id_sql(" in s)
    body = re.search(r"^def location_id_sql\(x\):\n((?:[ \t]+.*\n?)+)", src, re.M).group(1)
    pieces = re.findall(r'f"((?:[^"\\]|\\.)*)"', body)
    assert pieces and "".join(pieces).count("{") == "".join(pieces).count("{x}"), body
    return "".join(pieces).replace("{x}", x)


def snapshot_id(db, sql, provenance, native_id):
    return db.execute(f"SELECT {sql} FROM (SELECT ? AS provenance, ? AS native_id) AS x",
                      (provenance, native_id)).fetchone()[0]


def test_snapshot_ids_equal_the_apis():
    sql = location_id_sql()
    db = sqlite3.connect(":memory:")
    cases = [(p, n) for p in (*API_PREFIX_MAP, *OTHER_PROVENANCES)
             for n in ("10.36464/jrd.2009.32.5.008", "oai:arXiv.org:cond-mat/0404022", "29456894", "", None)]
    bad = [(p, n, snapshot_id(db, sql, p, n), api_get_id(p, n)) for p, n in cases
           if snapshot_id(db, sql, p, n) != api_get_id(p, n)]
    assert not bad, bad


def test_examples():
    sql = location_id_sql()
    db = sqlite3.connect(":memory:")
    # W953880213 (KISTI) and W1120490359 (mEDRA): the API's primary_location.id on 20 Dec 2026
    assert snapshot_id(db, sql, "kisti", "10.36464/jrd.2009.32.5.008") == "doi:10.36464/jrd.2009.32.5.008"
    assert snapshot_id(db, sql, "medra", "10.12916/przemchem.2014.1475") == "doi:10.12916/przemchem.2014.1475"
    assert snapshot_id(db, sql, "repo", "oai:arXiv.org:cond-mat/0404022") == "pmh:oai:arXiv.org:cond-mat/0404022"


def test_doi_agencies_are_the_doi_ra_list():
    """Every DOI agency get_id knows is in DOI_RA_PROVENANCES, and the notebook's list is a marked site holding exactly
    it, so notebooks/utils/doi_ra_provenances.py --write reaches it (its own test checks --write is a no-op here)."""
    tool = (ROOT / "notebooks" / "utils" / "doi_ra_provenances.py").read_text(encoding="utf-8")
    ras = re.findall(r"'([a-z_]+)'|\"([a-z_]+)\"", re.search(r"^DOI_RA_PROVENANCES = \(([^)]*)\)", tool, re.M).group(1))
    ras = tuple(a or b for a, b in ras)
    assert {p for p, ns in API_PREFIX_MAP.items() if ns == "doi"} == set(ras), ras
    marked = re.search(r"IN \(/\*DOI_RA\*/ ([^)]*)\) THEN 'doi'", location_id_sql())
    assert marked, "export_works' DOI agency list is not a /*DOI_RA*/ site"
    assert tuple(re.findall(r"'([a-z_]+)'", marked.group(1))) == ras


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_"):
            fn()
    print("ok")
    sys.exit(0)
